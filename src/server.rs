#![deny(unused_must_use)]

//! TFTP Server implementation

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::UdpSocket;
use tokio::sync::{Mutex, broadcast};
use tokio::time::timeout;
use tracing::{debug, error, info, warn};

use crate::config::TftpConfig;
use crate::error::{TftpError, TftpResult};
use crate::packet::TftpPacket;

/// Callback type for file read operations
pub type GetFileHandler = Arc<dyn Fn(&str, u16) -> TftpResult<Vec<u8>> + Send + Sync>;

/// Callback type for file write operations
pub type PutFileHandler = Arc<dyn Fn(&str, &[u8], u16) -> TftpResult<()> + Send + Sync>;

/// TFTP Server
///
/// Provides a Tokio-based async TFTP server with configurable callbacks
/// for getfile/putfile operations.
pub struct TftpServer {
    /// Requested bind address (IPv4 or IPv6)
    requested_bind_addr: SocketAddr,
    /// Actual bound address (set after socket is created)
    actual_bind_addr: Option<SocketAddr>,
    /// Server configuration
    config: TftpConfig,
    /// Handler for GET operations (file read)
    get_handler: Option<GetFileHandler>,
    /// Handler for PUT operations (file write)
    put_handler: Option<PutFileHandler>,
    /// Active transfers (for tracking)
    transfers: Arc<Mutex<HashMap<u16, TransferState>>>,
    /// Shutdown sender
    shutdown_tx: broadcast::Sender<()>,
}

/// State of an active transfer
struct TransferState {
    /// Remote address
    remote_addr: SocketAddr,
    /// Remote port
    remote_port: u16,
    /// Last activity timestamp
    last_activity: std::time::Instant,
    /// Block size being used
    block_size: u16,
}

impl TftpServer {
    /// Create a new TFTP server with the given bind address
    pub fn new(requested_bind_addr: SocketAddr) -> Self {
        let (shutdown_tx, _) = broadcast::channel(1);
        Self {
            requested_bind_addr,
            actual_bind_addr: None,
            config: TftpConfig::default(),
            get_handler: None,
            put_handler: None,
            transfers: Arc::new(Mutex::new(HashMap::new())),
            shutdown_tx,
        }
    }

    /// Set the GET file handler
    pub fn with_get_handler<F>(mut self, handler: F) -> Self
    where
        F: Fn(&str, u16) -> TftpResult<Vec<u8>> + Send + Sync + 'static,
    {
        self.get_handler = Some(Arc::new(handler));
        self
    }

    /// Set the PUT file handler
    pub fn with_put_handler<F>(mut self, handler: F) -> Self
    where
        F: Fn(&str, &[u8], u16) -> TftpResult<()> + Send + Sync + 'static,
    {
        self.put_handler = Some(Arc::new(handler));
        self
    }

    /// Set the block size configuration
    pub fn with_block_size(mut self, block_size: u16) -> TftpResult<Self> {
        self.config = self.config.with_block_size(block_size)?;
        Ok(self)
    }

    /// Set the timeout configuration
    pub fn with_timeout(mut self, timeout_secs: u8) -> TftpResult<Self> {
        self.config = self.config.with_timeout(timeout_secs)?;
        Ok(self)
    }

    /// Set the maximum number of retransmissions
    pub fn with_max_retransmissions(mut self, max_retransmissions: u8) -> Self {
        self.config.max_retransmissions = max_retransmissions;
        self
    }

    /// Enable or disable option negotiation support
    pub fn with_support_options(mut self, support: bool) -> Self {
        self.config.support_options = support;
        self
    }

    /// Start the TFTP server
    ///
    /// This method will run indefinitely, handling incoming requests.
    /// Use Ctrl+C or drop the server to stop it.
    pub async fn serve(self) -> TftpResult<()> {
        // Create UDP socket
        let socket = UdpSocket::bind(self.requested_bind_addr).await.map_err(|e| {
            TftpError::Io(e)
        })?;
        
        let local_addr = socket.local_addr()?;
        eprintln!("=== [SERVER] Socket bound to {} ===", local_addr);

        let socket = Arc::new(socket);
        let config = self.config;
        let get_handler = self.get_handler;
        let put_handler = self.put_handler;
        let transfers = self.transfers;
        let mut shutdown_rx = self.shutdown_tx.subscribe();

        let mut recv_buf = [0u8; 65535]; // Maximum UDP packet size
        eprintln!("=== [SERVER] Server loop started ===");

        // Simple loop with shutdown check using select!
        // This ensures the task can be cancelled immediately
        loop {
            tokio::select! {
                result = socket.recv_from(&mut recv_buf) => {
                    match result {
                        Ok((len, addr)) => {
                            eprintln!("=== [SERVER] Received {} bytes from {} ===", len, addr);
                            // Only clone the received data, not the entire buffer
                            let packet_data = recv_buf[..len].to_vec();
                            if let Err(e) = handle_request_with_socket(
                                socket.as_ref(),
                                &packet_data,
                                addr,
                                &config,
                                &get_handler,
                                &put_handler,
                                &transfers,
                            ).await {
                                error!("Error handling request: {}", e);
                            }
                        }
                        Err(e) => {
                            error!("Receive error: {}", e);
                            break;
                        }
                    }
                }
                _ = shutdown_rx.recv() => {
                    info!("Shutdown signal received, stopping server");
                    break;
                }
            }
        }
        
        Ok(())
    }

    /// Get the configured block size
    pub fn block_size(&self) -> u16 {
        self.config.block_size()
    }

    /// Get the configured timeout
    pub fn timeout_secs(&self) -> u8 {
        self.config.timeout_secs()
    }

    /// Get the requested bind address
    pub fn requested_bind_addr(&self) -> SocketAddr {
        self.requested_bind_addr
    }

    /// Return a shutdown sender for graceful shutdown
    pub fn shutdown_sender(&self) -> broadcast::Sender<()> {
        self.shutdown_tx.clone()
    }
}

/// Handle an incoming TFTP request with an existing socket
async fn handle_request_with_socket(
    socket: &UdpSocket,
    data: &[u8],
    addr: SocketAddr,
    config: &TftpConfig,
    get_handler: &Option<GetFileHandler>,
    put_handler: &Option<PutFileHandler>,
    transfers: &Arc<Mutex<HashMap<u16, TransferState>>>,
) -> TftpResult<()> {
    eprintln!("=== handle_request_with_socket called ===");
    eprintln!("Received {} bytes from {}", data.len(), addr);
    eprintln!("Packet bytes: {:02x?}", data);
    
    let packet = TftpPacket::from_bytes(data)?;
    eprintln!("Parsed packet: {}", packet);

    match packet {
        TftpPacket::Rrq {
            filename,
            mode,
            options,
        } => {
            eprintln!("RRQ: filename={}, mode={}, options={:?}", filename, mode, options);
            handle_rrq(socket, addr, filename, mode, options, config, get_handler, transfers).await
        },
        TftpPacket::Wrq {
            filename,
            mode,
            options,
        } => {
            eprintln!("WRQ: filename={}, mode={}, options={:?}", filename, mode, options);
            handle_wrq(socket, addr, filename, mode, options, config, put_handler, transfers).await
        },
        TftpPacket::Data { block, data } => {
            eprintln!("DATA: block={}, data_len={}", block, data.len());
            handle_data(socket, addr, block, data, config, transfers).await
        }
        TftpPacket::Ack { block } => {
            eprintln!("ACK: block={}", block);
            handle_ack(socket, addr, block, config, transfers).await
        }
        TftpPacket::Error { code, message } => {
            debug!("Received error from {}: {} - {}", addr, code, message);
            Ok(())
        }
        TftpPacket::Oack { options } => {
            debug!("Received OACK from {}: {:?}", addr, options);
            Ok(())
        }
    }
}

/// Handle Read Request (RRQ)
async fn handle_rrq(
    socket: &UdpSocket,
    addr: SocketAddr,
    filename: String,
    mode: String,
    options: Vec<(String, String)>,
    config: &TftpConfig,
    get_handler: &Option<GetFileHandler>,
    transfers: &Arc<Mutex<HashMap<u16, TransferState>>>,
) -> TftpResult<()> {
    eprintln!("=== [SERVER] RRQ handler called ===");
    eprintln!("  filename: {}", filename);
    eprintln!("  mode: {}", mode);
    eprintln!("  options: {:?}", options);
    eprintln!("  client address: {}", addr);

    // Parse options
    let options_config = TftpPacket::parse_options(&options);
    let effective_block_size = options_config.block_size();

    // Check if handler is available
    let handler = get_handler.as_ref().ok_or_else(|| {
        TftpError::protocol(
            crate::error_codes::ILLEGAL_OPERATION,
            "GET handler not configured",
        )
    })?;

    // If client requested options and we support them, send OACK
    if config.support_options && !options.is_empty() {
        eprintln!("=== [SERVER] Sending OACK with negotiated options ===");
        let oack_options = vec![
            ("blksize".to_string(), effective_block_size.to_string()),
        ];
        let oack = TftpPacket::Oack { options: oack_options };
        let oack_bytes = oack.to_bytes();
        socket.send_to(&oack_bytes, addr).await.map_err(|e| {
            eprintln!("!!! [SERVER] OACK SEND ERROR: {} !!!", e);
            TftpError::Io(e)
        })?;
        eprintln!("=== [SERVER] OACK sent successfully ===");
    }

    // Try to read the file
    eprintln!("=== [SERVER] Calling GET handler ===");
    let file_data = match handler(&filename, effective_block_size) {
        Ok(data) => {
            eprintln!("=== [SERVER] GET handler returned {} bytes ===", data.len());
            data
        }
        Err(e) => {
            eprintln!("=== [SERVER] GET handler returned error: {:?} ===", e);
            // Send error response back to client
            let (code, message) = match &e {
                TftpError::Protocol { code, message } => (*code, message.clone()),
                _ => (crate::error_codes::ILLEGAL_OPERATION, format!("{}", e)),
            };
            let error_packet = TftpPacket::Error { code, message: message.clone() };
            let error_bytes = error_packet.to_bytes();
            eprintln!("=== [SERVER] Sending error packet to {} ===", addr);
            eprintln!("  Error code: {}", code);
            eprintln!("  Error message: {}", message);
            socket.send_to(&error_bytes, addr).await.map_err(|e| {
                eprintln!("!!! [SERVER] ERROR SEND ERROR: {} !!!", e);
                TftpError::Io(e)
            })?;
            eprintln!("=== [SERVER] Error packet sent successfully ===");
            return Ok(()); // Don't register transfer on error
        }
    };

    // Send DATA packets in blocks
    eprintln!("=== [SERVER] Sending DATA packets in blocks ===");
    let block_size = effective_block_size;
    let mut offset = 0;
    let mut block_num = 1u16;

    loop {
        let end = (offset + block_size as usize).min(file_data.len());
        
        // Check if we should send a final empty packet
        if offset >= file_data.len() {
            // Send final empty packet to signal end of transfer
            eprintln!("=== [SERVER] Sending final empty packet ===");
            let final_packet = TftpPacket::Data {
                block: block_num,
                data: vec![],
            };
            let final_packet_bytes = final_packet.to_bytes();
            eprintln!("=== [SERVER] Sending final DATA block={}, size=0 ===", block_num);
            socket.send_to(&final_packet_bytes, addr).await.map_err(|e| {
                eprintln!("!!! [SERVER] SEND ERROR: {} !!!", e);
                TftpError::Io(e)
            })?;
            eprintln!("=== [SERVER] Final DATA packet sent successfully ===");
            break;
        }
        
        let block_data = &file_data[offset..end];

        let packet = TftpPacket::Data {
            block: block_num,
            data: block_data.to_vec(),
        };
        let packet_bytes = packet.to_bytes();

        eprintln!("=== [SERVER] Sending DATA block={}, size={} ===", block_num, block_data.len());
        eprintln!("  Packet hex: {:02x?}", &packet_bytes[..packet_bytes.len().min(100)]);
        
        eprintln!("=== [SERVER] Sending to {} ===", addr);
        socket.send_to(&packet_bytes, addr).await.map_err(|e| {
            eprintln!("!!! [SERVER] SEND ERROR: {} !!!", e);
            TftpError::Io(e)
        })?;
        eprintln!("=== [SERVER] DATA packet sent successfully ===");

        offset = end;
        block_num += 1;

        // Wait for ACK before sending next block
        let mut recv_buf = [0u8; 65535];
        match timeout(
            Duration::from_millis(config.timeout_secs() as u64 * 1000),
            socket.recv_from(&mut recv_buf),
        )
        .await
        {
            Ok(Ok((len, _))) => {
                let ack_packet = TftpPacket::from_bytes(&recv_buf[..len])?;
                match ack_packet {
                    TftpPacket::Ack { block: expected } if expected == block_num - 1 => {
                        eprintln!("=== [SERVER] Received ACK for block {} ===", expected);
                    }
                    TftpPacket::Ack { block } => {
                        warn!("Received unexpected ACK for block {} (expected {})", block, block_num - 1);
                    }
                    TftpPacket::Error { code, message } => {
                        eprintln!("=== [SERVER] Received ERROR from client: {} - {} ===", code, message);
                        return Err(TftpError::from_tftp_packet(code, &message));
                    }
                    _ => {
                        warn!("Unexpected packet type during data transfer");
                    }
                }
            }
            Ok(Err(e)) => {
                error!("Receive error: {}", e);
                return Err(TftpError::Io(e));
            }
            Err(_) => {
                error!("Timeout waiting for ACK");
                return Err(TftpError::Timeout);
            }
        }
    }

    // Register the transfer
    {
        let mut transfers = transfers.lock().await;
        transfers.insert(
            addr.port(),
            TransferState {
                remote_addr: addr,
                remote_port: addr.port(),
                last_activity: std::time::Instant::now(),
                block_size: effective_block_size,
            },
        );
    }

    eprintln!("=== [SERVER] RRQ handler complete ===");
    Ok(())
}

/// Handle Write Request (WRQ)
async fn handle_wrq(
    socket: &UdpSocket,
    addr: SocketAddr,
    filename: String,
    mode: String,
    options: Vec<(String, String)>,
    config: &TftpConfig,
    put_handler: &Option<PutFileHandler>,
    transfers: &Arc<Mutex<HashMap<u16, TransferState>>>,
) -> TftpResult<()> {
    eprintln!("=== [SERVER] WRQ handler called ===");
    eprintln!("  filename: {}", filename);
    eprintln!("  mode: {}", mode);
    eprintln!("  options: {:?}", options);
    eprintln!("  client address: {}", addr);

    // Parse options
    let options_config = TftpPacket::parse_options(&options);
    let effective_block_size = options_config.block_size();

    // Check if handler is available
    let handler = put_handler.as_ref().ok_or_else(|| {
        TftpError::protocol(
            crate::error_codes::ILLEGAL_OPERATION,
            "PUT handler not configured",
        )
    })?;

    // Send OACK if options were requested
    if !options.is_empty() && config.support_options {
        eprintln!("=== [SERVER] Sending OACK ===");
        let ack_options: Vec<(String, String)> = options
            .iter()
            .filter_map(|(k, _v)| {
                let k_lower = k.to_lowercase();
                match k_lower.as_str() {
                    "blksize" => Some((k.clone(), effective_block_size.to_string())),
                    "timeout" => Some((k.clone(), config.timeout_secs().to_string())),
                    _ => None,
                }
            })
            .collect();

        eprintln!("=== [SERVER] OACK options: {:?} ===", ack_options);
        
        let oack_packet = TftpPacket::Oack {
            options: ack_options,
        };
        let response_bytes = oack_packet.to_bytes();
        eprintln!("=== [SERVER] OACK packet bytes: {:02x?} ===", response_bytes);
        eprintln!("=== [SERVER] Sending OACK to {} (addr.port={}) ===", addr, addr.port());
        eprintln!("=== [SERVER] Sending {} bytes ===", response_bytes.len());
        
        // Debug: Print the socket's local address
        if let Ok(local_addr) = socket.local_addr() {
            eprintln!("=== [SERVER] Socket local addr: {} ===", local_addr);
        }
        
        socket.send_to(&response_bytes, addr).await.map_err(|e| {
            eprintln!("!!! [SERVER] OACK SEND ERROR: {} !!!", e);
            TftpError::Io(e)
        })?;
        eprintln!("=== [SERVER] OACK sent successfully ===");
        
        // Register the transfer
        {
            let mut transfers = transfers.lock().await;
            transfers.insert(
                addr.port(),
                TransferState {
                    remote_addr: addr,
                    remote_port: addr.port(),
                    last_activity: std::time::Instant::now(),
                    block_size: effective_block_size,
                },
            );
        }
        
        // Wait for data packets and write to file
        handle_wrq_data(socket, addr, &filename, &handler, effective_block_size, transfers, config).await?;
        
        return Ok(());
    }
    
    // Send ACK for block 0 (no options)
    eprintln!("=== [SERVER] Sending ACK for block 0 ===");
    let ack_packet = TftpPacket::Ack { block: 0 };
    let response = ack_packet.to_bytes();
    eprintln!("=== [SERVER] ACK packet bytes: {:02x?} ===", response);
    eprintln!("=== [SERVER] Sending ACK to {} ===", addr);
    
    // Debug: Check socket state before sending
    if let Ok(local_addr) = socket.local_addr() {
        eprintln!("=== [SERVER] Socket local addr before send: {} ===", local_addr);
    }
    
    socket.send_to(&response, addr).await.map_err(|e| {
        eprintln!("!!! [SERVER] ACK SEND ERROR: {} !!!", e);
        TftpError::Io(e)
    })?;
    
    // Debug: Check socket state after sending
    if let Ok(local_addr) = socket.local_addr() {
        eprintln!("=== [SERVER] Socket local addr after send: {} ===", local_addr);
    }
    
    eprintln!("=== [SERVER] ACK sent successfully ===");

    // Register the transfer
    {
        let mut transfers = transfers.lock().await;
        transfers.insert(
            addr.port(),
            TransferState {
                remote_addr: addr,
                remote_port: addr.port(),
                last_activity: std::time::Instant::now(),
                block_size: effective_block_size,
            },
        );
    }

    // Wait for data packets and write to file
    handle_wrq_data(socket, addr, &filename, &handler, effective_block_size, transfers, config).await?;

    Ok(())
}

/// Helper function to handle WRQ data packets
async fn handle_wrq_data(
    socket: &UdpSocket,
    addr: SocketAddr,
    filename: &str,
    handler: &PutFileHandler,
    effective_block_size: u16,
    transfers: &Arc<Mutex<HashMap<u16, TransferState>>>,
    config: &TftpConfig,
) -> TftpResult<()> {
    // Wait for data packets and write to file
    let mut file_data = Vec::new();
    let mut expected_block = 1;
    let max_blocks = 65535; // Maximum block number

    loop {
        if file_data.len() >= max_blocks as usize * effective_block_size as usize {
            break;
        }

        // Use the main socket to receive data
        let mut recv_buf = [0u8; 65535];
        match timeout(
            Duration::from_millis(config.timeout_secs() as u64 * 1000),
            socket.recv_from(&mut recv_buf)
        ).await {
            Ok(Ok((len, _sender))) => {
                let packet = TftpPacket::from_bytes(&recv_buf[..len])?;
                match packet {
                    TftpPacket::Data { block, data } => {
                        if block == expected_block {
                            file_data.extend_from_slice(&data);
                            expected_block += 1;

                            // Send ACK
                            let ack = TftpPacket::Ack { block };
                            socket.send_to(&ack.to_bytes(), addr).await.map_err(|e| TftpError::Io(e))?;

                            // Check if this is the last packet
                            if data.len() < effective_block_size as usize {
                                break;
                            }
                        } else {
                            warn!("Received unexpected block: {} (expected {})", block, expected_block);
                        }
                    }
                    TftpPacket::Error { code, message } => {
                        return Err(TftpError::from_tftp_packet(code, &message));
                    }
                    _ => {
                        warn!("Unexpected packet type in WRQ handler");
                    }
                }
            }
            Ok(Err(e)) => {
                error!("Receive error: {}", e);
                break;
            }
            Err(_) => {
                error!("Timeout waiting for data");
                break;
            }
        }
    }

    // Write the file using the handler
    eprintln!("=== [SERVER] Calling PUT handler ===");
    match handler(&filename, &file_data, effective_block_size) {
        Ok(_) => {
            eprintln!("=== [SERVER] PUT handler succeeded ===");
            // Send final ACK using the main socket
            socket.send_to(&TftpPacket::Ack { block: expected_block - 1 }.to_bytes(), addr).await.map_err(|e| TftpError::Io(e))?;
            eprintln!("=== [SERVER] WRQ handler complete ===");
        }
        Err(e) => {
            eprintln!("=== [SERVER] PUT handler returned error: {:?} ===", e);
            // Send error response back to client
            let (code, message) = match &e {
                TftpError::Protocol { code, message } => (*code, message.clone()),
                _ => (crate::error_codes::ILLEGAL_OPERATION, format!("{}", e)),
            };
            let error_packet = TftpPacket::Error { code, message: message.clone() };
            let error_bytes = error_packet.to_bytes();
            eprintln!("=== [SERVER] Sending error packet to {} ===", addr);
            eprintln!("  Error code: {}", code);
            eprintln!("  Error message: {}", message);
            let _ = socket.send_to(&error_bytes, addr).await;
            return Err(e); // Return error instead of Ok(())
        }
    }

    eprintln!("=== [SERVER] WRQ handler complete ===");
    Ok(())
}

/// Handle Data packet
async fn handle_data(
    socket: &UdpSocket,
    addr: SocketAddr,
    block: u16,
    _data: Vec<u8>,
    _config: &TftpConfig,
    _transfers: &Arc<Mutex<HashMap<u16, TransferState>>>,
) -> TftpResult<()> {
    // Data received, send ACK
    let ack = TftpPacket::Ack { block };
    socket.send_to(&ack.to_bytes(), addr).await.map_err(|e| TftpError::Io(e))?;

    Ok(())
}

/// Handle Ack packet
async fn handle_ack(
    socket: &UdpSocket,
    addr: SocketAddr,
    block: u16,
    config: &TftpConfig,
    transfers: &Arc<Mutex<HashMap<u16, TransferState>>>,
) -> TftpResult<()> {
    debug!("ACK received for block {}", block);
    // Ack is just acknowledged, no further action needed here
    // The server should have already sent the data packet
    Ok(())
}