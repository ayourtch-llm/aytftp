#![deny(unused_must_use)]

//! TFTP Server implementation

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::net::UdpSocket;
use tokio::sync::{Mutex, broadcast};
use tracing::{debug, error, info, warn};

use crate::config::TftpConfig;
use crate::error::{TftpError, TftpResult};
use crate::packet::TftpPacket;
use crate::socket::UdpSocketExt;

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

/// State for an active GET transfer (server sending data)
#[derive(Debug)]
struct GetTransferState {
    /// Remote address
    remote_addr: SocketAddr,
    /// File data being sent
    file_data: Vec<u8>,
    /// Current offset in the file
    offset: usize,
    /// Current block number
    block_num: u16,
    /// Block size being used
    block_size: u16,
    /// Last activity timestamp
    last_activity: std::time::Instant,
}

/// State for an active PUT transfer (server receiving data)
#[derive(Debug)]
struct PutTransferState {
    /// Remote address
    remote_addr: SocketAddr,
    /// Filename being written
    filename: String,
    /// Collected data
    file_data: Vec<u8>,
    /// Expected block number
    expected_block: u16,
    /// Block size being used
    block_size: u16,
    /// Last activity timestamp
    last_activity: std::time::Instant,
}

/// Information about an active transfer
#[derive(Clone, Debug)]
pub struct TransferInfo {
    /// Remote address
    pub remote_addr: SocketAddr,
    /// Remote port
    pub remote_port: u16,
    /// Last activity timestamp
    pub last_activity: std::time::Instant,
    /// Block size being used
    pub block_size: u16,
}

/// Active transfer state (either GET or PUT)
#[derive(Debug)]
enum TransferState {
    /// Server is sending data to client (GET operation)
    Get(GetTransferState),
    /// Server is receiving data from client (PUT operation)
    Put(PutTransferState),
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
        eprintln!("[SERVER] Starting server, requested bind address: {}", self.requested_bind_addr);
        debug!("Server starting, requested bind address: {}", self.requested_bind_addr);
        let socket = UdpSocket::bind(self.requested_bind_addr).await.map_err(|e| {
            eprintln!("[SERVER] ✗ Failed to bind: {}", e);
            TftpError::Io(e)
        })?;
        
        let local_addr = socket.local_addr()?;
        eprintln!("[SERVER] ✓ Socket bound to {}", local_addr);
        debug!("Socket bound to {}", local_addr);

        let socket: Arc<dyn UdpSocketExt> = Arc::new(socket);
        let config = self.config;
        let get_handler = self.get_handler;
        let put_handler = self.put_handler;
        let transfers = self.transfers;
        let mut shutdown_rx = self.shutdown_tx.subscribe();

        let mut recv_buf = [0u8; 65535]; // Maximum UDP packet size
        eprintln!("[SERVER] ✓ Server loop started, listening on {}", local_addr);
        info!("Server loop started");

        // Simple loop with shutdown check using select!
        // This ensures the task can be cancelled immediately
        loop {
            tokio::select! {
                result = socket.recv_from(&mut recv_buf) => {
                    match result {
                        Ok((len, addr)) => {
                            eprintln!("[SERVER] ✓ Received {} bytes from {}", len, addr);
                            debug!("Received {} bytes from {}", len, addr);
                            // Clone data for processing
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
                            eprintln!("[SERVER] ✗ Receive error: {}", e);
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

    /// Get the actual bound address (after socket is created)
    pub fn actual_bind_addr(&self) -> Option<SocketAddr> {
        self.actual_bind_addr
    }

    /// Return a shutdown sender for graceful shutdown
    pub fn shutdown_sender(&self) -> broadcast::Sender<()> {
        self.shutdown_tx.clone()
    }

    /// Get the count of active transfers
    pub async fn active_transfer_count(&self) -> usize {
        self.transfers.lock().await.len()
    }

    /// Get information about all active transfers
    pub async fn get_active_transfers(&self) -> Vec<TransferInfo> {
        self.transfers.lock().await.values().map(|t| match t {
            TransferState::Get(g) => TransferInfo {
                remote_addr: g.remote_addr,
                remote_port: g.remote_addr.port(),
                last_activity: g.last_activity,
                block_size: g.block_size,
            },
            TransferState::Put(p) => TransferInfo {
                remote_addr: p.remote_addr,
                remote_port: p.remote_addr.port(),
                last_activity: p.last_activity,
                block_size: p.block_size,
            },
        }).collect()
    }
}

/// Clone implementation for TftpServer
impl Clone for TftpServer {
    fn clone(&self) -> Self {
        Self {
            requested_bind_addr: self.requested_bind_addr,
            actual_bind_addr: self.actual_bind_addr,
            config: self.config.clone(),
            get_handler: self.get_handler.clone(),
            put_handler: self.put_handler.clone(),
            transfers: self.transfers.clone(),
            shutdown_tx: self.shutdown_tx.clone(),
        }
    }
}

/// Handle an incoming TFTP request with an existing socket
/// This is a stateless handler - each packet is processed independently
/// by looking up the transfer state from the shared transfers map.
async fn handle_request_with_socket(
    socket: &dyn UdpSocketExt,
    data: &[u8],
    addr: SocketAddr,
    config: &TftpConfig,
    get_handler: &Option<GetFileHandler>,
    put_handler: &Option<PutFileHandler>,
    transfers: &Arc<Mutex<HashMap<u16, TransferState>>>,
) -> TftpResult<()> {
    debug!("handle_request_with_socket called");
    debug!("Received {} bytes from {}", data.len(), addr);
    debug!("Packet bytes: {:02x?}", data);
    
    let packet = TftpPacket::from_bytes(data)?;
    debug!("Parsed packet: {}", packet);

    match packet {
        TftpPacket::Rrq {
            filename,
            mode,
            options,
        } => {
            debug!("RRQ: filename={}, mode={}, options={:?}", filename, mode, options);
            handle_rrq(socket, addr, filename, mode, options, config, get_handler, transfers).await
        },
        TftpPacket::Wrq {
            filename,
            mode,
            options,
        } => {
            debug!("WRQ: filename={}, mode={}, options={:?}", filename, mode, options);
            handle_wrq(socket, addr, filename, mode, options, config, put_handler, transfers).await
        },
        TftpPacket::Data { block, data } => {
            debug!("DATA: block={}, data_len={}", block, data.len());
            handle_data(socket, addr, block, data, config, put_handler, transfers).await
        }
        TftpPacket::Ack { block } => {
            debug!("ACK: block={}", block);
            handle_ack(socket, addr, block, config, transfers).await
        }
        TftpPacket::Error { code, message } => {
            debug!("Received error from {}: {} - {}", addr, code, message);
            cleanup_transfer(addr.port(), transfers).await;
            Ok(())
        }
        TftpPacket::Oack { options } => {
            debug!("Received OACK from {}: {:?}", addr, options);
            Ok(())
        }
    }
}

/// Clean up a transfer when it completes or errors
async fn cleanup_transfer(port: u16, transfers: &Arc<Mutex<HashMap<u16, TransferState>>>) {
    let mut transfers = transfers.lock().await;
    if transfers.remove(&port).is_some() {
        debug!("Cleaned up transfer for port {}", port);
    }
}

/// Handle Read Request (RRQ)
/// This handler initiates a GET transfer by storing state and sending the first DATA packet.
/// Subsequent DATA packets are sent in response to ACK packets via handle_ack.
async fn handle_rrq(
    socket: &dyn UdpSocketExt,
    addr: SocketAddr,
    filename: String,
    mode: String,
    options: Vec<(String, String)>,
    config: &TftpConfig,
    get_handler: &Option<GetFileHandler>,
    transfers: &Arc<Mutex<HashMap<u16, TransferState>>>,
) -> TftpResult<()> {
    debug!("RRQ handler called");
    debug!("filename: {}", filename);
    debug!("mode: {}", mode);
    debug!("options: {:?}", options);
    debug!("client address: {}", addr);

    // Parse options
    let options_config = TftpPacket::parse_options(&options);
    // RFC 2348: Server blocksize must be ≤ client request (negotiate down only).
    // If client requested blksize via options, use it directly (already validated
    // to be in the 8-65464 range). config.block_size is the default for non-negotiated transfers.
    let client_block_size = options_config.block_size();
    let effective_block_size = if options.iter().any(|(k, _)| k.to_lowercase() == "blksize") {
        client_block_size
    } else {
        config.block_size()
    };

    // Check if handler is available
    let handler = get_handler.as_ref().ok_or_else(|| {
        TftpError::protocol(
            crate::error_codes::ILLEGAL_OPERATION,
            "GET handler not configured",
        )
    })?;

    // Try to read the file BEFORE sending OACK
    eprintln!("[SERVER] RRQ received: filename={}, mode={}, block_size={}", filename, mode, effective_block_size);
    debug!("Calling GET handler with filename: {}", filename);
    let file_data = match handler(&filename, effective_block_size) {
        Ok(data) => {
            debug!("GET handler returned {} bytes", data.len());
            data
        }
        Err(e) => {
            debug!("GET handler returned error: {:?}", e);
            // Send error response back to client
            let (code, message) = match &e {
                TftpError::Protocol { code, message } => (*code, message.clone()),
                _ => (crate::error_codes::ILLEGAL_OPERATION, format!("{}", e)),
            };
            let error_packet = TftpPacket::Error { code, message: message.clone() };
            let error_bytes = error_packet.to_bytes();
            debug!("Sending error packet to {}", addr);
            debug!("Error code: {}", code);
            debug!("Error message: {}", message);
            socket.send_to(&error_bytes, addr).await.map_err(|e| {
                error!("ERROR SEND ERROR: {}", e);
                TftpError::Io(e)
            })?;
            debug!("Error packet sent successfully");
            return Ok(()); // Don't register transfer on error
        }
    };

    // If client requested options and we support them, send OACK
    // RFC 2347: Server must not include options the client did not request
    if config.support_options && !options.is_empty() {
        debug!("Sending OACK with negotiated options");
        let mut oack_options = Vec::new();

        // Build OACK with only the options the client requested
        for (key, _value) in &options {
            let k_lower = key.to_lowercase();
            match k_lower.as_str() {
                "blksize" => {
                    // RFC 2348: server value must be ≤ client request
                    oack_options.push(("blksize".to_string(), effective_block_size.to_string()));
                }
                "timeout" => {
                    // RFC 2349: server must echo client's exact timeout value
                    if let Ok(to) = _value.parse::<u8>() {
                        if (1..=255).contains(&to) {
                            oack_options.push(("timeout".to_string(), to.to_string()));
                        }
                    }
                }
                "tsize" => {
                    // RFC 2349: For RRQ, client sends "0", server returns actual file size
                    oack_options.push(("tsize".to_string(), file_data.len().to_string()));
                }
                _ => {
                    // RFC 2347: Unsupported options should be omitted from OACK
                }
            }
        }

        let oack = TftpPacket::Oack { options: oack_options };
        let oack_bytes = oack.to_bytes();
        socket.send_to(&oack_bytes, addr).await.map_err(|e| {
            error!("OACK SEND ERROR: {}", e);
            TftpError::Io(e)
        })?;
        debug!("OACK sent successfully");
    }

    // Register the transfer state
    let transfer_state = GetTransferState {
        remote_addr: addr,
        file_data: file_data.clone(),
        offset: 0,
        block_num: 1,
        block_size: effective_block_size,
        last_activity: std::time::Instant::now(),
    };
    
    {
        let mut transfers = transfers.lock().await;
        transfers.insert(addr.port(), TransferState::Get(transfer_state));
    }
    
    debug!("Transfer state registered for port {}", addr.port());
    
    // Send the first DATA packet
    send_next_data_packet(socket, &file_data, addr, 1, 0, effective_block_size).await?;
    
    // Update the transfer state after sending the first block
    {
        let mut transfers = transfers.lock().await;
        if let Some(TransferState::Get(state)) = transfers.get_mut(&addr.port()) {
            state.offset = effective_block_size as usize;
            state.block_num = 2; // Next block to send
        }
    }

    debug!("RRQ handler complete - transfer state stored, first DATA sent");
    Ok(())
}

/// Send the next DATA packet for a GET transfer
async fn send_next_data_packet(
    socket: &dyn UdpSocketExt,
    file_data: &[u8],
    addr: SocketAddr,
    block_num: u16,
    offset: usize,
    block_size: u16,
) -> TftpResult<bool> {
    let end = (offset + block_size as usize).min(file_data.len());
    
    // Per RFC 1350: "A data packet of less than 512 bytes signals termination of a transfer"
    // This means if the file is an exact multiple of block_size, we MUST send a final
    // empty (0 byte) packet to signal the end of transfer.
    //
    // Examples:
    // - File = 512 bytes: send block 1 (512 bytes), then block 2 (0 bytes) to signal end
    // - File = 1024 bytes: send block 1 (512), block 2 (512), then block 3 (0 bytes) to signal end
    // - File = 513 bytes: send block 1 (512), block 2 (1 byte) - since 1 < 512, signals end
    //
    // So we send an empty packet when offset >= file_data.len() (we've sent all data)
    if offset >= file_data.len() {
        // Send final empty packet to signal end of transfer
        debug!("Sending final empty packet for block {}", block_num);
        let final_packet = TftpPacket::Data {
            block: block_num,
            data: vec![],
        };
        let final_packet_bytes = final_packet.to_bytes();
        debug!("Sending final DATA block={}, size=0", block_num);
        eprintln!("[SERVER] Sending final empty DATA block={} to {}", block_num, addr);
        socket.send_to(&final_packet_bytes, addr).await.map_err(|e| {
            error!("SEND ERROR: {}", e);
            TftpError::Io(e)
        })?;
        debug!("Final DATA packet sent successfully");
        return Ok(true); // Transfer complete
    }
    
    let block_data = &file_data[offset..end];

    let packet = TftpPacket::Data {
        block: block_num,
        data: block_data.to_vec(),
    };
    let packet_bytes = packet.to_bytes();

    debug!("Sending DATA block={}, size={}", block_num, block_data.len());
    
    eprintln!("[SERVER] Sending DATA block={} to {} ({} bytes)", block_num, addr, packet_bytes.len());
    socket.send_to(&packet_bytes, addr).await.map_err(|e| {
        eprintln!("[SERVER] ✗ SEND ERROR to {}: {}", addr, e);
        error!("SEND ERROR: {}", e);
        TftpError::Io(e)
    })?;
    debug!("DATA packet sent successfully");

    // Return true if this was the last block (data.len() < block_size)
    Ok(block_data.len() < block_size as usize)
}

/// Handle Write Request (WRQ)
/// This handler initiates a PUT transfer by storing state and sending ACK/OACK.
/// Subsequent DATA packets are handled via handle_data.
async fn handle_wrq(
    socket: &dyn UdpSocketExt,
    addr: SocketAddr,
    filename: String,
    mode: String,
    options: Vec<(String, String)>,
    config: &TftpConfig,
    put_handler: &Option<PutFileHandler>,
    transfers: &Arc<Mutex<HashMap<u16, TransferState>>>,
) -> TftpResult<()> {
    debug!("WRQ handler called");
    debug!("filename: {}", filename);
    debug!("mode: {}", mode);
    debug!("options: {:?}", options);
    debug!("client address: {}", addr);

    // Parse options
    let options_config = TftpPacket::parse_options(&options);
    // RFC 2348: Server blocksize must be ≤ client request (negotiate down only).
    // If client requested blksize via options, use it directly (already validated
    // to be in the 8-65464 range). config.block_size is the default for non-negotiated transfers.
    let client_block_size = options_config.block_size();
    let effective_block_size = if options.iter().any(|(k, _)| k.to_lowercase() == "blksize") {
        client_block_size
    } else {
        config.block_size()
    };

    // Check if handler is available
    let _handler = put_handler.as_ref().ok_or_else(|| {
        TftpError::protocol(
            crate::error_codes::ILLEGAL_OPERATION,
            "PUT handler not configured",
        )
    })?;

    // Register the transfer state
    let transfer_state = PutTransferState {
        remote_addr: addr,
        filename: filename.clone(),
        file_data: Vec::new(),
        expected_block: 1,
        block_size: effective_block_size,
        last_activity: std::time::Instant::now(),
    };
    
    {
        let mut transfers = transfers.lock().await;
        transfers.insert(addr.port(), TransferState::Put(transfer_state));
    }
    
    debug!("Transfer state registered for port {}", addr.port());

    // Send OACK if options were requested, otherwise send ACK for block 0
    // RFC 2347: Server must not include options the client did not request
    if !options.is_empty() && config.support_options {
        debug!("Sending OACK");
        let ack_options: Vec<(String, String)> = options
            .iter()
            .filter_map(|(k, v)| {
                let k_lower = k.to_lowercase();
                match k_lower.as_str() {
                    "blksize" => {
                        // RFC 2348: server value must be ≤ client request
                        Some(("blksize".to_string(), effective_block_size.to_string()))
                    }
                    "timeout" => {
                        // RFC 2349: server must echo client's exact timeout value
                        if let Ok(to) = v.parse::<u8>() {
                            if (1..=255).contains(&to) {
                                Some(("timeout".to_string(), to.to_string()))
                            } else {
                                None
                            }
                        } else {
                            None
                        }
                    }
                    "tsize" => {
                        // RFC 2349: For WRQ, server echoes the client's tsize value
                        Some(("tsize".to_string(), v.clone()))
                    }
                    _ => {
                        // RFC 2347: Unsupported options should be omitted from OACK
                        None
                    }
                }
            })
            .collect();

        debug!("OACK options: {:?}", ack_options);
        
        let oack_packet = TftpPacket::Oack {
            options: ack_options,
        };
        let response_bytes = oack_packet.to_bytes();
        debug!("OACK packet bytes: {:02x?}", response_bytes);
        
        socket.send_to(&response_bytes, addr).await.map_err(|e| {
            error!("OACK SEND ERROR: {}", e);
            TftpError::Io(e)
        })?;
        debug!("OACK sent successfully");
    } else {
        // Send ACK for block 0 (no options)
        debug!("Sending ACK for block 0");
        let ack_packet = TftpPacket::Ack { block: 0 };
        let response = ack_packet.to_bytes();
        
        socket.send_to(&response, addr).await.map_err(|e| {
            error!("ACK SEND ERROR: {}", e);
            TftpError::Io(e)
        })?;
        debug!("ACK sent successfully");
    }

    debug!("WRQ handler complete - transfer state stored, waiting for DATA packets");
    Ok(())
}

/// Handle Data packet (for PUT transfers)
/// This receives DATA packets and stores them in the transfer state.
/// When the last packet is received, it calls the PUT handler.
async fn handle_data(
    socket: &dyn UdpSocketExt,
    addr: SocketAddr,
    block: u16,
    data: Vec<u8>,
    _config: &TftpConfig,
    put_handler: &Option<PutFileHandler>,
    transfers: &Arc<Mutex<HashMap<u16, TransferState>>>,
) -> TftpResult<()> {
    debug!("DATA packet received: block={} from {}", block, addr);
    
    let port = addr.port();
    
    // Look up the transfer state and extract data needed
    let (is_last_packet, filename, file_data, block_size) = {
        let mut transfers = transfers.lock().await;
        
        let transfer = match transfers.get_mut(&port) {
            Some(TransferState::Put(state)) => state,
            Some(TransferState::Get(_)) => {
                warn!("Received DATA during GET transfer from {}", addr);
                return Ok(()); // Ignore
            }
            None => {
                warn!("Received DATA for unknown transfer from {}", addr);
                return Ok(()); // No transfer state found
            }
        };
        
        // Check if this is the expected block
        if block != transfer.expected_block {
            warn!("Received unexpected block: {} (expected {}) from {}", block, transfer.expected_block, addr);
            // Still send ACK for the received block
            drop(transfers);
            let ack = TftpPacket::Ack { block };
            socket.send_to(&ack.to_bytes(), addr).await.map_err(|e| TftpError::Io(e))?;
            return Ok(());
        }
        
        transfer.file_data.extend_from_slice(&data);
        transfer.expected_block += 1;
        transfer.last_activity = std::time::Instant::now();
        
        debug!("Stored block {} for PUT transfer, total {} bytes", block, transfer.file_data.len());
        
        // Check if this is the last packet (data.len() < block_size indicates final block)
        let is_last = data.len() < transfer.block_size as usize;
        
        if is_last {
            // Clone data before removing transfer
            let filename = transfer.filename.clone();
            let file_data = transfer.file_data.clone();
            let block_size = transfer.block_size;
            // Remove the transfer from the map
            transfers.remove(&port);
            (true, filename, file_data, block_size)
        } else {
            (false, String::new(), Vec::new(), 0)
        }
    };
    
    // Send ACK for the received block
    let ack = TftpPacket::Ack { block };
    socket.send_to(&ack.to_bytes(), addr).await.map_err(|e| {
        error!("ACK SEND ERROR: {}", e);
        TftpError::Io(e)
    })?;
    debug!("ACK sent for block {}", block);
    
    // If this was the last packet, call the PUT handler
    if is_last_packet {
        debug!("Last DATA packet received, calling PUT handler");
        
        // Call the PUT handler
        if let Some(handler) = put_handler {
            match handler(&filename, &file_data, block_size) {
                Ok(_) => {
                    debug!("PUT handler succeeded for {}", filename);
                    // Send final ACK
                    socket.send_to(&TftpPacket::Ack { block }.to_bytes(), addr).await.map_err(|e| TftpError::Io(e))?;
                }
                Err(e) => {
                    debug!("PUT handler returned error: {:?}", e);
                    let (code, message) = match &e {
                        TftpError::Protocol { code, message } => (*code, message.clone()),
                        _ => (crate::error_codes::ILLEGAL_OPERATION, format!("{}", e)),
                    };
                    let error_packet = TftpPacket::Error { code, message: message.clone() };
                    let _ = socket.send_to(&error_packet.to_bytes(), addr).await;
                    return Err(e);
                }
            }
        }
    }

    Ok(())
}

/// Handle Ack packet (for GET transfers)
/// This receives ACK packets and sends the next DATA packet.
async fn handle_ack(
    socket: &dyn UdpSocketExt,
    addr: SocketAddr,
    block: u16,
    _config: &TftpConfig,
    transfers: &Arc<Mutex<HashMap<u16, TransferState>>>,
) -> TftpResult<()> {
    debug!("ACK received for block {} from {}", block, addr);
    
    let port = addr.port();
    
    // Look up the transfer state and get data needed for next packet
    let (file_data, next_block, offset, block_size) = {
        let mut transfers_guard = transfers.lock().await;
        
        let transfer = match transfers_guard.get_mut(&port) {
            Some(TransferState::Get(state)) => state,
            Some(TransferState::Put(_)) => {
                warn!("Received ACK during PUT transfer from {}", addr);
                return Ok(()); // Ignore
            }
            None => {
                warn!("Received ACK for unknown transfer from {}", addr);
                return Ok(()); // No transfer state found
            }
        };
        
        eprintln!("[SERVER] handle_ack: received ACK for block {}, transfer.block_num={}, transfer.offset={}", 
                  block, transfer.block_num, transfer.offset);
        
        // Handle ACK 0 - this is sent by client to acknowledge OACK (not DATA)
        // When we receive ACK 0, we should just acknowledge it and wait for ACK 1
        if block == 0 {
            eprintln!("[SERVER] handle_ack: received ACK 0 (OACK acknowledgment), waiting for ACK 1");
            return Ok(()); // Just acknowledge, don't send another DATA packet
        }
        
        // Check if this ACK is for the block we just sent
        // transfer.block_num is the NEXT block we're about to send
        // So ACK for block N means we should send block N+1
        if block != transfer.block_num - 1 {
            // This could be a retransmission case - client is re-ACKing an older block
            // Just resend the block they're acknowledging + 1
            if block < transfer.block_num - 1 {
                warn!("Received retransmission ACK for block {} (already sent block {}) from {}", 
                      block, transfer.block_num, addr);
                // Reset to resend from the acknowledged block
                transfer.block_num = block + 1;
                transfer.offset = block as usize * transfer.block_size as usize;
                eprintln!("[SERVER] handle_ack: reset to block_num={}, offset={}", 
                          transfer.block_num, transfer.offset);
            } else {
                warn!("Received unexpected ACK for block {} (expected {}) from {}", 
                      block, transfer.block_num - 1, addr);
                return Ok(());
            }
        }
        
        transfer.last_activity = std::time::Instant::now();
        
        // Get the data for sending
        let file_data = transfer.file_data.clone();
        let next_block = transfer.block_num;
        let offset = transfer.offset;
        let block_size = transfer.block_size;
        let file_len = transfer.file_data.len();
        
        eprintln!("[SERVER] handle_ack: sending next_block={}, offset={}, block_size={}, file_len={}", 
                  next_block, offset, block_size, file_len);
        
        // Update the transfer state for next time
        transfer.offset += block_size as usize;
        transfer.block_num += 1;
        
        eprintln!("[SERVER] handle_ack: updated state to block_num={}, offset={}", 
                  transfer.block_num, transfer.offset);
        
        // Clean up when the final DATA packet (empty) has been sent
        // If offset >= file_len, we've sent all data and the next packet is the final empty one
        if offset >= file_len {
            transfers_guard.remove(&port);
            debug!("GET transfer complete (final DATA sent), cleaned up port {}", port);
        }
        
        (file_data, next_block, offset, block_size)
    };
    
    // Send the next DATA packet
    let _is_last = send_next_data_packet(socket, &file_data, addr, next_block, offset, block_size).await?;
    
    debug!("Sent DATA block {}", next_block);
    Ok(())
}