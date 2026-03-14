//! TFTP Server implementation

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::UdpSocket;
use tokio::sync::Mutex;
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
    /// Bind address (IPv4 or IPv6)
    bind_addr: SocketAddr,
    /// Server configuration
    config: TftpConfig,
    /// Handler for GET operations (file read)
    get_handler: Option<GetFileHandler>,
    /// Handler for PUT operations (file write)
    put_handler: Option<PutFileHandler>,
    /// Active transfers (for tracking)
    transfers: Arc<Mutex<HashMap<u16, TransferState>>>,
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
    pub fn new(bind_addr: SocketAddr) -> Self {
        Self {
            bind_addr,
            config: TftpConfig::default(),
            get_handler: None,
            put_handler: None,
            transfers: Arc::new(Mutex::new(HashMap::new())),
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
        info!("Starting TFTP server on {}", self.bind_addr);

        // Create UDP socket
        let socket = UdpSocket::bind(self.bind_addr).await.map_err(|e| {
            TftpError::Io(e)
        })?;
        info!("Server bound to {}", socket.local_addr()?);

        let socket = Arc::new(socket);
        let config = self.config;
        let get_handler = self.get_handler;
        let put_handler = self.put_handler;
        let transfers = self.transfers;

        let mut recv_buf = [0u8; 65535]; // Maximum UDP packet size

        loop {
            // Create a task for each incoming packet
            let socket_clone = socket.clone();
            let config_clone = config.clone();
            let get_handler_clone = get_handler.clone();
            let put_handler_clone = put_handler.clone();
            let transfers_clone = transfers.clone();

            tokio::spawn(async move {
                match timeout(
                    Duration::from_secs(30),
                    socket_clone.recv_from(&mut recv_buf),
                )
                .await
                {
                    Ok(Ok((len, addr))) => {
                        let packet_data = recv_buf[..len].to_vec();
                        if let Err(e) = handle_request(
                            &packet_data,
                            addr,
                            config_clone,
                            get_handler_clone,
                            put_handler_clone,
                            transfers_clone,
                        )
                        .await
                        {
                            error!("Error handling request: {}", e);
                        }
                    }
                    Ok(Err(e)) => {
                        error!("Receive error: {}", e);
                    }
                    Err(_) => {
                        warn!("Receive timeout");
                    }
                }
            });
        }
    }

    /// Get the configured block size
    pub fn block_size(&self) -> u16 {
        self.config.block_size()
    }

    /// Get the configured timeout
    pub fn timeout_secs(&self) -> u8 {
        self.config.timeout_secs()
    }
}

/// Handle an incoming TFTP request
async fn handle_request(
    data: &[u8],
    addr: SocketAddr,
    config: TftpConfig,
    get_handler: Option<GetFileHandler>,
    put_handler: Option<PutFileHandler>,
    transfers: Arc<Mutex<HashMap<u16, TransferState>>>,
) -> TftpResult<()> {
    let packet = TftpPacket::from_bytes(data)?;
    debug!("Received packet from {}: {}", addr, packet);

    match packet {
        TftpPacket::Rrq {
            filename,
            mode,
            options,
        } => handle_rrq(addr, filename, mode, options, config, get_handler, transfers).await,
        TftpPacket::Wrq {
            filename,
            mode,
            options,
        } => handle_wrq(addr, filename, mode, options, config, put_handler, transfers).await,
        TftpPacket::Data { block, data } => {
            handle_data(addr, block, data, config, transfers).await
        }
        TftpPacket::Ack { block } => handle_ack(addr, block, config, transfers).await,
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
    addr: SocketAddr,
    filename: String,
    mode: String,
    options: Vec<(String, String)>,
    config: TftpConfig,
    get_handler: Option<GetFileHandler>,
    transfers: Arc<Mutex<HashMap<u16, TransferState>>>,
) -> TftpResult<()> {
    info!("RRQ: {} from {} (mode: {})", filename, addr, mode);

    // Parse options
    let options_config = TftpPacket::parse_options(&options);
    let effective_block_size = options_config.block_size();

    // Check if handler is available
    let handler = get_handler.ok_or_else(|| {
        TftpError::protocol(
            crate::error_codes::ILLEGAL_OPERATION,
            "GET handler not configured",
        )
    })?;

    // Try to read the file
    let file_data = handler(&filename, effective_block_size)?;

    // Send OACK if options were requested and supported
    let response = if !options.is_empty() && config.support_options {
        let ack_options: Vec<(String, String)> = options
            .iter()
            .filter_map(|(k, _v)| {
                let k_lower = k.to_lowercase();
                match k_lower.as_str() {
                    "blksize" => Some((k.clone(), effective_block_size.to_string())),
                    "timeout" => Some((k.clone(), config.timeout_secs().to_string())),
                    "tsize" => Some((k.clone(), file_data.len().to_string())),
                    _ => None,
                }
            })
            .collect();

        if !ack_options.is_empty() {
            TftpPacket::Oack {
                options: ack_options,
            }
            .to_bytes()
        } else {
            // Send DATA packet directly if no options acknowledged
            let packet = TftpPacket::Data {
                block: 1,
                data: file_data,
            };
            packet.to_bytes()
        }
    } else {
        // Send DATA packet directly
        let packet = TftpPacket::Data {
            block: 1,
            data: file_data,
        };
        packet.to_bytes()
    };

    // Send the response
    let socket = UdpSocket::bind("0.0.0.0:0").await.map_err(|e| TftpError::Io(e))?;
    socket.send_to(&response, addr).await.map_err(|e| TftpError::Io(e))?;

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

    Ok(())
}

/// Handle Write Request (WRQ)
async fn handle_wrq(
    addr: SocketAddr,
    filename: String,
    mode: String,
    options: Vec<(String, String)>,
    config: TftpConfig,
    put_handler: Option<PutFileHandler>,
    transfers: Arc<Mutex<HashMap<u16, TransferState>>>,
) -> TftpResult<()> {
    info!("WRQ: {} from {} (mode: {})", filename, addr, mode);

    // Parse options
    let options_config = TftpPacket::parse_options(&options);
    let effective_block_size = options_config.block_size();

    // Check if handler is available
    let handler = put_handler.ok_or_else(|| {
        TftpError::protocol(
            crate::error_codes::ILLEGAL_OPERATION,
            "PUT handler not configured",
        )
    })?;

    // Send OACK if options were requested
    let response = if !options.is_empty() && config.support_options {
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

        TftpPacket::Oack {
            options: ack_options,
        }
        .to_bytes()
    } else {
        // Send ACK for block 0
        TftpPacket::Ack { block: 0 }.to_bytes()
    };

    // Send the response
    let socket = UdpSocket::bind("0.0.0.0:0").await.map_err(|e| TftpError::Io(e))?;
    socket.send_to(&response, addr).await.map_err(|e| TftpError::Io(e))?;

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
    let mut file_data = Vec::new();
    let mut expected_block = 1;
    let max_blocks = 65535; // Maximum block number

    loop {
        if file_data.len() >= max_blocks as usize * effective_block_size as usize {
            break;
        }

        // Create a temporary socket to receive data
        let recv_socket = UdpSocket::bind("0.0.0.0:0").await.map_err(|e| TftpError::Io(e))?;

        let mut recv_buf = [0u8; 65535];
        match timeout(
            Duration::from_millis(config.timeout_secs() as u64 * 1000),
            recv_socket.recv_from(&mut recv_buf)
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
                            recv_socket.send_to(&ack.to_bytes(), addr).await.map_err(|e| TftpError::Io(e))?;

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
    handler(&filename, &file_data, effective_block_size)?;

    // Send final ACK
    let socket = UdpSocket::bind("0.0.0.0:0").await.map_err(|e| TftpError::Io(e))?;
    socket.send_to(&TftpPacket::Ack { block: expected_block - 1 }.to_bytes(), addr).await.map_err(|e| TftpError::Io(e))?;

    Ok(())
}

/// Handle Data packet
async fn handle_data(
    _addr: SocketAddr,
    _block: u16,
    _data: Vec<u8>,
    _config: TftpConfig,
    _transfers: Arc<Mutex<HashMap<u16, TransferState>>>,
) -> TftpResult<()> {
    // Data received, ACK sent by WRQ handler
    Ok(())
}

/// Handle Ack packet
async fn handle_ack(
    _addr: SocketAddr,
    _block: u16,
    _config: TftpConfig,
    _transfers: Arc<Mutex<HashMap<u16, TransferState>>>,
) -> TftpResult<()> {
    Ok(())
}