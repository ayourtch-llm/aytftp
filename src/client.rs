#![deny(unused_must_use)]

//! TFTP Client implementation

use std::net::SocketAddr;
use std::time::Duration;
use tokio::net::UdpSocket;
use tokio::time::timeout;
use tracing::{debug, error, info, warn};

use crate::config::TftpConfig;
use crate::error::{TftpError, TftpResult};
use crate::packet::TftpPacket;

/// TFTP Client
///
/// Provides a Tokio-based async TFTP client that can connect to
/// any TFTP server on IPv4 or IPv6 networks.
#[derive(Debug)]
pub struct TftpClient {
    /// Server address
    server_addr: SocketAddr,
    /// Client configuration
    config: TftpConfig,
    /// Local UDP socket
    socket: Option<UdpSocket>,
}

impl TftpClient {
    /// Create a new TFTP client with the given server address
    pub fn new(server_addr: SocketAddr) -> Self {
        Self {
            server_addr,
            config: TftpConfig::default(),
            socket: None,
        }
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

    /// Download a file from the TFTP server
    pub async fn get_file(&mut self, filename: &str) -> TftpResult<Vec<u8>> {
        eprintln!("=== [CLIENT] get_file called ===");
        eprintln!("  filename: {}", filename);
        eprintln!("  server address: {}", self.server_addr);

        // Initialize socket if not already done
        let socket = self.get_socket().await?;

        // Prepare options for negotiation
        let options = if self.config.support_options {
            vec![
                ("blksize".to_string(), self.config.block_size().to_string()),
            ]
        } else {
            vec![]
        };

        let request = TftpPacket::Rrq {
            filename: filename.to_string(),
            mode: "octet".to_string(),
            options: options.clone(),
        };

        let request_bytes = request.to_bytes();
        let mut retries = 0;
        let max_retries = self.config.max_retransmissions;

        // Set a 10-second deadline for this operation
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        
        // Buffers for receiving
        let mut recv_buf = [0u8; 65535];
        let mut file_data = Vec::new();
        let mut effective_block_size = self.config.block_size();

        eprintln!("=== [CLIENT] Sending RRQ request ===");
        eprintln!("  Request bytes: {:02x?}", &request_bytes[..request_bytes.len().min(100)]);

        // Send request once
        loop {
            // Check if deadline has arrived
            if tokio::time::Instant::now() > deadline {
                eprintln!("=== [CLIENT] DEADLINE EXCEEDED ===");
                return Err(TftpError::Timeout);
            }

            eprintln!("=== [CLIENT] Sending to {} ===", self.server_addr);
            socket.send_to(&request_bytes, self.server_addr).await.map_err(|e| TftpError::Io(e))?;
            eprintln!("=== [CLIENT] RRQ sent successfully ===");
            break; // Only send once
        }

        // Handle OACK if options are supported
        if self.config.support_options && !options.is_empty() {
            eprintln!("=== [CLIENT] Waiting for OACK ===");
            match timeout(
                Duration::from_millis(self.config.timeout_secs() as u64 * 1000),
                socket.recv_from(&mut recv_buf),
            )
            .await
            {
                Ok(Ok((len, _))) => {
                    eprintln!("=== [CLIENT] Received {} bytes ===", len);
                    eprintln!("  Packet hex: {:02x?}", &recv_buf[..len.min(100)]);
                    
                    let packet = TftpPacket::from_bytes(&recv_buf[..len])?;
                    eprintln!("=== [CLIENT] Parsed packet: {:?} ===", packet);
                    
                    if let TftpPacket::Oack { options: ack_options } = packet {
                        eprintln!("=== [CLIENT] Received OACK: {:?} ===", ack_options);
                        
                        // Parse acknowledged options
                        for (key, value) in &ack_options {
                            let k_lower = key.to_lowercase();
                            if k_lower == "blksize" {
                                if let Ok(bs) = value.parse::<u16>() {
                                    effective_block_size = bs;
                                    eprintln!("=== [CLIENT] Negotiated block size: {} ===", effective_block_size);
                                }
                            }
                        }
                    } else {
                        eprintln!("=== [CLIENT] Expected OACK, got {:?} ===", packet);
                    }
                }
                Ok(Err(e)) => {
                    eprintln!("=== [CLIENT] Receive error during OACK: {} ===", e);
                    return Err(e.into());
                }
                Err(_) => {
                    eprintln!("=== [CLIENT] Timeout waiting for OACK, continuing with default ===");
                    // No OACK received, continue with default block size
                }
            }
        }

        // Loop to receive all DATA packets
        loop {
            eprintln!("=== [CLIENT] Waiting for DATA packet (timeout: {}ms) ===", self.config.timeout_secs() as u32 * 1000);
            match timeout(
                Duration::from_millis(self.config.timeout_secs() as u64 * 1000),
                socket.recv_from(&mut recv_buf),
            )
            .await
            {
                Ok(Ok((len, _))) => {
                    eprintln!("=== [CLIENT] Received {} bytes ===", len);
                    eprintln!("  Packet hex: {:02x?}", &recv_buf[..len.min(100)]);
                    
                    let packet = TftpPacket::from_bytes(&recv_buf[..len])?;
                    eprintln!("=== [CLIENT] Parsed packet: {:?} ===", packet);
                    
                    match packet {
                        TftpPacket::Data { block, data } => {
                            eprintln!("=== [CLIENT] Received DATA block={}, size={} ===", block, data.len());
                            
                            // Check if this is the final empty packet
                            if data.is_empty() {
                                eprintln!("=== [CLIENT] Received final empty packet ===");
                                break;
                            }
                            
                            file_data.extend_from_slice(&data);
                            
                            // Send ACK for this block
                            let ack = TftpPacket::Ack { block };
                            let ack_bytes = ack.to_bytes();
                            eprintln!("=== [CLIENT] Sending ACK for block {} ===", block);
                            socket.send_to(&ack_bytes, self.server_addr).await.map_err(|e| TftpError::Io(e))?;
                            eprintln!("=== [CLIENT] ACK sent ===");
                            
                            // Continue to next block
                            continue;
                        }
                        TftpPacket::Error { code, message } => {
                            eprintln!("=== [CLIENT] Received ERROR: {} - {} ===", code, message);
                            return Err(TftpError::from_tftp_packet(code, &message));
                        }
                        TftpPacket::Ack { block } => {
                            eprintln!("=== [CLIENT] Received ACK for block {} ===", block);
                            // Unexpected ACK from server, continue waiting for DATA
                            continue;
                        }
                        TftpPacket::Rrq { .. } | TftpPacket::Wrq { .. } => {
                            eprintln!("=== [CLIENT] Received unexpected request packet, ignoring ===");
                            // Ignore and continue waiting for DATA
                            continue;
                        }
                        TftpPacket::Oack { .. } => {
                            eprintln!("=== [CLIENT] Received OACK, ignoring ===");
                            // Ignore and continue waiting for DATA
                            continue;
                        }
                    }
                }
                Ok(Err(e)) => {
                    eprintln!("=== [CLIENT] Receive error: {} ===", e);
                    error!("Receive error: {}", e);
                    return Err(e.into());
                }
                Err(_) => {
                    retries += 1;
                    eprintln!("=== [CLIENT] Timeout, retry {} / {} ===", retries, max_retries);
                    if retries >= max_retries {
                        return Err(TftpError::Timeout);
                    }
                    warn!("Request timeout, retry {} / {}", retries, max_retries);
                    // Continue waiting for next packet
                }
            }
        }

        eprintln!("=== [CLIENT] Transfer complete, returning {} bytes ===", file_data.len());
        Ok(file_data)
    }

    /// Upload a file to the TFTP server
    pub async fn put_file(&mut self, filename: &str, data: &[u8]) -> TftpResult<()> {
        eprintln!("=== [CLIENT] put_file called ===");
        eprintln!("  filename: {}", filename);
        eprintln!("  server address: {}", self.server_addr);
        eprintln!("  data size: {} bytes", data.len());

        // Initialize socket if not already done
        let socket = self.get_socket().await?;

        // Prepare options
        let options = if self.config.support_options {
            vec![
                ("blksize".to_string(), self.config.block_size().to_string()),
                ("timeout".to_string(), self.config.timeout_secs().to_string()),
                ("tsize".to_string(), data.len().to_string()),
            ]
        } else {
            vec![]
        };

        let request = TftpPacket::Wrq {
            filename: filename.to_string(),
            mode: "octet".to_string(),
            options: options.clone(),
        };

        let request_bytes = request.to_bytes();
        let mut retries = 0;
        let max_retries = self.config.max_retransmissions;

        eprintln!("=== [CLIENT] Sending WRQ request ===");

        // Send WRQ and wait for OACK or ACK
        loop {
            socket.send_to(&request_bytes, self.server_addr).await.map_err(|e| TftpError::Io(e))?;
            eprintln!("=== [CLIENT] WRQ sent to {} ===", self.server_addr);
            eprintln!("=== [CLIENT] Socket local addr: {:?} ===", socket.local_addr());

            let mut recv_buf = [0u8; 65535];
            match timeout(
                Duration::from_millis(self.config.timeout_secs() as u64 * 1000),
                socket.recv_from(&mut recv_buf),
            )
            .await
            {
                Ok(Ok((len, sender))) => {
                    eprintln!("=== [CLIENT] Received {} bytes from {} ===", len, sender);
                    let response_data = &recv_buf[..len];
                    eprintln!("=== [CLIENT] Response bytes: {:02x?} ===", response_data);
                    
                    // Check if we received zeros (which would indicate a problem)
                    if response_data.iter().all(|&b| b == 0) {
                        eprintln!("=== [CLIENT] ERROR: Received all zeros! ===");
                        eprintln!("=== [CLIENT] Socket local addr: {:?} ===", socket.local_addr());
                        eprintln!("=== [CLIENT] Server addr: {:?} ===", self.server_addr);
                        eprintln!("=== [CLIENT] Sender: {} ===", sender);
                        eprintln!("=== [CLIENT] This indicates the packet didn't reach us properly ===");
                    }
                    
                    let packet = TftpPacket::from_bytes(response_data)?;
                    eprintln!("=== [CLIENT] Parsed response: {:?} ===", packet);
                    
                    match packet {
                        TftpPacket::Oack { options: ack_options } => {
                            debug!("Received OACK: {:?}", ack_options);

                            // Parse acknowledged options
                            let mut effective_block_size = self.config.block_size();
                            for (key, value) in &ack_options {
                                let k_lower = key.to_lowercase();
                                if k_lower == "blksize" {
                                    if let Ok(bs) = value.parse::<u16>() {
                                        effective_block_size = bs;
                                    }
                                }
                            }

                            // Send data packets
                            self.send_data(&socket, data, effective_block_size, 1).await?;
                            return Ok(());
                        }
                        TftpPacket::Ack { block: 0 } => {
                            eprintln!("=== [CLIENT] Received ACK for block 0 ===");
                            // Direct ACK response (no option negotiation)
                            self.send_data(&socket, data, self.config.block_size(), 1).await?;
                            return Ok(());
                        }
                        TftpPacket::Error { code, message } => {
                            eprintln!("=== [CLIENT] Received ERROR: {} - {} ===", code, message);
                            return Err(TftpError::from_tftp_packet(code, &message));
                        }
                        _ => {
                            return Err(TftpError::InvalidPacket(
                                "Unexpected response to WRQ".to_string(),
                            ));
                        }
                    }
                }
                Ok(Err(e)) => {
                    error!("Receive error: {}", e);
                    return Err(e.into());
                }
                Err(_) => {
                    retries += 1;
                    eprintln!("=== [CLIENT] WRQ timeout, retry {} / {} ===", retries, max_retries);
                    if retries >= max_retries {
                        return Err(TftpError::Timeout);
                    }
                    warn!("Request timeout, retry {} / {}", retries, max_retries);
                }
            }
        }
    }

    /// Get or create the UDP socket
    async fn get_socket(&self) -> TftpResult<UdpSocket> {
        // For simplicity, create a new socket for each operation
        // In a real implementation, you might want to reuse sockets
        // Bind to 127.0.0.1:0 to avoid issues with binding to all interfaces
        let socket = UdpSocket::bind("127.0.0.1:0").await.map_err(|e| {
            TftpError::Io(e)
        })?;
        
        let local_addr = socket.local_addr()?;
        eprintln!("=== [CLIENT] Socket bound to {} ===", local_addr);
        
        Ok(socket)
    }

    /// Send data packets
    async fn send_data(
        &self,
        socket: &UdpSocket,
        data: &[u8],
        mut effective_block_size: u16,
        mut current_block: u16,
    ) -> TftpResult<()> {
        let mut offset = 0;

        while offset < data.len() {
            let end = (offset + effective_block_size as usize).min(data.len());
            let block_data = &data[offset..end];

            let packet = TftpPacket::Data {
                block: current_block,
                data: block_data.to_vec(),
            };

            let packet_bytes = packet.to_bytes();
            let mut retries = 0;
            let max_retries = self.config.max_retransmissions;

            // Send packet and wait for ACK
            loop {
                eprintln!("=== [CLIENT] Sending DATA block={}, size={} ===", current_block, block_data.len());
                socket.send_to(&packet_bytes, self.server_addr).await.map_err(|e| TftpError::Io(e))?;

                let mut recv_buf = [0u8; 65535];
                match timeout(
                    Duration::from_millis(self.config.timeout_secs() as u64 * 1000),
                    socket.recv_from(&mut recv_buf),
                )
                .await
                {
                    Ok(Ok((len, _))) => {
                        eprintln!("=== [CLIENT] Received {} bytes for ACK ===", len);
                        eprintln!("=== [CLIENT] ACK bytes: {:02x?} ===", &recv_buf[..len.min(10)]);
                        
                        let packet = TftpPacket::from_bytes(&recv_buf[..len])?;

                        match packet {
                            TftpPacket::Ack { block } if block == current_block => {
                                eprintln!("=== [CLIENT] Received ACK for block {} ===", block);
                                break;
                            }
                            TftpPacket::Ack { block } => {
                                warn!("Unexpected ACK: {} (expected {})", block, current_block);
                            }
                            TftpPacket::Error { code, message } => {
                                eprintln!("=== [CLIENT] Received ERROR during send_data: {} - {} ===", code, message);
                                return Err(TftpError::from_tftp_packet(code, &message));
                            }
                            _ => {
                                warn!("Unexpected packet during send_data");
                            }
                        }
                    }
                    Ok(Err(e)) => {
                        error!("Receive error: {}", e);
                        return Err(e.into());
                    }
                    Err(_) => {
                        retries += 1;
                        eprintln!("=== [CLIENT] ACK timeout, retry {} / {} ===", retries, max_retries);
                        if retries >= max_retries {
                            return Err(TftpError::Timeout);
                        }
                        warn!("ACK timeout, retry {} / {}", retries, max_retries);
                    }
                }
            }

            offset = end;
            current_block += 1;
        }

        // After sending all data, continue listening for error packets
        // (server may send error after ACK if handler fails)
        eprintln!("=== [CLIENT] All data sent, checking for error packets ===");
        loop {
            let mut recv_buf = [0u8; 65535];
            match timeout(
                Duration::from_millis(self.config.timeout_secs() as u64 * 1000),
                socket.recv_from(&mut recv_buf),
            )
            .await
            {
                Ok(Ok((len, _))) => {
                    eprintln!("=== [CLIENT] Received {} bytes after data ===", len);
                    let packet = TftpPacket::from_bytes(&recv_buf[..len])?;
                    
                    match packet {
                        TftpPacket::Error { code, message } => {
                            eprintln!("=== [CLIENT] Received ERROR after data: {} - {} ===", code, message);
                            return Err(TftpError::from_tftp_packet(code, &message));
                        }
                        TftpPacket::Ack { .. } => {
                            // Server may send final ACK, which is fine
                            eprintln!("=== [CLIENT] Received final ACK ===");
                            break;
                        }
                        _ => {
                            warn!("Unexpected packet after data completion");
                            // Continue listening for error or ACK
                        }
                    }
                }
                Ok(Err(e)) => {
                    error!("Receive error: {}", e);
                    return Err(e.into());
                }
                Err(_) => {
                    // Timeout - no error packet received, transfer succeeded
                    eprintln!("=== [CLIENT] Timeout waiting for error/ACK, assuming success ===");
                    break;
                }
            }
        }

        Ok(())
    }
}