#![deny(unused_must_use)]

//! TFTP Client implementation

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::UdpSocket;
use tokio::time::timeout;
use tracing::{debug, error, info, warn};

use crate::config::TftpConfig;
use crate::error::{TftpError, TftpResult};
use crate::packet::TftpPacket;
use crate::socket::UdpSocketExt;

/// TFTP Client
///
/// Provides a Tokio-based async TFTP client that can connect to
/// any TFTP server on IPv4 or IPv6 networks.
#[derive(Debug)]
#[allow(dead_code)]
pub struct TftpClient {
    /// Server address
    server_addr: SocketAddr,
    /// Client configuration
    config: TftpConfig,
    /// Local UDP socket (can be None, created on demand, or set via with_socket)
    #[allow(dead_code)]
    socket: Option<Arc<dyn UdpSocketExt>>,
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

   /// Set a custom socket for testing (e.g., for packet loss simulation)
    pub fn with_socket(mut self, socket: Arc<dyn UdpSocketExt>) -> Self {
        self.socket = Some(socket);
        self
    }

    /// Download a file from the TFTP server
    pub async fn get_file(&mut self, filename: &str) -> TftpResult<Vec<u8>> {
        info!("get_file called, filename={}, server={}", filename, self.server_addr);

        // Initialize socket if not already done
        let socket = self.get_socket().await?;

        // Prepare options for negotiation
        let mut options = if self.config.support_options {
            vec![
                ("blksize".to_string(), self.config.block_size().to_string()),
            ]
        } else {
            vec![]
        };
        
        // Add tsize option if configured (RFC 2349)
        if self.config.support_options {
            if let Some(tsize) = self.config.tsize() {
                options.push(("tsize".to_string(), tsize.to_string()));
            }
        }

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
        #[allow(unused_assignments)]
        let mut effective_block_size = self.config.block_size();
        // Track the last block number we've successfully received and ACKed
        // This is needed to handle duplicate DATA packets per RFC 1350
        let mut last_received_block: Option<u16> = None;

        debug!("Sending RRQ request, bytes: {:02x?}", &request_bytes[..request_bytes.len().min(100)]);

        // Send RRQ and wait for response (OACK or first DATA) with retries
        let mut received_oack = false;
        loop {
            // Check if deadline has arrived
            if tokio::time::Instant::now() > deadline {
                debug!("DEADLINE EXCEEDED");
                return Err(TftpError::Timeout);
            }

            eprintln!("[CLIENT] Sending RRQ to {} (retry {})", self.server_addr, retries);
            debug!("Sending RRQ to {}", self.server_addr);
            socket.send_to(&request_bytes, self.server_addr).await.map_err(|e| TftpError::Io(e))?;
            debug!("RRQ sent successfully");
            eprintln!("[CLIENT] RRQ sent successfully");

            // Wait for OACK (if options supported) or DATA
            let response = timeout(
                Duration::from_millis(self.config.timeout_secs() as u64 * 1000),
                socket.recv_from(&mut recv_buf),
            ).await;

            match response {
                Ok(Ok((len, _))) => {
                    debug!("Received {} bytes, packet: {:02x?}", len, &recv_buf[..len.min(100)]);

                    let packet = TftpPacket::from_bytes(&recv_buf[..len])?;
                    debug!("Parsed packet: {:?}", packet);

                    match packet {
                        TftpPacket::Oack { options: ack_options } => {
                            debug!("Received OACK: {:?}", ack_options);

                            // Parse acknowledged options
                            for (key, value) in &ack_options {
                                let k_lower = key.to_lowercase();
                                match k_lower.as_str() {
                                    "blksize" => {
                                        if let Ok(bs) = value.parse::<u16>() {
                                            effective_block_size = bs;
                                            debug!("Negotiated block size: {}", effective_block_size);
                                        }
                                    }
                                    "tsize" => {
                                        if let Ok(size) = value.parse::<u64>() {
                                            debug!("Negotiated tsize: {} bytes", size);
                                        }
                                    }
                                    _ => {}
                                }
                            }

                            // RFC 2347: After OACK, client must send ACK block 0
                            debug!("Sending ACK block 0 after OACK");
                            let ack = TftpPacket::Ack { block: 0 };
                            let ack_bytes = ack.to_bytes();
                            socket.send_to(&ack_bytes, self.server_addr).await.map_err(|e| TftpError::Io(e))?;
                            debug!("ACK block 0 sent successfully");
                            received_oack = true;
                            break; // Got OACK, proceed to DATA loop
                        }
                        TftpPacket::Data { .. } => {
                            // Server sent DATA directly (no option negotiation)
                            // The packet is already in recv_buf, will be processed in DATA loop
                            debug!("Received DATA (no OACK), proceeding to data transfer");
                            break;
                        }
                        TftpPacket::Error { code, message } => {
                            error!("Received ERROR: {} - {}", code, message);
                            return Err(TftpError::from_tftp_packet(code, &message));
                        }
                        _ => {
                            warn!("Unexpected response to RRQ: {:?}", packet);
                            // Continue waiting
                        }
                    }
                }
                Ok(Err(e)) => {
                    error!("Receive error: {}", e);
                    return Err(e.into());
                }
                Err(_) => {
                    // Timeout, retry
                    retries += 1;
                    warn!("RRQ timeout, retry {}/{}", retries, max_retries);
                    if retries >= max_retries {
                        return Err(TftpError::Timeout);
                    }
                    // Continue loop to resend RRQ
                }
            }
        }

        // Loop to receive all DATA packets
        loop {
            debug!("Waiting for DATA packet (timeout: {}ms)", self.config.timeout_secs() as u32 * 1000);
            match timeout(
                Duration::from_millis(self.config.timeout_secs() as u64 * 1000),
                socket.recv_from(&mut recv_buf),
            )
            .await
            {
                Ok(Ok((len, _))) => {
                    debug!("Received {} bytes, packet: {:02x?}", len, &recv_buf[..len.min(100)]);
                    
                    let packet = TftpPacket::from_bytes(&recv_buf[..len])?;
                    debug!("Parsed packet: {:?}", packet);
                    
                    match packet {
                        TftpPacket::Data { block, data } => {
                            eprintln!("[CLIENT] Received DATA block={}, size={} bytes", block, data.len());
                            debug!("Received DATA block={}, size={} bytes", block, data.len());

                            // Check for duplicate DATA packet (RFC 1350)
                            // If we receive a block we've already processed, resend the ACK
                            // This handles the case where our ACK was lost and server retransmitted
                            let is_duplicate = last_received_block.map_or(false, |last| block <= last);

                            if is_duplicate {
                                warn!("Received duplicate DATA block={}, resending ACK", block);
                                let ack = TftpPacket::Ack { block };
                                let ack_bytes = ack.to_bytes();
                                socket.send_to(&ack_bytes, self.server_addr).await.map_err(|e| TftpError::Io(e))?;
                                debug!("Resent ACK for duplicate block {}", block);
                                // Continue waiting for next block
                                continue;
                            }

                            // Check if this is the final empty packet (RFC 1350)
                            // Per RFC 1350: "A data packet of less than 512 bytes signals termination of a transfer"
                            // An empty packet (0 bytes) is sent when file is exact multiple of block_size
                            if data.is_empty() {
                                eprintln!("[CLIENT] Received final empty packet (block {})", block);
                                debug!("Received final empty packet for block {}", block);
                                // Still need to ACK the final empty packet
                                let ack = TftpPacket::Ack { block };
                                let ack_bytes = ack.to_bytes();
                                eprintln!("[CLIENT] Sending ACK for final empty block {}", block);
                                socket.send_to(&ack_bytes, self.server_addr).await.map_err(|e| TftpError::Io(e))?;
                                eprintln!("[CLIENT] ACK sent for final empty block {}", block);
                                break;
                            }

                            file_data.extend_from_slice(&data);
                            last_received_block = Some(block);

                            // Send ACK for this block
                            let ack = TftpPacket::Ack { block };
                            let ack_bytes = ack.to_bytes();
                            eprintln!("[CLIENT] Sending ACK for block {}", block);
                            debug!("Sending ACK for block {}", block);
                            socket.send_to(&ack_bytes, self.server_addr).await.map_err(|e| TftpError::Io(e))?;
                            eprintln!("[CLIENT] ACK sent for block {}", block);
                            debug!("ACK sent");

                            // Continue to next block
                            continue;
                        }
                        TftpPacket::Error { code, message } => {
                            error!("Received ERROR: {} - {}", code, message);
                            return Err(TftpError::from_tftp_packet(code, &message));
                        }
                        TftpPacket::Ack { block } => {
                            debug!("Received ACK for block {}", block);
                            // Unexpected ACK from server, continue waiting for DATA
                            continue;
                        }
                        TftpPacket::Rrq { .. } | TftpPacket::Wrq { .. } => {
                            warn!("Received unexpected request packet, ignoring");
                            // Ignore and continue waiting for DATA
                            continue;
                        }
                        TftpPacket::Oack { .. } => {
                            warn!("Received OACK, ignoring");
                            // Ignore and continue waiting for DATA
                            continue;
                        }
                    }
                }
                Ok(Err(e)) => {
                    error!("Receive error: {}", e);
                    error!("Receive error: {}", e);
                    return Err(e.into());
                }
                Err(_) => {
                    retries += 1;
                    warn!("Timeout, retry {}/{}", retries, max_retries);
                    if retries >= max_retries {
                        return Err(TftpError::Timeout);
                    }
                    warn!("Request timeout, retry {} / {}", retries, max_retries);
                    // Per RFC 1350: resend the last ACK to prompt server retransmission
                    if let Some(last_block) = last_received_block {
                        debug!("Timeout: resending ACK for block {}", last_block);
                        let ack = TftpPacket::Ack { block: last_block };
                        let ack_bytes = ack.to_bytes();
                        socket.send_to(&ack_bytes, self.server_addr).await.map_err(|e| TftpError::Io(e))?;
                        debug!("Resent ACK for block {} after timeout", last_block);
                    }
                    // Continue waiting for next packet
                }
            }
        }

        info!("Transfer complete, returning {} bytes", file_data.len());
        Ok(file_data)
    }

    /// Upload a file to the TFTP server
    pub async fn put_file(&mut self, filename: &str, data: &[u8]) -> TftpResult<()> {
        info!("put_file called");
        debug!("filename: {}, server address: {}, data size: {} bytes", filename, self.server_addr, data.len());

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

        debug!("Sending WRQ request");

        // Send WRQ and wait for OACK or ACK
        loop {
            socket.send_to(&request_bytes, self.server_addr).await.map_err(|e| TftpError::Io(e))?;
            debug!("WRQ sent to {}", self.server_addr);
            debug!("Socket local addr: {:?}", socket.local_addr());

            let mut recv_buf = [0u8; 65535];
            match timeout(
                Duration::from_millis(self.config.timeout_secs() as u64 * 1000),
                socket.recv_from(&mut recv_buf),
            )
            .await
            {
                Ok(Ok((len, sender))) => {
                    debug!("Received {} bytes from {}", len, sender);
                    let response_data = &recv_buf[..len];
                    debug!("Response bytes: {:02x?}", response_data);
                    
                    // Check if we received zeros (which would indicate a problem)
                    if response_data.iter().all(|&b| b == 0) {
                        error!("ERROR: Received all zeros!");
                        debug!("Socket local addr: {:?}", socket.local_addr());
                        debug!("Server addr: {:?}", self.server_addr);
                        debug!("Sender: {}", sender);
                        warn!("This indicates the packet didn't reach us properly");
                    }
                    
                    let packet = TftpPacket::from_bytes(response_data)?;
                    debug!("Parsed response: {:?}", packet);
                    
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
                            debug!("Received ACK for block 0");
                            // Direct ACK response (no option negotiation)
                            self.send_data(&socket, data, self.config.block_size(), 1).await?;
                            return Ok(());
                        }
                        TftpPacket::Error { code, message } => {
                            error!("Received ERROR: {} - {}", code, message);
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
                    warn!("WRQ timeout, retry {}/{}", retries, max_retries);
                    if retries >= max_retries {
                        return Err(TftpError::Timeout);
                    }
                    warn!("Request timeout, retry {} / {}", retries, max_retries);
                }
            }
        }
    }

    /// Get or create the UDP socket
    async fn get_socket(&self) -> TftpResult<Arc<dyn UdpSocketExt>> {
        // If socket is already set (e.g., via with_socket for testing), return a clone
        if let Some(ref socket) = self.socket {
            return Ok(Arc::clone(socket));
        }
        
        // Bind to the appropriate address family based on the server address.
        // IPv4 servers require an IPv4 socket, IPv6 servers require an IPv6 socket.
        let bind_addr = if self.server_addr.is_ipv4() {
            "0.0.0.0:0"
        } else {
            "[::]:0"
        };
        let socket = UdpSocket::bind(bind_addr).await.map_err(|e| {
            TftpError::Io(e)
        })?;
        
        let local_addr = socket.local_addr()?;
        debug!("Socket bound to {}", local_addr);
        
        Ok(Arc::new(socket))
    }

    /// Send data packets
    async fn send_data(
        &self,
        socket: &Arc<dyn UdpSocketExt>,
        data: &[u8],
        effective_block_size: u16,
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
                debug!("Sending DATA block={}, size={} bytes", current_block, block_data.len());
                socket.send_to(&packet_bytes, self.server_addr).await.map_err(|e| TftpError::Io(e))?;

                let mut recv_buf = [0u8; 65535];
                match timeout(
                    Duration::from_millis(self.config.timeout_secs() as u64 * 1000),
                    socket.recv_from(&mut recv_buf),
                )
                .await
                {
                    Ok(Ok((len, _))) => {
                        debug!("Received {} bytes for ACK", len);
                        debug!("ACK bytes: {:02x?}", &recv_buf[..len.min(10)]);
                        
                        let packet = TftpPacket::from_bytes(&recv_buf[..len])?;

                        match packet {
                            TftpPacket::Ack { block } if block == current_block => {
                                debug!("Received ACK for block {}", block);
                                break;
                            }
                            TftpPacket::Ack { block } => {
                                warn!("Unexpected ACK: {} (expected {})", block, current_block);
                            }
                            TftpPacket::Error { code, message } => {
                                error!("Received ERROR during send_data: {} - {}", code, message);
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
                        warn!("ACK timeout, retry {}/{}", retries, max_retries);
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
        debug!("All data sent, checking for error packets");
        loop {
            let mut recv_buf = [0u8; 65535];
            match timeout(
                Duration::from_millis(self.config.timeout_secs() as u64 * 1000),
                socket.recv_from(&mut recv_buf),
            )
            .await
            {
                Ok(Ok((len, _))) => {
                    debug!("Received {} bytes after data", len);
                    let packet = TftpPacket::from_bytes(&recv_buf[..len])?;
                    
                    match packet {
                        TftpPacket::Error { code, message } => {
                            error!("Received ERROR after data: {} - {}", code, message);
                            return Err(TftpError::from_tftp_packet(code, &message));
                        }
                        TftpPacket::Ack { .. } => {
                            // Server may send final ACK, which is fine
                            debug!("Received final ACK");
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
                    warn!("Timeout waiting for error/ACK, assuming success");
                    break;
                }
            }
        }

        Ok(())
    }
}