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
        info!("GET: {} from {}", filename, self.server_addr);

        // Initialize socket if not already done
        let socket = self.get_socket().await?;

        // Try to send RRQ with options
        let options = if self.config.support_options {
            vec![
                ("blksize".to_string(), self.config.block_size().to_string()),
                ("timeout".to_string(), self.config.timeout_secs().to_string()),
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

        // Send request and wait for response
        loop {
            socket.send_to(&request_bytes, self.server_addr).await.map_err(|e| TftpError::Io(e))?;

            match timeout(
                Duration::from_millis(self.config.timeout_secs() as u64 * 1000),
                socket.recv_from(&mut [0u8; 65535]),
            )
            .await
            {
                Ok(Ok((len, _))) => {
                    let response_data = &mut [0u8; 65535][..len];
                    let packet = TftpPacket::from_bytes(response_data)?;
                    return match packet {
                        TftpPacket::Oack { options: ack_options } => {
                            // OACK received, need to send ACK and then receive DATA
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

                            // Send ACK for block 0
                            let ack = TftpPacket::Ack { block: 0 };
                            socket.send_to(&ack.to_bytes(), self.server_addr).await.map_err(|e| TftpError::Io(e))?;

                            // Receive data packets
                            self.receive_data(&socket, effective_block_size, 1).await
                        }
                        TftpPacket::Data { block: _, data } => {
                            // Direct DATA response (no option negotiation)
                            Ok(data)
                        }
                        TftpPacket::Error { code, message } => {
                            Err(TftpError::from_tftp_packet(code, &message))
                        }
                        _ => {
                            Err(TftpError::InvalidPacket(
                                "Unexpected response to RRQ".to_string(),
                            ))
                        }
                    };
                }
                Ok(Err(e)) => {
                    error!("Receive error: {}", e);
                    return Err(e.into());
                }
                Err(_) => {
                    retries += 1;
                    if retries >= max_retries {
                        return Err(TftpError::Timeout);
                    }
                    warn!("Request timeout, retry {} / {}", retries, max_retries);
                }
            }
        }
    }

    /// Upload a file to the TFTP server
    pub async fn put_file(&mut self, filename: &str, data: &[u8]) -> TftpResult<()> {
        info!("PUT: {} to {} (size: {} bytes)", filename, self.server_addr, data.len());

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

        // Send WRQ and wait for OACK or ACK
        loop {
            socket.send_to(&request_bytes, self.server_addr).await.map_err(|e| TftpError::Io(e))?;

            match timeout(
                Duration::from_millis(self.config.timeout_secs() as u64 * 1000),
                socket.recv_from(&mut [0u8; 65535]),
            )
            .await
            {
                Ok(Ok((len, _))) => {
                    let response_data = &mut [0u8; 65535][..len];
                    let packet = TftpPacket::from_bytes(response_data)?;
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
                            // Direct ACK response (no option negotiation)
                            self.send_data(&socket, data, self.config.block_size(), 1).await?;
                            return Ok(());
                        }
                        TftpPacket::Error { code, message } => {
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
        UdpSocket::bind("0.0.0.0:0").await.map_err(|e| {
            TftpError::Io(e)
        })
    }

    /// Receive data packets
    async fn receive_data(
        &self,
        socket: &UdpSocket,
        block_size: u16,
        mut expected_block: u16,
    ) -> TftpResult<Vec<u8>> {
        let mut file_data = Vec::new();

        loop {
            let mut buf = [0u8; 65535];
            match timeout(
                Duration::from_millis(self.config.timeout_secs() as u64 * 1000),
                socket.recv_from(&mut buf),
            )
            .await
            {
                Ok(Ok((len, _))) => {
                    let packet = TftpPacket::from_bytes(&buf[..len])?;

                    match packet {
                        TftpPacket::Data { block, data } => {
                            if block == expected_block {
                                file_data.extend_from_slice(&data);
                                expected_block += 1;

                                // Send ACK
                                let ack = TftpPacket::Ack { block };
                                socket.send_to(&ack.to_bytes(), self.server_addr).await?;

                                // Check if this is the last packet
                                if data.len() < block_size as usize {
                                    break;
                                }
                            } else {
                                warn!("Received unexpected block: {} (expected {})", block, expected_block);
                                // Send ACK anyway to keep things moving
                                let ack = TftpPacket::Ack { block };
                                socket.send_to(&ack.to_bytes(), self.server_addr).await?;
                            }
                        }
                        TftpPacket::Error { code, message } => {
                            return Err(TftpError::from_tftp_packet(code, &message));
                        }
                        _ => {
                            warn!("Unexpected packet type in receive_data");
                        }
                    }
                }
                Ok(Err(e)) => {
                    error!("Receive error: {}", e);
                    return Err(e.into());
                }
                Err(_) => {
                    return Err(TftpError::Timeout);
                }
            }
        }

        Ok(file_data)
    }

    /// Send data packets
    async fn send_data(
        &self,
        socket: &UdpSocket,
        data: &[u8],
        block_size: u16,
        mut current_block: u16,
    ) -> TftpResult<()> {
        let mut offset = 0;

        while offset < data.len() {
            let end = (offset + block_size as usize).min(data.len());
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
                socket.send_to(&packet_bytes, self.server_addr).await.map_err(|e| TftpError::Io(e))?;

                match timeout(
                    Duration::from_millis(self.config.timeout_secs() as u64 * 1000),
                    socket.recv_from(&mut [0u8; 65535]),
                )
                .await
                {
                    Ok(Ok((len, _))) => {
                        let packet = TftpPacket::from_bytes(&[0u8; 65535][..len])?;

                        match packet {
                            TftpPacket::Ack { block } if block == current_block => {
                                break;
                            }
                            TftpPacket::Ack { block } => {
                                warn!("Unexpected ACK: {} (expected {})", block, current_block);
                            }
                            TftpPacket::Error { code, message } => {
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

        Ok(())
    }
}