//! TFTP packet types and serialization

use bytes::{Buf, BufMut, BytesMut};
use std::fmt;

use crate::config::TftpConfig;
use crate::error::{TftpError, TftpResult};
use crate::opcode;

/// TFTP packet types
#[derive(Debug, Clone, PartialEq)]
pub enum TftpPacket {
    /// Read Request (RRQ)
    Rrq {
        /// Filename to read
        filename: String,
        /// Transfer mode (e.g., "octet", "netascii")
        mode: String,
        /// Optional options (e.g., blksize, timeout, tsize)
        options: Vec<(String, String)>,
    },
    /// Write Request (WRQ)
    Wrq {
        /// Filename to write
        filename: String,
        /// Transfer mode
        mode: String,
        /// Optional options
        options: Vec<(String, String)>,
    },
    /// Data packet
    Data {
        /// Block number (1-based)
        block: u16,
        /// Data payload
        data: Vec<u8>,
    },
    /// Acknowledgment
    Ack {
        /// Block number being acknowledged
        block: u16,
    },
    /// Error packet
    Error {
        /// Error code
        code: u16,
        /// Error message
        message: String,
    },
    /// Option Acknowledgment
    Oack {
        /// Acknowledged options
        options: Vec<(String, String)>,
    },
}

impl TftpPacket {
    /// Serialize the packet to bytes
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut buf = BytesMut::new();

        match self {
            TftpPacket::Rrq {
                filename,
                mode,
                options,
            } => {
                buf.put_u16(opcode::RRQ);
                put_string(&mut buf, filename);
                put_string(&mut buf, mode);
                for (key, value) in options {
                    put_string(&mut buf, &key);
                    put_string(&mut buf, &value);
                }
                // Add trailing null terminator to signal end of options (only if options exist)
                if !options.is_empty() {
                    buf.put_u8(0);
                }
            }
            TftpPacket::Wrq {
                filename,
                mode,
                options,
            } => {
                buf.put_u16(opcode::WRQ);
                put_string(&mut buf, filename);
                put_string(&mut buf, mode);
                for (key, value) in options {
                    put_string(&mut buf, key);
                    put_string(&mut buf, value);
                }
            }
            TftpPacket::Data { block, data } => {
                buf.put_u16(opcode::DATA);
                buf.put_u16(*block);
                buf.extend_from_slice(data);
            }
            TftpPacket::Ack { block } => {
                tracing::trace!("[PACKET] Serializing ACK block={}", block);
                buf.put_u16(opcode::ACK);
                buf.put_u16(*block);
                tracing::trace!("[PACKET] ACK bytes: {:02x?}", &buf[buf.len()-4..]);
            }
            TftpPacket::Error { code, message } => {
                buf.put_u16(opcode::ERROR);
                buf.put_u16(*code);
                put_string(&mut buf, message);
            }
            TftpPacket::Oack { options } => {
                buf.put_u16(opcode::OACK);
                for (key, value) in options {
                    put_string(&mut buf, key);
                    put_string(&mut buf, value);
                }
                // Add trailing null terminator for OACK
                buf.put_u8(0);
            }
        }

        buf.to_vec()
    }

    /// Deserialize a packet from bytes
    pub fn from_bytes(data: &[u8]) -> TftpResult<Self> {
        tracing::info!("=== PACKET PARSING ===");
        tracing::debug!("Data length: {}", data.len());
        tracing::trace!("Data bytes: {:02x?}", data);
        
        if data.len() < 2 {
            return Err(TftpError::InvalidPacket("Packet too short".to_string()));
        }

        // Skip the 2-byte opcode
        let rest = &data[2..];
        let opcode = u16::from_be_bytes([data[0], data[1]]);
        tracing::debug!("Opcode: {} (0x{:04x})", opcode, opcode);

        let mut buf = BytesMut::from(&data[2..]);

        match opcode {
            opcode::RRQ => {
                let (filename, mut rest) = get_string(&buf)?;
                let (mode, mut rest) = get_string(&rest)?;
                let mut options = Vec::new();

                while !rest.is_empty() {
                    let (key, remaining) = get_string(&rest)?;
                    if key.is_empty() {
                        break;
                    }
                    let (value, next_rest) = get_string(&remaining)?;
                    options.push((key, value));
                    rest = next_rest;
                }

                Ok(TftpPacket::Rrq {
                    filename,
                    mode,
                    options,
                })
            }
            opcode::WRQ => {
                tracing::debug!("[PACKET] Parsing WRQ...");
                let (filename, mut rest) = get_string(&buf)?;
                tracing::debug!("[PACKET] filename: {}", filename);
                let (mode, mut rest) = get_string(&rest)?;
                tracing::debug!("[PACKET] mode: {}", mode);
                let mut options = Vec::new();

                let mut iteration = 0;
                while !rest.is_empty() {
                    iteration += 1;
                    tracing::trace!("[PACKET] Option iteration {}", iteration);
                    tracing::trace!("  rest: {:02x?}", &rest[..rest.len().min(50)]);
                    let (key, remaining) = get_string(&rest)?;
                    tracing::trace!("  key: {}", key);
                    if key.is_empty() {
                        tracing::trace!("[PACKET] Empty key, breaking");
                        break;
                    }
                    let (value, remaining2) = get_string(&remaining)?;
                    tracing::trace!("  value: {}", value);
                    tracing::trace!("  remaining2: {:02x?}", &remaining2[..remaining2.len().min(30)]);
                    options.push((key, value));
                    rest = remaining2;
                }

                tracing::debug!("[PACKET] WRQ parsed: filename={}, mode={}, options={:?}", filename, mode, options);
                Ok(TftpPacket::Wrq {
                    filename,
                    mode,
                    options,
                })
            }
            opcode::DATA => {
                if data.len() < 4 {
                    return Err(TftpError::InvalidPacket("DATA packet too short".to_string()));
                }
                let block = buf.get_u16();
                let data = buf.to_vec();
                Ok(TftpPacket::Data { block, data })
            }
            opcode::ACK => {
                if buf.len() < 2 {
                    return Err(TftpError::InvalidPacket("ACK packet too short".to_string()));
                }
                let block = buf.get_u16();
                Ok(TftpPacket::Ack { block })
            }
            opcode::ERROR => {
                let mut buf = BytesMut::from(&buf[..]);
                let code = buf.get_u16();
                let (message, _) = get_string(&buf)?;
                Ok(TftpPacket::Error {
                    code,
                    message,
                })
            }
            opcode::OACK => {
                tracing::debug!("[PACKET] Parsing OACK...");
                let mut options = Vec::new();
                let mut remaining = &buf[..];
                loop {
                    let (key, rest) = get_string(remaining)?;
                    tracing::trace!("  OACK key: '{}'", key);
                    if key.is_empty() {
                        tracing::trace!("[PACKET] OACK empty key, breaking");
                        break;
                    }
                    let (value, rest) = get_string(&rest)?;
                    tracing::trace!("  OACK value: '{}'", value);
                    options.push((key, value));
                    remaining = rest;
                }
                tracing::debug!("[PACKET] OACK parsed: {:?}", options);
                Ok(TftpPacket::Oack { options })
            }
            _ => Err(TftpError::InvalidPacket(format!("Unknown opcode: {}", opcode))),
        }
    }

    /// Parse options from a request packet
    pub fn parse_options(options: &[(String, String)]) -> TftpConfig {
        let mut config = TftpConfig::default();

        for (key, value) in options {
            let key_lower = key.to_lowercase();
            match key_lower.as_str() {
                "blksize" => {
                    if let Ok(bs) = value.parse::<u16>() {
                        if let Ok(cfg) = config.clone().with_block_size(bs) {
                            config = cfg;
                        }
                    }
                }
                "timeout" => {
                    if let Ok(to) = value.parse::<u8>() {
                        if let Ok(cfg) = config.clone().with_timeout(to) {
                            config = cfg;
                        }
                    }
                }
                "tsize" => {
                    // RFC 2349: tsize option specifies the file size in bytes
                    if let Ok(tsize) = value.parse::<u64>() {
                        if tsize > 0 {
                            config.tsize = Some(tsize);
                        }
                    }
                }
                _ => {}
            }
        }

        config
    }
}

impl fmt::Display for TftpPacket {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            TftpPacket::Rrq { filename, mode, options } => {
                write!(f, "RRQ: {} (mode: {})", filename, mode)?;
                if !options.is_empty() {
                    write!(f, " (options: {:?})", options)?;
                }
                Ok(())
            }
            TftpPacket::Wrq { filename, mode, options } => {
                write!(f, "WRQ: {} (mode: {})", filename, mode)?;
                if !options.is_empty() {
                    write!(f, " (options: {:?})", options)?;
                }
                Ok(())
            }
            TftpPacket::Data { block, data } => {
                write!(f, "DATA: block={}, size={}", block, data.len())
            }
            TftpPacket::Ack { block } => {
                write!(f, "ACK: block={}", block)
            }
            TftpPacket::Error { code, message } => {
                write!(f, "ERROR: {} - {}", code, message)
            }
            TftpPacket::Oack { options } => {
                write!(f, "OACK: {:?}", options)
            }
        }
    }
}

/// Helper function to put a NULL-terminated string into a buffer
fn put_string(buf: &mut BytesMut, s: &str) {
    buf.extend_from_slice(s.as_bytes());
    buf.put_u8(0);
}

/// Helper function to get a NULL-terminated string from a buffer
fn get_string(buf: &[u8]) -> TftpResult<(String, &[u8])> {
    let null_pos = buf.iter().position(|&b| b == 0)
        .ok_or_else(|| TftpError::InvalidPacket("No null terminator found".to_string()))?;
    
    let s = std::str::from_utf8(&buf[..null_pos])
        .map_err(|_| TftpError::InvalidPacket("Invalid UTF-8 in string".to_string()))?
        .to_string();

    let remaining = &buf[null_pos + 1..];
    Ok((s, remaining))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_rrq_serialization() {
        let packet = TftpPacket::Rrq {
            filename: "test.txt".to_string(),
            mode: "octet".to_string(),
            options: vec![("blksize".to_string(), "1024".to_string())],
        };

        let bytes = packet.to_bytes();
        let parsed = TftpPacket::from_bytes(&bytes).unwrap();

        assert_eq!(packet, parsed);
    }

    #[test]
    fn test_data_serialization() {
        let packet = TftpPacket::Data {
            block: 1,
            data: vec![1, 2, 3, 4, 5],
        };

        let bytes = packet.to_bytes();
        let parsed = TftpPacket::from_bytes(&bytes).unwrap();

        assert_eq!(packet, parsed);
    }

    #[test]
    fn test_ack_serialization() {
        let packet = TftpPacket::Ack { block: 5 };

        let bytes = packet.to_bytes();
        let parsed = TftpPacket::from_bytes(&bytes).unwrap();

        assert_eq!(packet, parsed);
    }

    #[test]
    fn test_error_serialization() {
        let packet = TftpPacket::Error {
            code: 1,
            message: "File not found".to_string(),
        };

        let bytes = packet.to_bytes();
        let parsed = TftpPacket::from_bytes(&bytes).unwrap();

        assert_eq!(packet, parsed);
    }

    #[test]
    fn test_invalid_packet() {
        let result = TftpPacket::from_bytes(&[1, 2, 3]);
        assert!(result.is_err());
    }

    #[test]
    fn test_parse_options() {
        let options = vec![
            ("blksize".to_string(), "1024".to_string()),
            ("timeout".to_string(), "3".to_string()),
        ];

        let config = TftpPacket::parse_options(&options);

        assert_eq!(config.block_size(), 1024);
        assert_eq!(config.timeout_secs(), 3);
    }

    #[test]
    fn test_parse_options_with_tsize() {
        let options = vec![
            ("blksize".to_string(), "1024".to_string()),
            ("timeout".to_string(), "3".to_string()),
            ("tsize".to_string(), "65536".to_string()),
        ];

        let config = TftpPacket::parse_options(&options);

        assert_eq!(config.block_size(), 1024);
        assert_eq!(config.timeout_secs(), 3);
        assert_eq!(config.tsize(), Some(65536));
    }

    #[test]
    fn test_parse_invalid_tsize() {
        let options = vec![
            ("tsize".to_string(), "0".to_string()),
        ];

        let config = TftpPacket::parse_options(&options);

        // Invalid tsize (0) should be ignored
        assert_eq!(config.tsize(), None);
    }

    #[test]
    fn test_parse_tsize_with_invalid_value() {
        let options = vec![
            ("tsize".to_string(), "invalid".to_string()),
        ];

        let config = TftpPacket::parse_options(&options);

        // Invalid tsize value should be ignored
        assert_eq!(config.tsize(), None);
    }

    #[test]
    fn test_tsize_config_validation() {
        let config = TftpConfig::default();
        assert_eq!(config.tsize(), None);

        let config = config.with_tsize(1024).unwrap();
        assert_eq!(config.tsize(), Some(1024));

        let result = config.with_tsize(0);
        assert!(result.is_err());
    }
}