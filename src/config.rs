#![deny(unused_must_use)]

//! TFTP configuration options

use crate::error::{TftpError, TftpResult};

/// Configuration for TFTP server and client
#[derive(Debug, Clone)]
pub struct TftpConfig {
    /// Block size for transfers (default: 512 bytes)
    pub block_size: u16,
    /// Timeout in seconds for retransmissions (default: 5 seconds)
    pub timeout_secs: u8,
    /// Maximum number of retransmissions before giving up (default: 5)
    pub max_retransmissions: u8,
    /// Whether to support option negotiation (default: true)
    pub support_options: bool,
    /// Expected/confirmed transfer size in bytes (RFC 2349 tsize option)
    pub tsize: Option<u64>,
}

impl Default for TftpConfig {
    fn default() -> Self {
        Self {
            block_size: 512,
            timeout_secs: 5,
            max_retransmissions: 5,
            support_options: true,
            tsize: None,
        }
    }
}

impl TftpConfig {
    /// Create a new configuration with default values
    pub fn new() -> Self {
        Self::default()
    }

    /// Set the block size
    pub fn with_block_size(mut self, block_size: u16) -> TftpResult<Self> {
        // Block size must be between 8 and 65464 (RFC 2348)
        if block_size < 8 || block_size > 65464 {
            return Err(TftpError::InvalidBlockSize(block_size));
        }
        self.block_size = block_size;
        Ok(self)
    }

    /// Set the timeout in seconds
    pub fn with_timeout(mut self, timeout_secs: u8) -> TftpResult<Self> {
        // Timeout must be between 1 and 255 (RFC 2349)
        if timeout_secs < 1 {
            return Err(TftpError::InvalidTimeout(timeout_secs));
        }
        self.timeout_secs = timeout_secs;
        Ok(self)
    }

    /// Set the maximum number of retransmissions
    pub fn with_max_retransmissions(mut self, max_retransmissions: u8) -> Self {
        self.max_retransmissions = max_retransmissions;
        self
    }

    /// Enable or disable option negotiation support
    pub fn with_support_options(mut self, support: bool) -> Self {
        self.support_options = support;
        self
    }

    /// Get the block size as a u16
    pub fn block_size(&self) -> u16 {
        self.block_size
    }

    /// Get the timeout in seconds
    pub fn timeout_secs(&self) -> u8 {
        self.timeout_secs
    }

    /// Get the expected transfer size in bytes (RFC 2349 tsize option)
    pub fn tsize(&self) -> Option<u64> {
        self.tsize
    }

    /// Set the expected transfer size in bytes (RFC 2349 tsize option)
    pub fn with_tsize(mut self, tsize: u64) -> TftpResult<Self> {
        // tsize must be positive (RFC 2349)
        if tsize == 0 {
            return Err(TftpError::InvalidPacket("tsize must be positive".to_string()));
        }
        self.tsize = Some(tsize);
        Ok(self)
    }
}