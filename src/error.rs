#![deny(unused_must_use)]

//! TFTP Error types

use thiserror::Error;

/// Result type alias for TFTP operations
pub type TftpResult<T> = Result<T, TftpError>;

/// TFTP Error enum representing all possible TFTP errors
#[derive(Error, Debug)]
pub enum TftpError {
    /// I/O error when reading/writing files
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    /// UDP send error
    #[error("UDP send error: {0}")]
    Send(std::io::Error),

    /// UDP receive error
    #[error("UDP receive error: {0}")]
    Receive(std::io::Error),

    /// TFTP protocol error
    #[error("TFTP protocol error: {code} - {message}")]
    Protocol { code: u16, message: String },

    /// Invalid packet format
    #[error("Invalid packet format: {0}")]
    InvalidPacket(String),

    /// Timeout waiting for response
    #[error("Timeout waiting for response")]
    Timeout,

    /// Server shutdown requested
    #[error("Server shutdown requested")]
    Shutdown,

    /// Invalid block size
    #[error("Invalid block size: {0}. Must be between 8 and 65464")]
    InvalidBlockSize(u16),

    /// Invalid timeout value
    #[error("Invalid timeout value: {0}. Must be between 1 and 255 seconds")]
    InvalidTimeout(u8),

    /// Callback handler error
    #[error("Handler error: {0}")]
    Handler(String),
}

impl TftpError {
    /// Create a TFTP protocol error with the given error code and message
    pub fn protocol(code: u16, message: impl Into<String>) -> Self {
        TftpError::Protocol {
            code,
            message: message.into(),
        }
    }

    /// Create an error from a TFTP error packet
    pub fn from_tftp_packet(code: u16, message: &str) -> Self {
        TftpError::Protocol {
            code,
            message: message.to_string(),
        }
    }

    /// Convert this error to a TFTP error packet (code, message)
    pub fn to_tftp_packet(&self) -> (u16, String) {
        match self {
            TftpError::Io(e) => (error_codes::FILE_NOT_FOUND, e.to_string()),
            TftpError::Protocol { code, message } => (*code, message.clone()),
            TftpError::InvalidPacket(msg) => (error_codes::ILLEGAL_OPERATION, msg.clone()),
            TftpError::Timeout => (error_codes::ILLEGAL_OPERATION, "Timeout".to_string()),
            TftpError::Shutdown => (error_codes::ILLEGAL_OPERATION, "Shutdown".to_string()),
            TftpError::InvalidBlockSize(_) => (error_codes::ILLEGAL_OPERATION, "Invalid block size".to_string()),
            TftpError::InvalidTimeout(_) => (error_codes::ILLEGAL_OPERATION, "Invalid timeout".to_string()),
            TftpError::Handler(msg) => (error_codes::ACCESS_VIOLATION, msg.clone()),
            TftpError::Send(_) | TftpError::Receive(_) => {
                (error_codes::ILLEGAL_OPERATION, "Network error".to_string())
            }
        }
    }
}

/// TFTP error codes as defined in RFC 1350
pub mod error_codes {
    pub const NOT_DEFINED: u16 = 0;
    pub const FILE_NOT_FOUND: u16 = 1;
    pub const ACCESS_VIOLATION: u16 = 2;
    pub const DISK_FULL: u16 = 3;
    pub const ILLEGAL_OPERATION: u16 = 4;
    pub const UNKNOWN_TRANSFER_ID: u16 = 5;
    pub const FILE_ALREADY_EXISTS: u16 = 6;
    pub const NO_SUCH_USER: u16 = 7;
    pub const OPTION_NEGOTIATION_FAILED: u16 = 8;
}