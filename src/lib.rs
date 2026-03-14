#![deny(unused_must_use)]

//! AYTFTP - Tokio-based TFTP Library
//!
//! This library implements the Trivial File Transfer Protocol (TFTP)
//! as defined in RFC 1350, with support for:
//! - RFC 2347: TFTP Option Extension
//! - RFC 2348: TFTP Blocksize Option
//! - RFC 2349: TFTP Timeout Interval and Transfer Size Options
//! - RFC 2090: TFTP Multicast Option

pub mod packet;
pub mod server;
pub mod client;
pub mod error;
pub mod config;

pub use error::{TftpError, TftpResult};
pub use config::TftpConfig;
pub use server::TftpServer;
pub use client::TftpClient;

/// TFTP packet opcodes
pub mod opcode {
    /// Read Request
    pub const RRQ: u16 = 1;
    /// Write Request
    pub const WRQ: u16 = 2;
    /// Data
    pub const DATA: u16 = 3;
    /// Acknowledgment
    pub const ACK: u16 = 4;
    /// Error
    pub const ERROR: u16 = 5;
    /// Option Acknowledgment
    pub const OACK: u16 = 6;
}

/// TFTP error codes
pub mod error_codes {
    /// Error code 0 - Not defined, see error message
    pub const NOT_DEFINED: u16 = 0;
    /// Error code 1 - File not found
    pub const FILE_NOT_FOUND: u16 = 1;
    /// Error code 2 - Access violation
    pub const ACCESS_VIOLATION: u16 = 2;
    /// Error code 3 - Disk full or allocation exceeded
    pub const DISK_FULL: u16 = 3;
    /// Error code 4 - Illegal TFTP operation
    pub const ILLEGAL_OPERATION: u16 = 4;
    /// Error code 5 - Unknown transfer ID
    pub const UNKNOWN_TRANSFER_ID: u16 = 5;
    /// Error code 6 - File already exists
    pub const FILE_ALREADY_EXISTS: u16 = 6;
    /// Error code 7 - No such user
    pub const NO_SUCH_USER: u16 = 7;
    /// Error code 8 - Option negotiation failed
    pub const OPTION_NEGOTIATION_FAILED: u16 = 8;
}