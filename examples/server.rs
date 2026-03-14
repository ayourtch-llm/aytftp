#![deny(unused_must_use)]

//! TFTP Server Example
//!
//! This example demonstrates how to use the aytftp library to create a TFTP server
//! with custom handlers for GET and PUT operations.
//!
//! The server supports both IPv4 and IPv6, and allows configuration of:
//! - Bind address and port
//! - Block size
//! - Timeout values
//! - Custom file handlers

use aytftp::{TftpError, TftpResult};
use std::fs;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use tracing::{info, Level};

/// Get file handler - reads a file from disk
fn get_file_handler(
    filename: &str,
    _block_size: u16,
) -> TftpResult<Vec<u8>> {
    info!("GET request for: {}", filename);

    // In a real server, you might want to validate the filename
    // to prevent directory traversal attacks
    if filename.contains("..") || filename.starts_with('/') {
        return Err(TftpError::protocol(
            aytftp::error_codes::ACCESS_VIOLATION,
            "Access denied",
        ));
    }

    // Try to read the file from the current directory or a specified root
    let file_path = PathBuf::from(filename);
    let data = fs::read(&file_path)
        .map_err(|e| TftpError::Io(e))?;

    info!("Sent {} bytes for {}", data.len(), filename);
    Ok(data)
}

/// Put file handler - writes a file to disk
fn put_file_handler(
    filename: &str,
    data: &[u8],
    _block_size: u16,
) -> TftpResult<()> {
    info!("PUT request for: {} ({} bytes)", filename, data.len());

    // In a real server, you might want to validate the filename
    // to prevent directory traversal attacks
    if filename.contains("..") || filename.starts_with('/') {
        return Err(TftpError::protocol(
            aytftp::error_codes::ACCESS_VIOLATION,
            "Access denied",
        ));
    }

    // Ensure the directory exists
    if let Some(parent) = PathBuf::from(filename).parent() {
        fs::create_dir_all(parent).map_err(TftpError::Io)?;
    }

    // Write the file
    fs::write(filename, data).map_err(TftpError::Io)?;

    info!("Wrote {} bytes to {}", data.len(), filename);
    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Initialize tracing
    tracing_subscriber::fmt()
        .with_max_level(Level::INFO)
        .init();

    info!("TFTP Server Example");
    info!("===================");

    // Parse command line arguments
    let args: Vec<String> = std::env::args().collect();
    let bind_addr = if args.len() > 1 {
        args[1].parse::<SocketAddr>()?
    } else {
        "0.0.0.0:69".parse()?
    };

    info!("Binding to: {}", bind_addr);

    // Create the server with custom handlers
    let server = aytftp::TftpServer::new(bind_addr)
        .with_get_handler(get_file_handler)
        .with_put_handler(put_file_handler)
        .with_block_size(1428)? // Larger block size for better performance
        .with_timeout(5)?        // 5 second timeout
        .with_max_retransmissions(5);

    info!("Starting server...");
    info!("Press Ctrl+C to stop");

    // Start the server (this will run indefinitely)
    server.serve().await?;

    Ok(())
}