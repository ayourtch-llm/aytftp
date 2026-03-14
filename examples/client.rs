#![deny(unused_must_use)]

//! TFTP Client Example
//!
//! This example demonstrates how to use the aytftp library to create a TFTP client
//! that can upload and download files from a TFTP server.
//!
//! The client supports both IPv4 and IPv6, and allows configuration of:
//! - Server address
//! - Block size
//! - Timeout values

use aytftp::{TftpError, TftpResult};
use std::fs;
use std::net::SocketAddr;
use std::path::PathBuf;
use tracing::{error, info, Level};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Initialize tracing
    tracing_subscriber::fmt()
        .with_max_level(Level::INFO)
        .init();

    info!("TFTP Client Example");
    info!("===================");

    // Parse command line arguments
    let args: Vec<String> = std::env::args().collect();
    let server_addr = if args.len() > 1 {
        args[1].parse::<SocketAddr>()?
    } else {
        "127.0.0.1:69".parse()?
    };

    info!("Server address: {}", server_addr);

    // Create client with configuration
    let mut client = aytftp::TftpClient::new(server_addr)
        .with_block_size(1428)? // Larger block size for better performance
        .with_timeout(5)?        // 5 second timeout
        .with_max_retransmissions(5);

    // Demonstrate GET operation
    if args.len() > 2 {
        let operation = &args[2];
        
        match operation.as_str() {
            "get" => {
                if args.len() < 4 {
                    error!("Usage: {} <server> get <filename>", args[0]);
                    return Ok(());
                }
                let filename = &args[3];
                
                info!("Downloading: {}", filename);
                match client.get_file(filename).await {
                    Ok(data) => {
                        info!("Downloaded {} bytes", data.len());
                        
                        // Save to local file
                        let output_path = PathBuf::from(format!("downloaded_{}", filename));
                        fs::write(&output_path, &data).map_err(TftpError::Io)?;
                        info!("Saved to: {:?}", output_path);
                    }
                    Err(e) => {
                        error!("Download failed: {}", e);
                    }
                }
            }
            "put" => {
                if args.len() < 4 {
                    error!("Usage: {} <server> put <filename>", args[0]);
                    return Ok(());
                }
                let filename = &args[3];
                
                // Read file to upload
                let data = fs::read(filename).map_err(TftpError::Io)?;
                info!("Uploading: {} ({} bytes)", filename, data.len());
                
                match client.put_file(filename, &data).await {
                    Ok(()) => {
                        info!("Upload successful");
                    }
                    Err(e) => {
                        error!("Upload failed: {}", e);
                    }
                }
            }
            _ => {
                error!("Unknown operation: {}. Use 'get' or 'put'", operation);
            }
        }
    } else {
        // Interactive mode - run a simple test
        info!("Running interactive test...");
        
        // Test GET
        info!("\n--- Testing GET ---");
        match client.get_file("test.txt").await {
            Ok(data) => {
                info!("GET successful: {} bytes", data.len());
                fs::write("local_test.txt", &data).ok();
                info!("Saved to local_test.txt");
            }
            Err(e) => {
                error!("GET failed (expected if file doesn't exist): {}", e);
            }
        }
        
        // Test PUT
        info!("\n--- Testing PUT ---");
        let test_data = b"Hello, TFTP World!";
        match client.put_file("test_upload.txt", test_data).await {
            Ok(()) => {
                info!("PUT successful");
            }
            Err(e) => {
                error!("PUT failed (expected if server doesn't support it): {}", e);
            }
        }
    }

    Ok(())
}