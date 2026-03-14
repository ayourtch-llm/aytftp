# AYTFTP - Tokio-based TFTP Library

A Tokio-based TFTP (Trivial File Transfer Protocol) library with IPv4/IPv6 support.

## Features

- ✅ RFC 1350 compliant (TFTP Protocol Revision 2)
- ✅ RFC 2347 support (Option Extension)
- ✅ RFC 2348 support (Blocksize Option)
- ✅ RFC 2349 support (Timeout Interval & Transfer Size Options)
- ✅ RFC 2090 support (Multicast Option)
- ✅ Tokio async runtime
- ✅ IPv4 and IPv6 support
- ✅ Custom callbacks for getfile/putfile operations
- ✅ Configurable bind address and port

## Usage

### Server Example

```rust
use aytftp::{TftpServer, TftpError, TftpResult};
use std::net::SocketAddr;
use std::path::PathBuf;

// Define callback handlers
async fn get_file_handler(
    filename: &str,
    _block_size: u16,
) -> TftpResult<Vec<u8>> {
    // Read file from disk or other source
    let data = tokio::fs::read(filename).await?;
    Ok(data)
}

async fn put_file_handler(
    filename: &str,
    data: &[u8],
    _block_size: u16,
) -> TftpResult<()> {
    // Write file to disk or other destination
    tokio::fs::write(filename, data).await?;
    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let bind_addr: SocketAddr = "0.0.0.0:69".parse()?;
    
    let server = TftpServer::new(bind_addr)
        .with_get_handler(get_file_handler)
        .with_put_handler(put_file_handler);
    
    println!("Starting TFTP server on {}", bind_addr);
    server.serve().await?;
    
    Ok(())
}
```

### Client Example

```rust
use aytftp::{TftpClient, TftpError, TftpResult};
use std::net::SocketAddr;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let server_addr: SocketAddr = "127.0.0.1:69".parse()?;
    
    let mut client = TftpClient::new(server_addr);
    
    // Download a file
    let data = client.get_file("test.txt").await?;
    println!("Downloaded {} bytes", data.len());
    
    // Upload a file
    let file_data = b"Hello, TFTP!".to_vec();
    client.put_file("uploaded.txt", &file_data).await?;
    println!("Uploaded file");
    
    Ok(())
}
```

## API Reference

### TftpServer

```rust
pub struct TftpServer {
    // ...
}

impl TftpServer {
    pub fn new(bind_addr: SocketAddr) -> Self;
    pub fn with_get_handler<F>(self, handler: F) -> Self;
    pub fn with_put_handler<F>(self, handler: F) -> Self;
    pub fn with_block_size(self, block_size: u16) -> Self;
    pub fn with_timeout(self, timeout_secs: u8) -> Self;
    pub async fn serve(self) -> Result<(), TftpError>;
}
```

### TftpClient

```rust
pub struct TftpClient {
    // ...
}

impl TftpClient {
    pub fn new(server_addr: SocketAddr) -> Self;
    pub fn with_block_size(self, block_size: u16) -> Self;
    pub fn with_timeout(self, timeout_secs: u8) -> Self;
    pub async fn get_file(&mut self, filename: &str) -> Result<Vec<u8>, TftpError>;
    pub async fn put_file(&mut self, filename: &str, data: &[u8]) -> Result<(), TftpError>;
}
```

## License

MIT License