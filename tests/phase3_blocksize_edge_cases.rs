//! Phase 3: Blocksize Edge Case Tests
//!
//! Comprehensive tests for blocksize edge cases and RFC 2348 compliance:
//! - Minimum blocksize (8 bytes)
//! - Maximum blocksize (65464 bytes)
//! - Invalid blocksizes
//! - Blocksize negotiation failures
//! - Mixed blocksize transfers

use aytftp::client::TftpClient;
use aytftp::error::{TftpError, TftpResult};
use aytftp::server::TftpServer;
use std::net::SocketAddr;
use std::time::Duration;
use tokio::sync::broadcast;

/// Helper to get a unique port for testing
fn get_unique_port() -> u16 {
    use std::net::TcpListener;
    TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port()
}

/// Helper to create a TftpServer on a random port
async fn create_test_server(
    get_handler: fn(&str, u16) -> TftpResult<Vec<u8>>,
    put_handler: fn(&str, &[u8], u16) -> TftpResult<()>,
) -> (SocketAddr, tokio::task::JoinHandle<()>, broadcast::Sender<()>) {
    let port = get_unique_port();
    let addr = SocketAddr::new("127.0.0.1".parse().unwrap(), port);
    let server = TftpServer::new(addr)
        .with_get_handler(get_handler)
        .with_put_handler(put_handler);
    
    let shutdown_tx = server.shutdown_sender();
    let actual_addr = server.requested_bind_addr();
    
    let handle = tokio::spawn(async move {
        let _ = server.serve().await;
    });
    
    tokio::time::sleep(Duration::from_millis(100)).await;
    
    (actual_addr, handle, shutdown_tx)
}

/// Test 1: Minimum blocksize (8 bytes)
#[tokio::test]
async fn test_minimum_blocksize() {
    tracing::info!("Test: Minimum blocksize (8 bytes)");
    
    // Handler that respects 8-byte blocksize
    fn handler(filename: &str, block_size: u16) -> TftpResult<Vec<u8>> {
        assert_eq!(block_size, 8);
        Ok(format!("Test file: {}", filename).into_bytes())
    }
    
    fn put_handler(_filename: &str, _data: &[u8], _block_size: u16) -> TftpResult<()> {
        Ok(())
    }
    
    let (addr, _handle, _shutdown_tx) = create_test_server(handler, put_handler).await;
    
    let mut client = TftpClient::new(addr)
        .with_block_size(8)
        .unwrap()
        .with_support_options(true);
    
    let result = client.get_file("test.txt").await;
    
    assert!(result.is_ok(), "Minimum blocksize transfer should succeed");
    let data = result.unwrap();
    assert!(!data.is_empty());
    tracing::info!("Successfully transferred {} bytes with 8-byte blocks", data.len());
}

/// Test 2: Maximum blocksize (65464 bytes)
#[tokio::test]
async fn test_maximum_blocksize() {
    tracing::info!("Test: Maximum blocksize (65464 bytes)");
    
    // Handler that respects 65464-byte blocksize
    fn handler(filename: &str, block_size: u16) -> TftpResult<Vec<u8>> {
        assert_eq!(block_size, 65464);
        Ok(format!("Test file: {}", filename).into_bytes())
    }
    
    fn put_handler(_filename: &str, _data: &[u8], _block_size: u16) -> TftpResult<()> {
        Ok(())
    }
    
    let (addr, _handle, _shutdown_tx) = create_test_server(handler, put_handler).await;
    
    let mut client = TftpClient::new(addr)
        .with_block_size(65464)
        .unwrap()
        .with_support_options(true);
    
    let result = client.get_file("test.txt").await;
    
    assert!(result.is_ok(), "Maximum blocksize transfer should succeed");
    let data = result.unwrap();
    assert!(!data.is_empty());
    tracing::info!("Successfully transferred {} bytes with 65464-byte blocks", data.len());
}

/// Test 3: Invalid blocksize (too small)
#[tokio::test]
async fn test_invalid_blocksize_too_small() {
    tracing::info!("Test: Invalid blocksize (too small)");
    
    let result = TftpClient::new("127.0.0.1:0".parse().unwrap())
        .with_block_size(7);
    
    assert!(result.is_err(), "Blocksize < 8 should be rejected");
    match result.unwrap_err() {
        TftpError::InvalidBlockSize(bs) => {
            assert_eq!(bs, 7);
            tracing::info!("Correctly rejected blocksize 7");
        }
        e => panic!("Expected InvalidBlockSize error, got {:?}", e),
    }
}

/// Test 4: Invalid blocksize (too large)
#[tokio::test]
async fn test_invalid_blocksize_too_large() {
    tracing::info!("Test: Invalid blocksize (too large)");
    
    let result = TftpClient::new("127.0.0.1:0".parse().unwrap())
        .with_block_size(65465);
    
    assert!(result.is_err(), "Blocksize > 65464 should be rejected");
    match result.unwrap_err() {
        TftpError::InvalidBlockSize(bs) => {
            assert_eq!(bs, 65465);
            tracing::info!("Correctly rejected blocksize 65465");
        }
        e => panic!("Expected InvalidBlockSize error, got {:?}", e),
    }
}

/// Test 5: Default blocksize (512 bytes)
#[tokio::test]
async fn test_default_blocksize() {
    tracing::info!("Test: Default blocksize (512 bytes)");
    
    // Handler that respects default 512-byte blocksize
    fn handler(_filename: &str, block_size: u16) -> TftpResult<Vec<u8>> {
        assert_eq!(block_size, 512);
        Ok(vec![0u8; 1024]) // 1024 bytes = 2 blocks of 512
    }
    
    fn put_handler(_filename: &str, _data: &[u8], _block_size: u16) -> TftpResult<()> {
        Ok(())
    }
    
    let (addr, _handle, _shutdown_tx) = create_test_server(handler, put_handler).await;
    
    let mut client = TftpClient::new(addr);
    let result = client.get_file("test.txt").await;
    
    assert!(result.is_ok(), "Default blocksize transfer should succeed");
    let data = result.unwrap();
    assert_eq!(data.len(), 1024);
    tracing::info!("Successfully transferred with default 512-byte blocks");
}

/// Test 6: Blocksize negotiation success
#[tokio::test]
async fn test_blocksize_negotiation_success() {
    tracing::info!("Test: Blocksize negotiation success");
    
    // Handler that negotiates 1024-byte blocks
    fn handler(_filename: &str, block_size: u16) -> TftpResult<Vec<u8>> {
        assert_eq!(block_size, 1024);
        Ok(vec![0u8; 2048]) // 2048 bytes = 2 blocks of 1024
    }
    
    fn put_handler(_filename: &str, _data: &[u8], _block_size: u16) -> TftpResult<()> {
        Ok(())
    }
    
    let (addr, _handle, _shutdown_tx) = create_test_server(handler, put_handler).await;
    
    let mut client = TftpClient::new(addr)
        .with_block_size(1024)
        .unwrap()
        .with_support_options(true);
    
    let result = client.get_file("test.txt").await;
    
    assert!(result.is_ok(), "Negotiated blocksize transfer should succeed");
    let data = result.unwrap();
    assert_eq!(data.len(), 2048);
    tracing::info!("Successfully negotiated and transferred with 1024-byte blocks");
}

/// Test 7: Blocksize negotiation failure (client requests unsupported size)
#[tokio::test]
async fn test_blocksize_negotiation_failure() {
    tracing::info!("Test: Blocksize negotiation failure");
    
    // Handler that refuses to negotiate unusual blocksize
    fn handler(_filename: &str, _block_size: u16) -> TftpResult<Vec<u8>> {
        Err(TftpError::protocol(
            aytftp::error_codes::OPTION_NEGOTIATION_FAILED,
            "Unsupported blocksize"
        ))
    }
    
    fn put_handler(_filename: &str, _data: &[u8], _block_size: u16) -> TftpResult<()> {
        Ok(())
    }
    
    let (addr, _handle, _shutdown_tx) = create_test_server(handler, put_handler).await;
    
    let mut client = TftpClient::new(addr)
        .with_block_size(10000)
        .unwrap()
        .with_support_options(true);
    
    let result = client.get_file("test.txt").await;
    
    assert!(result.is_err(), "Unsupported blocksize should fail");
    match result.unwrap_err() {
        TftpError::Protocol { code, .. } => {
            assert_eq!(code, aytftp::error_codes::OPTION_NEGOTIATION_FAILED);
            tracing::info!("Correctly rejected unsupported blocksize");
        }
        e => panic!("Expected OPTION_NEGOTIATION_FAILED error, got {:?}", e),
    }
}

/// Test 8: Large file with small blocksize (many blocks)
#[tokio::test]
async fn test_large_file_small_blocksize() {
    tracing::info!("Test: Large file with small blocksize");
    
    // Handler returns 10KB file with 64-byte blocks (157 blocks)
    fn handler(_filename: &str, block_size: u16) -> TftpResult<Vec<u8>> {
        assert_eq!(block_size, 64);
        Ok(vec![0xABu8; 10240]) // 10KB file
    }
    
    fn put_handler(_filename: &str, _data: &[u8], _block_size: u16) -> TftpResult<()> {
        Ok(())
    }
    
    let (addr, _handle, _shutdown_tx) = create_test_server(handler, put_handler).await;
    
    let mut client = TftpClient::new(addr)
        .with_block_size(64)
        .unwrap()
        .with_support_options(true);
    
    let result = client.get_file("large.txt").await;
    
    assert!(result.is_ok(), "Large file transfer should succeed");
    let data = result.unwrap();
    assert_eq!(data.len(), 10240);
    tracing::info!("Successfully transferred 10KB file with 64-byte blocks");
}

/// Test 9: Exact multiple of blocksize
#[tokio::test]
async fn test_exact_multiple_blocksize() {
    tracing::info!("Test: Exact multiple of blocksize");
    
    // Handler returns exactly 1024 bytes (2 blocks of 512)
    fn handler(_filename: &str, block_size: u16) -> TftpResult<Vec<u8>> {
        assert_eq!(block_size, 512);
        Ok(vec![0xCDu8; 1024])
    }
    
    fn put_handler(_filename: &str, _data: &[u8], _block_size: u16) -> TftpResult<()> {
        Ok(())
    }
    
    let (addr, _handle, _shutdown_tx) = create_test_server(handler, put_handler).await;
    
    let mut client = TftpClient::new(addr)
        .with_block_size(512)
        .unwrap()
        .with_support_options(true);
    
    let result = client.get_file("test.txt").await;
    
    assert!(result.is_ok(), "Exact multiple transfer should succeed");
    let data = result.unwrap();
    assert_eq!(data.len(), 1024);
    tracing::info!("Successfully transferred exact multiple of blocksize");
}

/// Test 10: One byte over blocksize multiple
#[tokio::test]
async fn test_one_byte_over_blocksize_multiple() {
    tracing::info!("Test: One byte over blocksize multiple");
    
    // Handler returns 1025 bytes (2 blocks of 512 + 1 byte)
    fn handler(_filename: &str, block_size: u16) -> TftpResult<Vec<u8>> {
        assert_eq!(block_size, 512);
        Ok(vec![0xEFu8; 1025])
    }
    
    fn put_handler(_filename: &str, _data: &[u8], _block_size: u16) -> TftpResult<()> {
        Ok(())
    }
    
    let (addr, _handle, _shutdown_tx) = create_test_server(handler, put_handler).await;
    
    let mut client = TftpClient::new(addr)
        .with_block_size(512)
        .unwrap()
        .with_support_options(true);
    
    let result = client.get_file("test.txt").await;
    
    assert!(result.is_ok(), "Transfer with extra byte should succeed");
    let data = result.unwrap();
    assert_eq!(data.len(), 1025);
    tracing::info!("Successfully transferred file with one extra byte");
}