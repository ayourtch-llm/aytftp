/// Phase 3: RFC 2348 Blocksize Option Tests
/// Comprehensive tests for TFTP blocksize option validation and usage

use std::net::SocketAddr;
use std::time::Duration;
use tokio::sync::broadcast;
use tokio::time::timeout;

use aytftp::client::TftpClient;
use aytftp::server::TftpServer;
use aytftp::{TftpError, TftpResult};
use aytftp::error_codes;

/// Helper to get a unique port for testing
fn get_unique_port() -> u16 {
    use std::net::TcpListener;
    TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port()
}

/// Start a test TFTP server with custom handlers
async fn start_test_server(
    bind_addr: SocketAddr,
    get_handler: fn(&str, u16) -> TftpResult<Vec<u8>>,
    put_handler: fn(&str, &[u8], u16) -> TftpResult<()>,
) -> (SocketAddr, tokio::task::JoinHandle<()>, broadcast::Sender<()>) {
    let server = TftpServer::new(bind_addr)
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

// ============================================================================
// Task 3.1: Blocksize Validation
// ============================================================================

#[tokio::test]
async fn test_blocksize_below_minimum() {
    let result = TftpClient::new("127.0.0.1:0".parse().unwrap())
        .with_block_size(7);
    
    assert!(result.is_err());
    match result.unwrap_err() {
        TftpError::InvalidBlockSize(7) => {},
        _ => panic!("Expected InvalidBlockSize error"),
    }
}

#[tokio::test]
async fn test_blocksize_above_maximum() {
    let result = TftpClient::new("127.0.0.1:0".parse().unwrap())
        .with_block_size(65465);
    
    assert!(result.is_err());
    match result.unwrap_err() {
        TftpError::InvalidBlockSize(65465) => {},
        _ => panic!("Expected InvalidBlockSize error"),
    }
}

#[tokio::test]
async fn test_blocksize_with_netascii_mode() {
    let port = get_unique_port();
    let bind_addr: SocketAddr = format!("127.0.0.1:{}", port).parse().unwrap();
    
    let get_handler: fn(&str, u16) -> TftpResult<Vec<u8>> = |_filename, block_size| {
        assert_eq!(block_size, 1024);
        Ok(b"Line 1\r\nLine 2\r\n".to_vec())
    };
    
    let put_handler: fn(&str, &[u8], u16) -> TftpResult<()> = |_filename, _data, _block_size| Ok(());

    let (server_addr, server_handle, shutdown_tx) = start_test_server(bind_addr, get_handler, put_handler).await;

    let mut client = TftpClient::new(server_addr)
        .with_block_size(1024)
        .unwrap()
        .with_mode("netascii")
        .unwrap()
        .with_support_options(true);

    match timeout(Duration::from_secs(5), client.get_file("netascii-bs.txt")).await {
        Ok(Ok(data)) => {
            assert_eq!(data, b"Line 1\r\nLine 2\r\n".to_vec());
        }
        Ok(Err(e)) => {
            panic!("Blocksize with netascii failed: {:?}", e);
        }
        Err(_) => {
            panic!("Test timed out");
        }
    }

    let _ = shutdown_tx.send(());
    let _ = shutdown_tx.send(());
    server_handle.abort();
    let _ = server_handle.await;
}

#[tokio::test]
async fn test_blocksize_with_octet_mode() {
    let port = get_unique_port();
    let bind_addr: SocketAddr = format!("127.0.0.1:{}", port).parse().unwrap();
    
    let get_handler: fn(&str, u16) -> TftpResult<Vec<u8>> = |_filename, block_size| {
        assert_eq!(block_size, 2048);
        Ok(vec![0x00, 0xFF, 0xAA, 0xBB; 2048])
    };
    
    let put_handler: fn(&str, &[u8], u16) -> TftpResult<()> = |_filename, _data, _block_size| Ok(());

    let (server_addr, server_handle, shutdown_tx) = start_test_server(bind_addr, get_handler, put_handler).await;

    let mut client = TftpClient::new(server_addr)
        .with_block_size(2048)
        .unwrap()
        .with_mode("octet")
        .unwrap()
        .with_support_options(true);

    match timeout(Duration::from_secs(5), client.get_file("octet-bs.bin")).await {
        Ok(Ok(data)) => {
            assert_eq!(data.len(), 2048);
        }
        Ok(Err(e)) => {
            panic!("Blocksize with octet failed: {:?}", e);
        }
        Err(_) => {
            panic!("Test timed out");
        }
    }

    let _ = shutdown_tx.send(());
    let _ = shutdown_tx.send(());
    server_handle.abort();
    let _ = server_handle.await;
}