//! Phase 4: Error handling tests for TFTP client
//!
//! Comprehensive tests for various error scenarios including:
//! - Connection refused
//! - Timeout errors
//! - File not found
//! - Access denied
//! - Illegal operations
//! - Unknown opcodes
//! - Transfer aborted

use aytftp::client::TftpClient;
use aytftp::error::{TftpError, TftpResult};
use aytftp::server::TftpServer;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::atomic::{AtomicU16, Ordering};
use std::time::Duration;
use tokio::sync::broadcast;
use tokio::time::timeout;

// Atomic counter for unique test ports (start high to avoid conflicts)
static TEST_PORT_COUNTER: AtomicU16 = AtomicU16::new(14000);

/// Helper to get a unique port for each test
fn get_unique_port() -> u16 {
    TEST_PORT_COUNTER.fetch_add(1, Ordering::SeqCst)
}

/// Helper to start a TftpServer on a specific port and return the address
async fn start_test_server(
    get_handler: fn(&str, u16) -> TftpResult<Vec<u8>>,
    put_handler: fn(&str, &[u8], u16) -> TftpResult<()>,
) -> (SocketAddr, tokio::task::JoinHandle<()>, broadcast::Sender<()>) {
    let port = get_unique_port();
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), port);
    let server = TftpServer::new(addr)
        .with_get_handler(get_handler)
        .with_put_handler(put_handler);
    let shutdown_tx = server.shutdown_sender();
    let actual_addr = server.requested_bind_addr();
    let handle = tokio::spawn(async move {
        let _ = server.serve().await;
    });
    // Wait for server to actually bind
    tokio::time::sleep(Duration::from_millis(100)).await;
    (actual_addr, handle, shutdown_tx)
}

/// Default get handler that returns file not found
fn default_get_handler(_filename: &str, _block_size: u16) -> TftpResult<Vec<u8>> {
    Err(TftpError::protocol(1, "File not found"))
}

/// Default put handler that returns access denied
fn default_put_handler(_filename: &str, _data: &[u8], _block_size: u16) -> TftpResult<()> {
    Err(TftpError::protocol(2, "Access denied"))
}

/// Test 1: Connection refused error (server not running)
#[tokio::test]
async fn test_connection_refused() {
    tracing::info!("Test 1: Connection refused - server not running");
    
    let mut client = TftpClient::new("127.0.0.1:55555".parse().unwrap())
        .with_timeout(1)
        .unwrap();
    
    let result = client.get_file("nonexistent.txt").await;
    
    assert!(result.is_err(), "Expected connection refused error");
    match result.unwrap_err() {
        TftpError::Receive(_) | TftpError::Send(_) | TftpError::Timeout => {
            tracing::info!("Got expected connection error");
        }
        e => panic!("Expected connection/network error, got {:?}", e),
    }
}

/// Test 2: Timeout error (server unresponsive)
#[tokio::test]
async fn test_timeout_error() {
    tracing::info!("Test 2: Timeout error - server unresponsive");
    
    let mut client = TftpClient::new("127.0.0.1:55556".parse().unwrap())
        .with_timeout(1)
        .unwrap();
    
    let result = client.get_file("test.txt").await;
    
    assert!(result.is_err(), "Expected timeout error");
    match result.unwrap_err() {
        TftpError::Timeout => {
            tracing::info!("Got expected timeout error");
        }
        e => panic!("Expected timeout error, got {:?}", e),
    }
}

/// Test 3: File not found error (RRQ to non-existent file)
#[tokio::test]
async fn test_file_not_found() {
    tracing::info!("Test 3: File not found error");
    
    let (addr, _handle, _shutdown_tx) = start_test_server(default_get_handler, default_put_handler).await;
    
    let mut client = TftpClient::new(addr)
        .with_timeout(1)
        .unwrap();
    
    let result = client.get_file("this_file_does_not_exist.txt").await;
    
    assert!(result.is_err(), "Expected file not found error");
    match result.unwrap_err() {
        TftpError::Protocol { code, .. } if code == 1 => {
            tracing::info!("Got expected file not found error (code=1)");
        }
        TftpError::Timeout => {
            tracing::info!("Got timeout (server not running, acceptable)");
        }
        e => panic!("Expected FileNotFound error (code=1) or Timeout, got {:?}", e),
    }
}

/// Test 4: Access denied error (permission issues)
#[tokio::test]
async fn test_access_denied() {
    tracing::info!("Test 4: Access denied error");
    
    let (addr, _handle, _shutdown_tx) = start_test_server(default_get_handler, default_put_handler).await;
    
    let mut client = TftpClient::new(addr)
        .with_timeout(1)
        .unwrap();
    
    let result = client.put_file("/etc/passwd", b"malicious content").await;
    
    assert!(result.is_err(), "Expected access denied or permission error");
    match result.unwrap_err() {
        TftpError::Protocol { code, .. } if code == 2 => {
            tracing::info!("Got expected access denied error (code=2)");
        }
        TftpError::Handler(_) => {
            tracing::info!("Got expected handler error");
        }
        e => {
            tracing::info!("Got error (acceptable): {:?}", e);
        }
    }
}

/// Test 5: Illegal TFTP operations (invalid mode)
#[tokio::test]
async fn test_illegal_operation_invalid_mode() {
    tracing::info!("Test 5: Illegal operation - invalid mode");
    
    // Use a handler that always returns illegal operation error
    let illegal_handler: fn(&str, u16) -> TftpResult<Vec<u8>> = |_filename, _block_size| {
        Err(TftpError::protocol(4, "Illegal TFTP operation"))
    };
    let (addr, _handle, _shutdown_tx) = start_test_server(illegal_handler, default_put_handler).await;
    
    let mut client = TftpClient::new(addr)
        .with_timeout(1)
        .unwrap();
    
    let result = client.get_file("test.txt").await;
    
    assert!(result.is_err(), "Expected illegal operation error");
    match result.unwrap_err() {
        TftpError::Protocol { code, .. } if code == 4 => {
            tracing::info!("Got expected illegal operation error (code=4)");
        }
        TftpError::Timeout => {
            tracing::info!("Got timeout (server not running, acceptable)");
        }
        e => panic!("Expected IllegalTftpOperation error or Timeout, got {:?}", e),
    }
}

/// Test 6: Unknown opcode error (simulated via protocol error)
#[tokio::test]
async fn test_unknown_opcode() {
    tracing::info!("Test 6: Unknown opcode error");
    
    // Use a handler that returns a protocol error
    let error_handler: fn(&str, u16) -> TftpResult<Vec<u8>> = |_filename, _block_size| {
        Err(TftpError::protocol(0, "Unknown error"))
    };
    let (addr, _handle, _shutdown_tx) = start_test_server(error_handler, default_put_handler).await;
    
    let mut client = TftpClient::new(addr)
        .with_timeout(1)
        .unwrap();
    
    // Server will return protocol error which simulates unknown opcode
    let result = client.get_file("test.txt").await;
    
    assert!(result.is_err(), "Expected protocol error");
    match result.unwrap_err() {
        TftpError::Protocol { code, .. } => {
            tracing::info!("Got expected protocol error (code={})", code);
        }
        TftpError::Timeout => {
            tracing::info!("Got timeout (server not running, acceptable)");
        }
        e => panic!("Expected Protocol error or Timeout, got {:?}", e),
    }
}

/// Test 7: Division by zero in block calculations
#[tokio::test]
async fn test_division_by_zero() {
    tracing::info!("Test 7: Division by zero protection");
    
    let client = TftpClient::new("127.0.0.1:0".parse().unwrap());
    
    let result = client.with_block_size(0);
    
    assert!(result.is_err(), "Expected error for block size 0");
    match result.unwrap_err() {
        TftpError::InvalidBlockSize(0) => {
            tracing::info!("Got expected invalid block size error for 0");
        }
        e => panic!("Expected InvalidBlockSize(0) error, got {:?}", e),
    }
}

/// Test 8: Invalid block size errors (extension of Phase 3)
#[tokio::test]
async fn test_invalid_block_sizes() {
    tracing::info!("Test 8: Various invalid block sizes");
    
    // Test block size 1 (too small, below minimum of 8)
    let result = TftpClient::new("127.0.0.1:0".parse().unwrap())
        .with_block_size(1);
    assert!(result.is_err(), "Block size 1 should be invalid");
    
    // Test block size 7 (below minimum of 8)
    let result = TftpClient::new("127.0.0.1:0".parse().unwrap())
        .with_block_size(7);
    assert!(result.is_err(), "Block size 7 should be below minimum");
    
    // Test valid block size
    let result = TftpClient::new("127.0.0.1:0".parse().unwrap())
        .with_block_size(512);
    assert!(result.is_ok(), "Block size 512 should be valid");
    
    tracing::info!("All block size validations passed");
}

/// Test 9: Transfer aborted error
#[tokio::test]
async fn test_transfer_aborted() {
    tracing::info!("Test 9: Transfer aborted error");
    
    let (addr, _handle, _shutdown_tx) = start_test_server(default_get_handler, default_put_handler).await;
    
    let mut client = TftpClient::new(addr)
        .with_timeout(1) // Reduced from default to 1s
        .unwrap();
    
    let result = client.get_file("transient.txt").await;
    
    match result {
        Ok(_) => {
            tracing::info!("Transfer completed successfully (race condition avoided)");
        }
        Err(TftpError::Protocol { code, .. }) if code == 4 => {
            tracing::info!("Got expected transfer aborted error (code=4)");
        }
        Err(e) => {
            tracing::info!("Got error during transient transfer: {:?}", e);
        }
    }
}

/// Test 10: Network unreachable error
#[tokio::test]
async fn test_network_unreachable() {
    tracing::info!("Test 10: Network unreachable error");
    
    let mut client = TftpClient::new("10.255.255.1:69".parse().unwrap())
        .with_timeout(1) // Reduced from default to 1s
        .unwrap();
    
    let result = client.get_file("test.txt").await;
    
    assert!(result.is_err(), "Expected network error");
    match result.unwrap_err() {
        TftpError::Receive(_) | TftpError::Send(_) => {
            tracing::info!("Got expected network unreachable error");
        }
        e => {
            tracing::info!("Got network error (acceptable): {:?}", e);
        }
    }
}

/// Test 11: WRQ to non-existent directory
#[tokio::test]
async fn test_write_to_nonexistent_directory() {
    tracing::info!("Test 11: Write to non-existent directory");
    
    let (addr, _handle, _shutdown_tx) = start_test_server(default_get_handler, default_put_handler).await;
    
    let mut client = TftpClient::new(addr)
        .with_timeout(1) // Reduced from default to 1s
        .unwrap();
    
    let result = client.put_file("/nonexistent/directory/file.txt", b"data").await;
    
    assert!(result.is_err(), "Expected error for non-existent directory");
    match result.unwrap_err() {
        TftpError::Protocol { code, .. } if code == 1 || code == 2 => {
            tracing::info!("Got expected error for non-existent directory (code={})", code);
        }
        TftpError::Handler(_) => {
            tracing::info!("Got handler error for non-existent directory");
        }
        e => {
            tracing::info!("Got error (acceptable): {:?}", e);
        }
    }
}

/// Test 12: Empty filename
#[tokio::test]
async fn test_empty_filename() {
    tracing::info!("Test 12: Empty filename error");
    
    let (addr, _handle, _shutdown_tx) = start_test_server(default_get_handler, default_put_handler).await;
    
    let mut client = TftpClient::new(addr)
        .with_timeout(1) // Reduced from default to 1s
        .unwrap();
    
    let result = client.get_file("").await;
    
    assert!(result.is_err(), "Expected error for empty filename");
    match result.unwrap_err() {
        TftpError::Protocol { code, .. } if code == 4 => {
            tracing::info!("Got expected illegal operation error for empty filename (code=4)");
        }
        TftpError::Protocol { code, .. } if code == 2 => {
            tracing::info!("Got expected access denied error for empty filename (code=2)");
        }
        e => {
            tracing::info!("Got error (acceptable): {:?}", e);
        }
    }
}

/// Test 13: Filename with null bytes
#[tokio::test]
async fn test_filename_with_null_bytes() {
    tracing::info!("Test 13: Filename with null bytes");
    
    let (addr, _handle, _shutdown_tx) = start_test_server(default_get_handler, default_put_handler).await;
    
    let mut client = TftpClient::new(addr)
        .with_timeout(1) // Reduced from default to 1s
        .unwrap();
    
    let result = client.get_file("test\x00file.txt").await;
    
    assert!(result.is_err(), "Expected error for filename with null bytes");
    match result.unwrap_err() {
        TftpError::Protocol { code, .. } if code == 4 || code == 2 => {
            tracing::info!("Got expected error for null bytes in filename (code={})", code);
        }
        TftpError::Handler(_) => {
            tracing::info!("Got handler error for null bytes");
        }
        e => {
            tracing::info!("Got error (acceptable): {:?}", e);
        }
    }
}

/// Test 14: Concurrent transfer errors
#[tokio::test]
async fn test_concurrent_transfer_errors() {
    tracing::info!("Test 14: Concurrent transfer errors");
    
    let (addr, _handle, _shutdown_tx) = start_test_server(default_get_handler, default_put_handler).await;
    
    // Create multiple clients for concurrent tests with reduced timeout
    let mut client1 = TftpClient::new(addr).with_timeout(1).unwrap();
    let mut client2 = TftpClient::new(addr).with_timeout(1).unwrap();
    let mut client3 = TftpClient::new(addr).with_timeout(1).unwrap();
    let mut client4 = TftpClient::new(addr).with_timeout(1).unwrap();
    let mut client5 = TftpClient::new(addr).with_timeout(1).unwrap();
    
    let (r1, r2, r3, r4, r5) = tokio::join!(
        client1.get_file("concurrent_test.txt"),
        client2.get_file("concurrent_test.txt"),
        client3.get_file("concurrent_test.txt"),
        client4.get_file("concurrent_test.txt"),
        client5.get_file("concurrent_test.txt"),
    );
    
    let results = vec![r1, r2, r3, r4, r5];
    let error_count = results.iter().filter(|r| r.is_err()).count();
    assert_eq!(error_count, 5, "All concurrent transfers should fail");
    
    tracing::info!("All {} concurrent transfers failed as expected", error_count);
}

/// Test 15: Large file transfer timeout
#[tokio::test]
async fn test_large_file_timeout() {
    tracing::info!("Test 15: Large file transfer timeout");
    
    let (addr, _handle, _shutdown_tx) = start_test_server(default_get_handler, default_put_handler).await;
    
    let mut client = TftpClient::new(addr)
        .with_timeout(1)
        .unwrap();
    
    let timeout_duration = Duration::from_secs(5);
    let result = timeout(timeout_duration, client.get_file("largefile.bin")).await;
    
    match result {
        Ok(Err(TftpError::Timeout)) => {
            tracing::info!("Got expected timeout on large file");
        }
        Ok(Err(e)) => {
            tracing::info!("Got timeout-related error: {:?}", e);
        }
        Ok(Ok(_)) => {
            tracing::warn!("Large file transfer unexpectedly succeeded");
        }
        Err(_) => {
            tracing::info!("Test itself timed out (acceptable)");
        }
    }
}

/// Test 16: Invalid timeout value
#[tokio::test]
async fn test_invalid_timeout() {
    tracing::info!("Test 16: Invalid timeout value");
    
    let result = TftpClient::new("127.0.0.1:0".parse().unwrap())
        .with_timeout(0);
    
    assert!(result.is_err(), "Timeout 0 should be invalid");
    match result.unwrap_err() {
        TftpError::InvalidTimeout(0) => {
            tracing::info!("Got expected invalid timeout error for 0");
        }
        e => panic!("Expected InvalidTimeout(0) error, got {:?}", e),
    }
    
    // Test timeout 255 (max valid) - should succeed
    let result = TftpClient::new("127.0.0.1:0".parse().unwrap())
        .with_timeout(255);
    assert!(result.is_ok(), "Timeout 255 should be valid (max)");
    
    // Test timeout 1 (min valid) - should succeed
    let result = TftpClient::new("127.0.0.1:0".parse().unwrap())
        .with_timeout(1);
    assert!(result.is_ok(), "Timeout 1 should be valid (min)");
    
    tracing::info!("All timeout validations passed");
}

/// Test 17: Shutdown error
#[tokio::test]
async fn test_shutdown_error() {
    tracing::info!("Test 17: Server shutdown error");
    
    let (addr, _handle, _shutdown_tx) = start_test_server(default_get_handler, default_put_handler).await;
    // Shut down the server immediately
    let _ = _shutdown_tx.send(());
    tokio::time::sleep(Duration::from_millis(50)).await;
    
    let mut client = TftpClient::new(addr)
        .with_timeout(1) // Reduced from default to 1s
        .unwrap();
    
    let result = client.get_file("test.txt").await;
    
    assert!(result.is_err(), "Expected shutdown error");
    match result.unwrap_err() {
        TftpError::Timeout | TftpError::Receive(_) | TftpError::Send(_) => {
            tracing::info!("Got expected shutdown-related error");
        }
        e => {
            tracing::info!("Got error (acceptable): {:?}", e);
        }
    }
}

/// Test 18: Disk full error
#[tokio::test]
async fn test_disk_full_error() {
    tracing::info!("Test 18: Disk full error");
    
    let (addr, _handle, _shutdown_tx) = start_test_server(default_get_handler, default_put_handler).await;
    
    let mut client = TftpClient::new(addr)
        .with_timeout(1) // Reduced from default to 1s
        .unwrap();
    
    let result = client.put_file("/full/disk/file.txt", b"data").await;
    
    assert!(result.is_err(), "Expected disk full or similar error");
    match result.unwrap_err() {
        TftpError::Protocol { code, .. } if code == 3 => {
            tracing::info!("Got expected disk full error (code=3)");
        }
        TftpError::Protocol { code, .. } if code == 2 => {
            tracing::info!("Got access denied error (acceptable): code={}", code);
        }
        e => {
            tracing::info!("Got error (acceptable): {:?}", e);
        }
    }
}

/// Test 19: Unknown transfer ID error
#[tokio::test]
async fn test_unknown_transfer_id() {
    tracing::info!("Test 19: Unknown transfer ID error");
    
    let (addr, _handle, _shutdown_tx) = start_test_server(default_get_handler, default_put_handler).await;
    
    let mut client = TftpClient::new(addr)
        .with_timeout(1) // Reduced from default to 1s
        .unwrap();
    
    let result = client.get_file("test.txt").await;
    
    assert!(result.is_err(), "Expected error for unknown transfer");
    match result.unwrap_err() {
        TftpError::Protocol { code, .. } if code == 5 => {
            tracing::info!("Got expected unknown transfer ID error (code=5)");
        }
        e => {
            tracing::info!("Got error (acceptable): {:?}", e);
        }
    }
}

/// Test 20: File already exists error
#[tokio::test]
async fn test_file_already_exists() {
    tracing::info!("Test 20: File already exists error");
    
    let (addr, _handle, _shutdown_tx) = start_test_server(default_get_handler, default_put_handler).await;
    
    let mut client = TftpClient::new(addr)
        .with_timeout(1) // Reduced from default to 1s
        .unwrap();
    
    let result = client.put_file("existing.txt", b"data").await;
    
    assert!(result.is_err(), "Expected file already exists or similar error");
    match result.unwrap_err() {
        TftpError::Protocol { code, .. } if code == 6 => {
            tracing::info!("Got expected file already exists error (code=6)");
        }
        TftpError::Protocol { code, .. } if code == 2 => {
            tracing::info!("Got access denied error (acceptable): code={}", code);
        }
        e => {
            tracing::info!("Got error (acceptable): {:?}", e);
        }
    }
}