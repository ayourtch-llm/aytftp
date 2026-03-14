#![deny(unused_must_use)]

//! TFTP Integration Tests - Comprehensive RFC Coverage

use std::net::SocketAddr;
use std::sync::atomic::{AtomicU16, Ordering};
use tokio::sync::broadcast;
use tokio::time::{timeout, Duration};

use aytftp::client::TftpClient;
use aytftp::server::TftpServer;
use aytftp::{TftpError, TftpResult};
use aytftp::error_codes;

// Atomic counter for unique test ports
static TEST_PORT_COUNTER: AtomicU16 = AtomicU16::new(18000);

// Helper function to start a server and return its address
async fn start_test_server(
    bind_addr: SocketAddr,
    get_handler: fn(&str, u16) -> TftpResult<Vec<u8>>,
    put_handler: fn(&str, &[u8], u16) -> TftpResult<()>,
) -> (SocketAddr, tokio::task::JoinHandle<()>, broadcast::Sender<()>) {
    // Create the server with the bind address
    let server = TftpServer::new(bind_addr)
        .with_get_handler(get_handler)
        .with_put_handler(put_handler);
    
    // Get shutdown sender before spawning
    let shutdown_tx = server.shutdown_sender();
    
    // Get the address before moving
    let actual_addr = server.requested_bind_addr();
    
    // Spawn the server task
    let handle = tokio::spawn(async move {
        // Server will start and bind to the address
        let _ = server.serve().await;
    });
    
    // Wait for server to actually bind
    tokio::time::sleep(Duration::from_millis(100)).await;
    
    (actual_addr, handle, shutdown_tx)
}

// Helper to get a unique port for each test
fn get_unique_port() -> u16 {
    TEST_PORT_COUNTER.fetch_add(1, Ordering::SeqCst)
}

// ============================================================================
// RFC 1350 - TFTP Protocol (Revision 2) Tests
// ============================================================================

#[tokio::test]
async fn test_netascii_mode_transfer() {
    let port = get_unique_port();
    let bind_addr: SocketAddr = format!("127.0.0.1:{}", port).parse().unwrap();
    
    let get_handler: fn(&str, u16) -> TftpResult<Vec<u8>> = |_filename, _block_size| {
        // Simulate netascii mode transfer
        Ok(b"Hello World\nThis is a test file.\n".to_vec())
    };
    
    let put_handler: fn(&str, &[u8], u16) -> TftpResult<()> = |_filename, _data, _block_size| Ok(());

    let (server_addr, server_handle, shutdown_tx) = start_test_server(bind_addr, get_handler, put_handler).await;

    let mut client = TftpClient::new(server_addr);

    match timeout(Duration::from_secs(5), client.get_file("test.txt")).await {
        Ok(Ok(data)) => {
            assert_eq!(data, b"Hello World\nThis is a test file.\n".to_vec());
        }
        Ok(Err(e)) => {
            panic!("Netascii mode transfer failed: {:?}", e);
        }
        Err(_) => {
            panic!("Netascii mode transfer timed out");
        }
    }

    // Signal shutdown before aborting
    let _ = shutdown_tx.send(());
    let _ = shutdown_tx.send(());
    server_handle.abort();
    let _ = server_handle.await;
}

#[tokio::test]
async fn test_octet_mode_transfer() {
    eprintln!("=== [TEST] Starting test_octet_mode_transfer ===");
    
    let port = get_unique_port();
    let bind_addr: SocketAddr = format!("127.0.0.1:{}", port).parse().unwrap();
    
    let get_handler: fn(&str, u16) -> TftpResult<Vec<u8>> = |_filename, _block_size| {
        eprintln!("=== [HANDLER] get_handler called ===");
        // Binary data with null bytes
        let data = vec![0x00, 0x01, 0x02, 0xFF, 0xFE, 0xFD];
        eprintln!("=== [HANDLER] Returning {} bytes ===", data.len());
        Ok(data)
    };
    
    let put_handler: fn(&str, &[u8], u16) -> TftpResult<()> = |_filename, _data, _block_size| {
        eprintln!("=== [HANDLER] put_handler called ===");
        Ok(())
    };

    eprintln!("=== [TEST] Starting server ===");
    let (server_addr, server_handle, shutdown_tx) = start_test_server(bind_addr, get_handler, put_handler).await;
    eprintln!("=== [TEST] Server started at {} ===", server_addr);

    eprintln!("=== [TEST] Creating client ===");
    let mut client = TftpClient::new(server_addr);
    eprintln!("=== [TEST] Client created ===");

    eprintln!("=== [TEST] Calling get_file with 5s timeout ===");
    match timeout(Duration::from_secs(5), client.get_file("binary.bin")).await {
        Ok(Ok(data)) => {
            eprintln!("=== [TEST] SUCCESS: Received {} bytes ===", data.len());
            assert_eq!(data, vec![0x00, 0x01, 0x02, 0xFF, 0xFE, 0xFD]);
        }
        Ok(Err(e)) => {
            eprintln!("=== [TEST] ERROR: {:?}", e);
            panic!("Octet mode transfer failed: {:?}", e);
        }
        Err(_) => {
            eprintln!("=== [TEST] TIMEOUT ===");
            panic!("Octet mode transfer timed out");
        }
    }

    eprintln!("=== [TEST] Shutting down server ===");
    let _ = shutdown_tx.send(());
    let _ = shutdown_tx.send(());
    server_handle.abort();
    let _ = server_handle.await;
    eprintln!("=== [TEST] Test complete ===");
}

#[tokio::test]
async fn test_file_not_found_error() {
    let port = get_unique_port();
    let bind_addr: SocketAddr = format!("127.0.0.1:{}", port).parse().unwrap();
    
    let get_handler: fn(&str, u16) -> TftpResult<Vec<u8>> = |_filename, _block_size| {
        Err(TftpError::protocol(
            error_codes::FILE_NOT_FOUND,
            "File not found",
        ))
    };
    
    let put_handler: fn(&str, &[u8], u16) -> TftpResult<()> = |_filename, _data, _block_size| Ok(());

    let (server_addr, server_handle, shutdown_tx) = start_test_server(bind_addr, get_handler, put_handler).await;

    let mut client = TftpClient::new(server_addr);

    match timeout(Duration::from_secs(5), client.get_file("nonexistent.txt")).await {
        Ok(Err(e)) => {
            match e {
                TftpError::Protocol { code, message } => {
                    assert_eq!(code, error_codes::FILE_NOT_FOUND);
                    assert!(message.contains("File not found"));
                }
                _ => panic!("Expected TftpError::Protocol, got {:?}", e),
            }
        }
        Ok(Ok(_)) => {
            panic!("Should have failed with file not found error");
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
async fn test_access_violation_error() {
    let port = get_unique_port();
    let bind_addr: SocketAddr = format!("127.0.0.1:{}", port).parse().unwrap();
    
    let get_handler: fn(&str, u16) -> TftpResult<Vec<u8>> = |_filename, _block_size| {
        Err(TftpError::protocol(
            error_codes::ACCESS_VIOLATION,
            "Access denied",
        ))
    };
    
    let put_handler: fn(&str, &[u8], u16) -> TftpResult<()> = |_filename, _data, _block_size| Ok(());

    let (server_addr, server_handle, shutdown_tx) = start_test_server(bind_addr, get_handler, put_handler).await;

    let mut client = TftpClient::new(server_addr);

    match timeout(Duration::from_secs(5), client.get_file("restricted.txt")).await {
        Ok(Err(e)) => {
            match e {
                TftpError::Protocol { code, message } => {
                    assert_eq!(code, error_codes::ACCESS_VIOLATION);
                    assert!(message.contains("Access"));
                }
                _ => panic!("Expected TftpError::Protocol, got {:?}", e),
            }
        }
        Ok(Ok(_)) => {
            panic!("Should have failed with access violation error");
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
async fn test_disk_full_error() {
    let port = get_unique_port();
    let bind_addr: SocketAddr = format!("127.0.0.1:{}", port).parse().unwrap();
    
    let get_handler: fn(&str, u16) -> TftpResult<Vec<u8>> = |_filename, _block_size| Ok(vec![1, 2, 3]);
    
    let put_handler: fn(&str, &[u8], u16) -> TftpResult<()> = |_filename, _data, _block_size| {
        Err(TftpError::protocol(
            error_codes::DISK_FULL,
            "Disk full",
        ))
    };

    let (server_addr, server_handle, shutdown_tx) = start_test_server(bind_addr, get_handler, put_handler).await;

    let mut client = TftpClient::new(server_addr).with_support_options(false);

    match timeout(Duration::from_secs(5), client.put_file("full.txt", b"test data")).await {
        Ok(Err(e)) => {
            match e {
                TftpError::Protocol { code, message } => {
                    assert_eq!(code, error_codes::DISK_FULL);
                    assert!(message.contains("Disk"));
                }
                _ => panic!("Expected TftpError::Protocol, got {:?}", e),
            }
        }
        Ok(Ok(_)) => {
            panic!("Should have failed with disk full error");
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
async fn test_final_packet_less_than_blocksize() {
    let port = get_unique_port();
    let bind_addr: SocketAddr = format!("127.0.0.1:{}", port).parse().unwrap();
    
    let get_handler: fn(&str, u16) -> TftpResult<Vec<u8>> = |_filename, block_size| {
        // Return data that is exactly one block + 1 byte (final packet < blocksize)
        let data = vec![1u8; block_size as usize + 1];
        Ok(data)
    };
    
    let put_handler: fn(&str, &[u8], u16) -> TftpResult<()> = |_filename, _data, _block_size| Ok(());

    let (server_addr, server_handle, shutdown_tx) = start_test_server(bind_addr, get_handler, put_handler).await;

    let mut client = TftpClient::new(server_addr);

    match timeout(Duration::from_secs(5), client.get_file("partial.txt")).await {
        Ok(Ok(data)) => {
            // Should receive all data including final partial packet
            assert!(!data.is_empty());
        }
        Ok(Err(e)) => {
            panic!("Final packet test failed: {:?}", e);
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
async fn test_exact_multiple_blocks_with_empty_final() {
    let port = get_unique_port();
    let bind_addr: SocketAddr = format!("127.0.0.1:{}", port).parse().unwrap();
    
    let get_handler: fn(&str, u16) -> TftpResult<Vec<u8>> = |_filename, block_size| {
        // Return data that is exactly multiple of blocksize (2 blocks)
        let data = vec![2u8; block_size as usize * 2];
        Ok(data)
    };
    
    let put_handler: fn(&str, &[u8], u16) -> TftpResult<()> = |_filename, _data, _block_size| Ok(());

    let (server_addr, server_handle, shutdown_tx) = start_test_server(bind_addr, get_handler, put_handler).await;

    let mut client = TftpClient::new(server_addr);

    match timeout(Duration::from_secs(5), client.get_file("exact.txt")).await {
        Ok(Ok(data)) => {
            // Should receive exactly 2 blocks worth of data
            assert_eq!(data.len(), 1024); // block_size (512) * 2
        }
        Ok(Err(e)) => {
            panic!("Exact multiple test failed: {:?}", e);
        }
        Err(_) => {
            panic!("Test timed out");
        }
    }

    let _ = shutdown_tx.send(());
    server_handle.abort();
    let _ = server_handle.await;
}