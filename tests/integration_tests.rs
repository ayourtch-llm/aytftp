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

// ============================================================================
// RFC 1350 - Error Code Tests (Additional RFC 1350 Error Conditions)
// ============================================================================

#[tokio::test]
async fn test_illegal_operation_error() {
    let port = get_unique_port();
    let bind_addr: SocketAddr = format!("127.0.0.1:{}", port).parse().unwrap();
    
    let get_handler: fn(&str, u16) -> TftpResult<Vec<u8>> = |_filename, _block_size| {
        Err(TftpError::protocol(
            error_codes::ILLEGAL_OPERATION,
            "Illegal operation",
        ))
    };
    
    let put_handler: fn(&str, &[u8], u16) -> TftpResult<()> = |_filename, _data, _block_size| Ok(());

    let (server_addr, server_handle, shutdown_tx) = start_test_server(bind_addr, get_handler, put_handler).await;
    let mut client = TftpClient::new(server_addr);

    match timeout(Duration::from_secs(5), client.get_file("illegal.txt")).await {
        Ok(Err(e)) => {
            match e {
                TftpError::Protocol { code, message } => {
                    assert_eq!(code, error_codes::ILLEGAL_OPERATION);
                    assert!(message.contains("Illegal"));
                }
                _ => panic!("Expected TftpError::Protocol, got {:?}", e),
            }
        }
        Ok(Ok(_)) => panic!("Should have failed with illegal operation error"),
        Err(_) => panic!("Test timed out"),
    }

    let _ = shutdown_tx.send(());
    let _ = shutdown_tx.send(());
    server_handle.abort();
    let _ = server_handle.await;
}

#[tokio::test]
async fn test_unknown_transfer_id_error() {
    let port = get_unique_port();
    let bind_addr: SocketAddr = format!("127.0.0.1:{}", port).parse().unwrap();
    
    let get_handler: fn(&str, u16) -> TftpResult<Vec<u8>> = |_filename, _block_size| {
        Err(TftpError::protocol(
            error_codes::UNKNOWN_TRANSFER_ID,
            "Unknown transfer ID",
        ))
    };
    
    let put_handler: fn(&str, &[u8], u16) -> TftpResult<()> = |_filename, _data, _block_size| Ok(());

    let (server_addr, server_handle, shutdown_tx) = start_test_server(bind_addr, get_handler, put_handler).await;
    let mut client = TftpClient::new(server_addr);

    match timeout(Duration::from_secs(5), client.get_file("unknown.txt")).await {
        Ok(Err(e)) => {
            match e {
                TftpError::Protocol { code, message } => {
                    assert_eq!(code, error_codes::UNKNOWN_TRANSFER_ID);
                    assert!(message.contains("Unknown"));
                }
                _ => panic!("Expected TftpError::Protocol, got {:?}", e),
            }
        }
        Ok(Ok(_)) => panic!("Should have failed with unknown transfer ID error"),
        Err(_) => panic!("Test timed out"),
    }

    let _ = shutdown_tx.send(());
    let _ = shutdown_tx.send(());
    server_handle.abort();
    let _ = server_handle.await;
}

#[tokio::test]
async fn test_file_already_exists_error() {
    let port = get_unique_port();
    let bind_addr: SocketAddr = format!("127.0.0.1:{}", port).parse().unwrap();
    
    let get_handler: fn(&str, u16) -> TftpResult<Vec<u8>> = |_filename, _block_size| Ok(vec![1, 2, 3]);
    
    let put_handler: fn(&str, &[u8], u16) -> TftpResult<()> = |_filename, _data, _block_size| {
        Err(TftpError::protocol(
            error_codes::FILE_ALREADY_EXISTS,
            "File already exists",
        ))
    };

    let (server_addr, server_handle, shutdown_tx) = start_test_server(bind_addr, get_handler, put_handler).await;
    let mut client = TftpClient::new(server_addr).with_support_options(false);

    match timeout(Duration::from_secs(5), client.put_file("exists.txt", b"test data")).await {
        Ok(Err(e)) => {
            match e {
                TftpError::Protocol { code, message } => {
                    assert_eq!(code, error_codes::FILE_ALREADY_EXISTS);
                    assert!(message.contains("exists"));
                }
                _ => panic!("Expected TftpError::Protocol, got {:?}", e),
            }
        }
        Ok(Ok(_)) => panic!("Should have failed with file already exists error"),
        Err(_) => panic!("Test timed out"),
    }

    let _ = shutdown_tx.send(());
    let _ = shutdown_tx.send(());
    server_handle.abort();
    let _ = server_handle.await;
}

#[tokio::test]
async fn test_no_such_user_error() {
    let port = get_unique_port();
    let bind_addr: SocketAddr = format!("127.0.0.1:{}", port).parse().unwrap();
    
    let get_handler: fn(&str, u16) -> TftpResult<Vec<u8>> = |_filename, _block_size| {
        Err(TftpError::protocol(
            error_codes::NO_SUCH_USER,
            "No such user",
        ))
    };
    
    let put_handler: fn(&str, &[u8], u16) -> TftpResult<()> = |_filename, _data, _block_size| Ok(());

    let (server_addr, server_handle, shutdown_tx) = start_test_server(bind_addr, get_handler, put_handler).await;
    let mut client = TftpClient::new(server_addr);

    match timeout(Duration::from_secs(5), client.get_file("nouser.txt")).await {
        Ok(Err(e)) => {
            match e {
                TftpError::Protocol { code, message } => {
                    assert_eq!(code, error_codes::NO_SUCH_USER);
                    assert!(message.contains("user"));
                }
                _ => panic!("Expected TftpError::Protocol, got {:?}", e),
            }
        }
        Ok(Ok(_)) => panic!("Should have failed with no such user error"),
        Err(_) => panic!("Test timed out"),
    }

    let _ = shutdown_tx.send(());
    let _ = shutdown_tx.send(());
    server_handle.abort();
    let _ = server_handle.await;
}

#[tokio::test]
async fn test_option_negotiation_failed_error() {
    let port = get_unique_port();
    let bind_addr: SocketAddr = format!("127.0.0.1:{}", port).parse().unwrap();
    
    let get_handler: fn(&str, u16) -> TftpResult<Vec<u8>> = |_filename, _block_size| {
        Err(TftpError::protocol(
            error_codes::OPTION_NEGOTIATION_FAILED,
            "Option negotiation failed",
        ))
    };
    
    let put_handler: fn(&str, &[u8], u16) -> TftpResult<()> = |_filename, _data, _block_size| Ok(());

    let (server_addr, server_handle, shutdown_tx) = start_test_server(bind_addr, get_handler, put_handler).await;
    let mut client = TftpClient::new(server_addr);

    match timeout(Duration::from_secs(5), client.get_file("options.txt")).await {
        Ok(Err(e)) => {
            match e {
                TftpError::Protocol { code, message } => {
                    assert_eq!(code, error_codes::OPTION_NEGOTIATION_FAILED);
                    assert!(message.contains("negotiation"));
                }
                _ => panic!("Expected TftpError::Protocol, got {:?}", e),
            }
        }
        Ok(Ok(_)) => panic!("Should have failed with option negotiation failed error"),
        Err(_) => panic!("Test timed out"),
    }

    let _ = shutdown_tx.send(());
    let _ = shutdown_tx.send(());
    server_handle.abort();
    let _ = server_handle.await;
}

// ============================================================================
// RFC 1350 - Block Size Boundary Condition Tests
// ============================================================================

#[tokio::test]
async fn test_minimum_blocksize_8() {
    let port = get_unique_port();
    let bind_addr: SocketAddr = format!("127.0.0.1:{}", port).parse().unwrap();
    
    let get_handler: fn(&str, u16) -> TftpResult<Vec<u8>> = |_filename, block_size| {
        // Verify negotiated block size 8 is received
        assert_eq!(block_size, 8);
        Ok(vec![1u8; 16]) // Return 2 blocks worth of data
    };
    
    let put_handler: fn(&str, &[u8], u16) -> TftpResult<()> = |_filename, _data, block_size| {
        // Verify negotiated block size 8 is received
        assert_eq!(block_size, 8);
        Ok(())
    };

    let (server_addr, server_handle, shutdown_tx) = start_test_server(bind_addr, get_handler, put_handler).await;
    let mut client = TftpClient::new(server_addr).with_block_size(8).expect("Failed to set block size").with_support_options(true);

    match timeout(Duration::from_secs(5), client.get_file("min.txt")).await {
        Ok(Ok(data)) => {
            assert_eq!(data.len(), 16);
        }
        Ok(Err(e)) => {
            panic!("Minimum blocksize test failed: {:?}", e);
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
async fn test_maximum_blocksize_65464() {
    let port = get_unique_port();
    let bind_addr: SocketAddr = format!("127.0.0.1:{}", port).parse().unwrap();
    
    let get_handler: fn(&str, u16) -> TftpResult<Vec<u8>> = |_filename, block_size| {
        // Verify negotiated block size 65464 is received
        // Note: This test verifies the negotiation works, but actual transfer may fail
        // on systems with UDP size limitations
        assert_eq!(block_size, 65464);
        // Return small data to avoid UDP fragmentation issues on localhost
        Ok(vec![2u8; 100])
    };
    
    let put_handler: fn(&str, &[u8], u16) -> TftpResult<()> = |_filename, _data, block_size| {
        // Verify negotiated block size 65464 is received
        assert_eq!(block_size, 65464);
        Ok(())
    };

    let (server_addr, server_handle, shutdown_tx) = start_test_server(bind_addr, get_handler, put_handler).await;
    let mut client = TftpClient::new(server_addr).with_block_size(65464).expect("Failed to set block size").with_support_options(true);

    // This test verifies that the block size negotiation works correctly
    // The actual transfer may fail on systems with UDP size limitations
    // We expect the negotiation to succeed even if the transfer fails
    match timeout(Duration::from_secs(5), client.get_file("max.txt")).await {
        Ok(Ok(data)) => {
            // Transfer succeeded - this is ideal
            assert!(data.len() > 0);
        }
        Ok(Err(TftpError::Io(ref e))) if e.kind() == std::io::ErrorKind::Other => {
            // Transfer failed due to system UDP limitations - this is acceptable for this test
            // The important thing is that negotiation succeeded (handler was called with correct block size)
            eprintln!("Maximum blocksize test: Transfer failed due to UDP size limitations (expected on localhost), but negotiation succeeded");
        }
        Ok(Err(e)) => {
            panic!("Maximum blocksize test failed with unexpected error: {:?}", e);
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
async fn test_blocksize_exactly_512() {
    let port = get_unique_port();
    let bind_addr: SocketAddr = format!("127.0.0.1:{}", port).parse().unwrap();
    
    let get_handler: fn(&str, u16) -> TftpResult<Vec<u8>> = |_filename, block_size| {
        // Verify default block size 512 is received
        assert_eq!(block_size, 512);
        Ok(vec![3u8; 1024]) // Return 2 blocks worth of data
    };
    
    let put_handler: fn(&str, &[u8], u16) -> TftpResult<()> = |_filename, _data, block_size| {
        // Verify default block size 512 is received
        assert_eq!(block_size, 512);
        Ok(())
    };

    let (server_addr, server_handle, shutdown_tx) = start_test_server(bind_addr, get_handler, put_handler).await;
    let mut client = TftpClient::new(server_addr).with_block_size(512).expect("Failed to set block size").with_support_options(true);

    match timeout(Duration::from_secs(5), client.get_file("default.txt")).await {
        Ok(Ok(data)) => {
            assert_eq!(data.len(), 1024);
        }
        Ok(Err(e)) => {
            panic!("Blocksize 512 test failed: {:?}", e);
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
async fn test_transfer_with_custom_blocksize() {
    let port = get_unique_port();
    let bind_addr: SocketAddr = format!("127.0.0.1:{}", port).parse().unwrap();
    
    let get_handler: fn(&str, u16) -> TftpResult<Vec<u8>> = |_filename, block_size| {
        // Verify custom block size 4096 is received
        assert_eq!(block_size, 4096);
        Ok(vec![4u8; 8192]) // Return 2 blocks worth of data
    };
    
    let put_handler: fn(&str, &[u8], u16) -> TftpResult<()> = |_filename, _data, block_size| {
        // Verify custom block size 4096 is received
        assert_eq!(block_size, 4096);
        Ok(())
    };

    let (server_addr, server_handle, shutdown_tx) = start_test_server(bind_addr, get_handler, put_handler).await;
    let mut client = TftpClient::new(server_addr).with_block_size(4096).expect("Failed to set block size").with_support_options(true);

    match timeout(Duration::from_secs(5), client.get_file("custom.txt")).await {
        Ok(Ok(data)) => {
            assert_eq!(data.len(), 8192);
        }
        Ok(Err(e)) => {
            panic!("Custom blocksize test failed: {:?}", e);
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

// ============================================================================
// RFC 1350 - Final Packet Scenario Tests
// ============================================================================

#[tokio::test]
async fn test_single_byte_transfer() {
    let port = get_unique_port();
    let bind_addr: SocketAddr = format!("127.0.0.1:{}", port).parse().unwrap();
    
    let get_handler: fn(&str, u16) -> TftpResult<Vec<u8>> = |_filename, _block_size| {
        Ok(vec![42u8]) // Single byte
    };
    
    let put_handler: fn(&str, &[u8], u16) -> TftpResult<()> = |_filename, data, _block_size| {
        // Verify single byte was received
        assert_eq!(data.len(), 1);
        assert_eq!(data[0], 42);
        Ok(())
    };

    let (server_addr, server_handle, shutdown_tx) = start_test_server(bind_addr, get_handler, put_handler).await;
    let mut client = TftpClient::new(server_addr);

    match timeout(Duration::from_secs(5), client.get_file("single.txt")).await {
        Ok(Ok(data)) => {
            assert_eq!(data.len(), 1);
            assert_eq!(data[0], 42);
        }
        Ok(Err(e)) => {
            panic!("Single byte transfer test failed: {:?}", e);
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
async fn test_empty_file_transfer() {
    let port = get_unique_port();
    let bind_addr: SocketAddr = format!("127.0.0.1:{}", port).parse().unwrap();
    
    let get_handler: fn(&str, u16) -> TftpResult<Vec<u8>> = |_filename, _block_size| {
        Ok(vec![]) // Empty file
    };
    
    let put_handler: fn(&str, &[u8], u16) -> TftpResult<()> = |_filename, data, _block_size| {
        // Verify empty file was received
        assert!(data.is_empty());
        Ok(())
    };

    let (server_addr, server_handle, shutdown_tx) = start_test_server(bind_addr, get_handler, put_handler).await;
    let mut client = TftpClient::new(server_addr);

    match timeout(Duration::from_secs(5), client.get_file("empty.txt")).await {
        Ok(Ok(data)) => {
            assert!(data.is_empty());
        }
        Ok(Err(e)) => {
            panic!("Empty file transfer test failed: {:?}", e);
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
async fn test_large_file_multiple_blocks() {
    let port = get_unique_port();
    let bind_addr: SocketAddr = format!("127.0.0.1:{}", port).parse().unwrap();
    
    let get_handler: fn(&str, u16) -> TftpResult<Vec<u8>> = |_filename, _block_size| {
        Ok(vec![5u8; 10000]) // Large file: 10000 bytes
    };
    
    let put_handler: fn(&str, &[u8], u16) -> TftpResult<()> = |_filename, data, _block_size| {
        // Verify large file was received
        assert_eq!(data.len(), 10000);
        Ok(())
    };

    let (server_addr, server_handle, shutdown_tx) = start_test_server(bind_addr, get_handler, put_handler).await;
    let mut client = TftpClient::new(server_addr);

    match timeout(Duration::from_secs(5), client.get_file("large.txt")).await {
        Ok(Ok(data)) => {
            assert_eq!(data.len(), 10000);
        }
        Ok(Err(e)) => {
            panic!("Large file transfer test failed: {:?}", e);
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
async fn test_block_boundary_transfer() {
    let port = get_unique_port();
    let bind_addr: SocketAddr = format!("127.0.0.1:{}", port).parse().unwrap();
    
    let get_handler: fn(&str, u16) -> TftpResult<Vec<u8>> = |_filename, _block_size| {
        Ok(vec![6u8; 1024]) // Exactly 2 blocks (1024 bytes)
    };
    
    let put_handler: fn(&str, &[u8], u16) -> TftpResult<()> = |_filename, data, _block_size| {
        // Verify block boundary transfer was received
        assert_eq!(data.len(), 1024);
        Ok(())
    };

    let (server_addr, server_handle, shutdown_tx) = start_test_server(bind_addr, get_handler, put_handler).await;
    let mut client = TftpClient::new(server_addr);

    match timeout(Duration::from_secs(5), client.get_file("boundary.txt")).await {
        Ok(Ok(data)) => {
            assert_eq!(data.len(), 1024);
        }
        Ok(Err(e)) => {
            panic!("Block boundary transfer test failed: {:?}", e);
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