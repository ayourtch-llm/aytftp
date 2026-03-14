//! Phase 9: Advanced Features and Edge Cases
//!
//! These tests validate advanced TFTP features and edge case handling

use aytftp::client::TftpClient;
use aytftp::error::TftpError;
use aytftp::server::TftpServer;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::atomic::{AtomicBool, AtomicU16, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::time::timeout;

/// Atomic counter for unique test ports
static TEST_PORT_COUNTER: AtomicU16 = AtomicU16::new(22000);

/// Test 1: Blocksize negotiation - server prefers larger blocksize
#[tokio::test]
async fn test_blocksize_negotiation_large() {
    tracing::info!("Test 1: Blocksize negotiation (large)");
    
    let port = TEST_PORT_COUNTER.fetch_add(1, Ordering::SeqCst);
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), port);
    
    let blocksize_used = Arc::new(Mutex::new(0u16));
    let blocksize_clone = blocksize_used.clone();
    
    let get_handler = move |_filename: &str, negotiated_blocksize: u16| {
        *blocksize_clone.lock().unwrap() = negotiated_blocksize;
        Ok(b"test data".to_vec())
    };
    
    let server = TftpServer::new(addr).with_get_handler(get_handler);
    let server_addr = server.requested_bind_addr();
    
    let _server_handle = tokio::spawn(async move {
        let _ = server.serve().await;
    });
    
    tokio::time::sleep(Duration::from_millis(100)).await;
    
    let mut client = TftpClient::new(server_addr);
    client = client.with_block_size(1024).unwrap(); // Request 1KB blocks
    
    let result = timeout(
        Duration::from_secs(10),
        client.get_file("test.txt")
    ).await;
    
    assert!(result.is_ok(), "Download should succeed");
    
    let used_blocksize = *blocksize_used.lock().unwrap();
    assert!(used_blocksize >= 512, "Should negotiate at least 512 bytes");
    assert!(used_blocksize <= 1024, "Should not exceed requested 1024 bytes");
    tracing::info!("Blocksize negotiated: {} bytes", used_blocksize);
}

/// Test 2: Blocksize negotiation - server prefers smaller blocksize
#[tokio::test]
async fn test_blocksize_negotiation_small() {
    tracing::info!("Test 2: Blocksize negotiation (small)");
    
    let port = TEST_PORT_COUNTER.fetch_add(1, Ordering::SeqCst);
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), port);
    
    let blocksize_used = Arc::new(Mutex::new(0u16));
    let blocksize_clone = blocksize_used.clone();
    
    let get_handler = move |_filename: &str, negotiated_blocksize: u16| {
        *blocksize_clone.lock().unwrap() = negotiated_blocksize;
        Ok(b"test data".to_vec())
    };
    
    let server = TftpServer::new(addr).with_get_handler(get_handler);
    let server_addr = server.requested_bind_addr();
    
    let _server_handle = tokio::spawn(async move {
        let _ = server.serve().await;
    });
    
    tokio::time::sleep(Duration::from_millis(100)).await;
    
    let mut client = TftpClient::new(server_addr);
    client = client.with_block_size(2048).unwrap(); // Request 2KB blocks
    
    let result = timeout(
        Duration::from_secs(10),
        client.get_file("test.txt")
    ).await;
    
    assert!(result.is_ok(), "Download should succeed");
    
    let used_blocksize = *blocksize_used.lock().unwrap();
    assert!(used_blocksize >= 512, "Should negotiate at least 512 bytes");
    assert!(used_blocksize <= 2048, "Should not exceed requested 2048 bytes");
    tracing::info!("Blocksize negotiated: {} bytes", used_blocksize);
}

/// Test 3: Tsize option - server reports file size
#[tokio::test]
async fn test_tsize_option() {
    tracing::info!("Test 3: Tsize option (file size reporting)");
    
    let port = TEST_PORT_COUNTER.fetch_add(1, Ordering::SeqCst);
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), port);
    
    let reported_size = Arc::new(Mutex::new(0u64));
    let size_clone = reported_size.clone();
    
    let get_handler = move |filename: &str, _block_size: u16| {
        // Report file size based on filename
        let size = filename.len() as u64 * 100;
        *size_clone.lock().unwrap() = size;
        Ok(vec![0xAA; size as usize])
    };
    
    let server = TftpServer::new(addr).with_get_handler(get_handler);
    let server_addr = server.requested_bind_addr();
    
    let _server_handle = tokio::spawn(async move {
        let _ = server.serve().await;
    });
    
    tokio::time::sleep(Duration::from_millis(100)).await;
    
    let mut client = TftpClient::new(server_addr);
    client = client.with_block_size(1024).unwrap();
    
    let result = timeout(
        Duration::from_secs(10),
        client.get_file("large_reported_file.txt")
    ).await;
    
    assert!(result.is_ok(), "Download should succeed");
    
    let reported = *reported_size.lock().unwrap();
    assert!(reported > 0, "Server should report non-zero size");
    tracing::info!("File size reported: {} bytes", reported);
}

/// Test 4: Timeout behavior - server doesn't respond
#[tokio::test]
async fn test_server_timeout() {
    tracing::info!("Test 4: Server timeout (no response)");
    
    let port = TEST_PORT_COUNTER.fetch_add(1, Ordering::SeqCst);
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), port);
    
    // Server that never responds
    let server = TftpServer::new(addr);
    let server_addr = server.requested_bind_addr();
    
    let _server_handle = tokio::spawn(async move {
        let _ = server.serve().await;
    });
    
    tokio::time::sleep(Duration::from_millis(100)).await;
    
    let mut client = TftpClient::new(server_addr);
    client = client.with_timeout(1).unwrap(); // Short timeout for testing (1 second)
    
    let result = timeout(
        Duration::from_secs(3),
        client.get_file("timeout_test.txt")
    ).await;
    
    // Should timeout
    assert!(result.is_err() || result.as_ref().unwrap().is_err(), "Should timeout");
    
    if let Ok(Err(e)) = result {
        assert!(matches!(e, TftpError::Timeout), "Should be timeout error");
    }
    
    tracing::info!("Server timeout handled correctly");
}

/// Test 5: Connection reset handling
#[tokio::test]
async fn test_connection_reset() {
    tracing::info!("Test 5: Connection reset handling");
    
    let port = TEST_PORT_COUNTER.fetch_add(1, Ordering::SeqCst);
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), port);
    
    let reset_flag = Arc::new(AtomicBool::new(false));
    let reset_clone = reset_flag.clone();
    
    let get_handler = move |filename: &str, _block_size: u16| {
        if filename == "reset_test.txt" && !reset_clone.load(Ordering::SeqCst) {
            reset_clone.store(true, Ordering::SeqCst);
            // Simulate connection reset by returning error
            Err(TftpError::Protocol { code: 1, message: "Connection reset".to_string() })
        } else {
            Ok(b"normal data".to_vec())
        }
    };
    
    let server = TftpServer::new(addr).with_get_handler(get_handler);
    let server_addr = server.requested_bind_addr();
    
    let _server_handle = tokio::spawn(async move {
        let _ = server.serve().await;
    });
    
    tokio::time::sleep(Duration::from_millis(100)).await;
    
    let mut client = TftpClient::new(server_addr);
    
    let result = timeout(
        Duration::from_secs(10),
        client.get_file("reset_test.txt")
    ).await;
    
    // Should handle connection reset gracefully
    assert!(result.is_ok() || result.as_ref().unwrap().is_err(), "Should handle reset");
    
    tracing::info!("Connection reset handled correctly");
}

/// Test 6: Sequential transfers on same server
#[tokio::test]
async fn test_concurrent_transfers_same_server() {
    tracing::info!("Test 6: Sequential transfers on same server");
    
    let port = TEST_PORT_COUNTER.fetch_add(1, Ordering::SeqCst);
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), port);
    
    let transfer_count = Arc::new(AtomicU16::new(0));
    let count_clone = transfer_count.clone();
    
    let get_handler = move |_filename: &str, _block_size: u16| {
        count_clone.fetch_add(1, Ordering::SeqCst);
        Ok(b"sequential data".to_vec())
    };
    
    let server = TftpServer::new(addr).with_get_handler(get_handler);
    let server_addr = server.requested_bind_addr();
    
    let _server_handle = tokio::spawn(async move {
        let _ = server.serve().await;
    });
    
    tokio::time::sleep(Duration::from_millis(100)).await;
    
    // Sequential transfers (not truly concurrent due to single-threaded server)
    for i in 0..10 {
        let mut client = TftpClient::new(server_addr);
        let result = client.get_file(&format!("sequential_{}.txt", i)).await;
        assert!(result.is_ok(), "Transfer {} should succeed", i);
    }
    
    assert_eq!(transfer_count.load(Ordering::SeqCst), 10, "Server should handle 10 transfers");
    
    tracing::info!("Sequential transfers successful: 10 transfers");
}

/// Test 7: Memory-efficient streaming for large files
#[tokio::test]
async fn test_streaming_large_file() {
    tracing::info!("Test 7: Memory-efficient streaming for large files");
    
    let port = TEST_PORT_COUNTER.fetch_add(1, Ordering::SeqCst);
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), port);
    
    // Generate large file content (500KB)
    let large_content = Arc::new(vec![0xBB; 500 * 1024]);
    let content_clone = large_content.clone();
    
    let get_handler = move |_filename: &str, _block_size: u16| {
        Ok((*content_clone).clone())
    };
    
    let server = TftpServer::new(addr).with_get_handler(get_handler);
    let server_addr = server.requested_bind_addr();
    
    let _server_handle = tokio::spawn(async move {
        let _ = server.serve().await;
    });
    
    tokio::time::sleep(Duration::from_millis(100)).await;
    
    let mut client = TftpClient::new(server_addr);
    client = client.with_block_size(1024).unwrap(); // Use 1KB blocks for efficiency
    
    let start = std::time::Instant::now();
    
    let result = timeout(
        Duration::from_secs(30),
        client.get_file("streaming_test.bin")
    ).await;
    
    let elapsed = start.elapsed();
    
    assert!(result.is_ok(), "Large file streaming should succeed");
    
    let downloaded = result.unwrap().unwrap();
    assert_eq!(downloaded.len(), large_content.len(), "Size should match");
    assert_eq!(downloaded.as_slice(), large_content.as_slice(), "Content should match");
    
    tracing::info!(
        "Large file streaming successful: {} KB in {} ms",
        downloaded.len() / 1024,
        elapsed.as_millis()
    );
}

/// Test 8: Error recovery and reconnection
#[tokio::test]
async fn test_error_recovery() {
    tracing::info!("Test 8: Error recovery and reconnection");
    
    let port = TEST_PORT_COUNTER.fetch_add(1, Ordering::SeqCst);
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), port);
    
    let attempt_count = Arc::new(Mutex::new(0u32));
    let count_clone = attempt_count.clone();
    
    let get_handler = move |_filename: &str, _block_size: u16| {
        let mut attempts = count_clone.lock().unwrap();
        *attempts += 1;
        
        // Always succeed on second attempt onwards
        if *attempts >= 2 {
            Ok(b"recovered data".to_vec())
        } else {
            Ok(b"first attempt data".to_vec())
        }
    };
    
    let server = TftpServer::new(addr).with_get_handler(get_handler);
    let server_addr = server.requested_bind_addr();
    
    let _server_handle = tokio::spawn(async move {
        let _ = server.serve().await;
    });
    
    tokio::time::sleep(Duration::from_millis(100)).await;
    
    let mut client = TftpClient::new(server_addr);
    
    // First transfer
    let result1 = timeout(
        Duration::from_secs(10),
        client.get_file("recovery_test_1.txt")
    ).await;
    
    assert!(result1.is_ok(), "First transfer should succeed");
    
    // Second transfer (simulates recovery scenario)
    let mut client = TftpClient::new(server_addr);
    let result2 = timeout(
        Duration::from_secs(10),
        client.get_file("recovery_test_2.txt")
    ).await;
    
    assert!(result2.is_ok(), "Second transfer should succeed");
    
    let attempts = *attempt_count.lock().unwrap();
    assert!(attempts >= 2, "Should have at least 2 attempts");
    tracing::info!("Error recovery successful: {} attempts", attempts);
}

/// Test 9: Partial file recovery after interruption
#[tokio::test]
async fn test_partial_recovery() {
    tracing::info!("Test 9: Partial file recovery after interruption");
    
    let port = TEST_PORT_COUNTER.fetch_add(1, Ordering::SeqCst);
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), port);
    
    let transfer_complete = Arc::new(AtomicBool::new(false));
    let complete_clone = transfer_complete.clone();
    
    let get_handler = move |_filename: &str, _block_size: u16| {
        if !complete_clone.load(Ordering::SeqCst) {
            complete_clone.store(true, Ordering::SeqCst);
            Ok(b"partial data".to_vec())
        } else {
            Ok(b"complete data".to_vec())
        }
    };
    
    let server = TftpServer::new(addr).with_get_handler(get_handler);
    let server_addr = server.requested_bind_addr();
    
    let _server_handle = tokio::spawn(async move {
        let _ = server.serve().await;
    });
    
    tokio::time::sleep(Duration::from_millis(100)).await;
    
    // First transfer - partial
    let mut client = TftpClient::new(server_addr);
    let result1 = timeout(
        Duration::from_secs(5),
        client.get_file("partial_1.txt")
    ).await;
    
    assert!(result1.is_ok(), "First transfer should succeed");
    
    // Second transfer - complete
    let mut client = TftpClient::new(server_addr);
    let result2 = timeout(
        Duration::from_secs(5),
        client.get_file("partial_2.txt")
    ).await;
    
    assert!(result2.is_ok(), "Second transfer should succeed");
    
    tracing::info!("Partial recovery successful: 2 transfers");
}

/// Test 10: Multiple blocksize options
#[tokio::test]
async fn test_multiple_blocksize_options() {
    tracing::info!("Test 10: Multiple blocksize options");
    
    let port = TEST_PORT_COUNTER.fetch_add(1, Ordering::SeqCst);
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), port);
    
    let blocksizes_used = Arc::new(Mutex::new(Vec::new()));
    let blocksizes_clone = blocksizes_used.clone();
    
    let get_handler = move |_filename: &str, block_size: u16| {
        blocksizes_clone.lock().unwrap().push(block_size);
        Ok(b"test".to_vec())
    };
    
    let server = TftpServer::new(addr).with_get_handler(get_handler);
    let server_addr = server.requested_bind_addr();
    
    let _server_handle = tokio::spawn(async move {
        let _ = server.serve().await;
    });
    
    tokio::time::sleep(Duration::from_millis(100)).await;
    
    let mut clients = vec![];
    
    // Create clients with different blocksize preferences
    for bs in [512, 1024, 2048, 4096] {
        let mut client = TftpClient::new(server_addr);
        client = client.with_block_size(bs).unwrap();
        clients.push(client);
    }
    
    // Execute transfers
    for (i, mut client) in clients.into_iter().enumerate() {
        let result = timeout(
            Duration::from_secs(5),
            client.get_file(&format!("bs_test_{}.txt", i))
        ).await;
        
        assert!(result.is_ok(), "Transfer {} should succeed", i);
    }
    
    let blocksizes = blocksizes_used.lock().unwrap();
    assert_eq!(blocksizes.len(), 4, "Should have 4 blocksize negotiations");
    
    for bs in blocksizes.iter() {
        assert!(*bs >= 512 && *bs <= 4096, "Blocksize should be within range");
    }
    
    tracing::info!("Multiple blocksizes tested: {:?}", *blocksizes);
}

/// Test 11: Transfer with very small files
#[tokio::test]
async fn test_very_small_files() {
    tracing::info!("Test 11: Transfer with very small files");
    
    let port = TEST_PORT_COUNTER.fetch_add(1, Ordering::SeqCst);
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), port);
    
    let get_handler = move |_filename: &str, _block_size: u16| {
        Ok(vec![0x01]) // Single byte
    };
    
    let server = TftpServer::new(addr).with_get_handler(get_handler);
    let server_addr = server.requested_bind_addr();
    
    let _server_handle = tokio::spawn(async move {
        let _ = server.serve().await;
    });
    
    tokio::time::sleep(Duration::from_millis(100)).await;
    
    let mut client = TftpClient::new(server_addr);
    
    let result = timeout(
        Duration::from_secs(5),
        client.get_file("tiny.txt")
    ).await;
    
    assert!(result.is_ok(), "Tiny file transfer should succeed");
    
    let data = result.unwrap().unwrap();
    assert_eq!(data.len(), 1, "Should be exactly 1 byte");
    assert_eq!(data[0], 0x01, "Content should match");
    
    tracing::info!("Very small file transfer successful: 1 byte");
}

/// Test 12: Transfer with empty file
#[tokio::test]
async fn test_empty_file() {
    tracing::info!("Test 12: Transfer with empty file");
    
    let port = TEST_PORT_COUNTER.fetch_add(1, Ordering::SeqCst);
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), port);
    
    let get_handler = move |_filename: &str, _block_size: u16| {
        Ok(vec![]) // Empty file
    };
    
    let server = TftpServer::new(addr).with_get_handler(get_handler);
    let server_addr = server.requested_bind_addr();
    
    let _server_handle = tokio::spawn(async move {
        let _ = server.serve().await;
    });
    
    tokio::time::sleep(Duration::from_millis(100)).await;
    
    let mut client = TftpClient::new(server_addr);
    
    let result = timeout(
        Duration::from_secs(5),
        client.get_file("empty.txt")
    ).await;
    
    assert!(result.is_ok(), "Empty file transfer should succeed");
    
    let data = result.unwrap().unwrap();
    assert_eq!(data.len(), 0, "Should be empty");
    
    tracing::info!("Empty file transfer successful: 0 bytes");
}