//! Phase 10: Final Integration Tests and Documentation
//!
//! These tests validate the complete TFTP implementation with comprehensive
//! integration scenarios and documentation examples

use aytftp::client::TftpClient;
use aytftp::error::TftpResult;
use aytftp::server::TftpServer;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::atomic::{AtomicU16, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::time::timeout;

/// Atomic counter for unique test ports
static TEST_PORT_COUNTER: AtomicU16 = AtomicU16::new(23000);

/// Test 1: Complete workflow - download and upload cycle
#[tokio::test]
async fn test_complete_workflow() {
    tracing::info!("Test 1: Complete workflow - download and upload cycle");
    
    let port = TEST_PORT_COUNTER.fetch_add(1, Ordering::SeqCst);
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), port);
    
    // Server that echoes back uploaded data
    let uploaded_data = Arc::new(std::sync::Mutex::new(None));
    let data_clone = uploaded_data.clone();
    
    let put_handler = move |_filename: &str, data: &[u8], _block_size: u16| {
        let mut uploaded = data_clone.lock().unwrap();
        *uploaded = Some(data.to_vec());
        Ok(())
    };
    
    // Server that returns uploaded data for download
    let get_handler = move |_filename: &str, _block_size: u16| -> TftpResult<Vec<u8>> {
        let uploaded = uploaded_data.lock().unwrap();
        Ok(uploaded.clone().unwrap_or_else(|| b"default response".to_vec()))
    };
    
    let server = TftpServer::new(addr)
        .with_get_handler(get_handler)
        .with_put_handler(put_handler);
    let server_addr = server.requested_bind_addr();
    
    let _server_handle = tokio::spawn(async move {
        let _ = server.serve().await;
    });
    
    tokio::time::sleep(Duration::from_millis(100)).await;
    
    // Step 1: Upload file
    let mut client = TftpClient::new(server_addr);
    let upload_data = b"Test upload data for workflow".to_vec();
    
    let upload_result = timeout(
        Duration::from_secs(10),
        client.put_file("workflow_test.txt", &upload_data)
    ).await;
    
    assert!(upload_result.is_ok(), "Upload should succeed");
    
    // Step 2: Download file
    let mut client = TftpClient::new(server_addr);
    let download_result = timeout(
        Duration::from_secs(10),
        client.get_file("workflow_test.txt")
    ).await;
    
    assert!(download_result.is_ok(), "Download should succeed");
    
    let downloaded = download_result.unwrap().unwrap();
    assert_eq!(downloaded, upload_data, "Downloaded data should match uploaded data");
    
    tracing::info!("Complete workflow successful: upload + download cycle");
}

/// Test 2: Configuration options chain
#[tokio::test]
async fn test_configuration_options() {
    tracing::info!("Test 2: Configuration options chain");
    
    let port = TEST_PORT_COUNTER.fetch_add(1, Ordering::SeqCst);
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), port);
    
    let get_handler = move |filename: &str, block_size: u16| -> TftpResult<Vec<u8>> {
        // Verify block size was negotiated
        assert!(block_size >= 512, "Block size should be at least 512");
        Ok(b"config test data".to_vec())
    };
    
    let server = TftpServer::new(addr).with_get_handler(get_handler);
    let server_addr = server.requested_bind_addr();
    
    let _server_handle = tokio::spawn(async move {
        let _ = server.serve().await;
    });
    
    tokio::time::sleep(Duration::from_millis(100)).await;
    
    // Chain configuration options
    let mut client = TftpClient::new(server_addr);
    client = client.with_block_size(1024).unwrap();
    client = client.with_timeout(10).unwrap();
    client = client.with_max_retransmissions(5);
    client = client.with_support_options(true);
    
    let result = timeout(
        Duration::from_secs(15),
        client.get_file("config_test.txt")
    ).await;
    
    assert!(result.is_ok(), "Configuration chain should succeed");
    tracing::info!("Configuration options chain successful");
}

/// Test 3: Sequential file operations
#[tokio::test]
async fn test_multiple_file_operations() {
    tracing::info!("Test 3: Sequential file operations");
    
    let port = TEST_PORT_COUNTER.fetch_add(1, Ordering::SeqCst);
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), port);
    
    // Simple server that returns uploaded data for the same filename
    let data_store: Arc<std::sync::Mutex<Option<Vec<u8>>>> = Arc::new(std::sync::Mutex::new(None));
    
    let put_handler = {
        let store = data_store.clone();
        move |_filename: &str, data: &[u8], _block_size: u16| -> TftpResult<()> {
            let mut store = store.lock().unwrap();
            *store = Some(data.to_vec());
            Ok(())
        }
    };
    
    let get_handler = {
        let store = data_store.clone();
        move |_filename: &str, _block_size: u16| -> TftpResult<Vec<u8>> {
            let store = store.lock().unwrap();
            Ok(store.clone().unwrap_or_else(|| b"empty".to_vec()))
        }
    };
    
    let server = TftpServer::new(addr)
        .with_get_handler(get_handler)
        .with_put_handler(put_handler);
    let server_addr = server.requested_bind_addr();
    
    let _server_handle = tokio::spawn(async move {
        let _ = server.serve().await;
    });
    
    tokio::time::sleep(Duration::from_millis(100)).await;
    
    // Sequential upload and download operations
    for i in 0..5 {
        let mut client = TftpClient::new(server_addr);
        let data = format!("File {}", i).into_bytes();
        
        // Upload
        let result = timeout(
            Duration::from_secs(10),
            client.put_file("test.txt", &data)
        ).await;
        assert!(result.is_ok(), "Upload {} should succeed", i);
        
        // Download immediately after upload
        let mut client = TftpClient::new(server_addr);
        let result = timeout(
            Duration::from_secs(10),
            client.get_file("test.txt")
        ).await;
        assert!(result.is_ok(), "Download {} should succeed", i);
        
        let downloaded = result.unwrap().unwrap();
        assert_eq!(downloaded.as_slice(), data.as_slice(), "Data {} should match", i);
    }
    
    tracing::info!("Sequential operations successful: 5 cycles");
}

/// Test 4: Performance benchmark with large transfers
#[tokio::test]
async fn test_performance_large_transfers() {
    tracing::info!("Test 4: Performance benchmark with large transfers");
    
    let port = TEST_PORT_COUNTER.fetch_add(1, Ordering::SeqCst);
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), port);
    
    // Generate 1MB of test data
    let large_data = Arc::new(vec![0xCC; 1024 * 1024]);
    let data_clone = large_data.clone();
    
    let get_handler = move |_filename: &str, _block_size: u16| {
        Ok((*data_clone).clone())
    };
    
    let server = TftpServer::new(addr).with_get_handler(get_handler);
    let server_addr = server.requested_bind_addr();
    
    let _server_handle = tokio::spawn(async move {
        let _ = server.serve().await;
    });
    
    tokio::time::sleep(Duration::from_millis(100)).await;
    
    let mut client = TftpClient::new(server_addr);
    client = client.with_block_size(4096).unwrap(); // Use large block size for performance
    
    let start = std::time::Instant::now();
    
    let result = timeout(
        Duration::from_secs(30),
        client.get_file("benchmark_1mb.bin")
    ).await;
    
    let elapsed = start.elapsed();
    
    assert!(result.is_ok(), "Large file transfer should succeed");
    
    let downloaded = result.unwrap().unwrap();
    assert_eq!(downloaded.len(), large_data.len(), "Size should match");
    
    tracing::info!(
        "Performance benchmark: {} MB in {} ms ({:.2} MB/s)",
        downloaded.len() / (1024 * 1024),
        elapsed.as_millis(),
        (downloaded.len() as f64 / (1024.0 * 1024.0)) / elapsed.as_secs_f64()
    );
}

/// Test 5: Error handling with custom messages
#[tokio::test]
async fn test_error_handling_custom_messages() {
    tracing::info!("Test 5: Error handling with custom messages");
    
    let port = TEST_PORT_COUNTER.fetch_add(1, Ordering::SeqCst);
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), port);
    
    let get_handler = move |filename: &str, _block_size: u16| -> TftpResult<Vec<u8>> {
        match filename {
            "not_found.txt" => Err(aytftp::error::TftpError::protocol(
                aytftp::error::error_codes::FILE_NOT_FOUND,
                "File does not exist".to_string(),
            )),
            "access_denied.txt" => Err(aytftp::error::TftpError::protocol(
                aytftp::error::error_codes::ACCESS_VIOLATION,
                "Access denied".to_string(),
            )),
            _ => Ok(b"success".to_vec()),
        }
    };
    
    let server = TftpServer::new(addr).with_get_handler(get_handler);
    let server_addr = server.requested_bind_addr();
    
    let _server_handle = tokio::spawn(async move {
        let _ = server.serve().await;
    });
    
    tokio::time::sleep(Duration::from_millis(100)).await;
    
    let mut client = TftpClient::new(server_addr);
    
    // Test file not found
    let result = timeout(
        Duration::from_secs(5),
        client.get_file("not_found.txt")
    ).await;
    
    assert!(result.is_ok() && result.as_ref().unwrap().is_err(), "Should get file not found error");
    
    // Test access denied
    let result = timeout(
        Duration::from_secs(5),
        client.get_file("access_denied.txt")
    ).await;
    
    assert!(result.is_ok() && result.as_ref().unwrap().is_err(), "Should get access denied error");
    
    // Test success case
    let result = timeout(
        Duration::from_secs(5),
        client.get_file("success.txt")
    ).await;
    
    assert!(result.is_ok() && result.as_ref().unwrap().is_ok(), "Should succeed");
    
    tracing::info!("Error handling with custom messages successful");
}

/// Test 6: Blocksize negotiation edge cases
#[tokio::test]
async fn test_blocksize_edge_cases() {
    tracing::info!("Test 6: Blocksize negotiation edge cases");
    
    let port = TEST_PORT_COUNTER.fetch_add(1, Ordering::SeqCst);
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), port);
    
    let negotiated_blocksizes = Arc::new(std::sync::Mutex::new(Vec::new()));
    let blocksizes_clone = negotiated_blocksizes.clone();
    
    let get_handler = move |_filename: &str, block_size: u16| -> TftpResult<Vec<u8>> {
        blocksizes_clone.lock().unwrap().push(block_size);
        Ok(b"test".to_vec())
    };
    
    let server = TftpServer::new(addr).with_get_handler(get_handler);
    let server_addr = server.requested_bind_addr();
    
    let _server_handle = tokio::spawn(async move {
        let _ = server.serve().await;
    });
    
    tokio::time::sleep(Duration::from_millis(100)).await;
    
    let mut client = TftpClient::new(server_addr);
    
    // Test with minimum block size
    client = client.with_block_size(512).unwrap();
    let result = timeout(
        Duration::from_secs(5),
        client.get_file("min_blocksize.txt")
    ).await;
    assert!(result.is_ok(), "Minimum blocksize should work");
    
    // Test with maximum block size
    client = client.with_block_size(65464).unwrap();
    let result = timeout(
        Duration::from_secs(5),
        client.get_file("max_blocksize.txt")
    ).await;
    assert!(result.is_ok(), "Maximum blocksize should work");
    
    let blocksizes = negotiated_blocksizes.lock().unwrap();
    assert_eq!(blocksizes.len(), 2, "Should have 2 negotiations");
    assert!(blocksizes[0] >= 512 && blocksizes[0] <= 65464, "First blocksize should be valid");
    assert!(blocksizes[1] >= 512 && blocksizes[1] <= 65464, "Second blocksize should be valid");
    
    tracing::info!("Blocksize edge cases successful: {:?}", *blocksizes);
}

/// Test 7: Timeout configuration variations
#[tokio::test]
async fn test_timeout_variations() {
    tracing::info!("Test 7: Timeout configuration variations");
    
    let port = TEST_PORT_COUNTER.fetch_add(1, Ordering::SeqCst);
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), port);
    
    let get_handler = move |_filename: &str, _block_size: u16| {
        Ok(b"timeout test".to_vec())
    };
    
    let server = TftpServer::new(addr).with_get_handler(get_handler);
    let server_addr = server.requested_bind_addr();
    
    let _server_handle = tokio::spawn(async move {
        let _ = server.serve().await;
    });
    
    tokio::time::sleep(Duration::from_millis(100)).await;
    
    // Test with minimum timeout (1 second)
    let mut client = TftpClient::new(server_addr);
    client = client.with_timeout(1).unwrap();
    let result = timeout(
        Duration::from_secs(5),
        client.get_file("timeout_1s.txt")
    ).await;
    assert!(result.is_ok(), "1 second timeout should work");
    
    // Test with maximum timeout (255 seconds)
    let mut client = TftpClient::new(server_addr);
    client = client.with_timeout(255).unwrap();
    let result = timeout(
        Duration::from_secs(5),
        client.get_file("timeout_255s.txt")
    ).await;
    assert!(result.is_ok(), "255 second timeout should work");
    
    tracing::info!("Timeout variations successful");
}

/// Test 8: Realistic multi-user scenario
#[tokio::test]
async fn test_realistic_multi_user() {
    tracing::info!("Test 8: Realistic multi-user scenario");
    
    let port = TEST_PORT_COUNTER.fetch_add(1, Ordering::SeqCst);
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), port);
    
    // Simple server that stores last uploaded data
    let data_store: Arc<std::sync::Mutex<Option<Vec<u8>>>> = Arc::new(std::sync::Mutex::new(None));
    
    let put_handler = {
        let store = data_store.clone();
        move |_filename: &str, data: &[u8], _block_size: u16| -> TftpResult<()> {
            let mut store = store.lock().unwrap();
            *store = Some(data.to_vec());
            Ok(())
        }
    };
    
    let get_handler = {
        let store = data_store.clone();
        move |_filename: &str, _block_size: u16| -> TftpResult<Vec<u8>> {
            let store = store.lock().unwrap();
            Ok(store.clone().unwrap_or_else(|| b"empty".to_vec()))
        }
    };
    
    let server = TftpServer::new(addr)
        .with_get_handler(get_handler)
        .with_put_handler(put_handler);
    let server_addr = server.requested_bind_addr();
    
    let _server_handle = tokio::spawn(async move {
        let _ = server.serve().await;
    });
    
    tokio::time::sleep(Duration::from_millis(100)).await;
    
    // Simulate 5 users doing sequential operations
    for user_id in 0..5 {
        // Each user uploads their data
        let mut client = TftpClient::new(server_addr);
        let user_data = format!("User {} data", user_id).into_bytes();
        
        let upload_result = timeout(
            Duration::from_secs(10),
            client.put_file("user.txt", &user_data)
        ).await;
        
        assert!(upload_result.is_ok(), "User {} upload should succeed", user_id);
        
        // Each user downloads the most recently uploaded data
        let mut client = TftpClient::new(server_addr);
        
        let download_result = timeout(
            Duration::from_secs(10),
            client.get_file("user.txt")
        ).await;
        
        assert!(download_result.is_ok(), "User {} download should succeed", user_id);
        
        let downloaded = download_result.unwrap().unwrap();
        assert_eq!(downloaded.as_slice(), user_data.as_slice(), "User {} should get their data", user_id);
    }
    
    tracing::info!("Multi-user scenario successful: 5 users");
}

/// Test 9: Integration with different file types
#[tokio::test]
async fn test_different_file_types() {
    tracing::info!("Test 9: Integration with different file types");
    
    let port = TEST_PORT_COUNTER.fetch_add(1, Ordering::SeqCst);
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), port);
    
    let file_types = vec![
        ("document.txt", b"Plain text document".to_vec()),
        ("image.bin", vec![0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A]), // PNG header
        ("config.json", b"{'key': 'value', 'number': 42}".to_vec()),
        ("data.csv", b"id,name,value\n1,test,100\n2,test2,200\n".to_vec()),
        ("archive.zip", vec![0x50, 0x4B, 0x03, 0x04]), // ZIP header
    ];
    
    // Simple server that returns last uploaded data
    let data_store: Arc<std::sync::Mutex<Option<Vec<u8>>>> = Arc::new(std::sync::Mutex::new(None));
    
    let put_handler = {
        let store = data_store.clone();
        move |_filename: &str, data: &[u8], _block_size: u16| -> TftpResult<()> {
            let mut store = store.lock().unwrap();
            *store = Some(data.to_vec());
            Ok(())
        }
    };
    
    let get_handler = {
        let store = data_store.clone();
        move |_filename: &str, _block_size: u16| -> TftpResult<Vec<u8>> {
            let store = store.lock().unwrap();
            Ok(store.clone().unwrap_or_else(|| b"empty".to_vec()))
        }
    };
    
    let server = TftpServer::new(addr)
        .with_get_handler(get_handler)
        .with_put_handler(put_handler);
    let server_addr = server.requested_bind_addr();
    
    let _server_handle = tokio::spawn(async move {
        let _ = server.serve().await;
    });
    
    tokio::time::sleep(Duration::from_millis(100)).await;
    
    // Upload and download each file type
    for (filename, expected_data) in &file_types {
        let mut client = TftpClient::new(server_addr);
        
        // Upload
        let upload_result = timeout(
            Duration::from_secs(10),
            client.put_file(filename, expected_data)
        ).await;
        assert!(upload_result.is_ok(), "Upload of {} should succeed", filename);
        
        // Download and verify
        let mut client = TftpClient::new(server_addr);
        let download_result = timeout(
            Duration::from_secs(10),
            client.get_file(filename)
        ).await;
        
        assert!(download_result.is_ok(), "Download of {} should succeed", filename);
        
        let downloaded = download_result.unwrap().unwrap();
        assert_eq!(downloaded.as_slice(), expected_data.as_slice(), "{} content should match", filename);
    }
    
    tracing::info!("Different file types successful: {} types", file_types.len());
}

/// Test 10: Final comprehensive integration test
#[tokio::test]
async fn test_comprehensive_integration() {
    tracing::info!("Test 10: Comprehensive integration test");
    
    let port = TEST_PORT_COUNTER.fetch_add(1, Ordering::SeqCst);
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), port);
    
    let stats = Arc::new(std::sync::Mutex::new(Stats::default()));
    let stats_clone = stats.clone();
    
    let put_handler = move |_filename: &str, data: &[u8], block_size: u16| {
        let mut stats = stats_clone.lock().unwrap();
        stats.uploads += 1;
        stats.upload_bytes += data.len();
        stats.upload_blocksizes.push(block_size);
        Ok(())
    };
    
    let stats_clone2 = stats.clone();
    let get_handler = move |filename: &str, block_size: u16| -> TftpResult<Vec<u8>> {
        let mut stats = stats_clone2.lock().unwrap();
        stats.downloads += 1;
        stats.download_blocksizes.push(block_size);
        
        // Generate response based on filename
        match filename {
            "small.txt" => Ok(b"Small".to_vec()),
            "medium.txt" => Ok(vec![0xAA; 1000]),
            "large.txt" => Ok(vec![0xBB; 10000]),
            _ => Ok(b"Default".to_vec()),
        }
    };
    
    let server = TftpServer::new(addr)
        .with_get_handler(get_handler)
        .with_put_handler(put_handler);
    let server_addr = server.requested_bind_addr();
    
    let _server_handle = tokio::spawn(async move {
        let _ = server.serve().await;
    });
    
    tokio::time::sleep(Duration::from_millis(100)).await;
    
    let mut client = TftpClient::new(server_addr);
    client = client.with_block_size(1024).unwrap();
    
    // Upload operations
    client.put_file("file1.txt", b"Upload 1").await.unwrap();
    client.put_file("file2.txt", b"Upload 2").await.unwrap();
    client.put_file("file3.txt", b"Upload 3").await.unwrap();
    
    // Download operations
    client.get_file("small.txt").await.unwrap();
    client.get_file("medium.txt").await.unwrap();
    client.get_file("large.txt").await.unwrap();
    client.get_file("default.txt").await.unwrap();
    
    let stats = stats.lock().unwrap();
    assert_eq!(stats.uploads, 3, "Should have 3 uploads");
    assert_eq!(stats.downloads, 4, "Should have 4 downloads");
    assert_eq!(stats.upload_bytes, 24, "Should have 24 upload bytes");
    
    tracing::info!("Comprehensive integration successful: 3 uploads, 4 downloads");
}

#[derive(Default)]
struct Stats {
    uploads: u32,
    downloads: u32,
    upload_bytes: usize,
    upload_blocksizes: Vec<u16>,
    download_blocksizes: Vec<u16>,
}