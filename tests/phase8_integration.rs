//! Phase 8: Integration Tests for TFTP Client
//!
//! These tests validate the TFTP client in real-world integration scenarios

use aytftp::client::TftpClient;
use aytftp::error::TftpResult;
use aytftp::server::TftpServer;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::atomic::{AtomicU16, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::time::timeout;

/// Atomic counter for unique test ports
static TEST_PORT_COUNTER: AtomicU16 = AtomicU16::new(21000);

/// Test 1: End-to-end file download
#[tokio::test]
async fn test_e2e_file_download() {
    tracing::info!("Test 1: End-to-end file download");
    
    let port = TEST_PORT_COUNTER.fetch_add(1, Ordering::SeqCst);
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), port);
    
    let test_content = Arc::new(b"Hello, TFTP Integration Test!".to_vec());
    let content_clone = test_content.clone();
    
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
    let downloaded_data = timeout(
        Duration::from_secs(10),
        client.get_file("test_file.txt")
    ).await;
    
    assert!(downloaded_data.is_ok(), "Download should succeed");
    
    let downloaded_content = downloaded_data.unwrap().unwrap();
    assert_eq!(downloaded_content, *test_content, "Downloaded content should match");
    
    tracing::info!("E2E download successful: {} bytes", downloaded_content.len());
}

/// Test 2: End-to-end file upload
#[tokio::test]
async fn test_e2e_file_upload() {
    tracing::info!("Test 2: End-to-end file upload");
    
    let port = TEST_PORT_COUNTER.fetch_add(1, Ordering::SeqCst);
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), port);
    
    let upload_content = Arc::new(b"Uploaded via TFTP integration test!".to_vec());
    let received_data = Arc::new(Mutex::new(None));
    let received_clone = received_data.clone();
    
    let put_handler = move |_filename: &str, data: &[u8], _block_size: u16| {
        let mut received = received_clone.lock().unwrap();
        *received = Some(data.to_vec());
        Ok(())
    };
    
    let server = TftpServer::new(addr).with_put_handler(put_handler);
    let server_addr = server.requested_bind_addr();
    
    let _server_handle = tokio::spawn(async move {
        let _ = server.serve().await;
    });
    
    tokio::time::sleep(Duration::from_millis(100)).await;
    
    let mut client = TftpClient::new(server_addr);
    
    let result = timeout(
        Duration::from_secs(10),
        client.put_file("uploaded_file.txt", &upload_content)
    ).await;
    
    assert!(result.is_ok(), "Upload should succeed");
    
    let received = received_data.lock().unwrap();
    assert!(received.is_some(), "Data should be received");
    assert_eq!(received.as_ref().unwrap(), &upload_content[..], "Received data should match");
    
    tracing::info!("E2E upload successful: {} bytes", upload_content.len());
}

/// Test 3: Multi-file batch download
#[tokio::test]
async fn test_multi_file_batch_download() {
    tracing::info!("Test 3: Multi-file batch download");
    
    let port = TEST_PORT_COUNTER.fetch_add(1, Ordering::SeqCst);
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), port);
    
    let get_handler = move |filename: &str, _block_size: u16| {
        Ok(format!("Batch file: {}", filename).into_bytes())
    };
    
    let server = TftpServer::new(addr).with_get_handler(get_handler);
    let server_addr = server.requested_bind_addr();
    
    let _server_handle = tokio::spawn(async move {
        let _ = server.serve().await;
    });
    
    tokio::time::sleep(Duration::from_millis(100)).await;
    
    let mut client = TftpClient::new(server_addr);
    
    let mut success_count = 0;
    for i in 0..5 {
        let filename = format!("batch_{}.txt", i);
        let result = timeout(
            Duration::from_secs(10),
            client.get_file(&filename)
        ).await;
        
        if result.is_ok() {
            success_count += 1;
        }
    }
    
    assert_eq!(success_count, 5, "Should download all 5 files");
    tracing::info!("Batch download successful: {} files", success_count);
}

/// Test 4: Multi-file batch upload
#[tokio::test]
async fn test_multi_file_batch_upload() {
    tracing::info!("Test 4: Multi-file batch upload");
    
    let port = TEST_PORT_COUNTER.fetch_add(1, Ordering::SeqCst);
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), port);
    
    let upload_count = Arc::new(AtomicU16::new(0));
    let count_clone = upload_count.clone();
    
    let put_handler = move |_filename: &str, _data: &[u8], _block_size: u16| {
        count_clone.fetch_add(1, Ordering::SeqCst);
        Ok(())
    };
    
    let server = TftpServer::new(addr).with_put_handler(put_handler);
    let server_addr = server.requested_bind_addr();
    
    let _server_handle = tokio::spawn(async move {
        let _ = server.serve().await;
    });
    
    tokio::time::sleep(Duration::from_millis(100)).await;
    
    for i in 0..5 {
        let content = format!("Upload batch {}", i).into_bytes();
        let mut client = TftpClient::new(server_addr);
        
        let result = timeout(
            Duration::from_secs(10),
            client.put_file(&format!("upload_{}.txt", i), &content)
        ).await;
        
        assert!(result.is_ok(), "Upload of {} should succeed", i);
    }
    
    assert_eq!(upload_count.load(Ordering::SeqCst), 5, "All 5 uploads should complete");
    tracing::info!("Batch upload successful: 5 files uploaded");
}

/// Test 5: Large file transfer
#[tokio::test]
async fn test_large_file_transfer() {
    tracing::info!("Test 5: Large file transfer");
    
    let port = TEST_PORT_COUNTER.fetch_add(1, Ordering::SeqCst);
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), port);
    
    let large_content = Arc::new(vec![0xAA; 100 * 1024]);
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
    
    let start = std::time::Instant::now();
    
    let result = timeout(
        Duration::from_secs(30),
        client.get_file("large_file.bin")
    ).await;
    
    let elapsed = start.elapsed();
    
    assert!(result.is_ok(), "Large file download should succeed");
    
    let downloaded = result.unwrap().unwrap();
    assert_eq!(downloaded.len(), large_content.len(), "Downloaded size should match");
    assert_eq!(downloaded.as_slice(), large_content.as_slice(), "Downloaded content should match");
    
    tracing::info!(
        "Large file transfer successful: {} KB in {} ms",
        downloaded.len() / 1024,
        elapsed.as_millis()
    );
}

/// Test 6: Binary file transfer
#[tokio::test]
async fn test_binary_file_transfer() {
    tracing::info!("Test 6: Binary file transfer");
    
    let port = TEST_PORT_COUNTER.fetch_add(1, Ordering::SeqCst);
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), port);
    
    let binary_content: Vec<u8> = (0..=255).chain(0..=255).collect();
    let content_clone = Arc::new(binary_content.clone());
    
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
    
    let result = timeout(
        Duration::from_secs(10),
        client.get_file("binary_file.bin")
    ).await;
    
    assert!(result.is_ok(), "Binary file download should succeed");
    
    let downloaded = result.unwrap().unwrap();
    assert_eq!(downloaded, binary_content, "Binary content should match exactly");
    
    tracing::info!("Binary file transfer successful: {} bytes", downloaded.len());
}

/// Test 7: File with special characters in name
#[tokio::test]
async fn test_special_filename() {
    tracing::info!("Test 7: File with special characters");
    
    let port = TEST_PORT_COUNTER.fetch_add(1, Ordering::SeqCst);
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), port);
    
    let content = b"Special filename test".to_vec();
    let content_clone = Arc::new(content.clone());
    let content_ref = content.clone();
    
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
    
    let result = timeout(
        Duration::from_secs(10),
        client.get_file("special file name.txt")
    ).await;
    
    assert!(result.is_ok(), "Special filename download should succeed");
    
    let downloaded = result.unwrap().unwrap();
    assert_eq!(downloaded, content_ref, "Content should match");
    
    tracing::info!("Special filename test successful");
}

/// Test 8: Sequential transfers with cleanup
#[tokio::test]
async fn test_sequential_transfers_with_cleanup() {
    tracing::info!("Test 8: Sequential transfers with cleanup");
    
    let port = TEST_PORT_COUNTER.fetch_add(1, Ordering::SeqCst);
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), port);
    
    let transfer_count = Arc::new(AtomicU16::new(0));
    let get_count = transfer_count.clone();
    let put_count = transfer_count.clone();
    
    let get_handler = move |_filename: &str, _block_size: u16| {
        get_count.fetch_add(1, Ordering::SeqCst);
        Ok(b"test data".to_vec())
    };
    
    let put_handler = move |_filename: &str, _data: &[u8], _block_size: u16| {
        put_count.fetch_add(1, Ordering::SeqCst);
        Ok(())
    };
    
    let server = TftpServer::new(addr)
        .with_get_handler(get_handler)
        .with_put_handler(put_handler);
    let server_addr = server.requested_bind_addr();
    
    let _server_handle = tokio::spawn(async move {
        let _ = server.serve().await;
    });
    
    tokio::time::sleep(Duration::from_millis(100)).await;
    
    for cycle in 0..3 {
        let mut client = TftpClient::new(server_addr);
        
        let upload_result = timeout(
            Duration::from_secs(10),
            client.put_file(&format!("cycle_{}.txt", cycle), b"upload data")
        ).await;
        
        assert!(upload_result.is_ok(), "Upload in cycle {} should succeed", cycle);
        
        let mut client = TftpClient::new(server_addr);
        let download_result = timeout(
            Duration::from_secs(10),
            client.get_file(&format!("cycle_{}.txt", cycle))
        ).await;
        
        assert!(download_result.is_ok(), "Download in cycle {} should succeed", cycle);
    }
    
    assert_eq!(transfer_count.load(Ordering::SeqCst), 6, "6 transfers should complete");
    tracing::info!("Sequential transfers with cleanup successful: 3 cycles");
}

/// Test 9: Concurrent server and client operations
#[tokio::test]
async fn test_concurrent_server_client_operations() {
    tracing::info!("Test 9: Concurrent server and client operations");
    
    let port = TEST_PORT_COUNTER.fetch_add(1, Ordering::SeqCst);
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), port);
    
    let client_count = Arc::new(AtomicU16::new(0));
    let get_count = client_count.clone();
    let put_count = client_count.clone();
    
    let get_handler = move |filename: &str, _block_size: u16| {
        get_count.fetch_add(1, Ordering::SeqCst);
        // Extract client number from filename like "client_0.txt"
        if let Some(num) = filename.strip_prefix("client_").and_then(|s| s.strip_suffix(".txt")) {
            Ok(format!("Client {} data", num).into_bytes())
        } else {
            Ok(b"client data".to_vec())
        }
    };
    
    let put_handler = move |_filename: &str, _data: &[u8], _block_size: u16| {
        put_count.fetch_add(1, Ordering::SeqCst);
        Ok(())
    };
    
    let server = TftpServer::new(addr)
        .with_get_handler(get_handler)
        .with_put_handler(put_handler);
    let server_addr = server.requested_bind_addr();
    
    let _server_handle = tokio::spawn(async move {
        let _ = server.serve().await;
    });
    
    tokio::time::sleep(Duration::from_millis(100)).await;
    
    let mut handles = vec![];
    
    for i in 0..5 {
        let server_addr = server_addr;
        let handle = tokio::spawn(async move {
            let mut client = TftpClient::new(server_addr);
            
            let content = format!("Client {} data", i).into_bytes();
            
            let upload_result = client.put_file(&format!("client_{}.txt", i), &content).await;
            assert!(upload_result.is_ok(), "Client {} upload should succeed", i);
            
            let download_result = client.get_file(&format!("client_{}.txt", i)).await;
            assert!(download_result.is_ok(), "Client {} download should succeed", i);
            
            download_result.unwrap()
        });
        handles.push(handle);
    }
    
    let results = futures::future::join_all(handles).await;
    
    assert_eq!(results.len(), 5, "All 5 clients should complete");
    
    for (i, result) in results.iter().enumerate() {
        assert!(result.is_ok(), "Client {} result should be Ok", i);
        let data = result.as_ref().unwrap();
        assert!(data.starts_with(b"Client "), "Data should start with Client");
    }
    
    assert_eq!(client_count.load(Ordering::SeqCst), 10, "10 operations should complete");
    tracing::info!("Concurrent operations successful: 5 clients");
}

/// Test 10: Realistic usage pattern
#[tokio::test]
async fn test_realistic_usage_pattern() {
    tracing::info!("Test 10: Realistic usage pattern");
    
    let port = TEST_PORT_COUNTER.fetch_add(1, Ordering::SeqCst);
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), port);
    
    let get_handler = move |filename: &str, _block_size: u16| {
        match filename {
            "config.ini" => Ok(b"[settings]\nversion=1.0\n".to_vec()),
            "data.csv" => Ok(b"id,name,value\n1,test,100\n".to_vec()),
            "readme.txt" => Ok(b"Welcome to TFTP!\n".to_vec()),
            "binary.dat" => Ok(vec![0x00, 0xFF, 0xAA, 0x55]),
            _ => Ok(b"unknown file".to_vec()),
        }
    };
    
    let server = TftpServer::new(addr).with_get_handler(get_handler);
    let server_addr = server.requested_bind_addr();
    
    let _server_handle = tokio::spawn(async move {
        let _ = server.serve().await;
    });
    
    tokio::time::sleep(Duration::from_millis(100)).await;
    
    let mut client = TftpClient::new(server_addr);
    
    let config = timeout(
        Duration::from_secs(10),
        client.get_file("config.ini")
    ).await.unwrap().unwrap();
    assert_eq!(config.as_slice(), b"[settings]\nversion=1.0\n");
    
    let data = timeout(
        Duration::from_secs(10),
        client.get_file("data.csv")
    ).await.unwrap().unwrap();
    assert_eq!(data.as_slice(), b"id,name,value\n1,test,100\n");
    
    let readme = timeout(
        Duration::from_secs(10),
        client.get_file("readme.txt")
    ).await.unwrap().unwrap();
    assert_eq!(readme.as_slice(), b"Welcome to TFTP!\n");
    
    let binary = timeout(
        Duration::from_secs(10),
        client.get_file("binary.dat")
    ).await.unwrap().unwrap();
    assert_eq!(binary, vec![0x00, 0xFF, 0xAA, 0x55]);
    
    tracing::info!("Realistic usage pattern successful: 4 files");
}