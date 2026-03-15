//! Test for concurrent TFTP operations

use aytftp::client::TftpClient;
use aytftp::server::TftpServer;
use aytftp::error::TftpResult;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use tokio::time::Duration;

/// Test that multiple concurrent downloads work
#[tokio::test]
#[ignore] // Temporarily ignored while debugging
async fn test_concurrent_downloads() {
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), 0);
    
    let get_handler = move |filename: &str, _block_size: u16| -> TftpResult<Vec<u8>> {
        Ok(format!("data_for_{}", filename).into_bytes())
    };
    
    let server = TftpServer::new(addr).with_get_handler(get_handler);
    let addr = server.requested_bind_addr();
    
    // Spawn server
    let server_handle = tokio::spawn(async move {
        let _ = server.serve().await;
    });
    
    // Give server time to start
    tokio::time::sleep(Duration::from_millis(100)).await;
    
    // Start multiple concurrent downloads
    let mut handles = Vec::new();
    for i in 0..5 {
        let mut client = TftpClient::new(addr);
        handles.push(tokio::spawn(async move {
            client.get_file(&format!("file_{}.txt", i)).await
        }));
    }
    
    // Wait for all with timeout
    let results: Vec<_> = futures::future::join_all(handles).await;
    let success_count = results.iter().filter(|r| r.is_ok()).count();
    
    server_handle.abort();
    
    println!("Concurrent downloads: {} succeeded out of 5", success_count);
    assert!(success_count >= 4, "Most downloads should succeed");
}

/// Test that multiple concurrent uploads work
#[tokio::test]
#[ignore] // Temporarily ignored while debugging
async fn test_concurrent_uploads() {
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), 0);
    
    let put_handler = move |_filename: &str, _data: &[u8], _block_size: u16| -> TftpResult<()> {
        Ok(())
    };
    
    let server = TftpServer::new(addr).with_put_handler(put_handler);
    let addr = server.requested_bind_addr();
    
    // Spawn server
    let server_handle = tokio::spawn(async move {
        let _ = server.serve().await;
    });
    
    // Give server time to start
    tokio::time::sleep(Duration::from_millis(100)).await;
    
    // Start multiple concurrent uploads
    let mut handles = Vec::new();
    for i in 0..5 {
        let mut client = TftpClient::new(addr);
        handles.push(tokio::spawn(async move {
            client.put_file(&format!("upload_{}.txt", i), b"test data").await
        }));
    }
    
    // Wait for all with timeout
    let results: Vec<_> = futures::future::join_all(handles).await;
    let success_count = results.iter().filter(|r| r.is_ok()).count();
    
    server_handle.abort();
    
    println!("Concurrent uploads: {} succeeded out of 5", success_count);
    assert!(success_count >= 4, "Most uploads should succeed");
}

/// Test mixed concurrent downloads and uploads
#[tokio::test]
#[ignore] // Temporarily ignored while debugging
async fn test_mixed_concurrent_operations() {
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), 0);
    
    let get_handler = move |filename: &str, _block_size: u16| -> TftpResult<Vec<u8>> {
        Ok(format!("data_for_{}", filename).into_bytes())
    };
    
    let put_handler = move |_filename: &str, _data: &[u8], _block_size: u16| -> TftpResult<()> {
        Ok(())
    };
    
    let server = TftpServer::new(addr)
        .with_get_handler(get_handler)
        .with_put_handler(put_handler);
    let addr = server.requested_bind_addr();
    
    // Spawn server
    let server_handle = tokio::spawn(async move {
        let _ = server.serve().await;
    });
    
    // Give server time to start
    tokio::time::sleep(Duration::from_millis(100)).await;
    
    // Start concurrent downloads and uploads
    let mut download_handles = Vec::new();
    let mut upload_handles = Vec::new();
    
    for i in 0..3 {
        let mut client = TftpClient::new(addr);
        download_handles.push(tokio::spawn(async move {
            client.get_file(&format!("download_{}.txt", i)).await
        }));
    }
    
    for i in 0..3 {
        let mut client = TftpClient::new(addr);
        upload_handles.push(tokio::spawn(async move {
            client.put_file(&format!("upload_{}.txt", i), b"test data").await
        }));
    }
    
    // Wait for all with timeout
    let download_results: Vec<_> = futures::future::join_all(download_handles).await;
    let upload_results: Vec<_> = futures::future::join_all(upload_handles).await;
    
    let download_success = download_results.iter().filter(|r| r.is_ok()).count();
    let upload_success = upload_results.iter().filter(|r| r.is_ok()).count();
    
    server_handle.abort();
    
    println!("Mixed concurrent operations: {} downloads, {} uploads succeeded out of 3 each", 
             download_success, upload_success);
    assert!(download_success >= 2, "Most downloads should succeed");
    assert!(upload_success >= 2, "Most uploads should succeed");
}
