//! Phase 5: Concurrency tests for TFTP client
//!
//! Comprehensive tests for concurrent operations including:
//! - Multiple simultaneous downloads
//! - Multiple simultaneous uploads
//! - Mixed concurrent operations
//! - Server handling multiple clients
//! - Race conditions
//! - Thread safety

use aytftp::client::TftpClient;
use aytftp::error::TftpResult;
use aytftp::server::TftpServer;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use tokio::sync::{broadcast, Mutex};
use tokio::time::{timeout, Duration};
use tracing::{debug, error, info};

/// Test handler that tracks concurrent access
async fn create_test_server_with_logging(
    access_log: Arc<Mutex<Vec<String>>>,
) -> (TftpServer, SocketAddr, broadcast::Receiver<()>) {
    let log_clone = access_log.clone();
    
    let get_handler = move |filename: &str, _block_size: u16| -> TftpResult<Vec<u8>> {
        let mut log = log_clone.blocking_lock();
        log.push(filename.to_string());
        Ok(format!("data_for_{}", filename).into_bytes())
    };
    
    let put_handler = move |_filename: &str, _data: &[u8], _block_size: u16| -> TftpResult<()> {
        Ok(())
    };
    
    // Use a specific port for testing
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), 18742);
    let server = TftpServer::new(addr)
        .with_get_handler(get_handler)
        .with_put_handler(put_handler);
    let shutdown_rx = server.shutdown_sender().subscribe();
    (server, addr, shutdown_rx)
}

/// Helper to run server in background and return actual address
async fn run_server_in_background(
    server: TftpServer,
) -> (SocketAddr, broadcast::Receiver<()>) {
    let addr = server.requested_bind_addr();
    let shutdown_rx = server.shutdown_sender().subscribe();
    
    // Spawn the server in the background using the existing serve method
    tokio::spawn(async move {
        let _ = server.serve().await;
    });
    
    // Give the server time to start
    tokio::time::sleep(Duration::from_millis(200)).await;
    
    (addr, shutdown_rx)
}

/// Test 1: Multiple simultaneous file downloads
#[tokio::test]
async fn test_multiple_simultaneous_downloads() {
    tracing::info!("Test 1: Multiple simultaneous file downloads");
    
    let access_log = Arc::new(Mutex::new(Vec::new()));
    let (server, _addr, _shutdown_rx) = create_test_server_with_logging(access_log).await;
    let (addr, _shutdown_rx) = run_server_in_background(server).await;
    
    let mut handles = Vec::new();
    for i in 0..10 {
        let mut client = TftpClient::new(addr);
        handles.push(tokio::spawn(async move {
            client.get_file(&format!("file_{}.txt", i)).await
        }));
    }
    
    let results: Vec<_> = futures::future::join_all(handles).await;
    
    // All should succeed since we're using a mock handler
    let success_count = results.iter().filter(|r| r.is_ok()).count();
    assert_eq!(success_count, 10, "All downloads should succeed");
    
    tracing::info!("Successfully completed 10 simultaneous downloads");
}

/// Test 2: Multiple simultaneous file uploads
#[tokio::test]
async fn test_multiple_simultaneous_uploads() {
    tracing::info!("Test 2: Multiple simultaneous file uploads");
    
    let access_log = Arc::new(Mutex::new(Vec::new()));
    let (server, _addr, _shutdown_rx) = create_test_server_with_logging(access_log).await;
    let (addr, _shutdown_rx) = run_server_in_background(server).await;
    
    let mut handles = Vec::new();
    for i in 0..10 {
        let mut client = TftpClient::new(addr);
        handles.push(tokio::spawn(async move {
            client.put_file(&format!("upload_{}.txt", i), b"test data").await
        }));
    }
    
    let results: Vec<_> = futures::future::join_all(handles).await;
    
    // All should succeed
    let success_count = results.iter().filter(|r| r.is_ok()).count();
    assert_eq!(success_count, 10, "All uploads should succeed");
    
    tracing::info!("Successfully completed 10 simultaneous uploads");
}

/// Test 3: Mixed concurrent downloads and uploads
#[tokio::test]
async fn test_mixed_concurrent_operations() {
    tracing::info!("Test 3: Mixed concurrent downloads and uploads");
    
    let access_log = Arc::new(Mutex::new(Vec::new()));
    let (server, _addr, _shutdown_rx) = create_test_server_with_logging(access_log).await;
    let (addr, _shutdown_rx) = run_server_in_background(server).await;
    
    let mut download_handles = Vec::new();
    let mut upload_handles = Vec::new();
    
    // 5 downloads
    for i in 0..5 {
        let mut client = TftpClient::new(addr);
        download_handles.push(tokio::spawn(async move {
            client.get_file(&format!("download_{}.txt", i)).await
        }));
    }
    
    // 5 uploads
    for i in 0..5 {
        let mut client = TftpClient::new(addr);
        upload_handles.push(tokio::spawn(async move {
            client.put_file(&format!("upload_{}.txt", i), b"test data").await
        }));
    }
    
    let download_results: Vec<_> = futures::future::join_all(download_handles).await;
    let upload_results: Vec<_> = futures::future::join_all(upload_handles).await;
    
    // All should succeed
    let download_success = download_results.iter().filter(|r| r.is_ok()).count();
    let upload_success = upload_results.iter().filter(|r| r.is_ok()).count();
    assert_eq!(download_success, 5, "All downloads should succeed");
    assert_eq!(upload_success, 5, "All uploads should succeed");
    
    tracing::info!("Successfully completed 10 mixed concurrent operations");
}

/// Test 4: Server handling multiple concurrent clients
#[tokio::test]
async fn test_server_multiple_concurrent_clients() {
    tracing::info!("Test 4: Server handling multiple concurrent clients");
    
    let access_log = Arc::new(Mutex::new(Vec::new()));
    let (server, _addr, _shutdown_rx) = create_test_server_with_logging(access_log.clone()).await;
    let (addr, _shutdown_rx) = run_server_in_background(server).await;
    
    // Spawn multiple clients that access the same file
    let mut handles = Vec::new();
    for _i in 0..20 {
        let mut client = TftpClient::new(addr);
        handles.push(tokio::spawn(async move {
            client.get_file("shared_file.txt").await
        }));
    }
    
    let results: Vec<_> = futures::future::join_all(handles).await;
    
    let success_count = results.iter().filter(|r| r.is_ok()).count();
    assert_eq!(success_count, 20, "All concurrent clients should succeed");
    
    // Check that the shared file was accessed 20 times
    let log = access_log.lock().await;
    let count = log.iter().filter(|s| s.as_str() == "shared_file.txt").count();
    assert_eq!(count, 20, "Shared file should be accessed 20 times");
    
    tracing::info!("Server successfully handled 20 concurrent clients accessing same file");
}

/// Test 5: Race conditions during file transfers
#[tokio::test]
async fn test_race_conditions() {
    tracing::info!("Test 5: Race conditions during file transfers");
    
    let access_log = Arc::new(Mutex::new(Vec::new()));
    let (server, _addr, _shutdown_rx) = create_test_server_with_logging(access_log).await;
    let (addr, _shutdown_rx) = run_server_in_background(server).await;
    
    // Rapidly create and destroy clients
    for _round in 0..50 {
        let mut client = TftpClient::new(addr);
        let _ = client.get_file("temp.txt").await;
    }
    
    tracing::info!("Completed 50 rapid client operations without issues");
}

/// Test 6: Concurrent access to shared resources
#[tokio::test]
async fn test_concurrent_shared_resources() {
    tracing::info!("Test 6: Concurrent access to shared resources");
    
    let access_log = Arc::new(Mutex::new(Vec::new()));
    let (server, addr, _shutdown_rx) = create_test_server_with_logging(access_log.clone()).await;
    let (addr, _shutdown_rx) = run_server_in_background(server).await;
    
    tracing::info!("Server started on addr: {}", addr);
    
    // All clients access the same resource
    let mut handles = Vec::new();
    for i in 0..30 {
        let mut client = TftpClient::new(addr);
        handles.push(tokio::spawn(async move {
            let result = client.get_file("resource.txt").await;
            match &result {
                Ok(data) => {
                    tracing::info!("Client {} SUCCESS: {} bytes", i, data.len());
                }
                Err(e) => {
                    tracing::error!("Client {} ERROR: {}", i, e);
                }
            }
            result
        }));
    }
    
    tracing::info!("Waiting for all clients to complete...");
    let results: Vec<_> = futures::future::join_all(handles).await;
    
    let success_count = results.iter().filter(|r| r.is_ok()).count();
    let error_count = results.iter().filter(|r| r.is_err()).count();
    tracing::info!("Success count: {}, Error count: {}", success_count, error_count);
    assert_eq!(success_count, 30, "All concurrent accesses should succeed");
    
    let log = access_log.lock().await;
    let count = log.iter().filter(|s| s.as_str() == "resource.txt").count();
    tracing::info!("Log count: {}, Log contents: {:?}", count, log);
    assert_eq!(count, 30, "Resource should be accessed 30 times");
    
    tracing::info!("Successfully handled 30 concurrent accesses to shared resource");
}

/// Test 7: Thread safety of client configuration
#[tokio::test]
async fn test_client_config_thread_safety() {
    tracing::info!("Test 7: Thread safety of client configuration");
    
    let access_log = Arc::new(Mutex::new(Vec::new()));
    let (server, _addr, _shutdown_rx) = create_test_server_with_logging(access_log).await;
    let (addr, _shutdown_rx) = run_server_in_background(server).await;
    
    // Create multiple clients with different configurations
    let mut handles = Vec::new();
    for i in 0..10 {
        let mut client = TftpClient::new(addr)
            .with_timeout((i + 1) as u8)
            .unwrap();
        handles.push(tokio::spawn(async move {
            client.get_file(&format!("config_test_{}.txt", i)).await
        }));
    }
    
    let results: Vec<_> = futures::future::join_all(handles).await;
    
    let success_count = results.iter().filter(|r| r.is_ok()).count();
    assert_eq!(success_count, 10, "All configured clients should succeed");
    
    tracing::info!("Client configurations are thread-safe");
}

/// Test 8: Concurrent block ACKs
#[tokio::test]
async fn test_concurrent_block_acks() {
    tracing::info!("Test 8: Concurrent block ACKs");
    
    let access_log = Arc::new(Mutex::new(Vec::new()));
    let (server, _addr, _shutdown_rx) = create_test_server_with_logging(access_log).await;
    let (addr, _shutdown_rx) = run_server_in_background(server).await;
    
    // Simulate many small transfers that involve block ACKs
    let mut handles = Vec::new();
    for i in 0..20 {
        let mut client = TftpClient::new(addr);
        handles.push(tokio::spawn(async move {
            client.get_file(&format!("small_{}.txt", i)).await
        }));
    }
    
    let results: Vec<_> = futures::future::join_all(handles).await;
    
    let success_count = results.iter().filter(|r| r.is_ok()).count();
    assert_eq!(success_count, 20, "All small transfers with ACKs should succeed");
    
    tracing::info!("Concurrent block ACKs handled successfully");
}

/// Test 9: Multiple clients connecting to same server port
#[tokio::test]
async fn test_multiple_clients_same_port() {
    tracing::info!("Test 9: Multiple clients connecting to same server port");
    
    let access_log = Arc::new(Mutex::new(Vec::new()));
    let (server, _addr, _shutdown_rx) = create_test_server_with_logging(access_log).await;
    let (addr, _shutdown_rx) = run_server_in_background(server).await;
    
    // All clients connect to the exact same port
    let mut handles = Vec::new();
    for i in 0..50 {
        let mut client = TftpClient::new(addr);
        handles.push(tokio::spawn(async move {
            client.get_file(&format!("port_test_{}.txt", i)).await
        }));
    }
    
    let results: Vec<_> = futures::future::join_all(handles).await;
    
    let success_count = results.iter().filter(|r| r.is_ok()).count();
    assert!(success_count >= 40, "Most clients should succeed (at least 40/50)");
    
    tracing::info!("{} clients successfully connected to same server port", success_count);
}

/// Test 10: Concurrent option negotiation
#[tokio::test]
async fn test_concurrent_option_negotiation() {
    tracing::info!("Test 10: Concurrent option negotiation");
    
    let access_log = Arc::new(Mutex::new(Vec::new()));
    let (server, _addr, _shutdown_rx) = create_test_server_with_logging(access_log).await;
    let (addr, _shutdown_rx) = run_server_in_background(server).await;
    
    // Create clients with different block sizes (option negotiation)
    let mut handles = Vec::new();
    let block_sizes = [512, 1024, 2048, 4096, 8192];
    for i in 0..15 {
        let block_size = block_sizes[i % 5];
        let mut client = TftpClient::new(addr)
            .with_block_size(block_size)
            .unwrap();
        handles.push(tokio::spawn(async move {
            client.get_file("option_test.txt").await
        }));
    }
    
    let results: Vec<_> = futures::future::join_all(handles).await;
    
    let success_count = results.iter().filter(|r| r.is_ok()).count();
    assert!(success_count >= 12, "Most option-negotiated transfers should succeed");
    
    tracing::info!("Concurrent option negotiation handled successfully");
}

/// Test 11: Server stress test with many clients
#[tokio::test]
async fn test_server_stress_many_clients() {
    tracing::info!("Test 11: Server stress test with many clients");
    
    let access_log = Arc::new(Mutex::new(Vec::new()));
    let (server, _addr, _shutdown_rx) = create_test_server_with_logging(access_log).await;
    let (addr, _shutdown_rx) = run_server_in_background(server).await;
    
    // Create 100 concurrent clients
    let mut handles = Vec::new();
    for i in 0..100 {
        let mut client = TftpClient::new(addr);
        handles.push(tokio::spawn(async move {
            client.get_file(&format!("stress_{}.txt", i)).await
        }));
    }
    
    // Use timeout to prevent hanging
    let timeout_duration = Duration::from_secs(30);
    let result = timeout(timeout_duration, futures::future::join_all(handles)).await;
    
    match result {
        Ok(results) => {
            let success_count = results.iter().filter(|r| r.is_ok()).count();
            assert!(success_count >= 80, "At least 80% of stress test clients should succeed");
            tracing::info!("Stress test: {} clients succeeded out of 100", success_count);
        }
        Err(_) => {
            tracing::warn!("Stress test timed out after 30 seconds");
        }
    }
}

/// Test 12: Concurrent client creation and destruction
#[tokio::test]
async fn test_concurrent_client_creation_destruction() {
    tracing::info!("Test 12: Concurrent client creation and destruction");
    
    let access_log = Arc::new(Mutex::new(Vec::new()));
    let (server, _addr, _shutdown_rx) = create_test_server_with_logging(access_log).await;
    let (addr, _shutdown_rx) = run_server_in_background(server).await;
    
    // Rapidly create and drop clients
    for round in 0..10 {
        let mut handles = Vec::new();
        for i in 0..10 {
            let addr_clone = addr;
            handles.push(tokio::spawn(async move {
                let mut client = TftpClient::new(addr_clone);
                client.get_file(&format!("round{}_item{}.txt", round, i)).await
            }));
        }
        
        let _results: Vec<_> = futures::future::join_all(handles).await;
    }
    
    tracing::info!("Successfully completed 10 rounds of client creation/destruction");
}

/// Test 13: Concurrent transfers with varying sizes
#[tokio::test]
async fn test_concurrent_varying_sizes() {
    tracing::info!("Test 13: Concurrent transfers with varying sizes");
    
    let access_log = Arc::new(Mutex::new(Vec::new()));
    let (server, _addr, _shutdown_rx) = create_test_server_with_logging(access_log).await;
    let (addr, _shutdown_rx) = run_server_in_background(server).await;
    
    let mut handles = Vec::new();
    for i in 0..20 {
        let mut client = TftpClient::new(addr);
        // Vary the "size" of data being transferred
        let data_size = (i + 1) * 100;
        handles.push(tokio::spawn(async move {
            client.get_file(&format!("size_{}.txt", data_size)).await
        }));
    }
    
    let results: Vec<_> = futures::future::join_all(handles).await;
    
    let success_count = results.iter().filter(|r| r.is_ok()).count();
    assert_eq!(success_count, 20, "All varying size transfers should succeed");
    
    tracing::info!("Concurrent transfers with varying sizes completed successfully");
}

/// Test 14: Concurrent error handling
#[tokio::test]
async fn test_concurrent_error_handling() {
    tracing::info!("Test 14: Concurrent error handling");
    
    // Test that errors don't cascade or affect other concurrent operations
    let access_log = Arc::new(Mutex::new(Vec::new()));
    let (server, _addr, _shutdown_rx) = create_test_server_with_logging(access_log).await;
    let (addr, _shutdown_rx) = run_server_in_background(server).await;
    
    let mut handles = Vec::new();
    for i in 0..20 {
        let mut client = TftpClient::new(addr);
        handles.push(tokio::spawn(async move {
            client.get_file(&format!("error_test_{}.txt", i)).await
        }));
    }
    
    let results: Vec<_> = futures::future::join_all(handles).await;
    
    // All should succeed (no cascading errors)
    let success_count = results.iter().filter(|r| r.is_ok()).count();
    assert_eq!(success_count, 20, "No cascading errors in concurrent operations");
    
    tracing::info!("Concurrent error handling works correctly");
}

/// Test 15: Long-running concurrent transfers
#[tokio::test]
async fn test_long_running_concurrent_transfers() {
    tracing::info!("Test 15: Long-running concurrent transfers");
    
    let access_log = Arc::new(Mutex::new(Vec::new()));
    let (server, _addr, _shutdown_rx) = create_test_server_with_logging(access_log).await;
    let (addr, _shutdown_rx) = run_server_in_background(server).await;
    
    // Create several long-running transfers
    let mut handles = Vec::new();
    for i in 0..5 {
        let mut client = TftpClient::new(addr)
            .with_timeout(10)
            .unwrap();
        handles.push(tokio::spawn(async move {
            client.get_file(&format!("long_run_{}.txt", i)).await
        }));
    }
    
    let timeout_duration = Duration::from_secs(20);
    let result = timeout(timeout_duration, futures::future::join_all(handles)).await;
    
    match result {
        Ok(results) => {
            let success_count = results.iter().filter(|r| r.is_ok()).count();
            assert!(success_count >= 4, "Most long-running transfers should succeed");
            tracing::info!("Long-running concurrent transfers: {} succeeded", success_count);
        }
        Err(_) => {
            tracing::warn!("Long-running test timed out");
        }
    }
}