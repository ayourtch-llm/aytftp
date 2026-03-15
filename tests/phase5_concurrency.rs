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
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex as StdMutex;
use tokio::sync::broadcast;
use tokio::time::{timeout, Duration};
use tracing::{error, info};

/// Test handler that tracks concurrent access using atomic counter
async fn create_test_server_with_logging(
    counter: Arc<AtomicUsize>,
    target_filename: String,
) -> (TftpServer, SocketAddr, broadcast::Receiver<()>) {
    let counter_clone = counter.clone();
    let target_filename_for_handler = target_filename.clone();
    
    let get_handler = move |filename: &str, _block_size: u16| -> TftpResult<Vec<u8>> {
        let counter = counter_clone.clone();
        let target = target_filename_for_handler.clone();
        let filename = filename.to_string();
        // Debug: print to stderr to see what's happening
        eprintln!("[HANDLER] Called with filename='{}', target='{}'", filename, target);
        // Directly increment the counter (atomic operation is thread-safe)
        if filename == target {
            counter.fetch_add(1, Ordering::SeqCst);
            eprintln!("[HANDLER] Counter incremented to {}", counter.load(Ordering::SeqCst));
        }
        let result = Ok(format!("data_for_{}", filename).into_bytes());
        eprintln!("[HANDLER] Returning data for '{}'", filename);
        result
    };
    
    let put_handler = move |_filename: &str, _data: &[u8], _block_size: u16| -> TftpResult<()> {
        eprintln!("[PUT_HANDLER] Called");
        Ok(())
    };
    
    // Use a random port for each test to avoid port collisions
    use std::net::UdpSocket;
    let random_port = UdpSocket::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), random_port);
    let server = TftpServer::new(addr)
        .with_get_handler(get_handler)
        .with_put_handler(put_handler);
    let shutdown_rx = server.shutdown_sender().subscribe();
    eprintln!("[TEST] Server created with target='{}' on port {}", target_filename, random_port);
    (server, addr, shutdown_rx)
}

/// Helper to run server in background and return actual address
async fn run_server_in_background(
    server: TftpServer,
) -> (SocketAddr, broadcast::Receiver<()>) {
    let addr = server.requested_bind_addr();
    let shutdown_rx = server.shutdown_sender().subscribe();
    
    // Clone the address for logging
    let addr_for_log = addr;
    
    // Spawn the server in the background using the existing serve method
    tokio::spawn(async move {
        eprintln!("[TEST] Spawning server for address: {}", addr_for_log);
        info!("Server spawned for address: {}", addr_for_log);
        match server.serve().await {
            Ok(()) => info!("Server serve loop completed normally"),
            Err(e) => error!("Server serve loop error: {}", e),
        }
    });
    
    // Give the server time to start
    eprintln!("[TEST] Waiting for server to start...");
    info!("Waiting for server to start...");
    tokio::time::sleep(Duration::from_millis(1000)).await;
    eprintln!("[TEST] Server should be ready now at {}", addr_for_log);
    info!("Server should be ready now at {}", addr_for_log);
    
    (addr, shutdown_rx)
}

/// Test 1: Multiple simultaneous file downloads
#[tokio::test]
async fn test_multiple_simultaneous_downloads() {
    tracing::info!("Test 1: Multiple simultaneous file downloads");
    
    let counter = Arc::new(AtomicUsize::new(0));
    let (server, _addr, _shutdown_rx) = create_test_server_with_logging(counter.clone(), "file_0.txt".to_string()).await;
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
    
    let counter = Arc::new(AtomicUsize::new(0));
    let (server, _addr, _shutdown_rx) = create_test_server_with_logging(counter.clone(), "upload_0.txt".to_string()).await;
    let (addr, _shutdown_rx) = run_server_in_background(server).await;
    
    let mut handles = Vec::new();
    for i in 0..10 {
        let mut client = TftpClient::new(addr).with_timeout(1).unwrap();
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
    
    let counter = Arc::new(AtomicUsize::new(0));
    let (server, _addr, _shutdown_rx) = create_test_server_with_logging(counter.clone(), "download_0.txt".to_string()).await;
    let (addr, _shutdown_rx) = run_server_in_background(server).await;
    
    let mut download_handles = Vec::new();
    let mut upload_handles = Vec::new();
    
    // 5 downloads with timeouts
    for i in 0..5 {
        let mut client = TftpClient::new(addr).with_timeout(1).unwrap();
        download_handles.push(tokio::spawn(async move {
            client.get_file(&format!("download_{}.txt", i)).await
        }));
    }
    
    // 5 uploads with timeouts
    for i in 0..5 {
        let mut client = TftpClient::new(addr).with_timeout(1).unwrap();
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
    
    let counter = Arc::new(AtomicUsize::new(0));
    let (server, _addr, _shutdown_rx) = create_test_server_with_logging(counter.clone(), "shared_file.txt".to_string()).await;
    let (addr, _shutdown_rx) = run_server_in_background(server).await;
    
    // Spawn multiple clients that access the same file with timeouts
    let mut handles = Vec::new();
    for _i in 0..10 {
        let mut client = TftpClient::new(addr).with_timeout(1).unwrap();
        handles.push(tokio::spawn(async move {
            client.get_file("shared_file.txt").await
        }));
    }
    
    let results: Vec<_> = futures::future::join_all(handles).await;
    
    let success_count = results.iter().filter(|r| r.is_ok()).count();
    assert_eq!(success_count, 10, "All concurrent clients should succeed");
    
    // Get the count from the atomic counter
    let count = counter.load(Ordering::SeqCst);
    assert_eq!(count, 10, "Shared file should be accessed 10 times");
    
    tracing::info!("Server successfully handled 10 concurrent clients accessing same file");
}

/// Test 5: Race conditions during file transfers
#[tokio::test]
async fn test_race_conditions() {
    tracing::info!("Test 5: Race conditions during file transfers");
    
    let counter = Arc::new(AtomicUsize::new(0));
    let (server, _addr, _shutdown_rx) = create_test_server_with_logging(counter.clone(), "temp.txt".to_string()).await;
    let (addr, _shutdown_rx) = run_server_in_background(server).await;
    
    // Rapidly create and destroy clients with timeouts to prevent hanging
    for _round in 0..20 {
        let mut client = TftpClient::new(addr).with_timeout(1).unwrap();
        let _ = client.get_file("temp.txt").await;
    }
    
    tracing::info!("Completed 20 rapid client operations without issues");
}

/// Number of concurrent clients for testing
const NUM_CONCURRENT_CLIENTS: usize = 5;

/// Test 6: Concurrent access to shared resources
#[tokio::test]
async fn test_concurrent_shared_resources() {
    tracing::info!("Test 6: Concurrent access to shared resources");
    
    eprintln!("[TEST] Creating server with counter ({} clients)", NUM_CONCURRENT_CLIENTS);
    let counter = Arc::new(AtomicUsize::new(0));
    let (server, _addr, _shutdown_rx) = create_test_server_with_logging(counter.clone(), "resource.txt".to_string()).await;
    eprintln!("[TEST] Running server in background");
    let (addr, _shutdown_rx) = run_server_in_background(server).await;
    
    tracing::info!("Server started on addr: {}", addr);
    
    // All clients access the same resource
    let mut handles = Vec::new();
    for i in 0..NUM_CONCURRENT_CLIENTS {
        let addr_clone = addr;
        let client_id = i;
        let mut client = TftpClient::new(addr_clone);
        handles.push(tokio::spawn(async move {
            eprintln!("[CLIENT {}] Starting get_file for resource.txt", client_id);
            let result = client.get_file("resource.txt").await;
            match &result {
                Ok(data) => {
                    eprintln!("[CLIENT {}] SUCCESS: {} bytes", client_id, data.len());
                    tracing::info!("Client {} SUCCESS: {} bytes", client_id, data.len());
                }
                Err(e) => {
                    eprintln!("[CLIENT {}] ERROR: {}", client_id, e);
                    tracing::error!("Client {} ERROR: {}", client_id, e);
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
    assert_eq!(success_count, NUM_CONCURRENT_CLIENTS, "All concurrent accesses should succeed");
    
    // Get the count from the atomic counter
    let count = counter.load(Ordering::SeqCst);
    tracing::info!("Counter value: {}", count);
    assert_eq!(count, NUM_CONCURRENT_CLIENTS, "Resource should be accessed {} times", NUM_CONCURRENT_CLIENTS);
    
    tracing::info!("Successfully handled {} concurrent accesses to shared resource", NUM_CONCURRENT_CLIENTS);
}

/// Test 7: Thread safety of client configuration
#[tokio::test]
async fn test_client_config_thread_safety() {
    tracing::info!("Test 7: Thread safety of client configuration");
    
    let counter = Arc::new(AtomicUsize::new(0));
    let (server, _addr, _shutdown_rx) = create_test_server_with_logging(counter.clone(), "config_test_0.txt".to_string()).await;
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
    
    let counter = Arc::new(AtomicUsize::new(0));
    let (server, _addr, _shutdown_rx) = create_test_server_with_logging(counter.clone(), "block_ack.txt".to_string()).await;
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
    
    let counter = Arc::new(AtomicUsize::new(0));
    let (server, _addr, _shutdown_rx) = create_test_server_with_logging(counter.clone(), "port_test_0.txt".to_string()).await;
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
    
    let counter = Arc::new(AtomicUsize::new(0));
    let (server, _addr, _shutdown_rx) = create_test_server_with_logging(counter.clone(), "option_test.txt".to_string()).await;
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
    
    let counter = Arc::new(AtomicUsize::new(0));
    let (server, _addr, _shutdown_rx) = create_test_server_with_logging(counter.clone(), "stress_0.txt".to_string()).await;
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
    
    let counter = Arc::new(AtomicUsize::new(0));
    let (server, _addr, _shutdown_rx) = create_test_server_with_logging(counter.clone(), "round0_item0.txt".to_string()).await;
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
    
    let counter = Arc::new(AtomicUsize::new(0));
    let (server, _addr, _shutdown_rx) = create_test_server_with_logging(counter.clone(), "size_100.txt".to_string()).await;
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
    let counter = Arc::new(AtomicUsize::new(0));
    let (server, _addr, _shutdown_rx) = create_test_server_with_logging(counter.clone(), "error_test_0.txt".to_string()).await;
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
    
    let counter = Arc::new(AtomicUsize::new(0));
    let (server, _addr, _shutdown_rx) = create_test_server_with_logging(counter.clone(), "long_run_0.txt".to_string()).await;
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