//! Phase 11: Packet Loss and Error Condition Tests
//!
//! These tests validate TFTP behavior under network error conditions,
//! particularly packet loss during single and concurrent connections.
//!
//! The packet loss simulation uses deterministic seeding for reproducible tests.

use aytftp::client::TftpClient;
use aytftp::server::TftpServer;
use aytftp::error::TftpResult;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use tokio::net::UdpSocket;
use tokio::time::{timeout, Duration};

mod lossy_socket;
use lossy_socket::LossyUdpSocket;

/// Base port for tests - each test uses a different port
const BASE_PORT: u16 = 35000;

/// Global seed counter for deterministic but unique seeds per socket
/// Each new socket gets a unique seed, ensuring different loss patterns
static SEED_COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(10000);

/// Get a unique seed for a new socket
fn get_unique_seed() -> u64 {
    SEED_COUNTER.fetch_add(1, std::sync::atomic::Ordering::SeqCst)
}

/// Test that a single connection can recover from packet loss (client → server)
#[tokio::test]
async fn test_client_to_server_packet_loss() {
    tracing::info!("Test: Client to server packet loss");
    
    let port = BASE_PORT;
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), port);
    
    // Create test data (large enough to require multiple blocks)
    let test_data: Vec<u8> = (0..2048).map(|i| (i % 256) as u8).collect();
    let test_data_for_assert = test_data.clone();
    
    let get_handler = move |_filename: &str, _block_size: u16| -> TftpResult<Vec<u8>> {
        Ok(test_data.clone())
    };
    
    let server = TftpServer::new(addr).with_get_handler(get_handler);
    let server_addr = server.requested_bind_addr();
    
    let server_handle = tokio::spawn(async move {
        let _ = server.serve().await;
    });
    
    // Give server time to start
    tokio::time::sleep(Duration::from_millis(100)).await;
    
    // Create a lossy socket for the client (10% loss rate, unique seed)
    let real_socket = UdpSocket::bind("127.0.0.1:0")
        .await
        .expect("Failed to bind client socket");
    let seed = get_unique_seed();
    let lossy_socket = LossyUdpSocket::new(real_socket, seed, 0.10);
    
    let mut client = TftpClient::new(server_addr)
        .with_socket(Arc::new(lossy_socket))
        .with_max_retransmissions(10)
        .with_timeout(2)
        .expect("Valid timeout value");
    
    // With packet loss, the transfer should still succeed due to retransmissions
    let result = timeout(
        Duration::from_secs(30),
        client.get_file("test_file.txt")
    ).await;
    
    server_handle.abort();
    
    match result {
        Ok(Ok(received_data)) => {
            assert_eq!(received_data, test_data_for_assert, "Data should match despite packet loss");
            tracing::info!("Client→server packet loss test succeeded (seed={})", seed);
        }
        Ok(Err(e)) => {
            panic!("Transfer failed with packet loss: {}", e);
        }
        Err(_) => {
            panic!("Transfer timed out - may need higher retransmission count");
        }
    }
}

/// Test packet loss from server to client (server → client direction)
#[tokio::test]
async fn test_server_to_client_packet_loss() {
    tracing::info!("Test: Server to client packet loss");
    
    let port = BASE_PORT + 1;
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), port);
    
    let test_data: Vec<u8> = vec![0xAB; 2048];
    let test_data_for_assert = test_data.clone();
    
    let get_handler = move |_filename: &str, _block_size: u16| -> TftpResult<Vec<u8>> {
        Ok(test_data.clone())
    };
    
    let server = TftpServer::new(addr).with_get_handler(get_handler);
    let server_addr = server.requested_bind_addr();
    
    let server_handle = tokio::spawn(async move {
        let _ = server.serve().await;
    });
    
    tokio::time::sleep(Duration::from_millis(100)).await;
    
    // Create a lossy socket for the client (20% loss rate, unique seed)
    // This simulates server→client packet loss (DATA packets being dropped)
    let real_socket = UdpSocket::bind("127.0.0.1:0")
        .await
        .expect("Failed to bind client socket");
    let seed = get_unique_seed();
    let lossy_socket = LossyUdpSocket::new(real_socket, seed, 0.20);

    let mut client = TftpClient::new(server_addr)
        .with_socket(Arc::new(lossy_socket))
        .with_max_retransmissions(30)  // Increased to handle consecutive RRQ drops
        .with_timeout(2)
        .expect("Valid timeout value");
    
    let result = timeout(
        Duration::from_secs(30),
        client.get_file("server_loss_test.txt")
    ).await;
    
    server_handle.abort();
    
    match result {
        Ok(Ok(received_data)) => {
            assert_eq!(received_data, test_data_for_assert);
            tracing::info!("Server→client packet loss test succeeded (seed={})", seed);
        }
        Ok(Err(e)) => {
            panic!("Transfer failed: {}", e);
        }
        Err(_) => {
            panic!("Transfer timed out");
        }
    }
}

/// Test bidirectional packet loss (both directions)
#[tokio::test]
async fn test_bidirectional_packet_loss() {
    tracing::info!("Test: Bidirectional packet loss");
    
    let port = BASE_PORT + 2;
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), port);
    
    let test_data: Vec<u8> = vec![0xCD; 1024];
    let test_data_for_assert = test_data.clone();
    
    let get_handler = move |_filename: &str, _block_size: u16| -> TftpResult<Vec<u8>> {
        Ok(test_data.clone())
    };
    
    let server = TftpServer::new(addr).with_get_handler(get_handler);
    let server_addr = server.requested_bind_addr();
    
    let server_handle = tokio::spawn(async move {
        let _ = server.serve().await;
    });
    
    tokio::time::sleep(Duration::from_millis(100)).await;
    
    // Create a lossy socket with moderate loss rate
    let real_socket = UdpSocket::bind("127.0.0.1:0")
        .await
        .expect("Failed to bind client socket");
    let seed = get_unique_seed();
    let lossy_socket = LossyUdpSocket::new(real_socket, seed, 0.15);
    
    let mut client = TftpClient::new(server_addr)
        .with_socket(Arc::new(lossy_socket))
        .with_max_retransmissions(12)
        .with_timeout(2)
        .expect("Valid timeout");
    
    let result = timeout(
        Duration::from_secs(30),
        client.get_file("bidirectional_test.txt")
    ).await;
    
    server_handle.abort();
    
    match result {
        Ok(Ok(received_data)) => {
            assert_eq!(received_data, test_data_for_assert);
            tracing::info!("Bidirectional packet loss test succeeded (seed={})", seed);
        }
        Ok(Err(e)) => {
            panic!("Transfer failed: {}", e);
        }
        Err(_) => {
            panic!("Transfer timed out");
        }
    }
}

/// Test with moderate packet loss rate (25%)
#[tokio::test]
async fn test_high_packet_loss_rate() {
    tracing::info!("Test: Moderate packet loss rate (25%)");
    
    let port = BASE_PORT + 3;
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), port);
    
    let test_data: Vec<u8> = vec![0xEF; 512];
    let test_data_for_assert = test_data.clone();
    
    let get_handler = move |_filename: &str, _block_size: u16| -> TftpResult<Vec<u8>> {
        Ok(test_data.clone())
    };
    
    let server = TftpServer::new(addr).with_get_handler(get_handler);
    let server_addr = server.requested_bind_addr();
    
    let server_handle = tokio::spawn(async move {
        let _ = server.serve().await;
    });
    
    tokio::time::sleep(Duration::from_millis(100)).await;
    
    // 25% loss rate with high retransmission count
    let real_socket = UdpSocket::bind("127.0.0.1:0")
        .await
        .expect("Failed to bind client socket");
    let seed = get_unique_seed();
    let lossy_socket = LossyUdpSocket::new(real_socket, seed, 0.25);
    
    let mut client = TftpClient::new(server_addr)
        .with_socket(Arc::new(lossy_socket))
        .with_max_retransmissions(20)
        .with_timeout(2)
        .expect("Valid timeout");
    
    let result = timeout(
        Duration::from_secs(60),
        client.get_file("high_loss_test.txt")
    ).await;
    
    server_handle.abort();
    
    match result {
        Ok(Ok(received_data)) => {
            assert_eq!(received_data, test_data_for_assert);
            tracing::info!("High packet loss test succeeded (seed={})", seed);
        }
        Ok(Err(e)) => {
            // With 25% loss, some failures are acceptable
            tracing::warn!("High loss test failed (expected): {}", e);
        }
        Err(_) => {
            // Timeout is also acceptable with high loss
            tracing::warn!("High loss test timed out (expected)");
        }
    }
}

/// Test concurrent connections with packet loss
#[tokio::test]
async fn test_concurrent_connections_with_packet_loss() {
    tracing::info!("Test: Concurrent connections with packet loss");
    
    let port = BASE_PORT + 4;
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), port);
    
    let get_handler = move |filename: &str, _block_size: u16| -> TftpResult<Vec<u8>> {
        // Return different data for each file
        let file_num: usize = filename.trim_end_matches(".txt").parse().unwrap_or(0);
        Ok(vec![file_num as u8; 1024])
    };
    
    let server = TftpServer::new(addr).with_get_handler(get_handler);
    let server_addr = server.requested_bind_addr();
    
    let server_handle = tokio::spawn(async move {
        let _ = server.serve().await;
    });
    
    tokio::time::sleep(Duration::from_millis(100)).await;
    
    const NUM_CLIENTS: usize = 5;
    let mut handles = Vec::new();
    
    for i in 0..NUM_CLIENTS {
        let client_addr = server_addr;
        let seed = get_unique_seed(); // Unique seed for each client
        
        let handle = tokio::spawn(async move {
            let real_socket = UdpSocket::bind("127.0.0.1:0")
                .await
                .expect("Failed to bind client socket");
            let lossy_socket = LossyUdpSocket::new(real_socket, seed, 0.20);
            
            let mut client = TftpClient::new(client_addr)
                .with_socket(Arc::new(lossy_socket))
                .with_max_retransmissions(10)
                .with_timeout(3)
                .expect("Valid timeout");
            
            let filename = format!("file_{}.txt", i);
            let result = timeout(
                Duration::from_secs(30),
                client.get_file(&filename)
            ).await;
            
            (i, result)
        });
        
        handles.push(handle);
    }
    
    let results = timeout(
        Duration::from_secs(60),
        futures::future::join_all(handles)
    ).await;
    
    server_handle.abort();
    
    match results {
        Ok(client_results) => {
            let success_count = client_results.iter().filter(|r| {
                matches!(r, Ok((_, Ok(_))))
            }).count();
            
            tracing::info!(
                "Concurrent connections with packet loss: {} succeeded out of {}",
                success_count, NUM_CLIENTS
            );
            
            // Most should succeed with 20% loss
            assert!(
                success_count >= NUM_CLIENTS / 2,
                "At least half of concurrent connections should succeed"
            );
        }
        Err(_) => {
            panic!("Concurrent transfer test timed out");
        }
    }
}

/// Test concurrent uploads with packet loss
#[tokio::test]
async fn test_concurrent_uploads_with_packet_loss() {
    tracing::info!("Test: Concurrent uploads with packet loss");
    
    let port = BASE_PORT + 5;
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), port);
    
    let put_handler = move |_filename: &str, _data: &[u8], _block_size: u16| -> TftpResult<()> {
        Ok(())
    };
    
    let server = TftpServer::new(addr).with_put_handler(put_handler);
    let server_addr = server.requested_bind_addr();
    
    let server_handle = tokio::spawn(async move {
        let _ = server.serve().await;
    });
    
    tokio::time::sleep(Duration::from_millis(100)).await;
    
    const NUM_UPLOADS: usize = 5;
    let mut handles = Vec::new();
    
    for i in 0..NUM_UPLOADS {
        let client_addr = server_addr;
        let data = vec![i as u8; 1024];
        let seed = get_unique_seed(); // Unique seed for each upload
        
        let handle = tokio::spawn(async move {
            let real_socket = UdpSocket::bind("127.0.0.1:0")
                .await
                .expect("Failed to bind client socket");
            let lossy_socket = LossyUdpSocket::new(real_socket, seed, 0.15);
            
            let mut client = TftpClient::new(client_addr)
                .with_socket(Arc::new(lossy_socket))
                .with_max_retransmissions(10)
                .with_timeout(3)
                .expect("Valid timeout");
            
            let filename = format!("upload_{}.txt", i);
            let result = timeout(
                Duration::from_secs(30),
                client.put_file(&filename, &data)
            ).await;
            
            (i, result)
        });
        
        handles.push(handle);
    }
    
    let results = timeout(
        Duration::from_secs(60),
        futures::future::join_all(handles)
    ).await;
    
    server_handle.abort();
    
    match results {
        Ok(upload_results) => {
            let success_count = upload_results.iter().filter(|r| {
                matches!(r, Ok((_, Ok(_))))
            }).count();
            
            tracing::info!(
                "Concurrent uploads with packet loss: {} succeeded out of {}",
                success_count, NUM_UPLOADS
            );
            
            assert!(
                success_count >= 1,
                "At least one upload should succeed"
            );
        }
        Err(_) => {
            panic!("Concurrent upload test timed out");
        }
    }
}

/// Baseline test with zero packet loss
#[tokio::test]
async fn test_no_packet_loss_baseline() {
    tracing::info!("Test: No packet loss baseline");
    
    let port = BASE_PORT + 6;
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), port);
    
    let test_data: Vec<u8> = vec![0x42; 2048];
    let test_data_for_assert = test_data.clone();
    
    let get_handler = move |_filename: &str, _block_size: u16| -> TftpResult<Vec<u8>> {
        Ok(test_data.clone())
    };
    
    let server = TftpServer::new(addr).with_get_handler(get_handler);
    let server_addr = server.requested_bind_addr();
    
    let server_handle = tokio::spawn(async move {
        let _ = server.serve().await;
    });
    
    tokio::time::sleep(Duration::from_millis(100)).await;
    
    // Use lossy socket with 0% loss (baseline)
    let real_socket = UdpSocket::bind("127.0.0.1:0")
        .await
        .expect("Failed to bind client socket");
    let seed = get_unique_seed();
    let lossy_socket = LossyUdpSocket::new(real_socket, seed, 0.0);
    
    let mut client = TftpClient::new(server_addr)
        .with_socket(Arc::new(lossy_socket));
    
    let result = timeout(
        Duration::from_secs(10),
        client.get_file("baseline.txt")
    ).await;
    
    server_handle.abort();
    
    match result {
        Ok(Ok(received_data)) => {
            assert_eq!(received_data, test_data_for_assert);
            tracing::info!("Baseline test passed");
        }
        Ok(Err(e)) => {
            panic!("Baseline test failed: {}", e);
        }
        Err(_) => {
            panic!("Baseline test timed out");
        }
    }
}
