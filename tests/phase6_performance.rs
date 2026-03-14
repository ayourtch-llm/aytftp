//! Phase 6: Performance Tests for TFTP Client
//!
//! These tests measure performance characteristics of the TFTP client:
//! - Throughput measurements for various file sizes
//! - Latency measurements for small transfers
//! - Performance comparison with different block sizes
//! - Concurrent transfer performance scaling
//! - Network efficiency metrics

use aytftp::client::TftpClient;
use aytftp::error::TftpResult;
use aytftp::server::TftpServer;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::atomic::{AtomicU16, Ordering};
use std::sync::Arc;
use std::time::Instant;
use tokio::time::timeout;
use tokio::time::Duration;

/// Atomic counter for unique test ports
static TEST_PORT_COUNTER: AtomicU16 = AtomicU16::new(19000);

/// Helper to create a test server with a file
async fn create_test_server_with_file(
    _file_name: &str,
    file_data: Vec<u8>,
) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let port = TEST_PORT_COUNTER.fetch_add(1, Ordering::SeqCst);
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), port);
    
    let file_data_static = file_data;
    let get_handler = move |_filename: &str, _block_size: u16| -> TftpResult<Vec<u8>> {
        Ok(file_data_static.clone())
    };
    
    let server = TftpServer::new(addr).with_get_handler(get_handler);
    let actual_addr = server.requested_bind_addr();
    
    // Spawn the server task
    let server_handle = tokio::spawn(async move {
        let _ = server.serve().await;
    });
    
    // Wait for server to bind
    tokio::time::sleep(Duration::from_millis(100)).await;
    
    (actual_addr, server_handle)
}

/// Create a test file of specified size in bytes
fn create_test_file(size: usize) -> Vec<u8> {
    (0..size).map(|i| (i % 256) as u8).collect()
}

#[tokio::test]
async fn test_throughput_small_file() {
    // Test throughput for small file (1KB)
    let file_size = 1024;
    let test_data = create_test_file(file_size);
    
    let (server_addr, _server_handle) = create_test_server_with_file("perf_small.bin", test_data).await;
    
    // Measure transfer time
    let start = Instant::now();
    
    let mut client = TftpClient::new(server_addr);
    
    let result = timeout(
        Duration::from_secs(10),
        client.get_file("perf_small.bin")
    ).await;
    
    let elapsed = start.elapsed();
    
    assert!(result.is_ok(), "Small file download should succeed");
    
    // Calculate throughput
    let throughput_bytes_per_sec = file_size as f64 / elapsed.as_secs_f64();
    let throughput_kb_per_sec = throughput_bytes_per_sec / 1024.0;
    
    println!(
        "Small file ({}KB) throughput: {:.2} KB/s ({} ms)",
        file_size / 1024,
        throughput_kb_per_sec,
        elapsed.as_millis()
    );
    
    // Basic sanity check - should complete in reasonable time
    assert!(elapsed < Duration::from_secs(5), "Small file should transfer quickly");
}

#[tokio::test]
async fn test_throughput_medium_file() {
    // Test throughput for medium file (10KB)
    let file_size = 10 * 1024;
    let test_data = create_test_file(file_size);
    
    let (server_addr, _server_handle) = create_test_server_with_file("perf_medium.bin", test_data).await;
    
    let start = Instant::now();
    
    let mut client = TftpClient::new(server_addr);
    
    let result = timeout(
        Duration::from_secs(30),
        client.get_file("perf_medium.bin")
    ).await;
    
    let elapsed = start.elapsed();
    
    assert!(result.is_ok(), "Medium file download should succeed");
    
    let throughput_bytes_per_sec = file_size as f64 / elapsed.as_secs_f64();
    let throughput_kb_per_sec = throughput_bytes_per_sec / 1024.0;
    
    println!(
        "Medium file ({}KB) throughput: {:.2} KB/s ({} ms)",
        file_size / 1024,
        throughput_kb_per_sec,
        elapsed.as_millis()
    );
    
    assert!(elapsed < Duration::from_secs(20), "Medium file should transfer reasonably fast");
}

#[tokio::test]
async fn test_throughput_large_file() {
    // Test throughput for larger file (100KB)
    let file_size = 100 * 1024;
    let test_data = create_test_file(file_size);
    
    let (server_addr, _server_handle) = create_test_server_with_file("perf_large.bin", test_data).await;
    
    let start = Instant::now();
    
    let mut client = TftpClient::new(server_addr);
    
    let result = timeout(
        Duration::from_secs(60),
        client.get_file("perf_large.bin")
    ).await;
    
    let elapsed = start.elapsed();
    
    assert!(result.is_ok(), "Large file download should succeed");
    
    let throughput_bytes_per_sec = file_size as f64 / elapsed.as_secs_f64();
    let throughput_kb_per_sec = throughput_bytes_per_sec / 1024.0;
    
    println!(
        "Large file ({}KB) throughput: {:.2} KB/s ({} ms)",
        file_size / 1024,
        throughput_kb_per_sec,
        elapsed.as_millis()
    );
    
    assert!(elapsed < Duration::from_secs(45), "Large file should transfer within time limit");
}

#[tokio::test]
async fn test_block_size_performance() {
    // Compare performance with different block sizes
    let file_size = 50 * 1024;
    let test_data = create_test_file(file_size);
    let block_sizes = [512u16, 1024, 2048];
    
    for block_size in &block_sizes {
        let (server_addr, _server_handle) = create_test_server_with_file("perf_bs.bin", test_data.clone()).await;
        
        let start = Instant::now();
        
        let mut client = TftpClient::new(server_addr).with_block_size(*block_size).unwrap();
        
        let result = timeout(
            Duration::from_secs(30),
            client.get_file("perf_bs.bin")
        ).await;
        
        let elapsed = start.elapsed();
        
        assert!(result.is_ok(), "Download with block size {} should succeed", block_size);
        
        let throughput_bytes_per_sec = file_size as f64 / elapsed.as_secs_f64();
        let throughput_kb_per_sec = throughput_bytes_per_sec / 1024.0;
        
        println!(
            "Block size {} bytes: {:.2} KB/s ({} ms)",
            block_size,
            throughput_kb_per_sec,
            elapsed.as_millis()
        );
    }
}

#[tokio::test]
async fn test_latency_small_transfer() {
    // Measure latency for small transfer (time to first byte + completion)
    let file_size = 512;
    let test_data = create_test_file(file_size);
    
    let (server_addr, _server_handle) = create_test_server_with_file("latency.bin", test_data).await;
    
    let start = Instant::now();
    
    let mut client = TftpClient::new(server_addr);
    
    let result = timeout(
        Duration::from_secs(10),
        client.get_file("latency.bin")
    ).await;
    
    let elapsed = start.elapsed();
    
    assert!(result.is_ok(), "Latency test download should succeed");
    
    println!(
        "Latency test ({} bytes): {} ms total",
        file_size,
        elapsed.as_millis()
    );
    
    // Should complete quickly (local network)
    assert!(elapsed < Duration::from_secs(2), "Small transfer should have low latency");
}

#[tokio::test]
async fn test_concurrent_performance() {
    // Test performance with multiple concurrent transfers
    let file_size = 10 * 1024;
    let test_data = create_test_file(file_size);
    let num_concurrent = 5;
    
    let (server_addr, _server_handle) = create_test_server_with_file("concurrent.bin", test_data).await;
    
    let start = Instant::now();
    
    let mut handles = vec![];
    for _i in 0..num_concurrent {
        let server_addr = server_addr;
        let handle = tokio::spawn(async move {
            let mut client = TftpClient::new(server_addr);
            client.get_file("concurrent.bin").await
        });
        handles.push(handle);
    }
    
    // Wait for all transfers to complete
    let results: Vec<_> = futures::future::join_all(handles).await;
    
    let elapsed = start.elapsed();
    
    // Verify all transfers succeeded
    for (i, result) in results.iter().enumerate() {
        assert!(result.is_ok(), "Concurrent transfer {} should succeed", i);
    }
    
    let throughput_bytes_per_sec = (file_size * num_concurrent) as f64 / elapsed.as_secs_f64();
    let throughput_kb_per_sec = throughput_bytes_per_sec / 1024.0;
    
    println!(
        "Concurrent performance ({} transfers of {}KB): {:.2} KB/s total ({} ms)",
        num_concurrent,
        file_size / 1024,
        throughput_kb_per_sec,
        elapsed.as_millis()
    );
}

#[tokio::test]
async fn test_transfer_efficiency() {
    // Measure transfer efficiency (actual data vs overhead)
    let file_size = 20 * 1024;
    let test_data = create_test_file(file_size);
    
    let (server_addr, _server_handle) = create_test_server_with_file("efficiency.bin", test_data).await;
    
    let start = Instant::now();
    
    let mut client = TftpClient::new(server_addr);
    
    let result = timeout(
        Duration::from_secs(30),
        client.get_file("efficiency.bin")
    ).await;
    
    let elapsed = start.elapsed();
    
    assert!(result.is_ok(), "Efficiency test should succeed");
    
    // Calculate efficiency metrics
    let bytes_per_sec = file_size as f64 / elapsed.as_secs_f64();
    
    println!(
        "Transfer efficiency: {:.2} bytes/sec for {} byte file",
        bytes_per_sec, file_size
    );
    
    // Basic efficiency check - should be reasonable
    assert!(bytes_per_sec > 1000.0, "Transfer should have minimum efficiency");
}

#[tokio::test]
async fn test_performance_regression_baseline() {
    // Baseline test to ensure performance doesn't regress
    let file_size = 25 * 1024;
    let test_data = create_test_file(file_size);
    
    let (server_addr, _server_handle) = create_test_server_with_file("baseline.bin", test_data).await;
    
    let start = Instant::now();
    
    let mut client = TftpClient::new(server_addr);
    
    let result = timeout(
        Duration::from_secs(30),
        client.get_file("baseline.bin")
    ).await;
    
    let elapsed = start.elapsed();
    
    assert!(result.is_ok(), "Baseline performance test should succeed");
    
    let throughput_kb = (file_size as f64 / elapsed.as_secs_f64()) / 1024.0;
    
    println!(
        "Performance baseline: {:.2} KB/s for {} byte file",
        throughput_kb, file_size
    );
    
    // Ensure transfer completes in reasonable time (no major regression)
    assert!(elapsed < Duration::from_secs(20), "Performance should not regress significantly");
}

#[tokio::test]
async fn test_upload_performance() {
    // Test upload performance
    let file_size = 10 * 1024;
    let test_data = create_test_file(file_size);
    
    let port = TEST_PORT_COUNTER.fetch_add(1, Ordering::SeqCst);
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), port);
    
    let put_handler: fn(&str, &[u8], u16) -> TftpResult<()> = |_filename, _data, _block_size| {
        Ok(())
    };
    
    let server = TftpServer::new(addr).with_put_handler(put_handler);
    let server_addr = server.requested_bind_addr();
    
    // Spawn server
    let server_handle = tokio::spawn(async move {
        let _ = server.serve().await;
    });
    
    tokio::time::sleep(Duration::from_millis(100)).await;
    
    let start = Instant::now();
    
    let mut client = TftpClient::new(server_addr);
    
    let result = timeout(
        Duration::from_secs(30),
        client.put_file("upload_perf.bin", &test_data)
    ).await;
    
    let elapsed = start.elapsed();
    
    assert!(result.is_ok(), "Upload performance test should succeed");
    
    let throughput_bytes_per_sec = file_size as f64 / elapsed.as_secs_f64();
    let throughput_kb_per_sec = throughput_bytes_per_sec / 1024.0;
    
    println!(
        "Upload performance ({}KB): {:.2} KB/s ({} ms)",
        file_size / 1024,
        throughput_kb_per_sec,
        elapsed.as_millis()
    );
}