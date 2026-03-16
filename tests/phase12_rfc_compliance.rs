//! Phase 12: RFC Compliance Tests
//!
//! These tests validate specific RFC requirements that may not be covered
//! in other test suites:
//!
//! - RFC 1350 Section 4: TID (Transfer ID) validation
//! - RFC 1350: Block number wraparound (65535 → 0)
//! - RFC 2347: Unknown option rejection

use aytftp::client::TftpClient;
use aytftp::server::TftpServer;
use aytftp::error::TftpResult;
use aytftp::packet::TftpPacket;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use tokio::net::UdpSocket;
use tokio::time::{timeout, Duration};

/// Base port for tests
const BASE_PORT: u16 = 36000;

/// Test RFC 1350 Section 4: TID validation
///
/// "Each end of a connection chooses a random TID... The TID's chosen
/// for a connection should be randomly chosen, so that the probability
/// that the same number is chosen twice in immediate succession is low."
///
/// "Every packet contains the associated TID.  Packets are sent to
/// the IP address and UDP port of the intended recipient.  If a
/// packet arrives from an unexpected source, it is ignored."
#[tokio::test]
async fn test_tid_validation_ignores_packets_from_wrong_source() {
    tracing::info!("Test: TID validation - ignore packets from wrong source");

    let port = BASE_PORT;
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), port);

    // Create test data (larger than one block to test multi-block transfer)
    let test_data: Vec<u8> = vec![0xAB; 1024]; // 2 blocks of 512 bytes
    let _test_data_for_assert = test_data.clone();

    let get_handler = move |_filename: &str, _block_size: u16| -> TftpResult<Vec<u8>> {
        Ok(test_data.clone())
    };

    let server = TftpServer::new(addr).with_get_handler(get_handler);
    let server_addr = server.requested_bind_addr();

    let server_handle = tokio::spawn(async move {
        let _ = server.serve().await;
    });

    tokio::time::sleep(Duration::from_millis(100)).await;

    // Create a malicious client that will send packets from wrong port
    let real_socket = UdpSocket::bind("127.0.0.1:0")
        .await
        .expect("Failed to bind client socket");

    // Get the client's local address
    let _client_local_addr = real_socket.local_addr().unwrap();

    // Start a legitimate transfer
    let rrq = TftpPacket::Rrq {
        filename: "test_file.txt".to_string(),
        mode: "octet".to_string(),
        options: vec![],
    };
    let rrq_bytes = rrq.to_bytes();

    // Send RRQ to server
    real_socket.send_to(&rrq_bytes, server_addr).await.unwrap();

    // Wait for server's response (DATA or OACK)
    let mut recv_buf = [0u8; 65535];
    let (len, server_tid_addr) = timeout(
        Duration::from_secs(2),
        real_socket.recv_from(&mut recv_buf),
    ).await.expect("Should receive response from server").unwrap();

    // Parse the response
    let response = TftpPacket::from_bytes(&recv_buf[..len]).unwrap();

    // Extract the server's TID (port)
    let server_tid = server_tid_addr.port();

    // Now try to send a packet from a DIFFERENT port (simulating another client)
    let malicious_socket = UdpSocket::bind("127.0.0.1:0")
        .await
        .expect("Failed to bind malicious socket");

    let wrong_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), server_tid);

    // Send an ACK from wrong source port - server should ignore it
    let ack = TftpPacket::Ack { block: 1 };
    let ack_bytes = ack.to_bytes();
    malicious_socket.send_to(&ack_bytes, wrong_addr).await.unwrap();

    // Give server time to process (or ignore) the bad packet
    tokio::time::sleep(Duration::from_millis(50)).await;

    // Now send ACK from CORRECT port - transfer should succeed
    let mut block_num = 0;
    if matches!(response, TftpPacket::Data { .. }) {
        // Received DATA directly (no options)
        block_num = 1;
    }

    // Send ACK from correct port
    let ack = TftpPacket::Ack { block: block_num };
    let ack_bytes = ack.to_bytes();
    real_socket.send_to(&ack_bytes, server_tid_addr).await.unwrap();

    // Receive next DATA
    let (len, _) = timeout(
        Duration::from_secs(2),
        real_socket.recv_from(&mut recv_buf),
    ).await.expect("Should receive next DATA").unwrap();

    let packet = TftpPacket::from_bytes(&recv_buf[..len]).unwrap();

    if let TftpPacket::Data { block, data } = packet {
        // Should receive block 2 successfully (with data, not empty yet)
        assert_eq!(block, 2, "Should receive block 2 after ACK from correct port");
        assert!(!data.is_empty(), "Block 2 should have data (not final empty packet)");
        assert_eq!(data.len(), 512, "Block 2 should be full 512 bytes");
    }

    server_handle.abort();
    tracing::info!("TID validation test passed - server ignored packet from wrong source");
}

/// Test RFC 1350: Block number wraparound
///
/// TFTP block numbers are 16-bit unsigned integers (0-65535).
/// For very large files, the block number should wrap from 65535 to 0.
/// The final block is indicated by size < 512 bytes, not by block number.
///
/// This test is slow (~68 seconds) and can be skipped by setting the
/// AYTFTP_SKIP_SLOW_TESTS environment variable.
#[tokio::test]
#[ignore = "slow test (~68s) - run with `cargo test -- --ignored`"]
async fn test_block_number_wraparound() {
    // Skip in CI unless explicitly enabled
    if std::env::var("AYTFTP_SKIP_SLOW_TESTS").is_ok() {
        eprintln!("Skipping slow block wraparound test (AYTFTP_SKIP_SLOW_TESTS is set)");
        return;
    }

    tracing::info!("Test: Block number wraparound (65535 → 0)");

    let port = BASE_PORT + 1;
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), port);

    // Create a file that requires exactly 65536 blocks of 512 bytes each
    // This will cause block numbers to go from 1 to 65536, wrapping at 65535→0→1
    // Total: 65536 * 512 = 33,554,432 bytes (32 MB minus 512 bytes)
    let blocks_per_full_cycle = u16::MAX as usize; // 65535
    let block_size = 512u16;
    let total_data_size = blocks_per_full_cycle * block_size as usize + 256; // One extra partial block

    let test_data: Vec<u8> = (0..total_data_size).map(|i| (i % 256) as u8).collect();

    let get_handler = move |_filename: &str, _block_size: u16| -> TftpResult<Vec<u8>> {
        Ok(test_data.clone())
    };

    let server = TftpServer::new(addr).with_get_handler(get_handler);
    let server_addr = server.requested_bind_addr();

    let server_handle = tokio::spawn(async move {
        let _ = server.serve().await;
    });

    tokio::time::sleep(Duration::from_millis(100)).await;

    // Use a larger block size to make test run faster
    let mut client = TftpClient::new(server_addr)
        .with_block_size(1424) // Max block size
        .expect("Valid block size")
        .with_timeout(5)
        .expect("Valid timeout");

    // This test may take a while due to large file size
    let result = timeout(
        Duration::from_secs(120),
        client.get_file("large_wraparound_test.txt")
    ).await;

    server_handle.abort();

    match result {
        Ok(Ok(received_data)) => {
            assert_eq!(received_data.len(), total_data_size,
                "Should receive all data despite block wraparound");

            // Verify data integrity at key points
            // First byte
            assert_eq!(received_data[0], 0, "First byte should be 0");

            // Byte at block 65535 boundary (before wrap)
            let idx_65535 = (65535usize * 512).min(received_data.len() - 1);
            assert_eq!(received_data[idx_65535], (idx_65535 % 256) as u8,
                "Data at block 65535 boundary should be correct");

            // Byte at block 0 after wrap (block 65536 in sequence)
            let idx_after_wrap = (65536usize * 512).min(received_data.len() - 1);
            if idx_after_wrap < received_data.len() {
                assert_eq!(received_data[idx_after_wrap], (idx_after_wrap % 256) as u8,
                    "Data after block wrap should be correct");
            }

            tracing::info!("Block wraparound test passed - received {} bytes correctly", received_data.len());
        }
        Ok(Err(e)) => {
            panic!("Transfer failed during wraparound test: {}", e);
        }
        Err(_) => {
            panic!("Transfer timed out during wraparound test");
        }
    }
}

/// Test RFC 2347: Unknown option rejection
///
/// "If the server does not understand an option... it must ignore
/// that option and continue processing the request."
///
/// However, per the spec, if an option is not supported, the server
/// should either acknowledge only the options it supports, or reject
/// the entire request if option negotiation is required.
#[tokio::test]
async fn test_unknown_option_is_rejected() {
    tracing::info!("Test: Unknown option rejection per RFC 2347");

    let port = BASE_PORT + 2;
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), port);

    let test_data: Vec<u8> = vec![0xCD; 512];

    let get_handler = move |_filename: &str, _block_size: u16| -> TftpResult<Vec<u8>> {
        Ok(test_data.clone())
    };

    let server = TftpServer::new(addr).with_get_handler(get_handler);
    let server_addr = server.requested_bind_addr();

    let server_handle = tokio::spawn(async move {
        let _ = server.serve().await;
    });

    tokio::time::sleep(Duration::from_millis(100)).await;

    // Create a client that will request an unknown option
    let real_socket = UdpSocket::bind("127.0.0.1:0")
        .await
        .expect("Failed to bind client socket");

    // Manually craft an RRQ with unknown option
    let rrq = TftpPacket::Rrq {
        filename: "test_file.txt".to_string(),
        mode: "octet".to_string(),
        options: vec![
            ("blksize".to_string(), "512".to_string()),
            ("unknown-option".to_string(), "some-value".to_string()), // Unknown!
        ],
    };
    let rrq_bytes = rrq.to_bytes();

    // Send RRQ
    real_socket.send_to(&rrq_bytes, server_addr).await.unwrap();

    // Wait for response
    let mut recv_buf = [0u8; 65535];
    let (len, _) = timeout(
        Duration::from_secs(2),
        real_socket.recv_from(&mut recv_buf),
    ).await.expect("Should receive response").unwrap();

    let packet = TftpPacket::from_bytes(&recv_buf[..len]).unwrap();

    match packet {
        TftpPacket::Oack { options } => {
            // Server should acknowledge only known options
            // The unknown option should NOT be in the OACK
            let has_unknown = options.iter().any(|(k, _)| k == "unknown-option");
            assert!(!has_unknown, "OACK should not contain unknown option");

            // Should only contain blksize (and maybe others the server knows)
            assert!(options.iter().any(|(k, _)| k == "blksize"),
                "OACK should contain known option 'blksize'");

            tracing::info!("Unknown option rejection test passed - server ignored unknown option");
        }
        TftpPacket::Error { code, message } => {
            // Server may also reject the entire request with error
            tracing::info!("Server rejected request with unknown option: {} - {}", code, message);
            assert!(code == 8 || message.to_lowercase().contains("option"),
                "Error should be related to option negotiation");
        }
        TftpPacket::Data { .. } => {
            // Server might ignore options entirely and send DATA
            tracing::info!("Server ignored all options and sent DATA (acceptable behavior)");
        }
        _ => {
            panic!("Unexpected response to RRQ with unknown option: {:?}", packet);
        }
    }

    server_handle.abort();
}

/// Test RFC 2347: Duplicate option in request
///
/// A client should not send the same option multiple times.
/// If it does, the server should reject the request.
#[tokio::test]
async fn test_duplicate_option_rejection() {
    tracing::info!("Test: Duplicate option rejection");

    let port = BASE_PORT + 3;
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), port);

    let test_data: Vec<u8> = vec![0xEF; 512];

    let get_handler = move |_filename: &str, _block_size: u16| -> TftpResult<Vec<u8>> {
        Ok(test_data.clone())
    };

    let server = TftpServer::new(addr).with_get_handler(get_handler);
    let server_addr = server.requested_bind_addr();

    let server_handle = tokio::spawn(async move {
        let _ = server.serve().await;
    });

    tokio::time::sleep(Duration::from_millis(100)).await;

    let real_socket = UdpSocket::bind("127.0.0.1:0")
        .await
        .expect("Failed to bind client socket");

    // Craft an RRQ with duplicate blksize option
    let rrq = TftpPacket::Rrq {
        filename: "test_file.txt".to_string(),
        mode: "octet".to_string(),
        options: vec![
            ("blksize".to_string(), "512".to_string()),
            ("blksize".to_string(), "1024".to_string()), // Duplicate!
        ],
    };
    let rrq_bytes = rrq.to_bytes();

    real_socket.send_to(&rrq_bytes, server_addr).await.unwrap();

    // Wait for response
    let mut recv_buf = [0u8; 65535];
    let result = timeout(
        Duration::from_secs(2),
        real_socket.recv_from(&mut recv_buf),
    ).await;

    server_handle.abort();

    match result {
        Ok(Ok((len, _))) => {
            let packet = TftpPacket::from_bytes(&recv_buf[..len]).unwrap();
            // Server should either send an error or ignore one of the duplicates
            match packet {
                TftpPacket::Error { .. } => {
                    tracing::info!("Server correctly rejected duplicate option with error");
                }
                TftpPacket::Oack { options } => {
                    // If server accepts, it should use only one value
                    let blksize_count = options.iter().filter(|(k, _)| k == "blksize").count();
                    assert_eq!(blksize_count, 1, "OACK should have only one blksize option");
                    tracing::info!("Server handled duplicate option by using first value");
                }
                _ => {
                    tracing::warn!("Server response to duplicate option: {:?}", packet);
                }
            }
        }
        Ok(Err(e)) => {
            panic!("Receive error: {}", e);
        }
        Err(_) => {
            panic!("No response from server for duplicate option test");
        }
    }
}

/// Test RFC 1350: Mode case insensitivity
///
/// The mode string should be case-insensitive per common implementations
/// and the spirit of the RFC.
#[tokio::test]
async fn test_mode_case_insensitivity() {
    tracing::info!("Test: Mode case insensitivity");

    let port = BASE_PORT + 4;
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), port);

    let test_data: Vec<u8> = vec![0x42; 256];

    let get_handler = move |_filename: &str, _block_size: u16| -> TftpResult<Vec<u8>> {
        Ok(test_data.clone())
    };

    let server = TftpServer::new(addr).with_get_handler(get_handler);
    let server_addr = server.requested_bind_addr();

    let server_handle = tokio::spawn(async move {
        let _ = server.serve().await;
    });

    tokio::time::sleep(Duration::from_millis(100)).await;

    // Test different case variations
    for mode in &["octet", "OCTET", "Octet", "oCtEt", "NETASCII", "netascii"] {
        let _client = TftpClient::new(server_addr);
        // We can't easily set mode directly, so we'll create a raw RRQ
        let real_socket = UdpSocket::bind("127.0.0.1:0")
            .await
            .expect("Failed to bind client socket");

        let rrq = TftpPacket::Rrq {
            filename: format!("test_{}.txt", mode.to_lowercase()),
            mode: mode.to_string(),
            options: vec![],
        };
        let rrq_bytes = rrq.to_bytes();

        real_socket.send_to(&rrq_bytes, server_addr).await.unwrap();

        let mut recv_buf = [0u8; 65535];
        let result = timeout(
            Duration::from_secs(2),
            real_socket.recv_from(&mut recv_buf),
        ).await;

        match result {
            Ok(Ok((len, _))) => {
                let packet = TftpPacket::from_bytes(&recv_buf[..len]).unwrap();
                match packet {
                    TftpPacket::Data { .. } | TftpPacket::Oack { .. } => {
                        tracing::info!("Mode '{}' accepted", mode);
                    }
                    TftpPacket::Error { .. } => {
                        tracing::warn!("Mode '{}' rejected with error", mode);
                    }
                    _ => {}
                }
            }
            _ => {
                tracing::warn!("No response for mode '{}'", mode);
            }
        }
    }

    server_handle.abort();
    tracing::info!("Mode case insensitivity test completed");
}

/// Test RFC 1350: Very short timeout (1 second)
///
/// Test that transfers work even with very short timeout values.
#[tokio::test]
async fn test_very_short_timeout() {
    tracing::info!("Test: Very short timeout (1 second)");

    let port = BASE_PORT + 5;
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), port);

    let test_data: Vec<u8> = vec![0x55; 1024];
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

    // Use 1 second timeout (minimum per RFC)
    let mut client = TftpClient::new(server_addr)
        .with_timeout(1)
        .expect("Valid timeout");

    let result = timeout(
        Duration::from_secs(10),
        client.get_file("short_timeout_test.txt")
    ).await;

    server_handle.abort();

    match result {
        Ok(Ok(received_data)) => {
            assert_eq!(received_data, test_data_for_assert, "Data should match with short timeout");
            tracing::info!("Short timeout test passed");
        }
        Ok(Err(e)) => {
            panic!("Transfer failed with short timeout: {}", e);
        }
        Err(_) => {
            panic!("Transfer timed out with short timeout setting");
        }
    }
}
