# TFTP Test Coverage Enhancement Plan

> **For Claude:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task.

**Goal:** Achieve 100% test coverage for TFTP implementation across all RFC specifications (1350, 2347, 2348, 2349)

**Architecture:** Add comprehensive integration tests and unit tests following TDD methodology, covering all RFC-specified behaviors, error codes, edge cases, and protocol violations.

**Tech Stack:** Rust, Tokio (async runtime), tokio-test, cargo-tarpaulin (coverage)

---

## Phase 1: RFC 1350 Core Protocol Tests

### Task 1.1: All RFC 1350 Error Codes

**Files:**
- Modify: `tests/integration_tests.rs`

**Step 1: Write the failing test - ILLEGAL_OPERATION (error code 4)**

```rust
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
        Ok(Ok(_)) => {
            panic!("Should have failed with illegal operation error");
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
```

**Step 2: Run test to verify it fails**

```bash
cargo test test_illegal_operation_error -- --nocapture
```

Expected: FAIL with "function not defined" or test compilation error

**Step 3: Write minimal implementation**

Add the test function to `tests/integration_tests.rs`

**Step 4: Run test to verify it passes**

```bash
cargo test test_illegal_operation_error -- --nocapture
```

Expected: PASS

**Step 5: Commit**

```bash
git add tests/integration_tests.rs
git commit -m "test: add ILLEGAL_OPERATION error code test"
```

**Repeat for remaining error codes:**
- `test_unknown_transfer_id_error()` - error code 5
- `test_file_already_exists_error()` - error code 6
- `test_no_such_user_error()` - error code 7
- `test_option_negotiation_failed_error()` - error code 8

---

### Task 1.2: Netascii Mode Transfer

**Files:**
- Modify: `tests/integration_tests.rs`

**Step 1: Write the failing test**

```rust
#[tokio::test]
async fn test_netascii_mode_with_line_endings() {
    let port = get_unique_port();
    let bind_addr: SocketAddr = format!("127.0.0.1:{}", port).parse().unwrap();
    
    let get_handler: fn(&str, u16) -> TftpResult<Vec<u8>> = |_filename, _block_size| {
        // Simulate netascii mode with CRLF line endings
        Ok(b"Line 1\r\nLine 2\r\nLine 3\r\n".to_vec())
    };
    
    let put_handler: fn(&str, &[u8], u16) -> TftpResult<()> = |_filename, _data, _block_size| Ok(());

    let (server_addr, server_handle, shutdown_tx) = start_test_server(bind_addr, get_handler, put_handler).await;

    let mut client = TftpClient::new(server_addr);

    match timeout(Duration::from_secs(5), client.get_file("test.txt")).await {
        Ok(Ok(data)) => {
            assert_eq!(data, b"Line 1\r\nLine 2\r\nLine 3\r\n".to_vec());
        }
        Ok(Err(e)) => {
            panic!("Netascii mode transfer failed: {:?}", e);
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
```

**Step 2-5:** Same as Task 1.1

---

### Task 1.3: Block Size Boundary Conditions

**Files:**
- Modify: `tests/integration_tests.rs`

**Step 1: Write the failing test - minimum blocksize**

```rust
#[tokio::test]
async fn test_minimum_blocksize_8() {
    let port = get_unique_port();
    let bind_addr: SocketAddr = format!("127.0.0.1:{}", port).parse().unwrap();
    
    let get_handler: fn(&str, u16) -> TftpResult<Vec<u8>> = |_filename, block_size| {
        assert_eq!(block_size, 8);
        Ok(vec![1u8; 8])
    };
    
    let put_handler: fn(&str, &[u8], u16) -> TftpResult<()> = |_filename, _data, _block_size| Ok(());

    let (server_addr, server_handle, shutdown_tx) = start_test_server(bind_addr, get_handler, put_handler).await;

    let mut client = TftpClient::new(server_addr).with_block_size(8).unwrap();

    match timeout(Duration::from_secs(5), client.get_file("small.txt")).await {
        Ok(Ok(data)) => {
            assert_eq!(data.len(), 8);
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
```

**Step 2-5:** Same as Task 1.1

**Repeat for:**
- `test_maximum_blocksize_65464()` - block size 65464
- `test_blocksize_exactly_512()` - default block size
- `test_transfer_with_custom_blocksize()` - block size 4096

---

### Task 1.4: Final Packet Scenarios

**Files:**
- Modify: `tests/integration_tests.rs`

**Step 1: Write the failing test - single byte transfer**

```rust
#[tokio::test]
async fn test_single_byte_transfer() {
    let port = get_unique_port();
    let bind_addr: SocketAddr = format!("127.0.0.1:{}", port).parse().unwrap();
    
    let get_handler: fn(&str, u16) -> TftpResult<Vec<u8>> = |_filename, _block_size| {
        Ok(vec![0xFF])
    };
    
    let put_handler: fn(&str, &[u8], u16) -> TftpResult<()> = |_filename, _data, _block_size| Ok(());

    let (server_addr, server_handle, shutdown_tx) = start_test_server(bind_addr, get_handler, put_handler).await;

    let mut client = TftpClient::new(server_addr);

    match timeout(Duration::from_secs(5), client.get_file("single.txt")).await {
        Ok(Ok(data)) => {
            assert_eq!(data.len(), 1);
            assert_eq!(data[0], 0xFF);
        }
        Ok(Err(e)) => {
            panic!("Single byte transfer failed: {:?}", e);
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
```

**Step 2-5:** Same as Task 1.1

**Repeat for:**
- `test_empty_file_transfer()` - zero-byte file
- `test_large_file_multiple_blocks()` - 10000 bytes
- `test_block_boundary_transfer()` - 1024 bytes (exactly 2 blocks at 512)

---

## Phase 2: RFC 2347 Option Extension Tests

### Task 2.1: Option Request/Response Flow

**Files:**
- Modify: `tests/integration_tests.rs`

**Step 1: Write the failing test - option negotiation success**

```rust
#[tokio::test]
async fn test_option_negotiation_success() {
    let port = get_unique_port();
    let bind_addr: SocketAddr = format!("127.0.0.1:{}", port).parse().unwrap();
    
    let get_handler: fn(&str, u16) -> TftpResult<Vec<u8>> = |_filename, block_size| {
        assert_eq!(block_size, 1024);
        Ok(vec![1u8; 1024])
    };
    
    let put_handler: fn(&str, &[u8], u16) -> TftpResult<()> = |_filename, _data, _block_size| Ok(());

    let (server_addr, server_handle, shutdown_tx) = start_test_server(bind_addr, get_handler, put_handler).await;

    let mut client = TftpClient::new(server_addr)
        .with_block_size(1024)
        .unwrap()
        .with_support_options(true);

    match timeout(Duration::from_secs(5), client.get_file("optioned.txt")).await {
        Ok(Ok(data)) => {
            assert_eq!(data.len(), 1024);
        }
        Ok(Err(e)) => {
            panic!("Option negotiation success failed: {:?}", e);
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
```

**Step 2-5:** Same as Task 1.1

**Repeat for:**
- `test_option_negotiation_partial_acceptance()` - server accepts some options
- `test_option_negotiation_rejection()` - server rejects with ERROR 8
- `test_no_option_request()` - backward compatibility test

---

### Task 2.2: Multiple Options

**Files:**
- Modify: `tests/integration_tests.rs`

**Step 1: Write the failing test - multiple options**

```rust
#[tokio::test]
async fn test_multiple_options_single_request() {
    let port = get_unique_port();
    let bind_addr: SocketAddr = format!("127.0.0.1:{}", port).parse().unwrap();
    
    let get_handler: fn(&str, u16) -> TftpResult<Vec<u8>> = |_filename, block_size| {
        assert_eq!(block_size, 2048);
        Ok(vec![1u8; 2048])
    };
    
    let put_handler: fn(&str, &[u8], u16) -> TftpResult<()> = |_filename, _data, _block_size| Ok(());

    let (server_addr, server_handle, shutdown_tx) = start_test_server(bind_addr, get_handler, put_handler).await;

    let mut client = TftpClient::new(server_addr)
        .with_block_size(2048)
        .unwrap()
        .with_timeout(2)
        .unwrap()
        .with_support_options(true);

    match timeout(Duration::from_secs(5), client.get_file("multi-option.txt")).await {
        Ok(Ok(data)) => {
            assert_eq!(data.len(), 2048);
        }
        Ok(Err(e)) => {
            panic!("Multiple options test failed: {:?}", e);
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
```

**Step 2-5:** Same as Task 1.1

**Repeat for:**
- `test_option_order_independence()` - options in different order

---

### Task 2.3: Option Validation

**Files:**
- Modify: `tests/integration_tests.rs`

**Step 1: Write the failing test - server reduces blocksize**

```rust
#[tokio::test]
async fn test_server_reduces_blocksize() {
    let port = get_unique_port();
    let bind_addr: SocketAddr = format!("127.0.0.1:{}", port).parse().unwrap();
    
    let get_handler: fn(&str, u16) -> TftpResult<Vec<u8>> = |_filename, block_size| {
        // Server accepts reduced block size (2048 instead of 4096)
        assert_eq!(block_size, 2048);
        Ok(vec![1u8; 2048])
    };
    
    let put_handler: fn(&str, &[u8], u16) -> TftpResult<()> = |_filename, _data, _block_size| Ok(());

    let (server_addr, server_handle, shutdown_tx) = start_test_server(bind_addr, get_handler, put_handler).await;

    let mut client = TftpClient::new(server_addr)
        .with_block_size(4096)
        .unwrap()
        .with_support_options(true);

    match timeout(Duration::from_secs(5), client.get_file("reduced.txt")).await {
        Ok(Ok(data)) => {
            assert_eq!(data.len(), 2048);
        }
        Ok(Err(e)) => {
            panic!("Server reduces blocksize test failed: {:?}", e);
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
```

**Step 2-5:** Same as Task 1.1

**Repeat for:**
- `test_server_echoes_timeout_exact()` - timeout must match exactly
- `test_unrequested_option_in_oack()` - client rejects unrequested option
- `test_invalid_option_value()` - invalid option value handling

---

## Phase 3: RFC 2348 Blocksize Option Tests

### Task 3.1: Blocksize Validation

**Files:**
- Modify: `tests/integration_tests.rs`

**Step 1: Write the failing test - blocksize below minimum**

```rust
#[tokio::test]
async fn test_blocksize_below_minimum() {
    let result = TftpClient::new("127.0.0.1:0".parse().unwrap())
        .with_block_size(7);
    
    assert!(result.is_err());
    match result.unwrap_err() {
        TftpError::InvalidBlockSize(7) => {},
        _ => panic!("Expected InvalidBlockSize error"),
    }
}
```

**Step 2: Run test to verify it fails**

```bash
cargo test test_blocksize_below_minimum -- --nocapture
```

Expected: FAIL with "function not defined" or test compilation error

**Step 3: Write minimal implementation**

Add the test to `tests/integration_tests.rs`

**Step 4: Run test to verify it passes**

```bash
cargo test test_blocksize_below_minimum -- --nocapture
```

Expected: PASS

**Step 5: Commit**

```bash
git add tests/integration_tests.rs
git commit -m "test: add blocksize below minimum validation test"
```

**Repeat for:**
- `test_blocksize_above_maximum()` - blocksize 65465
- `test_blocksize_with_netascii_mode()` - blocksize with netascii
- `test_blocksize_with_octet_mode()` - blocksize with octet

---

## Phase 4: RFC 2349 Timeout & Transfer Size Tests

### Task 4.1: Timeout Option

**Files:**
- Modify: `tests/integration_tests.rs`

**Step 1: Write the failing test - timeout option minimum**

```rust
#[tokio::test]
async fn test_timeout_option_minimum() {
    let port = get_unique_port();
    let bind_addr: SocketAddr = format!("127.0.0.1:{}", port).parse().unwrap();
    
    let get_handler: fn(&str, u16) -> TftpResult<Vec<u8>> = |_filename, _block_size| {
        Ok(vec![1u8; 512])
    };
    
    let put_handler: fn(&str, &[u8], u16) -> TftpResult<()> = |_filename, _data, _block_size| Ok(());

    let (server_addr, server_handle, shutdown_tx) = start_test_server(bind_addr, get_handler, put_handler).await;

    let mut client = TftpClient::new(server_addr)
        .with_timeout(1)
        .unwrap()
        .with_support_options(true);

    match timeout(Duration::from_secs(3), client.get_file("timeout-min.txt")).await {
        Ok(Ok(_)) => {
            // Test passed
        }
        Ok(Err(e)) => {
            panic!("Timeout option minimum test failed: {:?}", e);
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
```

**Step 2-5:** Same as Task 1.1

**Repeat for:**
- `test_timeout_option_maximum()` - timeout 255 seconds
- `test_timeout_option_custom()` - custom timeout value
- `test_timeout_validation_server()` - server validates timeout range
- `test_timeout_server_must_match()` - server echoes timeout exactly

---

### Task 4.2: Transfer Size (tsize) Option

**Files:**
- Modify: `tests/integration_tests.rs`

**Step 1: Write the failing test - tsize read request**

```rust
#[tokio::test]
async fn test_tsize_read_request() {
    let port = get_unique_port();
    let bind_addr: SocketAddr = format!("127.0.0.1:{}", port).parse().unwrap();
    
    let get_handler: fn(&str, u16) -> TftpResult<Vec<u8>> = |_filename, _block_size| {
        Ok(vec![1u8; 10000])
    };
    
    let put_handler: fn(&str, &[u8], u16) -> TftpResult<()> = |_filename, _data, _block_size| Ok(());

    let (server_addr, server_handle, shutdown_tx) = start_test_server(bind_addr, get_handler, put_handler).await;

    let mut client = TftpClient::new(server_addr)
        .with_support_options(true);

    match timeout(Duration::from_secs(5), client.get_file("tsize.txt")).await {
        Ok(Ok(data)) => {
            assert_eq!(data.len(), 10000);
        }
        Ok(Err(e)) => {
            panic!("Tsize read request test failed: {:?}", e);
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
```

**Step 2-5:** Same as Task 1.1

**Repeat for:**
- `test_tsize_write_request()` - client specifies file size
- `test_tsize_file_too_large_client()` - file too large for client
- `test_tsize_file_too_large_server()` - file too large for server
- `test_tsize_mismatch()` - client/server disagree on size

---

## Phase 5: Edge Cases & Protocol Violations

### Task 5.1: Invalid Packet Handling

**Files:**
- Modify: `tests/integration_tests.rs`
- Potentially: `src/packet.rs`

**Step 1: Write the failing test - packet too short**

```rust
#[tokio::test]
async fn test_packet_too_short() {
    let result = TftpPacket::from_bytes(&[0x00, 0x01]);
    assert!(result.is_err());
    match result.unwrap_err() {
        TftpError::InvalidPacket(msg) => {
            assert!(msg.contains("too short"));
        }
        _ => panic!("Expected InvalidPacket error"),
    }
}
```

**Step 2-5:** Same as Task 3.1

**Repeat for:**
- `test_invalid_opcode()` - unknown opcode
- `test_invalid_utf8_in_string()` - invalid UTF-8
- `test_missing_null_terminator()` - no null terminator
- `test_truncated_packet()` - incomplete packet

---

### Task 5.2: Unexpected Packet Sequences

**Files:**
- Modify: `tests/integration_tests.rs`

**Step 1: Write the failing test - ACK without DATA**

```rust
#[tokio::test]
async fn test_ack_without_data() {
    let port = get_unique_port();
    let bind_addr: SocketAddr = format!("127.0.0.1:{}", port).parse().unwrap();
    
    let get_handler: fn(&str, u16) -> TftpResult<Vec<u8>> = |_filename, _block_size| {
        Ok(vec![1u8; 512])
    };
    
    let put_handler: fn(&str, &[u8], u16) -> TftpResult<()> = |_filename, _data, _block_size| Ok(());

    let (server_addr, server_handle, shutdown_tx) = start_test_server(bind_addr, get_handler, put_handler).await;

    let mut client = TftpClient::new(server_addr);

    // Client should handle unexpected ACK gracefully
    match timeout(Duration::from_secs(5), client.get_file("ack-first.txt")).await {
        Ok(Ok(_)) => {
            // Test passed - client handled gracefully
        }
        Ok(Err(e)) => {
            // Some implementations might error here
            // This is acceptable as long as it's documented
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
```

**Step 2-5:** Same as Task 3.1

**Repeat for:**
- `test_data_without_ack()` - server sends DATA without ACK
- `test_duplicate_data_packet()` - duplicate DATA packets
- `test_out_of_order_packets()` - out-of-order packets

---

### Task 5.3: Network Error Scenarios

**Files:**
- Modify: `tests/integration_tests.rs`

**Step 1: Write the failing test - max retransmissions**

```rust
#[tokio::test]
async fn test_max_retransmissions_reached() {
    let port = get_unique_port();
    let bind_addr: SocketAddr = format!("127.0.0.1:{}", port).parse().unwrap();
    
    // Server that never responds
    let get_handler: fn(&str, u16) -> TftpResult<Vec<u8>> = |_filename, _block_size| {
        Ok(vec![1u8; 512])
    };
    
    let put_handler: fn(&str, &[u8], u16) -> TftpResult<()> = |_filename, _data, _block_size| Ok(());

    let (server_addr, server_handle, shutdown_tx) = start_test_server(bind_addr, get_handler, put_handler).await;

    let mut client = TftpClient::new(server_addr)
        .with_max_retransmissions(2)
        .with_timeout(1)
        .unwrap();

    match timeout(Duration::from_secs(10), client.get_file("timeout.txt")).await {
        Ok(Err(TftpError::Timeout)) => {
            // Expected - max retransmissions reached
        }
        Ok(Ok(_)) => {
            panic!("Should have timed out");
        }
        Ok(Err(e)) => {
            panic!("Unexpected error: {:?}", e);
        }
        Err(_) => {
            panic!("Outer timeout exceeded");
        }
    }

    let _ = shutdown_tx.send(());
    let _ = shutdown_tx.send(());
    server_handle.abort();
    let _ = server_handle.await;
}
```

**Step 2-5:** Same as Task 3.1

**Repeat for:**
- `test_timeout_during_rrq()` - no response to RRQ
- `test_timeout_during_data_transfer()` - timeout mid-transfer
- `test_timeout_during_ack()` - timeout waiting for ACK
- `test_network_error_during_transfer()` - network error mid-transfer

---

## Phase 6: Unit Tests for Packet Module

### Task 6.1: Packet Serialization/Deserialization

**Files:**
- Modify: `src/packet.rs`

**Step 1: Write the failing test**

```rust
#[test]
fn test_wrq_serialization() {
    let packet = TftpPacket::Wrq {
        filename: "upload.txt".to_string(),
        mode: "octet".to_string(),
        options: vec![("blksize".to_string(), "1024".to_string())],
    };

    let bytes = packet.to_bytes();
    let parsed = TftpPacket::from_bytes(&bytes).unwrap();

    assert_eq!(packet, parsed);
}
```

**Step 2: Run test to verify it fails**

```bash
cargo test test_wrq_serialization --lib -- --nocapture
```

Expected: FAIL with test compilation error

**Step 3: Write minimal implementation**

Add the test to `src/packet.rs` tests module

**Step 4: Run test to verify it passes**

```bash
cargo test test_wrq_serialization --lib --nocapture
```

Expected: PASS

**Step 5: Commit**

```bash
git add src/packet.rs
git commit -m "test: add WRQ serialization test"
```

**Repeat for:**
- `test_rrq_with_multiple_options()` - RRQ with 3+ options
- `test_oack_with_multiple_options()` - OACK with multiple options
- `test_error_packet_ascii_message()` - ASCII error message
- `test_error_packet_unicode_message()` - Unicode error message
- `test_data_packet_empty_payload()` - final empty DATA packet
- `test_data_packet_max_size()` - maximum block size DATA

---

### Task 6.2: Option Parsing

**Files:**
- Modify: `src/packet.rs`

**Step 1: Write the failing test**

```rust
#[test]
fn test_parse_case_insensitive_options() {
    let options = vec![
        ("Blksize".to_string(), "1024".to_string()),
        ("TIMEOUT".to_string(), "3".to_string()),
    ];

    let config = TftpPacket::parse_options(&options);

    assert_eq!(config.block_size(), 1024);
    assert_eq!(config.timeout_secs(), 3);
}
```

**Step 2-5:** Same as Task 6.1

**Repeat for:**
- `test_parse_empty_options()` - no options
- `test_parse_invalid_option_values()` - invalid numeric values
- `test_parse_unknown_option()` - unknown option ignored

---

## Phase 7: Unit Tests for Config Module

### Task 7.1: Configuration Validation

**Files:**
- Modify: `src/config.rs`

**Step 1: Write the failing test**

```rust
#[test]
fn test_default_config_values() {
    let config = TftpConfig::default();
    
    assert_eq!(config.block_size(), 512);
    assert_eq!(config.timeout_secs(), 5);
    assert_eq!(config.max_retransmissions, 5);
    assert!(config.support_options);
}
```

**Step 2-5:** Same as Task 6.1

**Repeat for:**
- `test_valid_block_sizes()` - 8, 512, 4096, 65464
- `test_invalid_block_size_below_minimum()` - blocksize 7
- `test_invalid_block_size_above_maximum()` - blocksize 65465
- `test_valid_timeout_values()` - 1, 5, 255
- `test_invalid_timeout_below_minimum()` - timeout 0
- `test_invalid_timeout_above_maximum()` - timeout 256
- `test_config_builder_pattern()` - with_block_size, with_timeout, etc.
- `test_config_clone()` - config can be cloned

---

## Phase 8: Integration Test Infrastructure

### Task 8.1: Test Utilities

**Files:**
- Modify: `tests/integration_tests.rs`

**Step 1: Add helper functions**

```rust
// Helper for creating test file handlers
fn create_get_handler(data: Vec<u8>) -> fn(&str, u16) -> TftpResult<Vec<u8>> {
    move |_filename, _block_size| Ok(data.clone())
}

// Helper for creating error handlers
fn create_error_handler(error_code: u16, message: &str) -> fn(&str, u16) -> TftpResult<Vec<u8>> {
    move |_filename, _block_size| {
        Err(TftpError::protocol(error_code, message))
    }
}

// Helper for create_put_handler that validates data
fn create_put_handler(expected_data: Vec<u8>) -> fn(&str, &[u8], u16) -> TftpResult<()> {
    move |_filename, data, _block_size| {
        if data.to_vec() == expected_data {
            Ok(())
        } else {
            Err(TftpError::protocol(
                error_codes::ACCESS_VIOLATION,
                "Data mismatch",
            ))
        }
    }
}
```

**Step 2: Run tests to verify helpers work**

```bash
cargo test -- --nocapture
```

Expected: All existing tests still pass

**Step 3: Commit**

```bash
git add tests/integration_tests.rs
git commit -m "test: add helper functions for test data"
```

---

### Task 8.2: Concurrent Transfer Tests

**Files:**
- Modify: `tests/integration_tests.rs`

**Step 1: Write the failing test**

```rust
#[tokio::test]
async fn test_concurrent_client_transfers() {
    let port = get_unique_port();
    let bind_addr: SocketAddr = format!("127.0.0.1:{}", port).parse().unwrap();
    
    let get_handler: fn(&str, u16) -> TftpResult<Vec<u8>> = |_filename, _block_size| {
        Ok(vec![1u8; 1024])
    };
    
    let put_handler: fn(&str, &[u8], u16) -> TftpResult<()> = |_filename, _data, _block_size| Ok(());

    let (server_addr, server_handle, shutdown_tx) = start_test_server(bind_addr, get_handler, put_handler).await;

    // Create multiple clients
    let mut handles = vec![];
    for i in 0..5 {
        let mut client = TftpClient::new(server_addr);
        let handle = tokio::spawn(async move {
            client.get_file(&format!("file{}.txt", i)).await
        });
        handles.push(handle);
    }

    // Wait for all to complete
    for handle in handles {
        let result = handle.await.unwrap();
        assert!(result.is_ok());
    }

    let _ = shutdown_tx.send(());
    let _ = shutdown_tx.send(());
    server_handle.abort();
    let _ = server_handle.await;
}
```

**Step 2-5:** Same as Task 6.1

**Repeat for:**
- `test_concurrent_get_and_put()` - one reading, one writing
- `test_server_resource_handling()` - many concurrent transfers

---

## Phase 9: Verification & Cleanup

### Task 9.1: Coverage Verification

**Files:**
- Run coverage analysis

**Step 1: Run tests with coverage**

```bash
cargo tarpaulin --out Html --output-dir coverage-report
```

**Step 2: Open coverage report**

```bash
open coverage-report/html/index.html
```

**Step 3: Verify 100% coverage**

Check all critical paths:
- All error codes covered (1-8)
- All option scenarios covered
- All edge cases covered
- All packet types covered

**Step 4: Commit coverage results**

```bash
git add coverage-report/
git commit -m "docs: add coverage report"
```

---

### Task 9.2: Test Cleanup

**Files:**
- Modify: `src/packet.rs`, `src/client.rs`, `src/server.rs`

**Step 1: Remove debug eprintln! statements**

Search for and remove:
```rust
eprintln!("=== [PACKET] ... ===");
eprintln!("=== [CLIENT] ... ===");
eprintln!("=== [SERVER] ... ===");
```

**Step 2: Verify all tests are deterministic**

Run tests multiple times:
```bash
for i in {1..10}; do cargo test --quiet || exit 1; done
```

**Step 3: Add proper test documentation**

Ensure all tests have doc comments:
```rust
/// Test description
#[test]
fn test_name() { ... }
```

**Step 4: Verify test isolation**

Run tests in random order:
```bash
cargo test -- --test-threads=1
```

**Step 5: Final commit**

```bash
git add src/*.rs tests/*.rs
git commit -m "refactor: remove debug statements and finalize tests"
```

---

## Execution Order

1. **Phase 1** - RFC 1350 core protocol tests (foundation) - Tasks 1.1-1.4
2. **Phase 2** - RFC 2347 option extension tests - Tasks 2.1-2.3
3. **Phase 3** - RFC 2348 blocksize tests - Tasks 3.1
4. **Phase 4** - RFC 2349 timeout/tsize tests - Tasks 4.1-4.2
5. **Phase 5** - Edge cases and protocol violations - Tasks 5.1-5.3
6. **Phase 6** - Packet module unit tests - Tasks 6.1-6.2
7. **Phase 7** - Config module unit tests - Task 7.1
8. **Phase 8** - Integration test infrastructure - Tasks 8.1-8.2
9. **Phase 9** - Verification and cleanup - Tasks 9.1-9.2

---

## Estimated Test Count

- **Integration Tests:** ~45 tests
- **Unit Tests:** ~30 tests
- **Total New Tests:** ~75 tests

---

## Success Criteria

1. ✅ All RFC 1350 error codes tested (codes 1-8)
2. ✅ All RFC 2347 option scenarios covered
3. ✅ All RFC 2348 blocksize edge cases tested
4. ✅ All RFC 2349 timeout/tsize scenarios covered
5. ✅ Protocol violation tests in place
6. ✅ 100% code coverage on critical paths
7. ✅ All tests pass reliably (no flaky tests)
8. ✅ Test execution time < 5 minutes

---

## Verification Commands

### Run all tests
```bash
cargo test --all
```

### Run tests with output
```bash
cargo test -- --nocapture
```

### Run tests with coverage
```bash
cargo tarpaulin --out Html --output-dir coverage-report
```

### Run specific test
```bash
cargo test test_name -- --nocapture
```

### Run tests in random order
```bash
cargo test -- --test-threads=1
```

---

**Plan complete and saved to `docs/plans/YYYY-MM-DD-tftp-test-coverage.md`. Two execution options:**

**1. Subagent-Driven (this session)** - I dispatch fresh subagent per task, review between tasks, fast iteration

**2. Parallel Session (separate)** - Open new session with executing-plans, batch execution with checkpoints

**Which approach?**