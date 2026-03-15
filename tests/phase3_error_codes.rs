//! Phase 3: RFC 1350 Error Code Tests
//!
//! Comprehensive tests for RFC 1350 TFTP error codes:
//! - Error code 1: FILE_NOT_FOUND
//! - Error code 2: ACCESS_VIOLATION
//! - Error code 3: DISK_FULL
//! - Error code 4: ILLEGAL_OPERATION
//! - Error code 5: UNKNOWN_TRANSFER_ID
//! - Error code 6: FILE_ALREADY_EXISTS
//! - Error code 7: NO_SUCH_USER
//! - Error code 8: OPTION_NEGOTIATION_FAILED

use aytftp::client::TftpClient;
use aytftp::error::{TftpError, TftpResult};
use aytftp::server::TftpServer;
use aytftp::error_codes;
use std::net::SocketAddr;
use std::time::Duration;
use tokio::sync::broadcast;

/// Helper to get a unique port for testing
fn get_unique_port() -> u16 {
    use std::net::TcpListener;
    TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port()
}

/// Helper to create a TftpServer on a random port
async fn create_test_server(
    get_handler: fn(&str, u16) -> TftpResult<Vec<u8>>,
    put_handler: fn(&str, &[u8], u16) -> TftpResult<()>,
) -> (SocketAddr, tokio::task::JoinHandle<()>, broadcast::Sender<()>) {
    let port = get_unique_port();
    let addr = SocketAddr::new("127.0.0.1".parse().unwrap(), port);
    let server = TftpServer::new(addr)
        .with_get_handler(get_handler)
        .with_put_handler(put_handler);
    
    let shutdown_tx = server.shutdown_sender();
    let actual_addr = server.requested_bind_addr();
    
    let handle = tokio::spawn(async move {
        let _ = server.serve().await;
    });
    
    tokio::time::sleep(Duration::from_millis(100)).await;
    
    (actual_addr, handle, shutdown_tx)
}

/// Test 1: FILE_NOT_FOUND error (error code 1)
#[tokio::test]
async fn test_file_not_found_error() {
    tracing::info!("Test: FILE_NOT_FOUND error (code 1)");
    
    // Handler that returns FILE_NOT_FOUND
    fn handler(_filename: &str, _block_size: u16) -> TftpResult<Vec<u8>> {
        Err(TftpError::protocol(error_codes::FILE_NOT_FOUND, "File not found"))
    }
    
    fn put_handler(_filename: &str, _data: &[u8], _block_size: u16) -> TftpResult<()> {
        Ok(())
    }
    
    let (addr, _handle, _shutdown_tx) = create_test_server(handler, put_handler).await;
    
    let mut client = TftpClient::new(addr);
    let result = client.get_file("nonexistent.txt").await;
    
    assert!(result.is_err(), "Expected FILE_NOT_FOUND error");
    match result.unwrap_err() {
        TftpError::Protocol { code, message } => {
            assert_eq!(code, error_codes::FILE_NOT_FOUND);
            assert!(message.contains("File not found"));
            tracing::info!("Got expected FILE_NOT_FOUND error");
        }
        e => panic!("Expected TftpError::Protocol with code 1, got {:?}", e),
    }
}

/// Test 2: ACCESS_VIOLATION error (error code 2)
#[tokio::test]
async fn test_access_violation_error() {
    tracing::info!("Test: ACCESS_VIOLATION error (code 2)");
    
    // Handler that returns ACCESS_VIOLATION
    fn handler(_filename: &str, _block_size: u16) -> TftpResult<Vec<u8>> {
        Err(TftpError::protocol(error_codes::ACCESS_VIOLATION, "Access denied"))
    }
    
    fn put_handler(_filename: &str, _data: &[u8], _block_size: u16) -> TftpResult<()> {
        Ok(())
    }
    
    let (addr, _handle, _shutdown_tx) = create_test_server(handler, put_handler).await;
    
    let mut client = TftpClient::new(addr);
    let result = client.get_file("protected.txt").await;
    
    assert!(result.is_err(), "Expected ACCESS_VIOLATION error");
    match result.unwrap_err() {
        TftpError::Protocol { code, message } => {
            assert_eq!(code, error_codes::ACCESS_VIOLATION);
            assert!(message.contains("Access denied"));
            tracing::info!("Got expected ACCESS_VIOLATION error");
        }
        e => panic!("Expected TftpError::Protocol with code 2, got {:?}", e),
    }
}

/// Test 3: DISK_FULL error (error code 3)
#[tokio::test]
async fn test_disk_full_error() {
    tracing::info!("Test: DISK_FULL error (code 3)");
    
    // Handler that returns DISK_FULL
    fn handler(_filename: &str, _block_size: u16) -> TftpResult<Vec<u8>> {
        Err(TftpError::protocol(error_codes::DISK_FULL, "Disk full"))
    }
    
    fn put_handler(_filename: &str, _data: &[u8], _block_size: u16) -> TftpResult<()> {
        Ok(())
    }
    
    let (addr, _handle, _shutdown_tx) = create_test_server(handler, put_handler).await;
    
    let mut client = TftpClient::new(addr);
    let result = client.get_file("largefile.txt").await;
    
    assert!(result.is_err(), "Expected DISK_FULL error");
    match result.unwrap_err() {
        TftpError::Protocol { code, message } => {
            assert_eq!(code, error_codes::DISK_FULL);
            assert!(message.contains("Disk full"));
            tracing::info!("Got expected DISK_FULL error");
        }
        e => panic!("Expected TftpError::Protocol with code 3, got {:?}", e),
    }
}

/// Test 4: ILLEGAL_OPERATION error (error code 4)
#[tokio::test]
async fn test_illegal_operation_error() {
    tracing::info!("Test: ILLEGAL_OPERATION error (code 4)");
    
    // Handler that returns ILLEGAL_OPERATION
    fn handler(_filename: &str, _block_size: u16) -> TftpResult<Vec<u8>> {
        Err(TftpError::protocol(error_codes::ILLEGAL_OPERATION, "Illegal operation"))
    }
    
    fn put_handler(_filename: &str, _data: &[u8], _block_size: u16) -> TftpResult<()> {
        Ok(())
    }
    
    let (addr, _handle, _shutdown_tx) = create_test_server(handler, put_handler).await;
    
    let mut client = TftpClient::new(addr);
    let result = client.get_file("unsupported.txt").await;
    
    assert!(result.is_err(), "Expected ILLEGAL_OPERATION error");
    match result.unwrap_err() {
        TftpError::Protocol { code, message } => {
            assert_eq!(code, error_codes::ILLEGAL_OPERATION);
            assert!(message.contains("Illegal operation"));
            tracing::info!("Got expected ILLEGAL_OPERATION error");
        }
        e => panic!("Expected TftpError::Protocol with code 4, got {:?}", e),
    }
}

/// Test 5: UNKNOWN_TRANSFER_ID error (error code 5)
#[tokio::test]
async fn test_unknown_transfer_id_error() {
    tracing::info!("Test: UNKNOWN_TRANSFER_ID error (code 5)");
    
    // Handler that returns UNKNOWN_TRANSFER_ID
    fn handler(_filename: &str, _block_size: u16) -> TftpResult<Vec<u8>> {
        Err(TftpError::protocol(error_codes::UNKNOWN_TRANSFER_ID, "Unknown transfer ID"))
    }
    
    fn put_handler(_filename: &str, _data: &[u8], _block_size: u16) -> TftpResult<()> {
        Ok(())
    }
    
    let (addr, _handle, _shutdown_tx) = create_test_server(handler, put_handler).await;
    
    let mut client = TftpClient::new(addr);
    let result = client.get_file("invalid.txt").await;
    
    assert!(result.is_err(), "Expected UNKNOWN_TRANSFER_ID error");
    match result.unwrap_err() {
        TftpError::Protocol { code, message } => {
            assert_eq!(code, error_codes::UNKNOWN_TRANSFER_ID);
            assert!(message.contains("Unknown transfer ID"));
            tracing::info!("Got expected UNKNOWN_TRANSFER_ID error");
        }
        e => panic!("Expected TftpError::Protocol with code 5, got {:?}", e),
    }
}

/// Test 6: FILE_ALREADY_EXISTS error (error code 6)
#[tokio::test]
async fn test_file_already_exists_error() {
    tracing::info!("Test: FILE_ALREADY_EXISTS error (code 6)");
    
    // Handler that returns FILE_ALREADY_EXISTS
    fn handler(_filename: &str, _block_size: u16) -> TftpResult<Vec<u8>> {
        Err(TftpError::protocol(error_codes::FILE_ALREADY_EXISTS, "File already exists"))
    }
    
    fn put_handler(_filename: &str, _data: &[u8], _block_size: u16) -> TftpResult<()> {
        Ok(())
    }
    
    let (addr, _handle, _shutdown_tx) = create_test_server(handler, put_handler).await;
    
    let mut client = TftpClient::new(addr);
    let result = client.get_file("existing.txt").await;
    
    assert!(result.is_err(), "Expected FILE_ALREADY_EXISTS error");
    match result.unwrap_err() {
        TftpError::Protocol { code, message } => {
            assert_eq!(code, error_codes::FILE_ALREADY_EXISTS);
            assert!(message.contains("File already exists"));
            tracing::info!("Got expected FILE_ALREADY_EXISTS error");
        }
        e => panic!("Expected TftpError::Protocol with code 6, got {:?}", e),
    }
}

/// Test 7: NO_SUCH_USER error (error code 7)
#[tokio::test]
async fn test_no_such_user_error() {
    tracing::info!("Test: NO_SUCH_USER error (code 7)");
    
    // Handler that returns NO_SUCH_USER
    fn handler(_filename: &str, _block_size: u16) -> TftpResult<Vec<u8>> {
        Err(TftpError::protocol(error_codes::NO_SUCH_USER, "No such user"))
    }
    
    fn put_handler(_filename: &str, _data: &[u8], _block_size: u16) -> TftpResult<()> {
        Ok(())
    }
    
    let (addr, _handle, _shutdown_tx) = create_test_server(handler, put_handler).await;
    
    let mut client = TftpClient::new(addr);
    let result = client.get_file("unauthorized.txt").await;
    
    assert!(result.is_err(), "Expected NO_SUCH_USER error");
    match result.unwrap_err() {
        TftpError::Protocol { code, message } => {
            assert_eq!(code, error_codes::NO_SUCH_USER);
            assert!(message.contains("No such user"));
            tracing::info!("Got expected NO_SUCH_USER error");
        }
        e => panic!("Expected TftpError::Protocol with code 7, got {:?}", e),
    }
}

/// Test 8: OPTION_NEGOTIATION_FAILED error (error code 8)
#[tokio::test]
async fn test_option_negotiation_failed_error() {
    tracing::info!("Test: OPTION_NEGOTIATION_FAILED error (code 8)");
    
    // Handler that returns OPTION_NEGOTIATION_FAILED
    fn handler(_filename: &str, _block_size: u16) -> TftpResult<Vec<u8>> {
        Err(TftpError::protocol(error_codes::OPTION_NEGOTIATION_FAILED, "Option negotiation failed"))
    }
    
    fn put_handler(_filename: &str, _data: &[u8], _block_size: u16) -> TftpResult<()> {
        Ok(())
    }
    
    let (addr, _handle, _shutdown_tx) = create_test_server(handler, put_handler).await;
    
    let mut client = TftpClient::new(addr)
        .with_support_options(false)
        .with_block_size(1024)
        .unwrap();
    let result = client.get_file("negotiation.txt").await;
    
    assert!(result.is_err(), "Expected OPTION_NEGOTIATION_FAILED error");
    match result.unwrap_err() {
        TftpError::Protocol { code, message } => {
            assert_eq!(code, error_codes::OPTION_NEGOTIATION_FAILED);
            assert!(message.contains("Option negotiation failed"));
            tracing::info!("Got expected OPTION_NEGOTIATION_FAILED error");
        }
        e => panic!("Expected TftpError::Protocol with code 8, got {:?}", e),
    }
}

/// Test 9: NOT_DEFINED error (error code 0)
#[tokio::test]
async fn test_not_defined_error() {
    tracing::info!("Test: NOT_DEFINED error (code 0)");
    
    // Handler that returns NOT_DEFINED
    fn handler(_filename: &str, _block_size: u16) -> TftpResult<Vec<u8>> {
        Err(TftpError::protocol(error_codes::NOT_DEFINED, "Undefined error"))
    }
    
    fn put_handler(_filename: &str, _data: &[u8], _block_size: u16) -> TftpResult<()> {
        Ok(())
    }
    
    let (addr, _handle, _shutdown_tx) = create_test_server(handler, put_handler).await;
    
    let mut client = TftpClient::new(addr);
    let result = client.get_file("undefined.txt").await;
    
    assert!(result.is_err(), "Expected NOT_DEFINED error");
    match result.unwrap_err() {
        TftpError::Protocol { code, message } => {
            assert_eq!(code, error_codes::NOT_DEFINED);
            assert!(message.contains("Undefined error"));
            tracing::info!("Got expected NOT_DEFINED error");
        }
        e => panic!("Expected TftpError::Protocol with code 0, got {:?}", e),
    }
}

/// Test 10: Verify error code constants are correct
#[test]
fn test_error_code_constants() {
    // Verify all RFC 1350 error codes are defined correctly
    assert_eq!(aytftp::error_codes::NOT_DEFINED, 0);
    assert_eq!(aytftp::error_codes::FILE_NOT_FOUND, 1);
    assert_eq!(aytftp::error_codes::ACCESS_VIOLATION, 2);
    assert_eq!(aytftp::error_codes::DISK_FULL, 3);
    assert_eq!(aytftp::error_codes::ILLEGAL_OPERATION, 4);
    assert_eq!(aytftp::error_codes::UNKNOWN_TRANSFER_ID, 5);
    assert_eq!(aytftp::error_codes::FILE_ALREADY_EXISTS, 6);
    assert_eq!(aytftp::error_codes::NO_SUCH_USER, 7);
    assert_eq!(aytftp::error_codes::OPTION_NEGOTIATION_FAILED, 8);
    
    tracing::info!("All error code constants verified");
}

/// Test 11: Error message formatting
#[test]
fn test_error_message_formatting() {
    let error = TftpError::protocol(error_codes::FILE_NOT_FOUND, "Custom message");
    let msg = format!("{}", error);
    
    assert!(msg.contains("Custom message"));
    tracing::info!("Error message formatting: {}", msg);
}

/// Test 12: Error conversion from TftpPacket
#[tokio::test]
async fn test_error_from_tftp_packet() {
    use aytftp::packet::TftpPacket;
    
    let _packet = TftpPacket::Error {
        code: error_codes::FILE_NOT_FOUND,
        message: "File does not exist".to_string(),
    };
    
    let error = TftpError::from_tftp_packet(error_codes::FILE_NOT_FOUND, "File does not exist");
    
    match error {
        TftpError::Protocol { code, message } => {
            assert_eq!(code, error_codes::FILE_NOT_FOUND);
            assert_eq!(message, "File does not exist");
        }
        e => panic!("Expected TftpError::Protocol, got {:?}", e),
    }
    
    tracing::info!("Error conversion from packet works correctly");
}