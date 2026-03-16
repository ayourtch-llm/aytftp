//! TFTP Socket Abstraction
//!
//! This module provides a trait abstraction over UDP socket operations,
//! allowing for both real sockets and test wrappers (e.g., for packet loss simulation).

use std::fmt::Debug;
use std::net::SocketAddr;
use tokio::net::UdpSocket;

/// Trait abstracting UDP socket operations needed by TFTP client/server
///
/// This trait is implemented by the real `tokio::net::UdpSocket` and can be
/// implemented by test wrappers (e.g., for packet loss simulation).
#[async_trait::async_trait]
pub trait UdpSocketExt: Debug + Send + Sync {
    /// Send data to the specified address
    async fn send_to(&self, buf: &[u8], target: SocketAddr) -> std::io::Result<usize>;

    /// Receive data from the socket
    async fn recv_from(&self, buf: &mut [u8]) -> std::io::Result<(usize, SocketAddr)>;

    /// Get the local address the socket is bound to
    fn local_addr(&self) -> std::io::Result<SocketAddr>;

    /// Get the socket as a reference for reading (for timeout wrapping)
    fn as_socket(&self) -> &UdpSocket;
}

#[async_trait::async_trait]
impl UdpSocketExt for UdpSocket {
    async fn send_to(&self, buf: &[u8], target: SocketAddr) -> std::io::Result<usize> {
        UdpSocket::send_to(self, buf, target).await
    }

    async fn recv_from(&self, buf: &mut [u8]) -> std::io::Result<(usize, SocketAddr)> {
        UdpSocket::recv_from(self, buf).await
    }

    fn local_addr(&self) -> std::io::Result<SocketAddr> {
        UdpSocket::local_addr(self)
    }

    fn as_socket(&self) -> &UdpSocket {
        self
    }
}
