//! Packet loss simulation for TFTP testing
//!
//! This module provides a `LossyUdpSocket` wrapper that simulates packet loss
//! for testing TFTP client/server behavior under network error conditions.

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::net::UdpSocket;

use aytftp::socket::UdpSocketExt;

/// Lossy UDP socket wrapper that simulates packet loss
///
/// Uses deterministic seeding via LCG for reproducible test results.
#[derive(Debug)]
pub struct LossyUdpSocket {
    /// Inner real UDP socket
    inner: UdpSocket,
    /// Packet loss simulator
    loss_sim: Arc<PacketLossSimulator>,
}

impl LossyUdpSocket {
    /// Create a new lossy socket wrapper
    pub fn new(
        inner: UdpSocket,
        seed: u64,
        loss_rate: f64,
    ) -> Self {
        let loss_sim = Arc::new(PacketLossSimulator::new(seed, loss_rate));
        
        // Discard first LCG value to avoid dropping the initial packet
        // This ensures the first packet (RRQ/WRQ) has a fair chance of going through
        tokio::spawn({
            let sim_clone = Arc::clone(&loss_sim);
            async move {
                let _ = sim_clone.should_drop_packet().await;
            }
        });
        
        Self {
            inner,
            loss_sim,
        }
    }

    /// Get the inner socket
    pub fn inner(&self) -> &UdpSocket {
        &self.inner
    }
}

#[async_trait::async_trait]
impl UdpSocketExt for LossyUdpSocket {
    async fn send_to(&self, buf: &[u8], target: SocketAddr) -> std::io::Result<usize> {
        // Check if packet should be dropped
        if self.loss_sim.should_drop_packet().await {
            tracing::debug!("Packet dropped on send (simulated loss)");
            // Return success but packet is "lost" - simulate network dropping it
            // We return the size that would have been sent
            return Ok(buf.len());
        }

        self.inner.send_to(buf, target).await
    }

    async fn recv_from(&self, buf: &mut [u8]) -> std::io::Result<(usize, SocketAddr)> {
        // First receive the packet
        let (len, addr) = self.inner.recv_from(buf).await?;

        // Check if packet should be dropped
        if self.loss_sim.should_drop_packet().await {
            tracing::debug!("Packet dropped on recv (simulated loss), re-reading");
            // Simulate packet loss by dropping this packet and reading the next one
            // This creates a loop that keeps receiving until we get a non-dropped packet
            return self.recv_from(buf).await;
        }

        tracing::debug!("Packet received successfully (len={})", len);
        Ok((len, addr))
    }

    fn local_addr(&self) -> std::io::Result<SocketAddr> {
        self.inner.local_addr()
    }

    fn as_socket(&self) -> &UdpSocket {
        &self.inner
    }
}

/// Packet loss simulator with deterministic seeding
#[derive(Debug)]
pub struct PacketLossSimulator {
    /// Seed for deterministic random number generation
    seed: u64,
    /// Packet loss probability (0.0 = no loss, 1.0 = all packets lost)
    loss_rate: f64,
    /// Counter for packet sequence (used with seed for determinism)
    packet_counter: AtomicU64,
    /// Current LCG state (initialized from seed)
    state: AtomicU64,
}

impl PacketLossSimulator {
    /// Create a new packet loss simulator with the given seed and loss rate
    pub fn new(seed: u64, loss_rate: f64) -> Self {
        // Initialize state from seed (ensure non-zero)
        let initial_state = seed.wrapping_add(1);
        Self {
            seed,
            loss_rate,
            packet_counter: AtomicU64::new(0),
            state: AtomicU64::new(initial_state),
        }
    }

    /// Determine if a packet should be "lost" based on the seed and loss rate
    /// Uses a simple LCG (Linear Congruential Generator) for deterministic randomness
    pub async fn should_drop_packet(&self) -> bool {
        // Update LCG state atomically
        let m: u64 = 1 << 32; // 2^32
        let a: u64 = 1664525;
        let c: u64 = 1013904223;
        
        let old_state = self.state.fetch_update(
            Ordering::SeqCst,
            Ordering::SeqCst,
            |s| Some((a.wrapping_mul(s).wrapping_add(c)) % m)
        ).expect("state update should succeed");

        // Get random value in range [0, 1)
        let random_value = (old_state as f64) / (m as f64);
        
        let should_drop = random_value < self.loss_rate;
        tracing::trace!("Packet check: state={}, random={}, loss_rate={}, drop={}", 
            old_state, random_value, self.loss_rate, should_drop);
        
        should_drop
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_deterministic_loss_patterns() {
        let sim1 = PacketLossSimulator::new(42, 0.3);
        let sim2 = PacketLossSimulator::new(42, 0.3);

        let mut drops1 = Vec::new();
        let mut drops2 = Vec::new();

        for _ in 0..100 {
            drops1.push(sim1.should_drop_packet().await);
            drops2.push(sim2.should_drop_packet().await);
        }

        assert_eq!(drops1, drops2, "Same seed should produce identical patterns");
    }

    #[tokio::test]
    async fn test_different_seeds_different_patterns() {
        let sim1 = PacketLossSimulator::new(42, 0.3);
        let sim2 = PacketLossSimulator::new(43, 0.3);

        let mut drops1 = Vec::new();
        let mut drops2 = Vec::new();

        for _ in 0..100 {
            drops1.push(sim1.should_drop_packet().await);
            drops2.push(sim2.should_drop_packet().await);
        }

        assert_ne!(drops1, drops2, "Different seeds should produce different patterns");
    }
}
