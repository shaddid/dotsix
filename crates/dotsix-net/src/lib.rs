//! quinn transport for the section 9.1 channels (DR-004).
//!
//! | Channel | Carried as |
//! |---|---|
//! | State | One RFC 9221 datagram per message |
//! | Lifecycle | Frames on the connection's one bidirectional stream, in order |
//! | Control | Frames on the same stream, in order with lifecycle frames |
//!
//! A client opens the stream and first sends a hello frame naming the
//! [`ConnectionId`] it takes; the server refuses unknown or taken ids. This
//! is the scale track's stand-in for authentication: sessions are encrypted
//! and the server is authenticated by its certificate, but clients are not.
//!
//! The server accepts on several endpoints (one UDP socket each, DR-004),
//! and handshakes are admitted a bounded number at a time, so a join wave
//! cannot flood the handshake drivers. Both sides run quinn on a `tokio`
//! runtime and hand received messages to a [`Sink`] callback.

mod client;
mod config;
pub mod driver;
mod link;
mod server;

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use dotsix_protocol::ids::ConnectionId;

pub use client::{Client, ClientOptions, Connected};
pub use config::{INITIAL_MTU, SERVER_NAME, SOCKET_BUFFER, STATE_BUDGET};
pub use link::Link;
pub use server::{Sender, Server, ServerOptions};

/// Logical channel of a message.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Channel {
    /// Reliable, ordered lifecycle messages.
    Lifecycle,
    /// Unreliable state messages.
    State,
    /// Reliable messages for the harness or session control, ordered with
    /// lifecycle messages.
    Control,
}

/// Something that happened on a connection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Event {
    /// A message arrived.
    Message {
        /// The connection.
        conn: ConnectionId,
        /// Its channel.
        channel: Channel,
        /// The payload.
        bytes: Vec<u8>,
    },
    /// The connection completed its handshake and hello.
    Connected(ConnectionId),
    /// The connection closed.
    Closed(ConnectionId),
}

/// Receives events from the transport's threads. It is called from async
/// tasks, so it should not block for long.
pub type Sink = Arc<dyn Fn(Event) + Send + Sync>;

/// Errors from setting up an endpoint or connection.
pub type Error = Box<dyn std::error::Error + Send + Sync>;

/// Traffic counters, shared by every connection of one side.
#[derive(Debug, Default)]
struct Counters {
    datagrams_sent: AtomicU64,
    datagrams_received: AtomicU64,
    datagram_failures: AtomicU64,
    frames_sent: AtomicU64,
    frames_received: AtomicU64,
    bytes_sent: AtomicU64,
    bytes_received: AtomicU64,
    lost_packets: AtomicU64,
    sent_packets: AtomicU64,
}

impl Counters {
    fn add(counter: &AtomicU64, value: u64) {
        counter.fetch_add(value, Ordering::Relaxed);
    }

    fn snapshot(&self) -> NetStats {
        let load = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        NetStats {
            datagrams_sent: load(&self.datagrams_sent),
            datagrams_received: load(&self.datagrams_received),
            datagram_failures: load(&self.datagram_failures),
            frames_sent: load(&self.frames_sent),
            frames_received: load(&self.frames_received),
            bytes_sent: load(&self.bytes_sent),
            bytes_received: load(&self.bytes_received),
            sent_packets: load(&self.sent_packets),
            lost_packets: load(&self.lost_packets),
        }
    }
}

/// Traffic so far, as the application sees it, plus UDP packets from quinn's
/// path statistics of connections that have closed.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct NetStats {
    /// State messages handed to quinn.
    pub datagrams_sent: u64,
    /// State messages received.
    pub datagrams_received: u64,
    /// State messages quinn refused: too large, or the connection was gone.
    pub datagram_failures: u64,
    /// Lifecycle and control frames queued.
    pub frames_sent: u64,
    /// Lifecycle and control frames received.
    pub frames_received: u64,
    /// Payload bytes sent.
    pub bytes_sent: u64,
    /// Payload bytes received.
    pub bytes_received: u64,
    /// UDP packets sent by closed connections.
    pub sent_packets: u64,
    /// Of those, packets quinn declared lost.
    pub lost_packets: u64,
}
