//! The benchmark workload, shared by every backend, and its reports.
//!
//! Sizes match the pipeline skeleton's measurements (DR-003): each tick the
//! server sends every client one unreliable state datagram of about 250
//! bytes, and each client sends one of about 27 bytes. Once a second per
//! client the server sends a small reliable lifecycle message, which the
//! client echoes on the same reliable channel so the server can time the
//! round trip.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use dotsix_server::metrics::Histogram;
use serde::{Deserialize, Serialize};

/// First byte of a state datagram.
pub const KIND_STATE: u8 = 0;
/// First byte of a server lifecycle message.
pub const KIND_LIFECYCLE: u8 = 1;
/// First byte of a client's echo of a lifecycle message.
pub const KIND_ECHO: u8 = 2;
/// First byte of the server's last message: the run is over.
pub const KIND_END: u8 = 3;
/// First byte of the client's first reliable message, which opens the channel.
pub const KIND_HELLO: u8 = 4;

/// Workload parameters.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct Workload {
    /// Client connections.
    pub clients: usize,
    /// Ticks per second.
    pub tick_hz: u32,
    /// Server-to-client state datagram size.
    pub down_bytes: usize,
    /// Client-to-server state datagram size.
    pub up_bytes: usize,
    /// Reliable message size, both directions.
    pub reliable_bytes: usize,
    /// Ticks between lifecycle messages to one client.
    pub lifecycle_every: u64,
    /// Seconds between all clients connecting and the measured window.
    pub warmup_seconds: f64,
    /// Length of the measured window.
    pub seconds: f64,
    /// Longest wait for every client to connect.
    pub join_timeout_seconds: f64,
}

impl Workload {
    /// The skeleton-derived workload for `clients` connections.
    pub fn new(clients: usize, seconds: f64) -> Self {
        Self {
            clients,
            tick_hz: 30,
            down_bytes: 250,
            up_bytes: 27,
            reliable_bytes: 24,
            lifecycle_every: 30,
            warmup_seconds: 3.0,
            seconds,
            join_timeout_seconds: 120.0,
        }
    }

    /// Time between ticks.
    pub fn tick(&self) -> Duration {
        Duration::from_secs_f64(1.0 / f64::from(self.tick_hz))
    }
}

/// Microseconds since the Unix epoch: both processes run on one host, so
/// differences are one-way latencies.
pub fn now_micros() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_micros() as u64)
}

/// Writes a message of `size` bytes: kind, a 64-bit value, the send time.
pub fn fill(buffer: &mut Vec<u8>, size: usize, kind: u8, value: u64) {
    buffer.clear();
    buffer.resize(size.max(17), 0);
    buffer[0] = kind;
    buffer[1..9].copy_from_slice(&value.to_le_bytes());
    buffer[9..17].copy_from_slice(&now_micros().to_le_bytes());
}

/// A parsed message: kind, value, send time.
pub fn parse(bytes: &[u8]) -> Option<(u8, u64, u64)> {
    if bytes.len() < 17 {
        return None;
    }
    let value = u64::from_le_bytes(bytes[1..9].try_into().ok()?);
    let sent = u64::from_le_bytes(bytes[9..17].try_into().ok()?);
    Some((bytes[0], value, sent))
}

/// Microseconds since `sent`, from a message's send time.
pub fn age_micros(sent: u64) -> u64 {
    now_micros().saturating_sub(sent)
}

/// Quantiles of a histogram, in its recorded unit.
#[derive(Debug, Default, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct Summary {
    /// Samples.
    pub count: u64,
    /// Median.
    pub p50: u64,
    /// 95th percentile.
    pub p95: u64,
    /// 99th percentile.
    pub p99: u64,
    /// Largest sample.
    pub max: u64,
}

impl Summary {
    /// Summarizes `histogram`.
    pub fn of(histogram: &Histogram) -> Self {
        Self {
            count: histogram.count(),
            p50: histogram.quantile(0.5),
            p95: histogram.quantile(0.95),
            p99: histogram.quantile(0.99),
            max: histogram.max(),
        }
    }
}

/// Traffic counters over a window.
#[derive(Debug, Default, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct Traffic {
    /// Unreliable datagrams sent.
    pub datagrams_sent: u64,
    /// Unreliable datagrams received.
    pub datagrams_received: u64,
    /// Reliable messages sent.
    pub reliable_sent: u64,
    /// Reliable messages received.
    pub reliable_received: u64,
    /// Application payload bytes sent.
    pub bytes_sent: u64,
    /// Application payload bytes received.
    pub bytes_received: u64,
    /// Sends the transport refused or dropped locally.
    pub send_errors: u64,
}

impl Traffic {
    /// `self - earlier`, field by field.
    pub fn since(&self, earlier: &Self) -> Self {
        Self {
            datagrams_sent: self.datagrams_sent - earlier.datagrams_sent,
            datagrams_received: self.datagrams_received - earlier.datagrams_received,
            reliable_sent: self.reliable_sent - earlier.reliable_sent,
            reliable_received: self.reliable_received - earlier.reliable_received,
            bytes_sent: self.bytes_sent - earlier.bytes_sent,
            bytes_received: self.bytes_received - earlier.bytes_received,
            send_errors: self.send_errors - earlier.send_errors,
        }
    }

    /// Messages in both directions.
    pub fn messages(&self) -> u64 {
        self.datagrams_sent + self.datagrams_received + self.reliable_sent + self.reliable_received
    }
}

/// What the server process measured.
#[derive(Debug, Default, Clone, PartialEq, Serialize, Deserialize)]
pub struct ServerReport {
    /// Backend name.
    pub backend: String,
    /// Connections established.
    pub connected: usize,
    /// Seconds from the first connection to the last.
    pub join_seconds: f64,
    /// Process CPU seconds while clients connected.
    pub join_cpu_seconds: f64,
    /// Length of the measured window.
    pub window_seconds: f64,
    /// Process CPU seconds in the window, all threads.
    pub cpu_seconds: f64,
    /// Resident memory before listening, bytes.
    pub rss_idle: u64,
    /// Resident memory with every client connected, bytes.
    pub rss_connected: u64,
    /// Traffic in the window.
    pub window: Traffic,
    /// Traffic over the whole run.
    pub total: Traffic,
    /// Reliable round trip, server send to echo receipt, µs.
    pub reliable_rtt_us: Summary,
    /// Client-to-server state datagram age on receipt, µs.
    pub up_latency_us: Summary,
    /// Threads the server's transport work ran on, as configured.
    pub threads: String,
}

/// What the client process measured.
#[derive(Debug, Default, Clone, PartialEq, Serialize, Deserialize)]
pub struct ClientReport {
    /// Backend name.
    pub backend: String,
    /// Connections established.
    pub connected: usize,
    /// Connections that failed to establish.
    pub failed: usize,
    /// Connections that saw the server's end message.
    pub ended: usize,
    /// Time to establish each connection, µs.
    pub connect_us: Summary,
    /// Server-to-client state datagram age on receipt, µs.
    pub down_latency_us: Summary,
    /// Server lifecycle message age on receipt, µs.
    pub reliable_latency_us: Summary,
    /// Lifecycle messages received out of order or twice.
    pub reliable_disorder: u64,
    /// Traffic over the whole run.
    pub total: Traffic,
    /// Process CPU seconds, all threads.
    pub cpu_seconds: f64,
}

/// Process CPU time so far.
pub fn process_cpu() -> Duration {
    cpu_time::ProcessTime::now().as_duration()
}

/// Resident memory of this process, bytes.
pub fn resident_bytes() -> u64 {
    memory_stats::memory_stats().map_or(0, |stats| stats.physical_mem as u64)
}

/// Prints a report as one line the orchestrator recognizes.
pub fn emit<T: Serialize>(tag: &str, report: &T) {
    match serde_json::to_string(report) {
        Ok(json) => println!("{tag} {json}"),
        Err(error) => eprintln!("cannot serialize report: {error}"),
    }
}

/// Traffic counters shared between threads.
#[derive(Debug, Default)]
pub struct Counters {
    datagrams_sent: AtomicU64,
    datagrams_received: AtomicU64,
    reliable_sent: AtomicU64,
    reliable_received: AtomicU64,
    bytes_sent: AtomicU64,
    bytes_received: AtomicU64,
    send_errors: AtomicU64,
}

impl Counters {
    /// Counts a datagram sent.
    pub fn datagram_sent(&self, bytes: usize) {
        self.datagrams_sent.fetch_add(1, Ordering::Relaxed);
        self.bytes_sent.fetch_add(bytes as u64, Ordering::Relaxed);
    }

    /// Counts a datagram received.
    pub fn datagram_received(&self, bytes: usize) {
        self.datagrams_received.fetch_add(1, Ordering::Relaxed);
        self.bytes_received
            .fetch_add(bytes as u64, Ordering::Relaxed);
    }

    /// Counts a reliable message sent.
    pub fn reliable_sent(&self, bytes: usize) {
        self.reliable_sent.fetch_add(1, Ordering::Relaxed);
        self.bytes_sent.fetch_add(bytes as u64, Ordering::Relaxed);
    }

    /// Counts a reliable message received.
    pub fn reliable_received(&self, bytes: usize) {
        self.reliable_received.fetch_add(1, Ordering::Relaxed);
        self.bytes_received
            .fetch_add(bytes as u64, Ordering::Relaxed);
    }

    /// Counts a failed or locally dropped send.
    pub fn send_error(&self) {
        self.send_errors.fetch_add(1, Ordering::Relaxed);
    }

    /// The counts so far.
    pub fn snapshot(&self) -> Traffic {
        Traffic {
            datagrams_sent: self.datagrams_sent.load(Ordering::Relaxed),
            datagrams_received: self.datagrams_received.load(Ordering::Relaxed),
            reliable_sent: self.reliable_sent.load(Ordering::Relaxed),
            reliable_received: self.reliable_received.load(Ordering::Relaxed),
            bytes_sent: self.bytes_sent.load(Ordering::Relaxed),
            bytes_received: self.bytes_received.load(Ordering::Relaxed),
            send_errors: self.send_errors.load(Ordering::Relaxed),
        }
    }
}
