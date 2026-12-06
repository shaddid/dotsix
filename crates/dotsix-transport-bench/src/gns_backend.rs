//! GameNetworkingSockets backend: unreliable messages for state and reliable
//! messages for lifecycle, through the C shim in `shim/gns_shim.cpp`.
//!
//! Written the way the library is normally used: one thread per process
//! polls a poll group, runs callbacks, and sends each tick's messages in one
//! batch; the library's own service thread does the socket work.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::time::{Duration, Instant};

use dotsix_server::metrics::Histogram;

use crate::workload::{
    ClientReport, Counters, KIND_ECHO, KIND_END, KIND_HELLO, KIND_LIFECYCLE, KIND_STATE,
    ServerReport, Summary, Workload, age_micros, emit, fill, now_micros, parse, process_cpu,
    resident_bytes,
};

type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// Bindings to the shim.
///
/// Invariants the safe wrappers uphold: strings passed in are NUL-terminated
/// and live for the call; every output pointer refers to an array of at least
/// the length passed with it; every received handle is released exactly once
/// and its data is not read after release; the library is initialized before
/// any other call and torn down last.
#[allow(unsafe_code)]
mod ffi {
    use std::ffi::{CString, c_char, c_void};

    unsafe extern "C" {
        fn dsx_init(error: *mut c_char, error_len: i32) -> bool;
        fn dsx_kill();
        fn dsx_run_callbacks();
        fn dsx_status_events(conns: *mut u32, states: *mut i32, max: i32) -> i32;
        fn dsx_listen(address: *const c_char, port: *mut u16) -> u32;
        fn dsx_connect(address: *const c_char) -> u32;
        fn dsx_accept(conn: u32) -> bool;
        fn dsx_close(conn: u32, linger: bool);
        fn dsx_close_listen(socket: u32);
        fn dsx_poll_group() -> u32;
        fn dsx_set_poll_group(conn: u32, group: u32) -> bool;
        fn dsx_send_batch(
            count: i32,
            conns: *const u32,
            data: *const *const u8,
            lens: *const u32,
            reliable: *const u8,
            results: *mut i64,
        );
        fn dsx_receive(
            group: u32,
            handles: *mut *mut c_void,
            data: *mut *const u8,
            lens: *mut u32,
            conns: *mut u32,
            reliable: *mut u8,
            max: i32,
        ) -> i32;
        fn dsx_release(handle: *mut c_void);
    }

    /// The initialized library; dropping it shuts the library down.
    pub struct Library(());

    impl Library {
        /// Initializes the library.
        pub fn init() -> Result<Self, String> {
            let mut error = [0 as c_char; 1024];
            // SAFETY: `error` holds 1,024 bytes, the length passed.
            if unsafe { dsx_init(error.as_mut_ptr(), error.len() as i32) } {
                Ok(Self(()))
            } else {
                let bytes: Vec<u8> = error
                    .iter()
                    .take_while(|&&c| c != 0)
                    .map(|&c| c as u8)
                    .collect();
                Err(String::from_utf8_lossy(&bytes).into_owned())
            }
        }

        /// Dispatches connection status callbacks into the event queue.
        pub fn run_callbacks(&self) {
            // SAFETY: the library is initialized.
            unsafe { dsx_run_callbacks() }
        }

        /// Appends queued (connection, state) changes to `out`.
        pub fn status_events(&self, out: &mut Vec<(u32, i32)>) {
            let mut conns = [0u32; 256];
            let mut states = [0i32; 256];
            loop {
                // SAFETY: both arrays hold 256 entries, the maximum passed.
                let count =
                    unsafe { dsx_status_events(conns.as_mut_ptr(), states.as_mut_ptr(), 256) };
                let count = count.max(0) as usize;
                out.extend(
                    conns[..count]
                        .iter()
                        .copied()
                        .zip(states[..count].iter().copied()),
                );
                if count < 256 {
                    break;
                }
            }
        }

        /// Listens on `address`; returns the socket and the bound port.
        pub fn listen(&self, address: &str) -> Option<(u32, u16)> {
            let address = CString::new(address).ok()?;
            let mut port = 0u16;
            // SAFETY: `address` is NUL-terminated; `port` is a valid u16.
            let socket = unsafe { dsx_listen(address.as_ptr(), &mut port) };
            (socket != 0).then_some((socket, port))
        }

        /// Starts a connection to `address`.
        pub fn connect(&self, address: &str) -> Option<u32> {
            let address = CString::new(address).ok()?;
            // SAFETY: `address` is NUL-terminated.
            let conn = unsafe { dsx_connect(address.as_ptr()) };
            (conn != 0).then_some(conn)
        }

        /// Accepts an incoming connection.
        pub fn accept(&self, conn: u32) -> bool {
            // SAFETY: any handle value is accepted; invalid ones fail.
            unsafe { dsx_accept(conn) }
        }

        /// Closes a connection, optionally flushing reliable data first.
        pub fn close(&self, conn: u32, linger: bool) {
            // SAFETY: any handle value is accepted.
            unsafe { dsx_close(conn, linger) }
        }

        /// Closes a listen socket.
        pub fn close_listen(&self, socket: u32) {
            // SAFETY: any handle value is accepted.
            unsafe { dsx_close_listen(socket) }
        }

        /// Creates a poll group.
        pub fn poll_group(&self) -> u32 {
            // SAFETY: the library is initialized.
            unsafe { dsx_poll_group() }
        }

        /// Moves a connection into a poll group.
        pub fn set_poll_group(&self, conn: u32, group: u32) -> bool {
            // SAFETY: any handle values are accepted.
            unsafe { dsx_set_poll_group(conn, group) }
        }

        /// Sends `batch` in one call; returns how many sends failed.
        pub fn send(&self, batch: &mut Batch) -> u64 {
            let count = batch.conns.len();
            if count == 0 {
                return 0;
            }
            batch.pointers.clear();
            batch.pointers.extend(
                batch
                    .ranges
                    .iter()
                    .map(|&(start, _)| batch.bytes[start..].as_ptr()),
            );
            batch.lens.clear();
            batch
                .lens
                .extend(batch.ranges.iter().map(|&(_, len)| len as u32));
            batch.results.clear();
            batch.results.resize(count, 0);
            // SAFETY: every array holds `count` entries; each pointer points at
            // `lens[i]` bytes inside `batch.bytes`, which is not modified
            // during the call; the library copies the data.
            unsafe {
                dsx_send_batch(
                    count as i32,
                    batch.conns.as_ptr(),
                    batch.pointers.as_ptr(),
                    batch.lens.as_ptr(),
                    batch.reliable.as_ptr(),
                    batch.results.as_mut_ptr(),
                );
            }
            let failed = batch.results.iter().filter(|&&result| result < 0).count() as u64;
            batch.clear();
            failed
        }

        /// Receives up to 256 messages from `group` and calls `visit` with
        /// (connection, reliable, bytes) for each; returns how many.
        pub fn receive(&self, group: u32, mut visit: impl FnMut(u32, bool, &[u8])) -> usize {
            const MAX: usize = 256;
            let mut handles = [std::ptr::null_mut::<c_void>(); MAX];
            let mut data = [std::ptr::null::<u8>(); MAX];
            let mut lens = [0u32; MAX];
            let mut conns = [0u32; MAX];
            let mut reliable = [0u8; MAX];
            // SAFETY: every array holds MAX entries, the maximum passed.
            let count = unsafe {
                dsx_receive(
                    group,
                    handles.as_mut_ptr(),
                    data.as_mut_ptr(),
                    lens.as_mut_ptr(),
                    conns.as_mut_ptr(),
                    reliable.as_mut_ptr(),
                    MAX as i32,
                )
            };
            let count = count.max(0) as usize;
            for i in 0..count {
                // SAFETY: the library returned `lens[i]` valid bytes at
                // `data[i]`, which stay valid until the handle is released.
                let bytes = unsafe { std::slice::from_raw_parts(data[i], lens[i] as usize) };
                visit(conns[i], reliable[i] != 0, bytes);
                // SAFETY: each handle is released once, after its last use.
                unsafe { dsx_release(handles[i]) };
            }
            count
        }
    }

    impl Drop for Library {
        fn drop(&mut self) {
            // SAFETY: the library was initialized and nothing uses it after this.
            unsafe { dsx_kill() }
        }
    }

    /// Messages to send together, stored back to back.
    #[derive(Default)]
    pub struct Batch {
        conns: Vec<u32>,
        reliable: Vec<u8>,
        ranges: Vec<(usize, usize)>,
        bytes: Vec<u8>,
        pointers: Vec<*const u8>,
        lens: Vec<u32>,
        results: Vec<i64>,
    }

    impl Batch {
        /// Queues `message` for `conn`.
        pub fn push(&mut self, conn: u32, reliable: bool, message: &[u8]) {
            self.conns.push(conn);
            self.reliable.push(u8::from(reliable));
            self.ranges.push((self.bytes.len(), message.len()));
            self.bytes.extend_from_slice(message);
        }

        fn clear(&mut self) {
            self.conns.clear();
            self.reliable.clear();
            self.ranges.clear();
            self.bytes.clear();
        }
    }
}

use ffi::{Batch, Library};

const STATE_CONNECTING: i32 = 1;
const STATE_CONNECTED: i32 = 3;
const STATE_CLOSED_BY_PEER: i32 = 4;
const STATE_PROBLEM: i32 = 5;

/// How long the polling thread sleeps when there is nothing to do.
const IDLE: Duration = Duration::from_millis(1);

struct Peer {
    index: u64,
    lifecycle_id: u64,
}

#[derive(PartialEq, Eq, PartialOrd, Ord, Clone, Copy)]
enum Phase {
    Join,
    Warmup,
    Measure,
    Quiet,
    Ending,
}

/// Runs the server on one polling thread; prints `LISTENING`, then `SERVER <json>`.
pub fn server(workload: Workload, bind: SocketAddr) -> Result<(), BoxError> {
    let rss_idle = resident_bytes();
    let library = Library::init()?;
    // The library will not pick a port itself; borrow a free one.
    let mut bind = bind;
    if bind.port() == 0 {
        bind.set_port(std::net::UdpSocket::bind(bind)?.local_addr()?.port());
    }
    let (socket, port) = library.listen(&bind.to_string()).ok_or("cannot listen")?;
    println!("LISTENING {}:{port}", bind.ip());
    let listen_cpu = process_cpu();
    let group = library.poll_group();
    let counters = Counters::default();
    let mut peers: HashMap<u32, Peer> = HashMap::new();
    let mut connected = 0usize;
    let (mut first_connect, mut last_connect) = (0u64, 0u64);
    let mut events = Vec::new();
    let mut batch = Batch::default();
    let mut buffer = Vec::new();
    let mut rtt = Histogram::new();
    let mut up_latency = Histogram::new();

    let tick_interval = workload.tick();
    let mut next_tick = Instant::now();
    let mut tick = 0u64;
    let mut phase = Phase::Join;
    let mut phase_end = Instant::now() + Duration::from_secs_f64(workload.join_timeout_seconds);
    let mut join_cpu = Duration::ZERO;
    let mut rss_connected = 0;
    let mut window_start = (Instant::now(), Duration::ZERO, counters.snapshot());
    let mut window_end = window_start;

    loop {
        library.run_callbacks();
        events.clear();
        library.status_events(&mut events);
        for &(conn, state) in &events {
            match state {
                STATE_CONNECTING => {
                    if library.accept(conn) {
                        library.set_poll_group(conn, group);
                    } else {
                        library.close(conn, false);
                    }
                }
                STATE_CONNECTED => {
                    let now = now_micros();
                    if first_connect == 0 {
                        first_connect = now;
                    }
                    last_connect = now;
                    peers.insert(
                        conn,
                        Peer {
                            index: connected as u64,
                            lifecycle_id: 0,
                        },
                    );
                    connected += 1;
                }
                STATE_CLOSED_BY_PEER | STATE_PROBLEM => {
                    peers.remove(&conn);
                    library.close(conn, false);
                }
                _ => {}
            }
        }

        while library.receive(group, |_, reliable, bytes| {
            if reliable {
                counters.reliable_received(bytes.len());
                if let Some((KIND_ECHO, _, sent)) = parse(bytes) {
                    rtt.record(age_micros(sent));
                }
            } else {
                counters.datagram_received(bytes.len());
                if let Some((KIND_STATE, _, sent)) = parse(bytes) {
                    up_latency.record(age_micros(sent));
                }
            }
        }) > 0
        {}

        let now = Instant::now();
        match phase {
            Phase::Join if connected >= workload.clients || now >= phase_end => {
                join_cpu = process_cpu() - listen_cpu;
                phase = Phase::Warmup;
                phase_end = now + Duration::from_secs_f64(workload.warmup_seconds);
            }
            Phase::Warmup if now >= phase_end => {
                rss_connected = resident_bytes();
                window_start = (now, process_cpu(), counters.snapshot());
                phase = Phase::Measure;
                phase_end = now + Duration::from_secs_f64(workload.seconds);
            }
            Phase::Measure if now >= phase_end => {
                window_end = (now, process_cpu(), counters.snapshot());
                phase = Phase::Quiet;
                phase_end = now + Duration::from_secs(1);
            }
            Phase::Quiet if now >= phase_end => {
                for &conn in peers.keys() {
                    fill(&mut buffer, workload.reliable_bytes, KIND_END, 0);
                    batch.push(conn, true, &buffer);
                    counters.reliable_sent(buffer.len());
                }
                for _ in 0..library.send(&mut batch) {
                    counters.send_error();
                }
                phase = Phase::Ending;
                phase_end = now + Duration::from_secs(10);
            }
            Phase::Ending if peers.is_empty() || now >= phase_end => break,
            _ => {}
        }

        if phase <= Phase::Measure && now >= next_tick {
            for (&conn, peer) in &mut peers {
                fill(&mut buffer, workload.down_bytes, KIND_STATE, tick);
                batch.push(conn, false, &buffer);
                counters.datagram_sent(buffer.len());
                if (tick + peer.index).is_multiple_of(workload.lifecycle_every) {
                    fill(
                        &mut buffer,
                        workload.reliable_bytes,
                        KIND_LIFECYCLE,
                        peer.lifecycle_id,
                    );
                    peer.lifecycle_id += 1;
                    batch.push(conn, true, &buffer);
                    counters.reliable_sent(buffer.len());
                }
            }
            for _ in 0..library.send(&mut batch) {
                counters.send_error();
            }
            tick += 1;
            next_tick += tick_interval;
            if next_tick < now {
                next_tick = now + tick_interval;
            }
        } else {
            std::thread::sleep(IDLE);
        }
    }

    for &conn in peers.keys() {
        library.close(conn, false);
    }
    library.close_listen(socket);
    emit(
        "SERVER",
        &ServerReport {
            backend: "gns".to_owned(),
            connected,
            join_seconds: last_connect.saturating_sub(first_connect) as f64 / 1e6,
            join_cpu_seconds: join_cpu.as_secs_f64(),
            window_seconds: (window_end.0 - window_start.0).as_secs_f64(),
            cpu_seconds: (window_end.1 - window_start.1).as_secs_f64(),
            rss_idle,
            rss_connected,
            window: window_end.2.since(&window_start.2),
            total: counters.snapshot(),
            reliable_rtt_us: Summary::of(&rtt),
            up_latency_us: Summary::of(&up_latency),
            threads: "1 polling thread plus the library's service thread".to_owned(),
        },
    );
    drop(library);
    Ok(())
}

struct Client {
    started: Instant,
    connected: bool,
    done: bool,
    expected: u64,
}

/// Runs every client connection on one polling thread; prints `CLIENTS <json>`.
pub fn clients(workload: Workload, servers: &[SocketAddr]) -> Result<(), BoxError> {
    let library = Library::init()?;
    let group = library.poll_group();
    let counters = Counters::default();
    let mut clients: HashMap<u32, Client> = HashMap::new();
    let (mut connected, mut failed, mut ended, mut finished) = (0usize, 0usize, 0usize, 0usize);
    let mut disorder = 0u64;
    let mut connect_us = Histogram::new();
    let mut down_latency = Histogram::new();
    let mut reliable_latency = Histogram::new();
    for index in 0..workload.clients {
        let server = servers[index % servers.len()];
        match library.connect(&server.to_string()) {
            Some(conn) => {
                library.set_poll_group(conn, group);
                clients.insert(
                    conn,
                    Client {
                        started: Instant::now(),
                        connected: false,
                        done: false,
                        expected: 0,
                    },
                );
            }
            None => {
                failed += 1;
                finished += 1;
            }
        }
    }

    let mut events = Vec::new();
    let mut batch = Batch::default();
    let mut buffer = Vec::new();
    let mut to_close = Vec::new();
    let tick_interval = workload.tick();
    let mut next_tick = Instant::now();
    let mut tick = 0u64;
    let deadline = Instant::now()
        + Duration::from_secs_f64(
            workload.join_timeout_seconds + workload.warmup_seconds + workload.seconds + 60.0,
        );

    while finished < workload.clients && Instant::now() < deadline {
        library.run_callbacks();
        events.clear();
        library.status_events(&mut events);
        for &(conn, state) in &events {
            let Some(client) = clients.get_mut(&conn) else {
                continue;
            };
            match state {
                STATE_CONNECTED if !client.connected => {
                    client.connected = true;
                    connected += 1;
                    connect_us.record(client.started.elapsed().as_micros() as u64);
                    fill(&mut buffer, workload.reliable_bytes, KIND_HELLO, 0);
                    batch.push(conn, true, &buffer);
                    counters.reliable_sent(buffer.len());
                }
                STATE_CLOSED_BY_PEER | STATE_PROBLEM if !client.done => {
                    client.done = true;
                    finished += 1;
                    if !client.connected {
                        failed += 1;
                    }
                    library.close(conn, false);
                }
                _ => {}
            }
        }

        while library.receive(group, |conn, reliable, bytes| {
            let Some(client) = clients.get_mut(&conn) else {
                return;
            };
            if !reliable {
                counters.datagram_received(bytes.len());
                if let Some((KIND_STATE, _, sent)) = parse(bytes) {
                    down_latency.record(age_micros(sent));
                }
                return;
            }
            counters.reliable_received(bytes.len());
            match parse(bytes) {
                Some((KIND_LIFECYCLE, id, sent)) => {
                    reliable_latency.record(age_micros(sent));
                    if id != client.expected {
                        disorder += 1;
                    }
                    client.expected = id + 1;
                    let mut echo = bytes.to_vec();
                    echo[0] = KIND_ECHO;
                    batch.push(conn, true, &echo);
                    counters.reliable_sent(echo.len());
                }
                Some((KIND_END, _, _)) if !client.done => {
                    client.done = true;
                    ended += 1;
                    finished += 1;
                    to_close.push(conn);
                }
                _ => {}
            }
        }) > 0
        {}

        let now = Instant::now();
        if now >= next_tick {
            for (&conn, client) in &clients {
                if client.connected && !client.done {
                    fill(&mut buffer, workload.up_bytes, KIND_STATE, tick);
                    batch.push(conn, false, &buffer);
                    counters.datagram_sent(buffer.len());
                }
            }
            tick += 1;
            next_tick += tick_interval;
            if next_tick < now {
                next_tick = now + tick_interval;
            }
        }
        for _ in 0..library.send(&mut batch) {
            counters.send_error();
        }
        for conn in to_close.drain(..) {
            library.close(conn, true);
        }
        if now < next_tick {
            std::thread::sleep(IDLE);
        }
    }

    emit(
        "CLIENTS",
        &ClientReport {
            backend: "gns".to_owned(),
            connected,
            failed,
            ended,
            connect_us: Summary::of(&connect_us),
            down_latency_us: Summary::of(&down_latency),
            reliable_latency_us: Summary::of(&reliable_latency),
            reliable_disorder: disorder,
            total: counters.snapshot(),
            cpu_seconds: process_cpu().as_secs_f64(),
        },
    );
    // Give lingering connections a moment to deliver their close.
    std::thread::sleep(Duration::from_millis(500));
    drop(library);
    Ok(())
}
