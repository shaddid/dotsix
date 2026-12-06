//! Server endpoints driven directly with `quinn-proto` (DR-004 follow-up).
//!
//! Each [`Driver`] owns one UDP socket and every connection on it, and is
//! run by one thread: the pipeline's I/O thread. There is no async runtime,
//! no task hand-off, and no lock on the send path. Sockets go through
//! `quinn-udp`, which batches receives (`recvmmsg`, GRO) and sends (GSO)
//! where the platform supports it; `mio` waits on the socket and a waker
//! together, so the pipeline can interrupt a wait when it has messages.
//!
//! Connection `c` must arrive on endpoint `c % endpoints`; the client side
//! ([`crate::Client`]) already connects that way. A hello naming an id that
//! belongs to another endpoint is refused, so each driver serves exactly the
//! connections its I/O thread is responsible for.
//!
//! The wire format (frames, hello, channels) is the same as the async
//! [`crate::Server`]'s, so the same clients work with both.

use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap, VecDeque};
use std::io::{self, IoSliceMut};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use dotsix_protocol::ids::ConnectionId;
use mio::{Events, Interest, Poll, Token, Waker};
use quinn_proto::{
    ConnectionHandle, DatagramEvent, Dir, EndpointConfig, Event as QuicEvent, ReadError,
    StreamEvent, StreamId,
};
use quinn_udp::{RecvMeta, UdpSocketState};

use crate::config::{self, MAX_FRAME, SOCKET_BUFFER};
use crate::link::{HEADER, TAG_CONTROL, TAG_HELLO, TAG_LIFECYCLE};
use crate::{Channel, Counters, Error, Event, NetStats, ServerOptions, Sink};

const SOCKET: Token = Token(0);
const WAKER: Token = Token(1);
/// Receive buffer per batch slot: large enough for a GRO batch.
const SLOT: usize = 64 * 1024;
/// Connections released at once when a paced flush starts; the rest follow
/// at an even rate over the pacing window.
const PACE_BURST: usize = 16;
/// Handshakes waiting for a slot; beyond this, new ones are dropped and the
/// client retransmits.
const MAX_WAITING: usize = 4_096;

/// Counts shared by every driver of one server.
#[derive(Default)]
struct Shared {
    connected: AtomicUsize,
    refused: AtomicUsize,
    counters: Counters,
}

/// Every driver of one server, created together.
pub struct Drivers {
    /// One per endpoint; endpoint `i` serves connection ids `c` with
    /// `c % len == i`.
    pub drivers: Vec<Driver>,
    /// Lets other threads send control messages through the drivers.
    pub controller: Controller,
    /// The endpoints' local addresses, in order.
    pub addresses: Vec<SocketAddr>,
    /// The server certificate (DER) clients must trust.
    pub certificate: Vec<u8>,
    /// The smallest socket receive buffer the system granted.
    pub receive_buffer: usize,
    shared: Arc<Shared>,
}

impl Drivers {
    /// Opens `options.endpoints` endpoints. `options.threads` is ignored:
    /// the caller runs each driver on its own thread. Control messages,
    /// connections, and closes go to `sink`; lifecycle and state messages
    /// go to whoever calls [`Driver::wait`].
    pub fn bind(options: ServerOptions, sink: Sink) -> Result<Self, Error> {
        let (server_config, certificate) = config::server_config()?;
        let server_config = Arc::new(server_config);
        let shared = Arc::new(Shared::default());
        let count = options.endpoints.max(1);
        let handshakes = options.max_handshakes.div_ceil(count).max(1);
        let mut drivers = Vec::with_capacity(count);
        for index in 0..count {
            let mut bind = options.bind;
            if bind.port() != 0 {
                bind.set_port(bind.port() + index as u16);
            }
            drivers.push(Driver::new(
                bind,
                index,
                count,
                &options,
                handshakes,
                Arc::clone(&server_config),
                Arc::clone(&sink),
                Arc::clone(&shared),
            )?);
        }
        let controller = Controller {
            queues: drivers
                .iter()
                .map(|driver| (Arc::clone(&driver.control), Arc::clone(&driver.waker)))
                .collect(),
        };
        Ok(Self {
            addresses: drivers.iter().map(|driver| driver.address).collect(),
            receive_buffer: drivers
                .iter()
                .map(|driver| driver.receive_buffer)
                .min()
                .unwrap_or(0),
            drivers,
            controller,
            certificate,
            shared,
        })
    }

    /// A handle for the shared counts, usable after the drivers move away.
    pub fn status(&self) -> Status {
        Status(Arc::clone(&self.shared))
    }
}

/// Connection and traffic counts across every driver of one server.
#[derive(Clone)]
pub struct Status(Arc<Shared>);

impl Status {
    /// Connections that completed their hello and are still open.
    pub fn connected(&self) -> usize {
        self.0.connected.load(Ordering::Acquire)
    }

    /// Hellos refused: unknown, taken, or misrouted ids.
    pub fn refused(&self) -> usize {
        self.0.refused.load(Ordering::Acquire)
    }

    /// Traffic so far.
    pub fn stats(&self) -> NetStats {
        self.0.counters.snapshot()
    }
}

type ControlQueue = Arc<Mutex<Vec<(Option<ConnectionId>, Vec<u8>)>>>;

/// Sends control messages through the drivers from any thread.
#[derive(Clone)]
pub struct Controller {
    queues: Vec<(ControlQueue, Arc<Waker>)>,
}

impl Controller {
    fn push(&self, index: usize, conn: Option<ConnectionId>, bytes: Vec<u8>) {
        let (queue, waker) = &self.queues[index];
        queue
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push((conn, bytes));
        let _ = waker.wake();
    }

    /// Sends a control message to `conn`.
    pub fn send(&self, conn: ConnectionId, bytes: Vec<u8>) {
        self.push(conn.0 as usize % self.queues.len(), Some(conn), bytes);
    }

    /// Sends a control message to every connected client.
    pub fn broadcast(&self, bytes: &[u8]) {
        for index in 0..self.queues.len() {
            self.push(index, None, bytes.to_vec());
        }
    }
}

struct Conn {
    quic: quinn_proto::Connection,
    id: Option<ConnectionId>,
    stream: Option<StreamId>,
    /// Received stream bytes not yet parsed into frames, from `read`.
    inbox: Vec<u8>,
    read: usize,
    /// Frames waiting for stream flow control, from `written`.
    outbox: Vec<u8>,
    written: usize,
    dirty: bool,
    /// Waiting in the pacing queue. Its messages are held here, not given
    /// to quinn, until it is released: a packet arriving meanwhile would
    /// otherwise send them early.
    queued: bool,
    /// State messages held while queued.
    held: Vec<Bytes>,
    timer: Option<Instant>,
    /// Holds one of the driver's handshake slots until its hello.
    handshaking: bool,
}

/// One endpoint and its connections, driven by one thread.
pub struct Driver {
    index: usize,
    endpoints: usize,
    capacity: usize,
    max_handshakes: usize,
    handshaking: usize,
    /// Handshakes not yet started, oldest first (paced admission).
    waiting: VecDeque<quinn_proto::Incoming>,
    welcome: Vec<u8>,
    endpoint: quinn_proto::Endpoint,
    server_config: Arc<quinn_proto::ServerConfig>,
    socket: mio::net::UdpSocket,
    udp: UdpSocketState,
    address: SocketAddr,
    receive_buffer: usize,
    gso: usize,
    poll: Poll,
    events: Events,
    waker: Arc<Waker>,
    control: ControlQueue,
    conns: HashMap<ConnectionHandle, Conn>,
    ids: HashMap<ConnectionId, ConnectionHandle>,
    timers: BinaryHeap<Reverse<(Instant, usize)>>,
    dirty: Vec<ConnectionHandle>,
    /// Connections with sends queued since the last flush, released over
    /// `pace_window` (see [`Driver::set_pacing`]).
    queued: VecDeque<ConnectionHandle>,
    pace_window: Option<Duration>,
    pace_start: Instant,
    pace_total: usize,
    pace_released: usize,
    receive_slots: Vec<u8>,
    transmit: Vec<u8>,
    sink: Sink,
    shared: Arc<Shared>,
}

impl core::fmt::Debug for Driver {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Driver")
            .field("index", &self.index)
            .field("address", &self.address)
            .field("connections", &self.conns.len())
            .finish()
    }
}

fn to_proto_ecn(ecn: quinn_udp::EcnCodepoint) -> Option<quinn_proto::EcnCodepoint> {
    quinn_proto::EcnCodepoint::from_bits(ecn as u8)
}

fn to_udp_ecn(ecn: quinn_proto::EcnCodepoint) -> Option<quinn_udp::EcnCodepoint> {
    quinn_udp::EcnCodepoint::from_bits(ecn as u8)
}

impl Driver {
    #[allow(clippy::too_many_arguments)]
    fn new(
        bind: SocketAddr,
        index: usize,
        endpoints: usize,
        options: &ServerOptions,
        max_handshakes: usize,
        server_config: Arc<quinn_proto::ServerConfig>,
        sink: Sink,
        shared: Arc<Shared>,
    ) -> Result<Self, Error> {
        let socket = socket2::Socket::new(
            socket2::Domain::for_address(bind),
            socket2::Type::DGRAM,
            Some(socket2::Protocol::UDP),
        )?;
        socket.set_recv_buffer_size(SOCKET_BUFFER)?;
        socket.set_send_buffer_size(SOCKET_BUFFER)?;
        socket.bind(&bind.into())?;
        socket.set_nonblocking(true)?;
        let receive_buffer = socket.recv_buffer_size()?;
        let std_socket: std::net::UdpSocket = socket.into();
        let udp = UdpSocketState::new((&std_socket).into())?;
        let mut socket = mio::net::UdpSocket::from_std(std_socket);
        let address = socket.local_addr()?;
        let poll = Poll::new()?;
        poll.registry()
            .register(&mut socket, SOCKET, Interest::READABLE)?;
        let waker = Arc::new(Waker::new(poll.registry(), WAKER)?);
        let endpoint = quinn_proto::Endpoint::new(
            Arc::new(EndpointConfig::default()),
            Some(Arc::clone(&server_config)),
            !udp.may_fragment(),
            None,
        );
        let slots = quinn_udp::BATCH_SIZE.max(1);
        Ok(Self {
            index,
            endpoints,
            capacity: options.capacity,
            max_handshakes,
            handshaking: 0,
            waiting: VecDeque::new(),
            welcome: options.welcome.clone(),
            endpoint,
            server_config,
            gso: udp.max_gso_segments().max(1),
            socket,
            udp,
            address,
            receive_buffer,
            poll,
            events: Events::with_capacity(16),
            waker,
            control: Arc::new(Mutex::new(Vec::new())),
            conns: HashMap::new(),
            ids: HashMap::new(),
            timers: BinaryHeap::new(),
            dirty: Vec::new(),
            queued: VecDeque::new(),
            pace_window: None,
            pace_start: Instant::now(),
            pace_total: 0,
            pace_released: 0,
            receive_slots: vec![0; slots * SLOT],
            transmit: Vec::with_capacity(64 * 1024),
            sink,
            shared,
        })
    }

    /// This endpoint's local address.
    pub fn address(&self) -> SocketAddr {
        self.address
    }

    /// Wakes [`Driver::wait`] from another thread.
    pub fn waker(&self) -> Arc<Waker> {
        Arc::clone(&self.waker)
    }

    /// Connections this driver holds, including ones still handshaking.
    pub fn connections(&self) -> usize {
        self.conns.len()
    }

    /// Spreads what each [`Driver::flush`] sends over `window` instead of
    /// sending it at once: the first few connections go immediately, the
    /// rest at an even rate. A tick's state leaves as one burst of about one
    /// packet per client otherwise, which shallow queues on the path (a
    /// software tunnel's interface, a cheap router) drop. Replies to incoming
    /// packets and timers are never delayed. `None` (the default) disables
    /// pacing.
    pub fn set_pacing(&mut self, window: Option<Duration>) {
        self.pace_window = window.filter(|window| !window.is_zero());
        if self.pace_window.is_none() {
            self.release_all();
        }
    }

    fn release_all(&mut self) {
        while let Some(handle) = self.queued.pop_front() {
            self.unqueue(handle);
        }
    }

    fn unqueue(&mut self, handle: ConnectionHandle) {
        if let Some(conn) = self.conns.get_mut(&handle) {
            conn.queued = false;
            let mut held = std::mem::take(&mut conn.held);
            for bytes in held.drain(..) {
                send_datagram(conn, bytes, &self.shared.counters);
            }
            // Kept for its capacity.
            conn.held = held;
            write_outbox(conn);
        }
        self.mark(handle);
    }

    /// Marks the connections due under the pacing schedule for driving.
    fn release_due(&mut self, now: Instant) {
        let Some(window) = self.pace_window else {
            return;
        };
        let elapsed = now.saturating_duration_since(self.pace_start);
        // Once the window has passed, everything waiting goes, including
        // messages queued after the flush (control messages from `wait`).
        let due = if elapsed >= window {
            usize::MAX
        } else {
            let paced = self.pace_total as u128 * elapsed.as_nanos() / window.as_nanos();
            (PACE_BURST + paced as usize).min(self.pace_total)
        };
        while self.pace_released < due {
            let Some(handle) = self.queued.pop_front() else {
                break;
            };
            self.unqueue(handle);
            self.pace_released += 1;
        }
    }

    /// When the next paced connection is due, if any are waiting.
    fn next_release(&self) -> Option<Instant> {
        let window = self.pace_window?;
        if self.queued.is_empty() {
            return None;
        }
        if self.pace_released >= self.pace_total {
            return Some(self.pace_start + window);
        }
        let paced = (self.pace_released + 1).saturating_sub(PACE_BURST) as u128;
        let offset = window.as_nanos() * paced / self.pace_total.max(1) as u128;
        Some(self.pace_start + Duration::from_nanos(offset as u64))
    }

    fn mark(&mut self, handle: ConnectionHandle) {
        if let Some(conn) = self.conns.get_mut(&handle)
            && !conn.dirty
        {
            conn.dirty = true;
            self.dirty.push(handle);
        }
    }

    /// Queues a message for `conn`; dropped if `conn` is not connected here.
    pub fn send(&mut self, conn: ConnectionId, channel: Channel, bytes: &[u8]) {
        let Some(&handle) = self.ids.get(&conn) else {
            return;
        };
        let paced = self.pace_window.is_some();
        let counters = &self.shared.counters;
        let Some(state) = self.conns.get_mut(&handle) else {
            return;
        };
        match channel {
            Channel::State if paced => state.held.push(Bytes::copy_from_slice(bytes)),
            Channel::State => send_datagram(state, Bytes::copy_from_slice(bytes), counters),
            Channel::Lifecycle | Channel::Control => {
                let tag = if channel == Channel::Lifecycle {
                    TAG_LIFECYCLE
                } else {
                    TAG_CONTROL
                };
                state.outbox.push(tag);
                state
                    .outbox
                    .extend_from_slice(&(bytes.len() as u32).to_le_bytes());
                state.outbox.extend_from_slice(bytes);
                Counters::add(&counters.frames_sent, 1);
                Counters::add(&counters.bytes_sent, bytes.len() as u64);
            }
        }
        if !paced {
            write_outbox(state);
            self.mark(handle);
        } else if !state.queued {
            state.queued = true;
            self.queued.push_back(handle);
        }
    }

    /// Transmits everything queued since the last flush: at once, or over
    /// the pacing window ([`Driver::set_pacing`]), continued by
    /// [`Driver::wait`].
    pub fn flush(&mut self) {
        let now = Instant::now();
        if self.pace_window.is_some() {
            // Anything left from the previous flush joins this schedule.
            self.pace_start = now;
            self.pace_total = self.queued.len();
            self.pace_released = 0;
            self.release_due(now);
        }
        self.drive_dirty(now, &mut |_, _, _| {});
    }

    /// Runs timers, sends queued control messages, waits up to `timeout`
    /// for packets or a wake-up, and processes what arrived. Lifecycle and
    /// state messages go to `receive`.
    pub fn wait(
        &mut self,
        timeout: Duration,
        receive: &mut dyn FnMut(ConnectionId, Channel, &[u8]),
    ) {
        let now = Instant::now();
        self.send_control();
        self.run_timers(now);
        self.release_due(now);
        self.drive_dirty(now, receive);
        let next = [
            self.timers.peek().map(|Reverse((at, _))| *at),
            self.next_release(),
        ];
        let timeout = next.into_iter().flatten().fold(timeout, |timeout, at| {
            timeout.min(at.saturating_duration_since(now))
        });
        if self.poll.poll(&mut self.events, Some(timeout)).is_err() {
            return;
        }
        let readable = self.events.iter().any(|event| event.token() == SOCKET);
        if readable {
            self.receive_packets();
        }
        let now = Instant::now();
        self.send_control();
        self.run_timers(now);
        self.admit(now);
        self.release_due(now);
        self.drive_dirty(now, receive);
    }

    /// Closes every connection and drives them until they are gone or
    /// `grace` passes.
    pub fn close(&mut self, grace: Duration) {
        self.release_all();
        let now = Instant::now();
        let handles: Vec<ConnectionHandle> = self.conns.keys().copied().collect();
        for handle in handles {
            if let Some(conn) = self.conns.get_mut(&handle) {
                conn.quic
                    .close(now, 0u32.into(), Bytes::from_static(b"server closing"));
            }
            self.mark(handle);
        }
        let deadline = now + grace;
        while !self.conns.is_empty() && Instant::now() < deadline {
            self.wait(Duration::from_millis(10), &mut |_, _, _| {});
        }
    }

    fn send_control(&mut self) {
        let queued =
            std::mem::take(&mut *self.control.lock().unwrap_or_else(PoisonError::into_inner));
        for (conn, bytes) in queued {
            match conn {
                Some(conn) => self.send(conn, Channel::Control, &bytes),
                None => {
                    let ids: Vec<ConnectionId> = self.ids.keys().copied().collect();
                    for conn in ids {
                        self.send(conn, Channel::Control, &bytes);
                    }
                }
            }
        }
    }

    fn run_timers(&mut self, now: Instant) {
        while let Some(&Reverse((at, handle))) = self.timers.peek() {
            if at > now {
                break;
            }
            self.timers.pop();
            let handle = ConnectionHandle(handle);
            let Some(conn) = self.conns.get_mut(&handle) else {
                continue;
            };
            // Stale entries are skipped; the connection's live timer is in `conn.timer`.
            if conn.timer.is_some_and(|timer| timer <= now) {
                conn.timer = None;
                conn.quic.handle_timeout(now);
                self.mark(handle);
            }
        }
    }

    fn receive_packets(&mut self) {
        let slots = self.receive_slots.len() / SLOT;
        let mut metas = vec![RecvMeta::default(); slots];
        loop {
            let now = Instant::now();
            let count = {
                let mut bufs: Vec<IoSliceMut<'_>> = self
                    .receive_slots
                    .chunks_mut(SLOT)
                    .map(IoSliceMut::new)
                    .collect();
                // Through `try_io`, so mio sees WouldBlock and re-arms
                // readiness (required on Windows, where polling is edge-triggered
                // on mio's own I/O calls).
                let socket = &self.socket;
                let udp = &self.udp;
                match socket.try_io(|| udp.recv(socket.into(), &mut bufs, &mut metas)) {
                    Ok(count) => count,
                    Err(error) if error.kind() == io::ErrorKind::WouldBlock => return,
                    // Windows reports ICMP port-unreachable as a receive error.
                    Err(error) if error.kind() == io::ErrorKind::ConnectionReset => continue,
                    Err(_) => return,
                }
            };
            for (slot, meta) in metas.iter().take(count).enumerate() {
                let data = &self.receive_slots[slot * SLOT..slot * SLOT + meta.len];
                let stride = meta.stride.max(1);
                let segments: Vec<BytesMut> = data.chunks(stride).map(BytesMut::from).collect();
                for segment in segments {
                    self.handle_packet(now, meta, segment);
                }
            }
        }
    }

    fn handle_packet(&mut self, now: Instant, meta: &RecvMeta, data: BytesMut) {
        let mut response = Vec::new();
        let event = self.endpoint.handle(
            now,
            meta.addr,
            meta.dst_ip,
            meta.ecn.and_then(to_proto_ecn),
            data,
            &mut response,
        );
        match event {
            Some(DatagramEvent::ConnectionEvent(handle, event)) => {
                if let Some(conn) = self.conns.get_mut(&handle) {
                    conn.quic.handle_event(event);
                    self.mark(handle);
                }
            }
            Some(DatagramEvent::NewConnection(incoming)) => {
                if self.waiting.len() >= MAX_WAITING {
                    self.endpoint.ignore(incoming);
                } else {
                    self.waiting.push_back(incoming);
                    self.admit(now);
                }
            }
            Some(DatagramEvent::Response(transmit)) => {
                self.send_transmit(&transmit, &response);
            }
            None => {}
        }
    }

    /// Starts waiting handshakes while slots are free.
    fn admit(&mut self, now: Instant) {
        while self.handshaking < self.max_handshakes {
            let Some(incoming) = self.waiting.pop_front() else {
                return;
            };
            let mut response = Vec::new();
            match self.endpoint.accept(
                incoming,
                now,
                &mut response,
                Some(Arc::clone(&self.server_config)),
            ) {
                Ok((handle, quic)) => {
                    self.handshaking += 1;
                    self.conns.insert(
                        handle,
                        Conn {
                            quic,
                            id: None,
                            stream: None,
                            inbox: Vec::new(),
                            read: 0,
                            outbox: Vec::new(),
                            written: 0,
                            dirty: false,
                            queued: false,
                            held: Vec::new(),
                            timer: None,
                            handshaking: true,
                        },
                    );
                    self.mark(handle);
                }
                Err(error) => {
                    if let Some(transmit) = error.response {
                        self.send_transmit(&transmit, &response);
                    }
                }
            }
        }
    }

    fn send_transmit(&self, transmit: &quinn_proto::Transmit, buffer: &[u8]) {
        let packet = quinn_udp::Transmit {
            destination: transmit.destination,
            ecn: transmit.ecn.and_then(to_udp_ecn),
            contents: &buffer[..transmit.size],
            segment_size: transmit.segment_size,
            src_ip: transmit.src_ip,
        };
        // A full socket buffer drops the packet; QUIC recovers reliable data.
        let socket = &self.socket;
        let _ = socket.try_io(|| self.udp.send(socket.into(), &packet));
    }

    fn drive_dirty(&mut self, now: Instant, receive: &mut dyn FnMut(ConnectionId, Channel, &[u8])) {
        while let Some(handle) = self.dirty.pop() {
            self.drive(handle, now, receive);
        }
    }

    /// Processes one connection's events and sends what it has to send.
    fn drive(
        &mut self,
        handle: ConnectionHandle,
        now: Instant,
        receive: &mut dyn FnMut(ConnectionId, Channel, &[u8]),
    ) {
        let Some(mut conn) = self.conns.remove(&handle) else {
            return;
        };
        conn.dirty = false;
        while let Some(event) = conn.quic.poll_endpoint_events() {
            if let Some(event) = self.endpoint.handle_event(handle, event) {
                conn.quic.handle_event(event);
            }
        }
        let mut lost = false;
        while let Some(event) = conn.quic.poll() {
            match event {
                QuicEvent::Stream(StreamEvent::Opened { dir: Dir::Bi }) => {
                    if conn.stream.is_none() {
                        conn.stream = conn.quic.streams().accept(Dir::Bi);
                        self.read_stream(handle, &mut conn, receive);
                    }
                }
                QuicEvent::Stream(StreamEvent::Readable { id }) if Some(id) == conn.stream => {
                    self.read_stream(handle, &mut conn, receive);
                }
                QuicEvent::Stream(StreamEvent::Writable { .. }) => write_outbox(&mut conn),
                QuicEvent::DatagramReceived => {
                    while let Some(datagram) = conn.quic.datagrams().recv() {
                        let counters = &self.shared.counters;
                        Counters::add(&counters.datagrams_received, 1);
                        Counters::add(&counters.bytes_received, datagram.len() as u64);
                        if let Some(id) = conn.id {
                            receive(id, Channel::State, &datagram);
                        }
                    }
                }
                QuicEvent::ConnectionLost { .. } => lost = true,
                _ => {}
            }
        }
        if lost {
            self.forget(&mut conn);
        }
        loop {
            self.transmit.clear();
            match conn.quic.poll_transmit(now, self.gso, &mut self.transmit) {
                Some(transmit) => self.send_transmit(&transmit, &self.transmit),
                None => break,
            }
        }
        // The packets just sent may need their own endpoint events handled.
        while let Some(event) = conn.quic.poll_endpoint_events() {
            if let Some(event) = self.endpoint.handle_event(handle, event) {
                conn.quic.handle_event(event);
            }
        }
        if conn.quic.is_drained() {
            self.forget(&mut conn);
            let path = conn.quic.stats().path;
            Counters::add(&self.shared.counters.sent_packets, path.sent_packets);
            Counters::add(&self.shared.counters.lost_packets, path.lost_packets);
            return;
        }
        conn.timer = conn.quic.poll_timeout();
        if let Some(at) = conn.timer {
            self.timers.push(Reverse((at, handle.0)));
        }
        self.conns.insert(handle, conn);
    }

    /// Releases a lost or drained connection's handshake slot and id. Safe
    /// to call more than once.
    fn forget(&mut self, conn: &mut Conn) {
        if std::mem::take(&mut conn.handshaking) {
            self.handshaking = self.handshaking.saturating_sub(1);
        }
        if let Some(id) = conn.id.take() {
            self.ids.remove(&id);
            self.shared.connected.fetch_sub(1, Ordering::AcqRel);
            (self.sink)(Event::Closed(id));
        }
    }

    fn read_stream(
        &mut self,
        handle: ConnectionHandle,
        conn: &mut Conn,
        receive: &mut dyn FnMut(ConnectionId, Channel, &[u8]),
    ) {
        let Some(id) = conn.stream else {
            return;
        };
        let mut ended = false;
        {
            let mut stream = conn.quic.recv_stream(id);
            let Ok(mut chunks) = stream.read(true) else {
                return;
            };
            loop {
                match chunks.next(usize::MAX) {
                    Ok(Some(chunk)) => conn.inbox.extend_from_slice(&chunk.bytes),
                    Ok(None) => {
                        ended = true;
                        break;
                    }
                    Err(ReadError::Blocked) => break,
                    Err(ReadError::Reset(_)) => {
                        ended = true;
                        break;
                    }
                }
            }
            let _ = chunks.finalize();
        }
        if !self.parse_frames(handle, conn, receive) || ended {
            conn.quic.close(
                Instant::now(),
                1u32.into(),
                Bytes::from_static(b"stream ended"),
            );
        }
    }

    /// Handles every complete frame in the inbox. Returns false if the
    /// connection must close.
    fn parse_frames(
        &mut self,
        handle: ConnectionHandle,
        conn: &mut Conn,
        receive: &mut dyn FnMut(ConnectionId, Channel, &[u8]),
    ) -> bool {
        let mut ok = true;
        while conn.inbox.len() - conn.read >= HEADER {
            let header = &conn.inbox[conn.read..conn.read + HEADER];
            let tag = header[0];
            let len = u32::from_le_bytes([header[1], header[2], header[3], header[4]]) as usize;
            if len > MAX_FRAME {
                ok = false;
                break;
            }
            if conn.inbox.len() - conn.read < HEADER + len {
                break;
            }
            let start = conn.read + HEADER;
            conn.read = start + len;
            let counters = &self.shared.counters;
            match (tag, conn.id) {
                (TAG_HELLO, None) => {
                    let Ok(bytes) = <[u8; 4]>::try_from(&conn.inbox[start..start + len]) else {
                        ok = false;
                        break;
                    };
                    let id = ConnectionId(u32::from_le_bytes(bytes));
                    let valid = (id.0 as usize) < self.capacity
                        && id.0 as usize % self.endpoints == self.index
                        && !self.ids.contains_key(&id);
                    if std::mem::take(&mut conn.handshaking) {
                        self.handshaking = self.handshaking.saturating_sub(1);
                    }
                    if !valid {
                        self.shared.refused.fetch_add(1, Ordering::AcqRel);
                        ok = false;
                        break;
                    }
                    conn.id = Some(id);
                    self.ids.insert(id, handle);
                    self.shared.connected.fetch_add(1, Ordering::AcqRel);
                    (self.sink)(Event::Connected(id));
                    let welcome = self.welcome.clone();
                    conn.outbox.push(TAG_CONTROL);
                    conn.outbox
                        .extend_from_slice(&(welcome.len() as u32).to_le_bytes());
                    conn.outbox.extend_from_slice(&welcome);
                    write_outbox(conn);
                }
                (TAG_LIFECYCLE, Some(id)) => {
                    Counters::add(&counters.frames_received, 1);
                    Counters::add(&counters.bytes_received, len as u64);
                    receive(id, Channel::Lifecycle, &conn.inbox[start..start + len]);
                }
                (TAG_CONTROL, Some(id)) => {
                    Counters::add(&counters.frames_received, 1);
                    Counters::add(&counters.bytes_received, len as u64);
                    (self.sink)(Event::Message {
                        conn: id,
                        channel: Channel::Control,
                        bytes: conn.inbox[start..start + len].to_vec(),
                    });
                }
                _ => {
                    ok = false;
                    break;
                }
            }
        }
        // Compact once most of the inbox is consumed.
        if conn.read > 0 && conn.read * 2 >= conn.inbox.len() {
            conn.inbox.drain(..conn.read);
            conn.read = 0;
        }
        ok
    }
}

/// Gives one state message to quinn.
fn send_datagram(conn: &mut Conn, bytes: Bytes, counters: &Counters) {
    let len = bytes.len() as u64;
    match conn.quic.datagrams().send(bytes, true) {
        Ok(()) => {
            Counters::add(&counters.datagrams_sent, 1);
            Counters::add(&counters.bytes_sent, len);
        }
        Err(_) => Counters::add(&counters.datagram_failures, 1),
    }
}

/// Writes as much of the outbox as stream flow control allows, unless the
/// connection is waiting to be released by the pacer.
fn write_outbox(conn: &mut Conn) {
    let Some(id) = conn.stream else {
        return;
    };
    if conn.queued {
        return;
    }
    while conn.written < conn.outbox.len() {
        match conn
            .quic
            .send_stream(id)
            .write(&conn.outbox[conn.written..])
        {
            Ok(0) | Err(_) => break,
            Ok(written) => conn.written += written,
        }
    }
    if conn.written == conn.outbox.len() {
        conn.outbox.clear();
        conn.written = 0;
    } else if conn.written * 2 >= conn.outbox.len() {
        conn.outbox.drain(..conn.written);
        conn.written = 0;
    }
}
