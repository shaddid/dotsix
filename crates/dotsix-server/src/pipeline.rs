//! The tick pipeline (section 4.1, DR-003): threads, handoffs, and pacing.
//!
//! | Thread | Phases |
//! |---|---|
//! | World writer | 2 Apply, 3 Seal, tick pacing |
//! | Network I/O (several) | 1 Ingest, 7 Send |
//! | Script worker | 4 Scripts ([`NpcWorkload`] until Luau arrives) |
//! | Replication coordinator plus a `rayon` pool | 5 Relevance, 6 Encode |
//!
//! The pipeline does not own a transport. [`start`] takes one of two:
//!
//! - [`Transport::Channels`]: datagrams arrive through [`Uplink`] and leave
//!   through caller-supplied channels, as in-process bots use. Handing a
//!   datagram to a downlink copies it, as a socket send would; those copies
//!   are counted apart from the server's own allocations.
//! - [`Transport::Drivers`]: each I/O thread owns an [`IoDriver`] and sends
//!   and receives on it directly, as DR-004 asks of a real transport: one
//!   endpoint per I/O thread, no hand-off between threads.
//!
//! Buffers handed between threads come back through [`Recycler`]s once
//! emptied, so a warmed-up pipeline does not allocate.

use std::any::Any;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, Sender, SyncSender, TryRecvError, TrySendError};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use dotsix_protocol::ghost::GhostIndex;
use dotsix_protocol::ids::{AuthorityEpoch, ConnectionId, EntityRef, WorldSessionEpoch};
use dotsix_protocol::msg::{
    ClientLifecycle, ClientStatePacket, EntityKind, MotionState, WireConfig, WireMessage,
};
use dotsix_protocol::seq::SeqExtender;
use rayon::prelude::*;

use crate::memory::MemoryReport;
use crate::metrics::Histogram;
use crate::replication::{
    BindingSummary, ClientSlot, ClientStats, EncodeCache, Inbound, InlineAck, Outbound,
    ReplicationConfig,
};
use crate::script::{Command, CommandBuffer, NpcWorkload, NpcWorkloadConfig};
use crate::view::{TickView, ViewPool, ViewPoolStats};
use crate::world::{ReportRejection, World, WorldConfig};

/// Logical channel of a datagram (section 9.1).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Channel {
    /// Reliable, ordered lifecycle messages.
    Lifecycle,
    /// Unreliable state messages.
    State,
}

/// One datagram on the loopback transport.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Datagram {
    /// The client connection.
    pub conn: ConnectionId,
    /// Its logical channel.
    pub channel: Channel,
    /// Encoded payload.
    pub bytes: Vec<u8>,
}

/// Wakes an I/O thread blocked in [`IoDriver::wait`]. Must be cheap and safe
/// to call from any thread at any time.
pub type Waker = Arc<dyn Fn() + Send + Sync>;

/// A transport endpoint owned by one I/O thread (DR-004). Connection `c` is
/// always served by I/O thread `c % threads`, so a driver only ever sees its
/// own connections.
pub trait IoDriver: Send + 'static {
    /// Queues a message for `conn`. Messages for unknown connections are
    /// dropped.
    fn send(&mut self, conn: ConnectionId, channel: Channel, bytes: &[u8]);
    /// Transmits everything [`IoDriver::send`] queued.
    fn flush(&mut self);
    /// Does pending transport work and waits until a message arrives, the
    /// waker is called, or `timeout` passes. Every message received is
    /// passed to `receive`.
    fn wait(&mut self, timeout: Duration, receive: &mut dyn FnMut(ConnectionId, Channel, &[u8]));
    /// A waker for this driver's [`IoDriver::wait`].
    fn waker(&self) -> Waker;
    /// The driver as [`Any`], so the host can recover it after shutdown.
    fn into_any(self: Box<Self>) -> Box<dyn Any + Send>;
}

/// How the pipeline reaches its clients.
pub enum Transport {
    /// Datagrams for connection `c` go to `channels[c % channels.len()]`;
    /// datagrams from clients come in through [`ServerHandle::uplink`].
    Channels(Vec<Sender<Datagram>>),
    /// One driver per I/O thread, replacing `io_threads`.
    Drivers(Vec<Box<dyn IoDriver>>),
}

/// What an I/O thread returns: its metrics and its driver, if it had one.
type IoOutcome = (IoMetrics, Option<Box<dyn IoDriver>>);

/// How long an I/O thread waits in its driver before checking for a new tick.
const DRIVER_WAIT: Duration = Duration::from_millis(2);

/// Pipeline parameters.
#[derive(Debug, Clone, Copy)]
pub struct ServerConfig {
    /// Time between ticks: 33.3 ms at 30 Hz.
    pub tick_interval: Duration,
    /// World limits and grid.
    pub world: WorldConfig,
    /// Replication parameters.
    pub replication: ReplicationConfig,
    /// Network I/O threads.
    pub io_threads: usize,
    /// Threads in the phase 5 and 6 pool.
    pub compute_threads: usize,
    /// The synthetic script resource.
    pub workload: NpcWorkloadConfig,
    /// Capacity of each bounded queue, in batches or datagrams.
    pub queue_capacity: usize,
    /// Returns the calling thread's allocation count, if the host installs a
    /// counting allocator; used to report allocations per phase.
    pub alloc_counter: Option<fn() -> u64>,
    /// Allocations are counted only for work on later ticks, so warm-up
    /// growth of reused buffers does not hide the steady state.
    pub measure_from_tick: u64,
}

impl ServerConfig {
    /// A 30 Hz configuration with thread counts sized to `threads` hardware
    /// threads as DR-003 describes.
    pub fn provisional(session: WorldSessionEpoch, threads: usize) -> Self {
        let threads = threads.max(1);
        let io_threads = (threads / 4).clamp(1, 8);
        let compute_threads = threads.saturating_sub(io_threads + 2).max(1);
        Self {
            tick_interval: Duration::from_micros(33_333),
            world: WorldConfig::provisional(session),
            replication: ReplicationConfig::provisional(WireConfig::provisional(session, 1_024)),
            io_threads,
            compute_threads,
            workload: NpcWorkloadConfig {
                moves_per_tick: 500,
                churn_per_tick: 0.2,
                half_extent: 2_000.0,
                seed: 1,
            },
            queue_capacity: 1 << 16,
            alloc_counter: None,
            measure_from_tick: 0,
        }
    }

    /// The allocation counter, if allocations for work on `tick` are measured.
    fn counter_at(&self, tick: u64) -> Option<fn() -> u64> {
        self.alloc_counter.filter(|_| tick > self.measure_from_tick)
    }
}

/// Entities that exist before the first tick. Player `i` belongs to
/// connection `i` and is controlled by it.
#[derive(Debug, Clone, Default)]
pub struct Population {
    /// Initial motion of each player's character.
    pub players: Vec<MotionState>,
    /// Server-controlled entities: kind, model, and initial motion.
    pub npcs: Vec<(EntityKind, u32, MotionState)>,
}

/// Why the server could not start.
#[derive(Debug)]
pub enum StartError {
    /// An initial entity was outside the world limits.
    Population(usize),
    /// A thread or the compute pool could not be created.
    Threads(String),
}

impl core::fmt::Display for StartError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::Population(index) => write!(f, "initial entity {index} is outside the world"),
            Self::Threads(error) => write!(f, "cannot start threads: {error}"),
        }
    }
}

impl std::error::Error for StartError {}

/// A free list shared between the thread that fills buffers and the thread
/// that empties them.
struct Recycler<T>(Arc<Mutex<Vec<T>>>);

impl<T> Clone for Recycler<T> {
    fn clone(&self) -> Self {
        Self(Arc::clone(&self.0))
    }
}

impl<T> Recycler<T> {
    fn new() -> Self {
        Self(Arc::new(Mutex::new(Vec::new())))
    }

    fn put(&self, item: T) {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(item);
    }

    fn take(&self) -> Option<T> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner).pop()
    }

    fn drain_into(&self, out: &mut Vec<T>) {
        out.append(&mut self.0.lock().unwrap_or_else(PoisonError::into_inner));
    }
}

#[derive(Clone)]
struct Recyclers {
    proposals: Recycler<Vec<Proposal>>,
    inbound: Recycler<Vec<(ConnectionId, Inbound)>>,
    outbound: Recycler<Vec<Outbound>>,
    commands: Recycler<Vec<Command>>,
}

/// A validated motion report on its way to the writer.
#[derive(Debug, Clone, Copy)]
struct Proposal {
    conn: ConnectionId,
    entity: EntityRef,
    epoch: AuthorityEpoch,
    seq: u64,
    motion: MotionState,
}

enum IoEvent {
    Datagram(Datagram),
    Outbound(Vec<Outbound>),
    Shutdown,
}

/// Sends client datagrams into the server.
#[derive(Clone)]
pub struct Uplink {
    senders: Vec<SyncSender<IoEvent>>,
    wakers: Vec<Option<Waker>>,
}

impl Uplink {
    fn wake(&self, index: usize) {
        if let Some(Some(wake)) = self.wakers.get(index) {
            wake();
        }
    }
}

impl Uplink {
    /// Delivers a datagram to its connection's I/O thread. Blocks while that
    /// thread's queue is full. Returns false after shutdown.
    pub fn send(&self, datagram: Datagram) -> bool {
        let index = datagram.conn.0 as usize % self.senders.len();
        let sent = self.senders[index]
            .send(IoEvent::Datagram(datagram))
            .is_ok();
        self.wake(index);
        sent
    }

    /// Delivers a datagram without blocking. Gives it back if that thread's
    /// queue is full or the server has shut down.
    pub fn try_send(&self, datagram: Datagram) -> Result<(), Datagram> {
        let index = datagram.conn.0 as usize % self.senders.len();
        let result = self.senders[index].try_send(IoEvent::Datagram(datagram));
        self.wake(index);
        result.map_err(|error| match error {
            TrySendError::Full(IoEvent::Datagram(datagram))
            | TrySendError::Disconnected(IoEvent::Datagram(datagram)) => datagram,
            _ => unreachable!("only datagrams are sent here"),
        })
    }
}

/// Writer-thread metrics.
#[derive(Debug, Clone, Default)]
pub struct WriterMetrics {
    /// Phase 2 time per tick, µs.
    pub apply: Histogram,
    /// Phase 3 time per tick, µs.
    pub seal: Histogram,
    /// Phases 2 and 3 together per tick, µs: the serial share of the tick.
    pub serial: Histogram,
    /// Ticks run.
    pub ticks: u64,
    /// Ticks whose deadline had passed when the writer finished.
    pub overruns: u64,
    /// Views the replication coordinator was still too busy to queue.
    pub stage_backlog: u64,
    /// Views the script worker was still too busy to queue.
    pub script_backlog: u64,
    /// Accepted motion reports.
    pub reports_accepted: u64,
    /// Rejected motion reports, by reason: unknown entity, authority, out of
    /// order, out of bounds.
    pub reports_rejected: [u64; 4],
    /// Script commands applied.
    pub commands: u64,
    /// Pin commands refused: unknown entity, or the client's pins full.
    pub pins_refused: u64,
    /// View pool counters.
    pub views: ViewPoolStats,
    /// Heap allocations during Apply and Seal, after `measure_from_tick`.
    pub allocations: u64,
    /// Heap bytes of the world at shutdown.
    pub world_bytes: usize,
    /// Heap bytes of every view buffer at shutdown.
    pub view_bytes: usize,
    /// Of `allocations`, those during Seal.
    pub seal_allocations: u64,
    /// Ticks after `measure_from_tick`.
    pub measured_ticks: u64,
}

/// Replication-coordinator metrics.
#[derive(Debug, Clone, Default)]
pub struct StageMetrics {
    /// Phase 5 wall time per processed view, µs.
    pub relevance: Histogram,
    /// Phase 6 wall time per processed view, µs.
    pub encode: Histogram,
    /// Inbound dispatch and outbound routing per processed view, µs.
    pub dispatch: Histogram,
    /// Views processed.
    pub views: u64,
    /// Encode-cache update wall time per processed view, µs.
    pub cache: Histogram,
    /// Entity encodings the cache computed.
    pub cache_updates: u64,
    /// Views skipped because a newer one was already sealed (deadline misses).
    pub skipped: u64,
    /// How many ticks behind the writer each processed view was.
    pub lag: Histogram,
    /// Heap allocations during phases 5 and 6, across the pool and the
    /// coordinator.
    pub allocations: u64,
    /// Heap bytes of the encoding cache at shutdown.
    pub cache_bytes: usize,
    /// Heap bytes of recycled outbound buffers held by the coordinator at
    /// shutdown.
    pub spare_bytes: usize,
    /// Of `allocations`, those in per-client phase 5 work.
    pub relevance_allocations: u64,
    /// Of `allocations`, those in per-client phase 6 work.
    pub encode_allocations: u64,
}

/// One I/O thread's metrics.
#[derive(Debug, Clone, Default)]
pub struct IoMetrics {
    /// Phase 1 busy time per tick, µs.
    pub ingest: Histogram,
    /// Phase 7 busy time per tick, µs.
    pub send: Histogram,
    /// Datagrams received.
    pub received: u64,
    /// Payload bytes received.
    pub received_bytes: u64,
    /// Datagrams sent.
    pub sent: u64,
    /// Datagrams that failed to decode.
    pub decode_errors: u64,
    /// Motion reports for a ghost the connection does not control.
    pub unknown_reports: u64,
    /// Client packets older than the stream start.
    pub stale_packets: u64,
    /// Proposals dropped because the writer queue was full.
    pub dropped_proposals: u64,
    /// Replication messages dropped because the coordinator queue was full.
    pub dropped_inbound: u64,
    /// Heap allocations, excluding the transport's.
    pub allocations: u64,
    /// Heap allocations by the transport: with channels, datagram copies and
    /// channel blocks; with a driver, everything inside the driver.
    pub transport_allocations: u64,
}

/// Script-worker metrics.
#[derive(Debug, Clone, Default)]
pub struct ScriptMetrics {
    /// Phase 4 time per processed view, µs.
    pub run: Histogram,
    /// Views skipped because a newer one was already sealed.
    pub skipped: u64,
    /// Commands emitted.
    pub commands: u64,
    /// Heap allocations.
    pub allocations: u64,
}

/// One client's final state.
#[derive(Debug, Clone)]
pub struct ClientSummary {
    /// The connection.
    pub conn: ConnectionId,
    /// Its bindings in ghost-index order.
    pub bindings: Vec<BindingSummary>,
    /// Ghost indices still awaiting a despawn acknowledgment.
    pub releasing: usize,
    /// Its counters.
    pub stats: ClientStats,
    /// Heap bytes of its replication state.
    pub heap_bytes: usize,
}

/// Everything the server measured, returned by [`ServerHandle::shutdown`].
#[derive(Debug, Clone)]
pub struct ServerReport {
    /// Writer metrics.
    pub writer: WriterMetrics,
    /// Replication metrics.
    pub stage: StageMetrics,
    /// Per I/O thread metrics.
    pub io: Vec<IoMetrics>,
    /// Script metrics.
    pub script: ScriptMetrics,
    /// The last sealed view.
    pub final_view: Arc<TickView>,
    /// Heap use per structure at shutdown.
    pub memory: MemoryReport,
    /// Final per-client state.
    pub clients: Vec<ClientSummary>,
    /// Wall time the pipeline ran.
    pub elapsed: Duration,
}

/// A running server.
pub struct ServerHandle {
    uplink: Uplink,
    stop: Arc<AtomicBool>,
    scripts_active: Arc<AtomicBool>,
    tick: Arc<AtomicU64>,
    started: Instant,
    writer: JoinHandle<(WriterMetrics, Arc<TickView>)>,
    stage: JoinHandle<(StageMetrics, Vec<ClientSummary>)>,
    script: JoinHandle<ScriptMetrics>,
    io: Vec<JoinHandle<IoOutcome>>,
    io_senders: Vec<SyncSender<IoEvent>>,
    io_wakers: Vec<Option<Waker>>,
}

impl ServerHandle {
    /// A sender for client datagrams.
    pub fn uplink(&self) -> Uplink {
        self.uplink.clone()
    }

    /// The tick the writer most recently started.
    pub fn tick(&self) -> u64 {
        self.tick.load(Ordering::Acquire)
    }

    /// Pauses or resumes the synthetic script resource.
    pub fn set_scripts_active(&self, active: bool) {
        self.scripts_active.store(active, Ordering::Release);
    }

    /// Stops every thread and returns the measurements.
    pub fn shutdown(self) -> ServerReport {
        self.shutdown_with_drivers().0
    }

    /// Stops every thread and returns the measurements and the I/O drivers,
    /// still connected, so the host can finish with its clients.
    pub fn shutdown_with_drivers(self) -> (ServerReport, Vec<Box<dyn IoDriver>>) {
        self.stop.store(true, Ordering::Release);
        let (writer, final_view) = self.writer.join().expect("world writer panicked");
        let (stage, clients) = self.stage.join().expect("replication coordinator panicked");
        let script = self.script.join().expect("script worker panicked");
        for (sender, wake) in self.io_senders.iter().zip(&self.io_wakers) {
            let _ = sender.send(IoEvent::Shutdown);
            if let Some(wake) = wake {
                wake();
            }
        }
        let mut io = Vec::new();
        let mut drivers = Vec::new();
        for handle in self.io {
            let (metrics, driver) = handle.join().expect("I/O thread panicked");
            io.push(metrics);
            drivers.extend(driver);
        }
        let memory = MemoryReport {
            clients: clients.iter().map(|client| client.heap_bytes).sum(),
            largest_client: clients
                .iter()
                .map(|client| client.heap_bytes)
                .max()
                .unwrap_or(0),
            world: writer.world_bytes,
            views: writer.view_bytes,
            encode_cache: stage.cache_bytes,
            spare_buffers: stage.spare_bytes,
        };
        let report = ServerReport {
            memory,
            writer,
            stage,
            io,
            script,
            final_view,
            clients,
            elapsed: self.started.elapsed(),
        };
        (report, drivers)
    }
}

fn allocations(counter: Option<fn() -> u64>) -> u64 {
    counter.map_or(0, |count| count())
}

fn micros(duration: Duration) -> u64 {
    duration.as_micros() as u64
}

/// Starts the pipeline on `transport`.
pub fn start(
    mut config: ServerConfig,
    population: Population,
    transport: Transport,
) -> Result<ServerHandle, StartError> {
    let (downlinks, mut drivers) = match transport {
        Transport::Channels(channels) => {
            assert!(!channels.is_empty(), "at least one downlink is required");
            (channels, Vec::new())
        }
        Transport::Drivers(drivers) => {
            assert!(!drivers.is_empty(), "at least one driver is required");
            config.io_threads = drivers.len();
            (Vec::new(), drivers.into_iter().map(Some).collect())
        }
    };
    let io_wakers: Vec<Option<Waker>> = if drivers.is_empty() {
        vec![None; config.io_threads.max(1)]
    } else {
        drivers
            .iter()
            .map(|driver| driver.as_ref().map(|driver| driver.waker()))
            .collect()
    };
    let mut world = World::new(config.world);
    world.begin_tick();
    let mut slots = Vec::with_capacity(population.players.len());
    for (index, motion) in population.players.iter().enumerate() {
        let conn = ConnectionId(index as u32);
        let own = world
            .spawn(EntityKind::Ped, 0, *motion, Some(conn))
            .map_err(|_| StartError::Population(index))?;
        let own_slot = world.slot_of(own).expect("just spawned");
        slots.push(ClientSlot::new(conn, own, own_slot, &config.replication));
    }
    for (index, &(kind, model, motion)) in population.npcs.iter().enumerate() {
        world
            .spawn(kind, model, motion, None)
            .map_err(|_| StartError::Population(population.players.len() + index))?;
    }

    let stop = Arc::new(AtomicBool::new(false));
    let scripts_active = Arc::new(AtomicBool::new(true));
    let tick = Arc::new(AtomicU64::new(0));
    let capacity = config.queue_capacity;

    let (proposal_tx, proposal_rx) = mpsc::sync_channel::<Vec<Proposal>>(capacity);
    let (command_tx, command_rx) = mpsc::sync_channel::<CommandBuffer>(64);
    let (stage_view_tx, stage_view_rx) = mpsc::sync_channel::<Arc<TickView>>(2);
    let (script_view_tx, script_view_rx) = mpsc::sync_channel::<Arc<TickView>>(2);
    let (inbound_tx, inbound_rx) = mpsc::sync_channel::<Vec<(ConnectionId, Inbound)>>(capacity);
    let recyclers = Recyclers {
        proposals: Recycler::new(),
        inbound: Recycler::new(),
        outbound: Recycler::new(),
        commands: Recycler::new(),
    };
    let mut io_senders = Vec::new();
    let mut io_receivers = Vec::new();
    for _ in 0..config.io_threads.max(1) {
        let (tx, rx) = mpsc::sync_channel::<IoEvent>(capacity);
        io_senders.push(tx);
        io_receivers.push(rx);
    }

    let spawn = |name: String| thread::Builder::new().name(name);
    let thread_error = |error: std::io::Error| StartError::Threads(error.to_string());

    let compute = rayon::ThreadPoolBuilder::new()
        .num_threads(config.compute_threads.max(1))
        .thread_name(|index| format!("dotsix-compute-{index}"))
        .build()
        .map_err(|error| StartError::Threads(error.to_string()))?;

    let writer = {
        let stop = Arc::clone(&stop);
        let tick = Arc::clone(&tick);
        let recyclers = recyclers.clone();
        spawn("dotsix-writer".into())
            .spawn(move || {
                run_writer(
                    config,
                    world,
                    &stop,
                    &tick,
                    &proposal_rx,
                    &command_rx,
                    &stage_view_tx,
                    &script_view_tx,
                    &recyclers,
                )
            })
            .map_err(thread_error)?
    };

    let stage = {
        let io_senders = io_senders.clone();
        let io_wakers = io_wakers.clone();
        let tick = Arc::clone(&tick);
        let recyclers = recyclers.clone();
        spawn("dotsix-replication".into())
            .spawn(move || {
                run_stage(
                    config,
                    slots,
                    &compute,
                    &tick,
                    &stage_view_rx,
                    &inbound_rx,
                    &io_senders,
                    &io_wakers,
                    &recyclers,
                )
            })
            .map_err(thread_error)?
    };

    let script = {
        let active = Arc::clone(&scripts_active);
        let recyclers = recyclers.clone();
        spawn("dotsix-script-0".into())
            .spawn(move || run_script(config, &active, &script_view_rx, &command_tx, &recyclers))
            .map_err(thread_error)?
    };

    let downlinks = Arc::new(downlinks);
    let mut io = Vec::new();
    for (index, receiver) in io_receivers.into_iter().enumerate() {
        let driver = drivers.get_mut(index).and_then(Option::take);
        let proposals = proposal_tx.clone();
        let inbound = inbound_tx.clone();
        let downlinks = Arc::clone(&downlinks);
        let tick = Arc::clone(&tick);
        let recyclers = recyclers.clone();
        io.push(
            spawn(format!("dotsix-io-{index}"))
                .spawn(move || {
                    let io = Io::new(config, &proposals, &inbound, &tick, &recyclers);
                    match driver {
                        Some(driver) => io.run_driver(&receiver, driver),
                        None => (io.run_channels(&receiver, &downlinks), None),
                    }
                })
                .map_err(thread_error)?,
        );
    }

    Ok(ServerHandle {
        uplink: Uplink {
            senders: io_senders.clone(),
            wakers: io_wakers.clone(),
        },
        stop,
        scripts_active,
        tick,
        started: Instant::now(),
        writer,
        stage,
        script,
        io,
        io_senders,
        io_wakers,
    })
}

#[allow(clippy::too_many_arguments)]
fn run_writer(
    config: ServerConfig,
    mut world: World,
    stop: &AtomicBool,
    published: &AtomicU64,
    proposals: &Receiver<Vec<Proposal>>,
    commands: &Receiver<CommandBuffer>,
    stage_views: &SyncSender<Arc<TickView>>,
    script_views: &SyncSender<Arc<TickView>>,
    recyclers: &Recyclers,
) -> (WriterMetrics, Arc<TickView>) {
    let mut metrics = WriterMetrics::default();
    let mut pool = ViewPool::new(3);
    let mut buffers: Vec<CommandBuffer> = Vec::new();
    let mut destroys: Vec<EntityRef> = Vec::new();
    // The population was created during tick 1; seal it as the first view.
    let mut last_view = pool.seal(&mut world);
    published.store(world.tick(), Ordering::Release);
    let mut deadline = Instant::now() + config.tick_interval;

    while !stop.load(Ordering::Acquire) {
        let now = Instant::now();
        if now < deadline {
            thread::sleep(deadline - now);
        }
        deadline += config.tick_interval;

        let tick = world.begin_tick();
        published.store(tick, Ordering::Release);
        let counter = config.counter_at(tick);
        if counter.is_some() {
            metrics.measured_ticks += 1;
        }
        let allocations_before = allocations(counter);
        let apply_start = Instant::now();

        // 1. Authority commits and lease expiry: none in the skeleton yet.
        // 2. Client proposals, in arrival order per connection.
        while let Ok(mut batch) = proposals.try_recv() {
            for proposal in batch.drain(..) {
                match world.accept_report(
                    proposal.entity,
                    proposal.conn,
                    proposal.epoch,
                    proposal.seq,
                    proposal.motion,
                ) {
                    Ok(()) => metrics.reports_accepted += 1,
                    Err(rejection) => {
                        let index = match rejection {
                            ReportRejection::UnknownEntity => 0,
                            ReportRejection::Authority(_) => 1,
                            ReportRejection::OutOfOrder => 2,
                            ReportRejection::OutOfBounds => 3,
                        };
                        metrics.reports_rejected[index] += 1;
                    }
                }
            }
            recyclers.proposals.put(batch);
        }
        // 3. Script command buffers by source tick, then resource.
        while let Ok(buffer) = commands.try_recv() {
            buffers.push(buffer);
        }
        buffers.sort_by_key(|buffer| (buffer.source_tick, buffer.resource));
        for mut buffer in buffers.drain(..) {
            for command in buffer.commands.drain(..) {
                metrics.commands += 1;
                match command {
                    Command::Move { entity, motion } => {
                        world.move_entity(entity, motion);
                    }
                    Command::Spawn {
                        kind,
                        model,
                        motion,
                    } => {
                        let _ = world.spawn(kind, model, motion, None);
                    }
                    Command::Destroy { entity } => destroys.push(entity),
                    Command::Pin { conn, entity } => {
                        if world.pin(conn, entity).is_err() {
                            metrics.pins_refused += 1;
                        }
                    }
                    Command::Unpin { conn, entity } => {
                        world.unpin(conn, entity);
                    }
                }
            }
            recyclers.commands.put(buffer.commands);
        }
        // 4. Asynchronous completions: none in the skeleton yet.
        // 5. Destruction, last.
        for entity in destroys.drain(..) {
            world.destroy(entity);
        }
        let seal_allocations = allocations(counter);
        let seal_start = Instant::now();
        let view = pool.seal(&mut world);
        let seal_end = Instant::now();
        metrics.seal_allocations += allocations(counter) - seal_allocations;
        metrics.allocations += allocations(counter) - allocations_before;
        metrics.apply.record(micros(seal_start - apply_start));
        metrics.seal.record(micros(seal_end - seal_start));
        metrics.serial.record(micros(seal_end - apply_start));
        metrics.ticks += 1;

        match stage_views.try_send(Arc::clone(&view)) {
            Ok(()) => {}
            Err(TrySendError::Full(_)) => metrics.stage_backlog += 1,
            Err(TrySendError::Disconnected(_)) => break,
        }
        match script_views.try_send(Arc::clone(&view)) {
            Ok(()) => {}
            Err(TrySendError::Full(_)) => metrics.script_backlog += 1,
            Err(TrySendError::Disconnected(_)) => break,
        }
        last_view = view;

        // An overrun starts the next tick at once, without catching up (DR-003).
        let finished = Instant::now();
        if finished > deadline {
            metrics.overruns += 1;
            deadline = finished;
        }
    }
    metrics.views = pool.stats();
    metrics.world_bytes = world.heap_bytes();
    metrics.view_bytes = pool.heap_bytes();
    (metrics, last_view)
}

#[allow(clippy::too_many_arguments)]
fn run_stage(
    config: ServerConfig,
    mut slots: Vec<ClientSlot>,
    compute: &rayon::ThreadPool,
    published: &AtomicU64,
    views: &Receiver<Arc<TickView>>,
    inbound: &Receiver<Vec<(ConnectionId, Inbound)>>,
    io: &[SyncSender<IoEvent>],
    io_wakers: &[Option<Waker>],
    recyclers: &Recyclers,
) -> (StageMetrics, Vec<ClientSummary>) {
    let replication = config.replication;
    let mut metrics = StageMetrics::default();
    let mut batches: Vec<Vec<Outbound>> = (0..io.len()).map(|_| Vec::new()).collect();
    let mut returned: Vec<Vec<Outbound>> = Vec::new();
    let mut empty_batches: Vec<Vec<Outbound>> = Vec::new();
    let mut spare: Vec<Outbound> = Vec::new();
    let mut cache = EncodeCache::new();
    let relevance_allocations = AtomicU64::new(0);
    let encode_allocations = AtomicU64::new(0);

    while let Ok(mut view) = views.recv() {
        while let Ok(newer) = views.try_recv() {
            view = newer;
            metrics.skipped += 1;
        }
        metrics.views += 1;
        metrics.lag.record(
            published
                .load(Ordering::Acquire)
                .saturating_sub(view.tick()),
        );
        let counter = config.counter_at(view.tick());
        let allocations_before = allocations(counter);
        let dispatch_start = Instant::now();
        while let Ok(mut batch) = inbound.try_recv() {
            for (conn, message) in batch.drain(..) {
                if let Some(slot) = slots.get_mut(conn.0 as usize) {
                    slot.push_inbound(message);
                }
            }
            recyclers.inbound.put(batch);
        }
        let relevance_start = Instant::now();
        compute.install(|| {
            slots.par_iter_mut().for_each(|slot| {
                let before = allocations(counter);
                let start = Instant::now();
                slot.relevance(&view, &replication);
                slot.record_time(start.elapsed().as_nanos() as u64, 0);
                relevance_allocations.fetch_add(allocations(counter) - before, Ordering::Relaxed);
            });
        });
        let cache_start = Instant::now();
        let updated_before = cache.updated();
        compute.install(|| cache.update(&view, &replication.wire));
        metrics.cache_updates += cache.updated() - updated_before;
        let encode_start = Instant::now();
        compute.install(|| {
            slots.par_iter_mut().for_each(|slot| {
                let before = allocations(counter);
                let start = Instant::now();
                slot.encode(&view, &cache, &replication);
                slot.record_time(0, start.elapsed().as_nanos() as u64);
                encode_allocations.fetch_add(allocations(counter) - before, Ordering::Relaxed);
            });
        });
        let route_start = Instant::now();
        // Outbound buffers the I/O threads have sent and emptied.
        recyclers.outbound.drain_into(&mut returned);
        for mut batch in returned.drain(..) {
            spare.append(&mut batch);
            empty_batches.push(batch);
        }
        for slot in &mut slots {
            if slot.out.is_empty() {
                continue;
            }
            let out = std::mem::replace(&mut slot.out, spare.pop().unwrap_or_default());
            let batch = &mut batches[slot.conn().0 as usize % io.len()];
            if batch.capacity() == 0
                && let Some(empty) = empty_batches.pop()
            {
                *batch = empty;
            }
            batch.push(out);
        }
        for ((sender, batch), wake) in io.iter().zip(&mut batches).zip(io_wakers) {
            if batch.is_empty() {
                continue;
            }
            if sender
                .send(IoEvent::Outbound(std::mem::take(batch)))
                .is_err()
            {
                break;
            }
            if let Some(wake) = wake {
                wake();
            }
        }
        let route_end = Instant::now();
        metrics.allocations += allocations(counter) - allocations_before;
        metrics.dispatch.record(micros(
            (relevance_start - dispatch_start) + (route_end - route_start),
        ));
        metrics
            .relevance
            .record(micros(cache_start - relevance_start));
        metrics.cache.record(micros(encode_start - cache_start));
        metrics.encode.record(micros(route_start - encode_start));
    }
    metrics.relevance_allocations = relevance_allocations.load(Ordering::Relaxed);
    metrics.encode_allocations = encode_allocations.load(Ordering::Relaxed);
    metrics.allocations += metrics.relevance_allocations + metrics.encode_allocations;
    let clients = slots
        .iter()
        .map(|slot| ClientSummary {
            conn: slot.conn(),
            bindings: slot.bindings(),
            releasing: slot.releasing_count(),
            stats: slot.stats(),
            heap_bytes: slot.heap_bytes(),
        })
        .collect();
    metrics.cache_bytes = cache.heap_bytes();
    metrics.spare_bytes = spare.iter().map(Outbound::heap_bytes).sum::<usize>()
        + empty_batches
            .iter()
            .map(crate::memory::vec_bytes)
            .sum::<usize>();
    (metrics, clients)
}

fn run_script(
    config: ServerConfig,
    active: &AtomicBool,
    views: &Receiver<Arc<TickView>>,
    commands: &SyncSender<CommandBuffer>,
    recyclers: &Recyclers,
) -> ScriptMetrics {
    let mut metrics = ScriptMetrics::default();
    let mut workload = NpcWorkload::new(config.workload);
    while let Ok(mut view) = views.recv() {
        while let Ok(newer) = views.try_recv() {
            view = newer;
            metrics.skipped += 1;
        }
        if !active.load(Ordering::Acquire) {
            continue;
        }
        let counter = config.counter_at(view.tick());
        let allocations_before = allocations(counter);
        let start = Instant::now();
        let mut buffer = CommandBuffer {
            source_tick: view.tick(),
            resource: 0,
            commands: recyclers.commands.take().unwrap_or_default(),
        };
        workload.run(&view, &mut buffer.commands);
        metrics.run.record(micros(start.elapsed()));
        metrics.allocations += allocations(counter) - allocations_before;
        metrics.commands += buffer.commands.len() as u64;
        // Command buffers are never dropped (DR-003): block while the writer catches up.
        if commands.send(buffer).is_err() {
            break;
        }
    }
    metrics
}

#[derive(Default)]
struct ConnectionState {
    extender: SeqExtender,
    control: HashMap<GhostIndex, EntityRef>,
}

/// One I/O thread's state: phase 1 (ingest) and phase 7 (send).
struct Io<'a> {
    config: ServerConfig,
    wire: WireConfig,
    proposals_tx: &'a SyncSender<Vec<Proposal>>,
    inbound_tx: &'a SyncSender<Vec<(ConnectionId, Inbound)>>,
    published: &'a AtomicU64,
    recyclers: &'a Recyclers,
    metrics: IoMetrics,
    connections: HashMap<ConnectionId, ConnectionState>,
    proposals: Vec<Proposal>,
    inbound: Vec<(ConnectionId, Inbound)>,
    ingest_ns: u64,
    send_ns: u64,
    last_tick: u64,
    packet: ClientStatePacket,
}

impl<'a> Io<'a> {
    fn new(
        config: ServerConfig,
        proposals_tx: &'a SyncSender<Vec<Proposal>>,
        inbound_tx: &'a SyncSender<Vec<(ConnectionId, Inbound)>>,
        published: &'a AtomicU64,
        recyclers: &'a Recyclers,
    ) -> Self {
        Self {
            config,
            wire: config.replication.wire,
            proposals_tx,
            inbound_tx,
            published,
            recyclers,
            metrics: IoMetrics::default(),
            connections: HashMap::new(),
            proposals: Vec::new(),
            inbound: Vec::new(),
            ingest_ns: 0,
            send_ns: 0,
            last_tick: published.load(Ordering::Acquire),
            packet: ClientStatePacket::default(),
        }
    }

    fn counter(&self) -> Option<fn() -> u64> {
        self.config
            .counter_at(self.published.load(Ordering::Acquire))
    }

    /// Phase 1 for one message: decode, validate, and queue for the writer
    /// or the coordinator.
    fn ingest(&mut self, conn: ConnectionId, channel: Channel, bytes: &[u8]) {
        let start = Instant::now();
        self.metrics.received += 1;
        self.metrics.received_bytes += bytes.len() as u64;
        match channel {
            Channel::Lifecycle => match ClientLifecycle::from_bytes(bytes, &self.wire) {
                Ok(message) => self.inbound.push((conn, Inbound::Lifecycle(message))),
                Err(_) => self.metrics.decode_errors += 1,
            },
            Channel::State => match self.packet.decode_bytes_into(bytes, &self.wire) {
                Ok(()) => {
                    let state = self.connections.entry(conn).or_default();
                    match state.extender.extend(self.packet.seq) {
                        Some(seq) => {
                            if let Some(ack) = &self.packet.ack {
                                self.inbound.push((conn, Inbound::Ack(InlineAck::new(ack))));
                            }
                            for report in &self.packet.reports {
                                match state.control.get(&report.ghost) {
                                    Some(&entity) => self.proposals.push(Proposal {
                                        conn,
                                        entity,
                                        epoch: report.epoch,
                                        // The writer requires reports newer than 0.
                                        seq: seq + 1,
                                        motion: report.motion,
                                    }),
                                    None => self.metrics.unknown_reports += 1,
                                }
                            }
                        }
                        None => self.metrics.stale_packets += 1,
                    }
                }
                Err(_) => self.metrics.decode_errors += 1,
            },
        }
        self.ingest_ns += start.elapsed().as_nanos() as u64;
    }

    /// Phase 7 for one batch: hand each client's messages to `send`.
    /// Returns the allocations made inside `send`.
    fn outbound(
        &mut self,
        mut batch: Vec<Outbound>,
        counter: Option<fn() -> u64>,
        send: &mut dyn FnMut(ConnectionId, Channel, &[u8]),
    ) -> u64 {
        let start = Instant::now();
        let mut transport = 0;
        for out in &mut batch {
            if let Some(conn) = out.conn {
                let state = self.connections.entry(conn).or_default();
                state.control.extend(out.control.iter().copied());
                let before = allocations(counter);
                for bytes in out.lifecycle_messages() {
                    self.metrics.sent += 1;
                    send(conn, Channel::Lifecycle, bytes);
                }
                if let Some(bytes) = out.state_packet() {
                    self.metrics.sent += 1;
                    send(conn, Channel::State, bytes);
                }
                transport += allocations(counter) - before;
            }
            out.clear();
        }
        self.recyclers.outbound.put(batch);
        self.send_ns += start.elapsed().as_nanos() as u64;
        transport
    }

    /// Hands this tick's batches over once the writer has started a new tick.
    fn end_tick_if_changed(&mut self) {
        let tick = self.published.load(Ordering::Acquire);
        if tick == self.last_tick {
            return;
        }
        if !self.proposals.is_empty() {
            let empty = self.recyclers.proposals.take().unwrap_or_default();
            let batch = std::mem::replace(&mut self.proposals, empty);
            let count = batch.len() as u64;
            if let Err(TrySendError::Full(_)) = self.proposals_tx.try_send(batch) {
                self.metrics.dropped_proposals += count;
            }
        }
        if !self.inbound.is_empty() {
            let empty = self.recyclers.inbound.take().unwrap_or_default();
            let batch = std::mem::replace(&mut self.inbound, empty);
            let count = batch.len() as u64;
            if let Err(TrySendError::Full(_)) = self.inbound_tx.try_send(batch) {
                self.metrics.dropped_inbound += count;
            }
        }
        self.metrics.ingest.record(self.ingest_ns / 1_000);
        self.metrics.send.record(self.send_ns / 1_000);
        self.ingest_ns = 0;
        self.send_ns = 0;
        self.last_tick = tick;
    }

    /// Serves channel datagrams until shutdown.
    fn run_channels(
        mut self,
        events: &Receiver<IoEvent>,
        downlinks: &[Sender<Datagram>],
    ) -> IoMetrics {
        while let Ok(event) = events.recv() {
            let counter = self.counter();
            let before = allocations(counter);
            let mut transport = 0;
            match event {
                IoEvent::Datagram(datagram) => {
                    self.ingest(datagram.conn, datagram.channel, &datagram.bytes);
                }
                IoEvent::Outbound(batch) => {
                    transport = self.outbound(batch, counter, &mut |conn, channel, bytes| {
                        let downlink = &downlinks[conn.0 as usize % downlinks.len()];
                        let _ = downlink.send(Datagram {
                            conn,
                            channel,
                            bytes: bytes.to_vec(),
                        });
                    });
                    self.metrics.transport_allocations += transport;
                }
                IoEvent::Shutdown => break,
            }
            self.end_tick_if_changed();
            self.metrics.allocations += allocations(counter) - before - transport;
        }
        self.metrics
    }

    /// Serves a driver until shutdown, then gives it back.
    fn run_driver(
        mut self,
        events: &Receiver<IoEvent>,
        mut driver: Box<dyn IoDriver>,
    ) -> IoOutcome {
        'serve: loop {
            loop {
                let counter = self.counter();
                let before = allocations(counter);
                let mut transport = 0;
                match events.try_recv() {
                    Ok(IoEvent::Datagram(datagram)) => {
                        self.ingest(datagram.conn, datagram.channel, &datagram.bytes);
                    }
                    Ok(IoEvent::Outbound(batch)) => {
                        transport = self.outbound(batch, counter, &mut |conn, channel, bytes| {
                            driver.send(conn, channel, bytes);
                        });
                        let flush_start = Instant::now();
                        let flush_before = allocations(counter);
                        driver.flush();
                        transport += allocations(counter) - flush_before;
                        self.send_ns += flush_start.elapsed().as_nanos() as u64;
                        self.metrics.transport_allocations += transport;
                    }
                    Ok(IoEvent::Shutdown) | Err(TryRecvError::Disconnected) => break 'serve,
                    Err(TryRecvError::Empty) => break,
                }
                self.end_tick_if_changed();
                self.metrics.allocations += allocations(counter) - before - transport;
            }
            let counter = self.counter();
            let before = allocations(counter);
            let mut own = 0;
            driver.wait(DRIVER_WAIT, &mut |conn, channel, bytes| {
                let own_before = allocations(counter);
                self.ingest(conn, channel, bytes);
                own += allocations(counter) - own_before;
            });
            self.metrics.allocations += own;
            self.metrics.transport_allocations += allocations(counter) - before - own;
            self.end_tick_if_changed();
        }
        (self.metrics, Some(driver))
    }
}
