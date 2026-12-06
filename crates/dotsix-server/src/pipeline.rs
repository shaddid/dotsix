//! The tick pipeline (section 4.1, DR-003): threads, handoffs, and pacing.
//!
//! | Thread | Phases |
//! |---|---|
//! | World writer | 2 Apply, 3 Seal, tick pacing |
//! | Network I/O (several) | 1 Ingest, 7 Send |
//! | Script worker | 4 Scripts ([`NpcWorkload`] until Luau arrives) |
//! | Replication coordinator plus a `rayon` pool | 5 Relevance, 6 Encode |
//!
//! The skeleton's transport is a loopback: datagrams arrive through
//! [`Uplink`] and leave through caller-supplied channels, so the pipeline can
//! be measured before a transport is chosen (section 9.1).

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, Sender, SyncSender, TrySendError};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use dotsix_protocol::ghost::GhostIndex;
use dotsix_protocol::ids::{AuthorityEpoch, ConnectionId, EntityRef, WorldSessionEpoch};
use dotsix_protocol::msg::{
    ClientLifecycle, ClientStatePacket, EntityKind, MotionState, WireConfig, WireMessage,
};
use dotsix_protocol::seq::SeqExtender;
use rayon::prelude::*;

use crate::metrics::Histogram;
use crate::replication::{
    BindingSummary, ClientSlot, ClientStats, Inbound, Outbound, ReplicationConfig,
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
        }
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
}

impl Uplink {
    /// Delivers a datagram to its connection's I/O thread. Blocks while that
    /// thread's queue is full. Returns false after shutdown.
    pub fn send(&self, datagram: Datagram) -> bool {
        let index = datagram.conn.0 as usize % self.senders.len();
        self.senders[index]
            .send(IoEvent::Datagram(datagram))
            .is_ok()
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
    /// View pool counters.
    pub views: ViewPoolStats,
    /// Heap allocations during Apply and Seal.
    pub allocations: u64,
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
    /// Views skipped because a newer one was already sealed (deadline misses).
    pub skipped: u64,
    /// How many ticks behind the writer each processed view was.
    pub lag: Histogram,
    /// Heap allocations during phases 5 and 6, across the pool.
    pub allocations: u64,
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
    /// Heap allocations.
    pub allocations: u64,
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
    io: Vec<JoinHandle<IoMetrics>>,
    io_senders: Vec<SyncSender<IoEvent>>,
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
        self.stop.store(true, Ordering::Release);
        let (writer, final_view) = self.writer.join().expect("world writer panicked");
        let (stage, clients) = self.stage.join().expect("replication coordinator panicked");
        let script = self.script.join().expect("script worker panicked");
        for sender in &self.io_senders {
            let _ = sender.send(IoEvent::Shutdown);
        }
        let io = self
            .io
            .into_iter()
            .map(|handle| handle.join().expect("I/O thread panicked"))
            .collect();
        ServerReport {
            writer,
            stage,
            io,
            script,
            final_view,
            clients,
            elapsed: self.started.elapsed(),
        }
    }
}

fn allocations(counter: Option<fn() -> u64>) -> u64 {
    counter.map_or(0, |count| count())
}

fn micros(duration: Duration) -> u64 {
    duration.as_micros() as u64
}

/// Starts the pipeline. Datagrams for connection `c` are delivered to
/// `downlinks[c % downlinks.len()]`.
pub fn start(
    config: ServerConfig,
    population: Population,
    downlinks: Vec<Sender<Datagram>>,
) -> Result<ServerHandle, StartError> {
    assert!(!downlinks.is_empty(), "at least one downlink is required");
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
                )
            })
            .map_err(thread_error)?
    };

    let stage = {
        let io_senders = io_senders.clone();
        let tick = Arc::clone(&tick);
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
                )
            })
            .map_err(thread_error)?
    };

    let script = {
        let active = Arc::clone(&scripts_active);
        spawn("dotsix-script-0".into())
            .spawn(move || run_script(config, &active, &script_view_rx, &command_tx))
            .map_err(thread_error)?
    };

    let downlinks = Arc::new(downlinks);
    let mut io = Vec::new();
    for (index, receiver) in io_receivers.into_iter().enumerate() {
        let proposals = proposal_tx.clone();
        let inbound = inbound_tx.clone();
        let downlinks = Arc::clone(&downlinks);
        let tick = Arc::clone(&tick);
        io.push(
            spawn(format!("dotsix-io-{index}"))
                .spawn(move || run_io(config, &receiver, &proposals, &inbound, &downlinks, &tick))
                .map_err(thread_error)?,
        );
    }

    Ok(ServerHandle {
        uplink: Uplink {
            senders: io_senders.clone(),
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
        let allocations_before = allocations(config.alloc_counter);
        let apply_start = Instant::now();

        // 1. Authority commits and lease expiry: none in the skeleton yet.
        // 2. Client proposals, in arrival order per connection.
        while let Ok(batch) = proposals.try_recv() {
            for proposal in batch {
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
        }
        // 3. Script command buffers by source tick, then resource.
        while let Ok(buffer) = commands.try_recv() {
            buffers.push(buffer);
        }
        buffers.sort_by_key(|buffer| (buffer.source_tick, buffer.resource));
        for buffer in buffers.drain(..) {
            for command in buffer.commands {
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
                }
            }
        }
        // 4. Asynchronous completions: none in the skeleton yet.
        // 5. Destruction, last.
        for entity in destroys.drain(..) {
            world.destroy(entity);
        }
        let seal_start = Instant::now();
        let view = pool.seal(&mut world);
        let seal_end = Instant::now();
        metrics.allocations += allocations(config.alloc_counter) - allocations_before;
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
    (metrics, last_view)
}

fn run_stage(
    config: ServerConfig,
    mut slots: Vec<ClientSlot>,
    compute: &rayon::ThreadPool,
    published: &AtomicU64,
    views: &Receiver<Arc<TickView>>,
    inbound: &Receiver<Vec<(ConnectionId, Inbound)>>,
    io: &[SyncSender<IoEvent>],
) -> (StageMetrics, Vec<ClientSummary>) {
    let replication = config.replication;
    let counter = config.alloc_counter;
    let mut metrics = StageMetrics::default();
    let mut batches: Vec<Vec<Outbound>> = (0..io.len()).map(|_| Vec::new()).collect();
    let pool_allocations = AtomicU64::new(0);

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
        let allocations_before = allocations(counter);
        let dispatch_start = Instant::now();
        while let Ok(mut batch) = inbound.try_recv() {
            for (conn, message) in batch.drain(..) {
                if let Some(slot) = slots.get_mut(conn.0 as usize) {
                    slot.push_inbound(message);
                }
            }
        }
        let relevance_start = Instant::now();
        compute.install(|| {
            slots.par_iter_mut().for_each(|slot| {
                let before = allocations(counter);
                let start = Instant::now();
                slot.relevance(&view, &replication);
                slot.record_time(start.elapsed().as_nanos() as u64, 0);
                pool_allocations.fetch_add(allocations(counter) - before, Ordering::Relaxed);
            });
        });
        let encode_start = Instant::now();
        compute.install(|| {
            slots.par_iter_mut().for_each(|slot| {
                let before = allocations(counter);
                let start = Instant::now();
                slot.encode(&view, &replication);
                slot.record_time(0, start.elapsed().as_nanos() as u64);
                pool_allocations.fetch_add(allocations(counter) - before, Ordering::Relaxed);
            });
        });
        let route_start = Instant::now();
        for slot in &mut slots {
            let out = std::mem::take(&mut slot.out);
            if out.lifecycle.is_empty() && out.state.is_none() && out.control.is_empty() {
                continue;
            }
            batches[slot.conn().0 as usize % io.len()].push(out);
        }
        for (sender, batch) in io.iter().zip(&mut batches) {
            if !batch.is_empty()
                && sender
                    .send(IoEvent::Outbound(std::mem::take(batch)))
                    .is_err()
            {
                break;
            }
        }
        let route_end = Instant::now();
        metrics.allocations += allocations(counter) - allocations_before;
        metrics.dispatch.record(micros(
            (relevance_start - dispatch_start) + (route_end - route_start),
        ));
        metrics
            .relevance
            .record(micros(encode_start - relevance_start));
        metrics.encode.record(micros(route_start - encode_start));
    }
    metrics.allocations += pool_allocations.load(Ordering::Relaxed);
    let clients = slots
        .iter()
        .map(|slot| ClientSummary {
            conn: slot.conn(),
            bindings: slot.bindings(),
            releasing: slot.releasing_count(),
            stats: slot.stats(),
        })
        .collect();
    (metrics, clients)
}

fn run_script(
    config: ServerConfig,
    active: &AtomicBool,
    views: &Receiver<Arc<TickView>>,
    commands: &SyncSender<CommandBuffer>,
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
        let start = Instant::now();
        let mut buffer = CommandBuffer {
            source_tick: view.tick(),
            resource: 0,
            commands: Vec::with_capacity(config.workload.moves_per_tick + 2),
        };
        workload.run(&view, &mut buffer.commands);
        metrics.run.record(micros(start.elapsed()));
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

fn run_io(
    config: ServerConfig,
    events: &Receiver<IoEvent>,
    proposals_tx: &SyncSender<Vec<Proposal>>,
    inbound_tx: &SyncSender<Vec<(ConnectionId, Inbound)>>,
    downlinks: &[Sender<Datagram>],
    published: &AtomicU64,
) -> IoMetrics {
    let wire = config.replication.wire;
    let counter = config.alloc_counter;
    let mut metrics = IoMetrics::default();
    let mut connections: HashMap<ConnectionId, ConnectionState> = HashMap::new();
    let mut proposals: Vec<Proposal> = Vec::new();
    let mut inbound: Vec<(ConnectionId, Inbound)> = Vec::new();
    let mut ingest_ns = 0u64;
    let mut send_ns = 0u64;
    let mut last_tick = published.load(Ordering::Acquire);

    while let Ok(event) = events.recv() {
        let allocations_before = allocations(counter);
        let start = Instant::now();
        match event {
            IoEvent::Datagram(datagram) => {
                metrics.received += 1;
                let conn = datagram.conn;
                match datagram.channel {
                    Channel::Lifecycle => match ClientLifecycle::from_bytes(&datagram.bytes, &wire)
                    {
                        Ok(message) => inbound.push((conn, Inbound::Lifecycle(message))),
                        Err(_) => metrics.decode_errors += 1,
                    },
                    Channel::State => match ClientStatePacket::from_bytes(&datagram.bytes, &wire) {
                        Ok(packet) => {
                            let state = connections.entry(conn).or_default();
                            match state.extender.extend(packet.seq) {
                                Some(seq) => {
                                    if let Some(ack) = packet.ack {
                                        inbound.push((conn, Inbound::Ack(ack)));
                                    }
                                    for report in packet.reports {
                                        match state.control.get(&report.ghost) {
                                            Some(&entity) => proposals.push(Proposal {
                                                conn,
                                                entity,
                                                epoch: report.epoch,
                                                // The writer requires reports newer than 0.
                                                seq: seq + 1,
                                                motion: report.motion,
                                            }),
                                            None => metrics.unknown_reports += 1,
                                        }
                                    }
                                }
                                None => metrics.stale_packets += 1,
                            }
                        }
                        Err(_) => metrics.decode_errors += 1,
                    },
                }
                ingest_ns += start.elapsed().as_nanos() as u64;
            }
            IoEvent::Outbound(batch) => {
                for out in batch {
                    let Some(conn) = out.conn else {
                        continue;
                    };
                    let state = connections.entry(conn).or_default();
                    state.control.extend(out.control.iter().copied());
                    let downlink = &downlinks[conn.0 as usize % downlinks.len()];
                    for bytes in out.lifecycle {
                        metrics.sent += 1;
                        let _ = downlink.send(Datagram {
                            conn,
                            channel: Channel::Lifecycle,
                            bytes,
                        });
                    }
                    if let Some(bytes) = out.state {
                        metrics.sent += 1;
                        let _ = downlink.send(Datagram {
                            conn,
                            channel: Channel::State,
                            bytes,
                        });
                    }
                }
                send_ns += start.elapsed().as_nanos() as u64;
            }
            IoEvent::Shutdown => break,
        }

        let tick = published.load(Ordering::Acquire);
        if tick != last_tick {
            // Hand this tick's batches over and close its metrics.
            if !proposals.is_empty() {
                let batch = std::mem::take(&mut proposals);
                let count = batch.len() as u64;
                if let Err(TrySendError::Full(_)) = proposals_tx.try_send(batch) {
                    metrics.dropped_proposals += count;
                }
            }
            if !inbound.is_empty() {
                let batch = std::mem::take(&mut inbound);
                let count = batch.len() as u64;
                if let Err(TrySendError::Full(_)) = inbound_tx.try_send(batch) {
                    metrics.dropped_inbound += count;
                }
            }
            metrics.ingest.record(ingest_ns / 1_000);
            metrics.send.record(send_ns / 1_000);
            ingest_ns = 0;
            send_ns = 0;
            last_tick = tick;
        }
        metrics.allocations += allocations(counter) - allocations_before;
    }
    metrics
}
