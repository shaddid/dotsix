//! Loopback harness for the server skeleton (DR-003 evidence).
//!
//! [`run`] starts a server, connects one [`Bot`] per player through the
//! loopback transport, lets the world run, then stops all movement and lets it
//! settle so [`verify`] can compare what every bot holds with the server's
//! final view.

pub mod budget;
pub mod remote;
pub mod report;

/// Keeps Windows from throttling this process.
///
/// Windows 11 applies power throttling (EcoQoS) to processes it does not
/// consider in the foreground, such as a child started without a console.
/// A throttled server got about 1.4 cores and fell behind at 2,048 bots
/// while the same binary started from a shell kept up (DR-004 follow-up).
/// Opting out of execution-speed and timer-resolution throttling restores it.
/// Does nothing on other platforms. Returns whether the call succeeded.
pub fn opt_out_of_power_throttling() -> bool {
    #[cfg(windows)]
    {
        power::opt_out()
    }
    #[cfg(not(windows))]
    {
        true
    }
}

/// Invariants: `SetProcessInformation` receives a pointer to a live,
/// correctly sized `PROCESS_POWER_THROTTLING_STATE` for the duration of the
/// call and the current process's pseudo-handle, which needs no closing.
#[cfg(windows)]
#[allow(unsafe_code)]
mod power {
    use windows_sys::Win32::System::Threading::{
        GetCurrentProcess, PROCESS_POWER_THROTTLING_CURRENT_VERSION,
        PROCESS_POWER_THROTTLING_EXECUTION_SPEED, PROCESS_POWER_THROTTLING_IGNORE_TIMER_RESOLUTION,
        PROCESS_POWER_THROTTLING_STATE, ProcessPowerThrottling, SetProcessInformation,
    };

    pub fn opt_out() -> bool {
        let mask = PROCESS_POWER_THROTTLING_EXECUTION_SPEED
            | PROCESS_POWER_THROTTLING_IGNORE_TIMER_RESOLUTION;
        let state = PROCESS_POWER_THROTTLING_STATE {
            Version: PROCESS_POWER_THROTTLING_CURRENT_VERSION,
            ControlMask: mask,
            // Controlled bits left clear: throttling off.
            StateMask: 0,
        };
        // SAFETY: see the module invariants.
        unsafe {
            SetProcessInformation(
                GetCurrentProcess(),
                ProcessPowerThrottling,
                (&raw const state).cast(),
                size_of::<PROCESS_POWER_THROTTLING_STATE>() as u32,
            ) != 0
        }
    }
}

/// Counts heap allocations per thread, so the server can attribute them to
/// phases (DR-003 evidence item 5).
///
/// Invariants: every call is forwarded unchanged to the system allocator. The
/// only extra work is incrementing a thread-local counter, which is
/// const-initialized and has no destructor, so it never allocates and is safe
/// to touch at any point in a thread's life.
#[allow(unsafe_code)]
pub mod counting {
    use std::alloc::{GlobalAlloc, Layout, System};
    use std::cell::Cell;

    thread_local! {
        static COUNT: Cell<u64> = const { Cell::new(0) };
    }

    fn bump() {
        let _ = COUNT.try_with(|count| count.set(count.get() + 1));
    }

    /// The calling thread's allocation count.
    pub fn count() -> u64 {
        COUNT.try_with(Cell::get).unwrap_or(0)
    }

    /// Forwards to [`System`] and counts allocations.
    pub struct Counting;

    // SAFETY: every method forwards its arguments unchanged to `System`, which
    // upholds the `GlobalAlloc` contract; `bump` does not allocate.
    unsafe impl GlobalAlloc for Counting {
        unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
            bump();
            // SAFETY: the caller's contract for `alloc` is passed through.
            unsafe { System.alloc(layout) }
        }

        unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
            // SAFETY: the caller's contract for `dealloc` is passed through.
            unsafe { System.dealloc(ptr, layout) }
        }

        unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
            bump();
            // SAFETY: the caller's contract for `alloc_zeroed` is passed through.
            unsafe { System.alloc_zeroed(layout) }
        }

        unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
            bump();
            // SAFETY: the caller's contract for `realloc` is passed through.
            unsafe { System.realloc(ptr, layout, new_size) }
        }
    }
}

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

use dotsix_bots::{Bot, BotStats, Snapshot};
use dotsix_protocol::ghost::GhostIndex;
use dotsix_protocol::ids::{ConnectionId, EntityRef, WorldSessionEpoch};
use dotsix_protocol::msg::{EntityKind, MotionState, SubscriptionRevision};
use dotsix_server::pipeline::{
    self, Channel, Datagram, Population, ServerConfig, ServerReport, StartError,
};
use dotsix_server::script::{Rng, yaw_rotation};

const RUNNING: u8 = 0;
const SETTLING: u8 = 1;
const STOPPED: u8 = 2;

/// A workload.
#[derive(Debug, Clone, Copy)]
pub struct Scenario {
    /// Connected players, one bot each.
    pub clients: usize,
    /// Server-controlled entities spread over the area.
    pub npcs: usize,
    /// Extra server-controlled entities packed into one 128 m grid cell.
    pub hotspot_npcs: usize,
    /// Players that start within 100 m of the hot spot.
    pub hotspot_players: usize,
    /// Everything stays within `|x|, |y| <= half_extent`.
    pub half_extent: f32,
    /// Ticks of movement before settling.
    pub run_ticks: u64,
    /// Ticks with all movement stopped before shutdown.
    pub settle_ticks: u64,
    /// Threads running bots.
    pub bot_threads: usize,
    /// Server configuration.
    pub server: ServerConfig,
    /// Seed for initial placement and bot behavior.
    pub seed: u64,
}

/// What a run produced.
pub struct Outcome {
    /// The server's measurements and final state.
    pub report: ServerReport,
    /// What every bot held at the end, indexed by connection.
    pub bots: Vec<Snapshot>,
    /// Bot counters, summed.
    pub bot_stats: BotStats,
    /// Time bot threads spent working rather than sleeping, summed: the
    /// load the bots put on the machine the server shares.
    pub bot_busy: Duration,
}

/// Players the design targets (section 10.1); fixed-density scenarios scale
/// from it.
pub const DESIGN_CLIENTS: usize = 2_048;
const DESIGN_NPCS: f32 = 10_000.0;
const DESIGN_HALF_EXTENT: f32 = 2_000.0;
/// Threads the bots run on in fixed-density scenarios.
pub const BOT_THREADS: usize = 4;

impl Scenario {
    /// The fixed-density workload of DR-003's results: 10,000 NPCs over
    /// 4 × 4 km at 2,048 players, area and NPCs scaled with `clients`, 5% of
    /// NPCs changing per tick. A hot spot adds 500 NPCs in one cell with 256
    /// players starting near it. The server is sized for `threads` hardware
    /// threads minus the bots'. Allocations are counted over the second half
    /// of the run.
    pub fn fixed_density(clients: usize, hotspot: bool, seconds: u64, threads: usize) -> Self {
        let mut server = ServerConfig::provisional(
            WorldSessionEpoch(1),
            threads.saturating_sub(BOT_THREADS).max(2),
        );
        let ticks_per_second = (1.0 / server.tick_interval.as_secs_f64()).round() as u64;
        server.measure_from_tick = seconds * ticks_per_second / 2;
        let scale = clients as f32 / DESIGN_CLIENTS as f32;
        let half_extent = DESIGN_HALF_EXTENT * scale.sqrt();
        let npcs = (DESIGN_NPCS * scale) as usize;
        server.workload.moves_per_tick = npcs / 20;
        server.workload.half_extent = half_extent;
        Self {
            clients,
            npcs,
            hotspot_npcs: if hotspot { 500 } else { 0 },
            hotspot_players: if hotspot { 256 } else { 0 },
            half_extent,
            run_ticks: seconds * ticks_per_second,
            settle_ticks: 2 * ticks_per_second,
            bot_threads: BOT_THREADS,
            server,
            seed: 2026,
        }
    }
}

impl Scenario {
    /// The same players on the design map instead of a map grown to keep
    /// density fixed: 10,000 NPCs on 4 × 4 km, so density rises with the
    /// player count, as it would on one game map.
    pub fn on_design_map(mut self) -> Self {
        self.half_extent = DESIGN_HALF_EXTENT;
        self.npcs = DESIGN_NPCS as usize;
        self.server.workload.half_extent = DESIGN_HALF_EXTENT;
        self.server.workload.moves_per_tick = self.npcs / 20;
        self
    }
}

fn random_motion(rng: &mut Rng, center: [f32; 2], half_extent: f32) -> MotionState {
    MotionState {
        position: [
            center[0] + rng.signed() * half_extent,
            center[1] + rng.signed() * half_extent,
            0.0,
        ],
        rotation: yaw_rotation(rng.signed() * core::f32::consts::PI),
        velocity: [0.0; 3],
    }
}

/// The scenario's initial entities.
pub fn population(scenario: &Scenario) -> Population {
    let mut rng = Rng::new(scenario.seed);
    let extent = scenario.half_extent;
    // The hot spot is grid cell (0, 0): x and y in [0, 128).
    let hotspot = [64.0, 64.0];
    let players = (0..scenario.clients)
        .map(|index| {
            if index < scenario.hotspot_players {
                random_motion(&mut rng, hotspot, 100.0)
            } else {
                random_motion(&mut rng, [0.0, 0.0], extent)
            }
        })
        .collect();
    let mut npcs: Vec<(EntityKind, u32, MotionState)> = (0..scenario.npcs)
        .map(|_| {
            (
                EntityKind::Ped,
                1,
                random_motion(&mut rng, [0.0, 0.0], extent),
            )
        })
        .collect();
    npcs.extend(
        (0..scenario.hotspot_npcs)
            .map(|_| (EntityKind::Ped, 2, random_motion(&mut rng, hotspot, 63.0))),
    );
    Population { players, npcs }
}

/// Waits until the server has started `ticks` more ticks.
pub fn wait_ticks(server: &pipeline::ServerHandle, ticks: u64) {
    let target = server.tick() + ticks;
    while server.tick() < target {
        thread::sleep(Duration::from_millis(2));
    }
}

/// The seed for connection `conn`'s bot.
pub fn bot_seed(seed: u64, conn: u64) -> u64 {
    seed ^ (conn + 1).wrapping_mul(0x9E37)
}

/// Runs a scenario to completion.
pub fn run(scenario: &Scenario) -> Result<Outcome, StartError> {
    let threads = scenario.bot_threads.max(1);
    let mut downlinks = Vec::with_capacity(threads);
    let mut receivers = Vec::with_capacity(threads);
    for _ in 0..threads {
        let (tx, rx) = mpsc::channel::<Datagram>();
        downlinks.push(tx);
        receivers.push(rx);
    }
    let server = pipeline::start(
        scenario.server,
        population(scenario),
        pipeline::Transport::Channels(downlinks),
    )?;
    let phase = Arc::new(AtomicU8::new(RUNNING));
    let wire = scenario.server.replication.wire;
    let dt = scenario.server.tick_interval.as_secs_f32();

    let mut handles = Vec::with_capacity(threads);
    for (thread_index, receiver) in receivers.into_iter().enumerate() {
        let uplink = server.uplink();
        let phase = Arc::clone(&phase);
        let interval = scenario.server.tick_interval;
        let mut bots: Vec<Bot> = (thread_index..scenario.clients)
            .step_by(threads)
            .map(|conn| {
                Bot::new(
                    wire,
                    scenario.half_extent,
                    bot_seed(scenario.seed, conn as u64),
                )
            })
            .collect();
        handles.push(
            thread::Builder::new()
                .name(format!("bots-{thread_index}"))
                .spawn(move || {
                    let mut moving = true;
                    let mut deadline = Instant::now();
                    let mut busy = Duration::ZERO;
                    loop {
                        let work_start = Instant::now();
                        let stopped = phase.load(Ordering::Acquire) == STOPPED;
                        while let Ok(datagram) = receiver.try_recv() {
                            let bot = &mut bots[datagram.conn.0 as usize / threads];
                            match datagram.channel {
                                Channel::Lifecycle => {
                                    if let Some(reply) = bot.on_lifecycle(&datagram.bytes) {
                                        uplink.send(Datagram {
                                            conn: datagram.conn,
                                            channel: Channel::Lifecycle,
                                            bytes: reply,
                                        });
                                    }
                                }
                                Channel::State => bot.on_state(&datagram.bytes),
                            }
                        }
                        if stopped {
                            break;
                        }
                        if moving && phase.load(Ordering::Acquire) == SETTLING {
                            moving = false;
                            bots.iter_mut().for_each(|bot| bot.set_moving(false));
                        }
                        for (local, bot) in bots.iter_mut().enumerate() {
                            if let Some(bytes) = bot.tick(dt) {
                                uplink.send(Datagram {
                                    conn: ConnectionId((local * threads + thread_index) as u32),
                                    channel: Channel::State,
                                    bytes,
                                });
                            }
                        }
                        deadline += interval;
                        let now = Instant::now();
                        busy += now - work_start;
                        if deadline > now {
                            thread::sleep(deadline - now);
                        } else {
                            deadline = now;
                        }
                    }
                    (bots, busy)
                })
                .expect("bot thread starts"),
        );
    }

    wait_ticks(&server, scenario.run_ticks);
    phase.store(SETTLING, Ordering::Release);
    server.set_scripts_active(false);
    wait_ticks(&server, scenario.settle_ticks);
    let report = server.shutdown();
    // Every server datagram is now in the bots' queues; let them drain and stop.
    phase.store(STOPPED, Ordering::Release);

    let mut slots: Vec<Option<Bot>> = (0..scenario.clients).map(|_| None).collect();
    let mut bot_busy = Duration::ZERO;
    for (thread_index, handle) in handles.into_iter().enumerate() {
        let (bots, busy) = handle.join().expect("bot thread panicked");
        bot_busy += busy;
        for (local, bot) in bots.into_iter().enumerate() {
            slots[local * threads + thread_index] = Some(bot);
        }
    }
    let bots: Vec<Snapshot> = slots
        .into_iter()
        .map(|bot| Snapshot::of(&bot.expect("every bot returned"), 0))
        .collect();
    let mut bot_stats = BotStats::default();
    for bot in &bots {
        bot_stats.add(&bot.stats);
    }
    Ok(Outcome {
        report,
        bots,
        bot_stats,
        bot_busy,
    })
}

/// Differences between what bots hold and the server's final state.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Verification {
    /// Bindings compared.
    pub bindings: u64,
    /// Bindings present on one side only, or with different entities or
    /// subscription revisions.
    pub binding_mismatches: u64,
    /// Server bindings still waiting for spawn readiness.
    pub pending: u64,
    /// Ghost indices still waiting for a despawn acknowledgment.
    pub releasing: u64,
    /// Bound entities whose held motion differs from the final view by more
    /// than quantization error.
    pub motion_mismatches: u64,
    /// Bound entities missing from the final view.
    pub missing_entities: u64,
}

impl Verification {
    /// Whether bots and server agree everywhere.
    pub fn consistent(&self) -> bool {
        self.binding_mismatches == 0
            && self.pending == 0
            && self.releasing == 0
            && self.motion_mismatches == 0
            && self.missing_entities == 0
    }
}

fn motion_close(a: &MotionState, b: &MotionState) -> bool {
    let position = a
        .position
        .iter()
        .zip(&b.position)
        .all(|(x, y)| (x - y).abs() <= 1.0 / 256.0);
    let dot: f32 = a.rotation.iter().zip(&b.rotation).map(|(x, y)| x * y).sum();
    let velocity = a
        .velocity
        .iter()
        .zip(&b.velocity)
        .all(|(x, y)| (x - y).abs() <= 0.03);
    position && dot.abs() > 0.999 && velocity
}

/// Compares every bot with the server's final state.
pub fn verify(outcome: &Outcome) -> Verification {
    verify_snapshots(&outcome.report, &outcome.bots)
}

/// Compares bot snapshots, indexed by connection, with the server's final
/// state. A connection without a snapshot counts every server binding as a
/// mismatch.
pub fn verify_snapshots(report: &ServerReport, bots: &[Snapshot]) -> Verification {
    let view = &report.final_view;
    let mut slot_of: HashMap<EntityRef, u32> = HashMap::new();
    for slot in 0..view.slot_count() as u32 {
        if let Some(entity) = view.entity(slot) {
            slot_of.insert(entity, slot);
        }
    }
    let mut result = Verification::default();
    let missing = Snapshot::default();
    for (index, client) in report.clients.iter().enumerate() {
        let bot = bots.get(index).unwrap_or(&missing);
        result.releasing += client.releasing as u64;
        let server: HashMap<GhostIndex, (EntityRef, SubscriptionRevision)> = client
            .bindings
            .iter()
            .map(|binding| (binding.ghost, (binding.entity, binding.subscription)))
            .collect();
        result.pending += client.bindings.iter().filter(|b| !b.live).count() as u64;
        let mut seen = 0;
        for &(ghost, held) in &bot.bindings {
            result.bindings += 1;
            if server.get(&ghost) != Some(&(held.entity, held.subscription)) {
                result.binding_mismatches += 1;
                continue;
            }
            seen += 1;
            let motion = match bot.own {
                Some((own, motion)) if own == ghost => motion,
                _ => held.motion,
            };
            match slot_of.get(&held.entity) {
                Some(&slot) => {
                    if !motion_close(&motion, view.motion(slot)) {
                        result.motion_mismatches += 1;
                    }
                }
                None => result.missing_entities += 1,
            }
        }
        result.binding_mismatches += (server.len() - seen) as u64;
    }
    result
}
