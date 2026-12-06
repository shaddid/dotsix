//! One connection's protocol state (sections 6.3, 7, 9.2).

use std::collections::VecDeque;

use dotsix_protocol::ghost::{GhostIndex, GhostTable};
use dotsix_protocol::ids::{AuthorityEpoch, EntityRef};
use dotsix_protocol::msg::{
    ClientLifecycle, ClientStatePacket, EntityKind, MotionReport, MotionState, ServerLifecycle,
    StateAck, StatePacket, SubscriptionRevision, WireConfig, WireMessage,
};
use dotsix_protocol::seq::SeqExtender;

use crate::clock::{Clock, Timing};
use crate::remote::{Blend, History, Sample};

/// State packets remembered for acknowledgment.
const ACK_WINDOW: usize = 64;

/// Counters for one session.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct SessionStats {
    /// Spawn records applied.
    pub spawns: u64,
    /// Despawn records applied.
    pub despawns: u64,
    /// State entries applied.
    pub applied: u64,
    /// State entries for an unbound index or from before the binding.
    pub rejected: u64,
    /// State entries older than state already held.
    pub superseded: u64,
    /// Messages that failed to decode. Must stay 0 against a correct server.
    pub decode_errors: u64,
    /// Messages that broke a protocol rule, such as a spawn on a bound index
    /// or a despawn for another binding. Must stay 0 against a correct server.
    pub protocol_errors: u64,
}

impl SessionStats {
    /// Adds `other` to `self`.
    pub fn add(&mut self, other: &Self) {
        self.spawns += other.spawns;
        self.despawns += other.despawns;
        self.applied += other.applied;
        self.rejected += other.rejected;
        self.superseded += other.superseded;
        self.decode_errors += other.decode_errors;
        self.protocol_errors += other.protocol_errors;
    }
}

/// The newest state held for one bound ghost.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Held {
    /// The bound entity.
    pub entity: EntityRef,
    /// The binding's subscription revision.
    pub subscription: SubscriptionRevision,
    /// The newest state applied.
    pub motion: MotionState,
    /// Extended sequence of the packet that state came from, or `None` while
    /// only the spawn record's initial state is held.
    pub seq: Option<u64>,
}

/// What the engine adapter must do, in order.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Event {
    /// Create an engine entity for a newly bound ghost.
    Spawned {
        /// The ghost index state refers to it by.
        ghost: GhostIndex,
        /// The entity.
        entity: EntityRef,
        /// Entity class.
        kind: EntityKind,
        /// Model identifier.
        model: u32,
        /// Its state as of the spawn.
        motion: MotionState,
    },
    /// Remove the engine entity of a ghost that is no longer bound.
    Despawned {
        /// The ghost index.
        ghost: GhostIndex,
        /// The entity.
        entity: EntityRef,
    },
    /// This client now simulates the entity: drive it locally from
    /// `motion` and report it with [`Session::set_own_motion`].
    ControlGranted {
        /// The ghost index.
        ghost: GhostIndex,
        /// The entity.
        entity: EntityRef,
        /// The state to continue from.
        motion: MotionState,
    },
    /// This client no longer simulates the entity (it was despawned).
    ControlLost {
        /// The ghost index.
        ghost: GhostIndex,
        /// The entity.
        entity: EntityRef,
    },
}

#[derive(Debug, Clone, Copy)]
struct Own {
    ghost: GhostIndex,
    entity: EntityRef,
    subscription: SubscriptionRevision,
    epoch: AuthorityEpoch,
}

#[derive(Debug, Clone, Copy)]
struct Binding {
    held: Held,
    blend: Blend,
}

/// One connection's client state: ghost bindings, the newest state and
/// recent history of every remote entity, acknowledgments, and the entity
/// this client controls.
#[derive(Debug, Clone)]
pub struct Session {
    config: WireConfig,
    table: GhostTable,
    bound: Vec<Option<Binding>>,
    history: Vec<History>,
    seqs: SeqExtender,
    ticks: SeqExtender,
    clock: Clock,
    own: Option<Own>,
    own_motion: MotionState,
    recent: VecDeque<u64>,
    report_seq: u16,
    events: VecDeque<Event>,
    stats: SessionStats,
}

impl Session {
    /// A session for a connection with `config`.
    pub fn new(config: WireConfig, timing: Timing) -> Self {
        let capacity = usize::from(config.ghost_capacity);
        Self {
            table: GhostTable::new(config.ghost_capacity).expect("ghost capacity is at least 1"),
            bound: vec![None; capacity],
            history: vec![History::default(); capacity],
            seqs: SeqExtender::new(),
            ticks: SeqExtender::new(),
            clock: Clock::new(timing),
            own: None,
            own_motion: MotionState {
                position: [0.0; 3],
                rotation: [0.0, 0.0, 0.0, 1.0],
                velocity: [0.0; 3],
            },
            recent: VecDeque::with_capacity(ACK_WINDOW),
            report_seq: 0,
            events: VecDeque::new(),
            stats: SessionStats::default(),
            config,
        }
    }

    /// Counters so far.
    pub fn stats(&self) -> SessionStats {
        self.stats
    }

    /// The server clock estimate.
    pub fn clock(&self) -> &Clock {
        &self.clock
    }

    /// The controlled ghost and its current local motion, if any.
    pub fn own(&self) -> Option<(GhostIndex, MotionState)> {
        self.own.map(|own| (own.ghost, self.own_motion))
    }

    /// Every bound ghost and its newest state.
    pub fn bindings(&self) -> impl Iterator<Item = (GhostIndex, Held)> + '_ {
        self.bound
            .iter()
            .enumerate()
            .filter_map(|(index, binding)| {
                binding.map(|binding| (GhostIndex(index as u16), binding.held))
            })
    }

    /// Takes the next event for the engine adapter.
    pub fn next_event(&mut self) -> Option<Event> {
        self.events.pop_front()
    }

    /// Discards pending events, for clients without an engine.
    pub fn clear_events(&mut self) {
        self.events.clear();
    }

    /// Handles a lifecycle message and returns the reply to send, if any.
    pub fn on_lifecycle(&mut self, bytes: &[u8]) -> Option<Vec<u8>> {
        let message = match ServerLifecycle::from_bytes(bytes, &self.config) {
            Ok(message) => message,
            Err(_) => {
                self.stats.decode_errors += 1;
                return None;
            }
        };
        let reply = match message {
            ServerLifecycle::Spawn(spawn) => {
                // One sequence space for bindings and state packets.
                let Some(active_from) = self.seqs.extend(spawn.active_from) else {
                    self.stats.protocol_errors += 1;
                    return None;
                };
                if self
                    .table
                    .bind(spawn.ghost, spawn.entity, active_from)
                    .is_err()
                {
                    self.stats.protocol_errors += 1;
                    return None;
                }
                let index = usize::from(spawn.ghost.0);
                self.bound[index] = Some(Binding {
                    held: Held {
                        entity: spawn.entity,
                        subscription: spawn.subscription,
                        motion: spawn.initial,
                        seq: None,
                    },
                    blend: match spawn.kind {
                        EntityKind::Vehicle => Blend::Hermite,
                        EntityKind::Ped | EntityKind::Object => Blend::Linear,
                    },
                });
                self.history[index].clear();
                self.stats.spawns += 1;
                self.events.push_back(Event::Spawned {
                    ghost: spawn.ghost,
                    entity: spawn.entity,
                    kind: spawn.kind,
                    model: spawn.model,
                    motion: spawn.initial,
                });
                ClientLifecycle::SpawnReady {
                    ghost: spawn.ghost,
                    subscription: spawn.subscription,
                }
            }
            ServerLifecycle::Despawn(despawn) => {
                let index = usize::from(despawn.ghost.0);
                let Some(binding) = self.bound[index]
                    .filter(|binding| binding.held.subscription == despawn.subscription)
                else {
                    self.stats.protocol_errors += 1;
                    return None;
                };
                self.bound[index] = None;
                if self.table.unbind(despawn.ghost).is_err() {
                    self.stats.protocol_errors += 1;
                }
                let entity = binding.held.entity;
                if self.own.is_some_and(|own| own.ghost == despawn.ghost) {
                    self.own = None;
                    self.events.push_back(Event::ControlLost {
                        ghost: despawn.ghost,
                        entity,
                    });
                }
                self.stats.despawns += 1;
                self.events.push_back(Event::Despawned {
                    ghost: despawn.ghost,
                    entity,
                });
                ClientLifecycle::DespawnAck {
                    ghost: despawn.ghost,
                    subscription: despawn.subscription,
                }
            }
            ServerLifecycle::Control(grant) => {
                match self.bound[usize::from(grant.ghost.0)] {
                    Some(binding) if binding.held.subscription == grant.subscription => {
                        self.own = Some(Own {
                            ghost: grant.ghost,
                            entity: binding.held.entity,
                            subscription: grant.subscription,
                            epoch: grant.epoch,
                        });
                        self.own_motion = binding.held.motion;
                        self.events.push_back(Event::ControlGranted {
                            ghost: grant.ghost,
                            entity: binding.held.entity,
                            motion: binding.held.motion,
                        });
                    }
                    _ => self.stats.protocol_errors += 1,
                }
                return None;
            }
        };
        Some(
            reply
                .to_bytes(&self.config)
                .expect("lifecycle replies always encode"),
        )
    }

    /// Handles a state datagram that arrived at `now` (seconds, monotonic).
    pub fn on_state(&mut self, bytes: &[u8], now: f64) {
        let packet = match StatePacket::from_bytes(bytes, &self.config) {
            Ok(packet) => packet,
            Err(_) => {
                self.stats.decode_errors += 1;
                return;
            }
        };
        let Some(seq) = self.seqs.extend(packet.seq) else {
            self.stats.rejected += packet.entries.len() as u64;
            return;
        };
        let Some(tick) = self.ticks.extend(packet.tick) else {
            self.stats.rejected += packet.entries.len() as u64;
            return;
        };
        self.clock.observe(tick, now);
        for entry in &packet.entries {
            let index = usize::from(entry.ghost.0);
            let Some(entity) = self.table.resolve(entry.ghost, seq) else {
                self.stats.rejected += 1;
                continue;
            };
            let Some(binding) = self.bound[index].as_mut() else {
                self.stats.protocol_errors += 1;
                continue;
            };
            let held = &mut binding.held;
            if held.entity != entity {
                self.stats.protocol_errors += 1;
                continue;
            }
            if self.own.is_some_and(|own| own.ghost == entry.ghost) {
                // The server never echoes the controlled entity back.
                self.stats.protocol_errors += 1;
                continue;
            }
            if held.seq.is_some_and(|held_seq| seq <= held_seq) {
                self.stats.superseded += 1;
                continue;
            }
            if let Some(position) = entry.position {
                held.motion.position = position;
            }
            if let Some(rotation) = entry.rotation {
                held.motion.rotation = rotation;
            }
            if let Some(velocity) = entry.velocity {
                held.motion.velocity = velocity;
            }
            held.seq = Some(seq);
            self.history[index].push(tick, held.motion);
            self.stats.applied += 1;
        }
        // Acknowledge only after applying (section 9.2).
        if self.recent.len() == ACK_WINDOW {
            self.recent.pop_front();
        }
        self.recent.push_back(seq);
    }

    /// Sets the controlled entity's locally simulated motion, which the next
    /// [`Session::uplink`] reports. Ignored without control.
    pub fn set_own_motion(&mut self, motion: MotionState) {
        let Some(own) = self.own else {
            return;
        };
        self.own_motion = motion;
        // What is held for the own ghost is what was reported.
        if let Some(binding) = self.bound[usize::from(own.ghost.0)].as_mut()
            && binding.held.subscription == own.subscription
            && binding.held.entity == own.entity
        {
            binding.held.motion = motion;
        }
    }

    /// The upstream state datagram for this frame: an acknowledgment of the
    /// state packets retained, plus a motion report for the controlled
    /// entity. `None` when there is nothing to say.
    pub fn uplink(&mut self) -> Option<Vec<u8>> {
        let ack = StateAck::from_received(
            self.recent.make_contiguous(),
            usize::from(self.config.max_ack_blocks),
        );
        let reports: Vec<MotionReport> = self
            .own
            .map(|own| MotionReport {
                ghost: own.ghost,
                epoch: own.epoch,
                motion: self.own_motion,
            })
            .into_iter()
            .collect();
        if ack.is_none() && reports.is_empty() {
            return None;
        }
        let packet = ClientStatePacket {
            seq: self.report_seq,
            ack,
            reports,
        };
        self.report_seq = self.report_seq.wrapping_add(1);
        Some(
            packet
                .to_bytes(&self.config)
                .expect("client packets always encode"),
        )
    }

    /// Where to draw a remote ghost at `now`: its state interpolated at the
    /// estimated server tick less the interpolation delay, with extra delay
    /// for entities updated less often than every tick. `None` for an
    /// unbound ghost or the controlled one.
    pub fn sample(&self, ghost: GhostIndex, now: f64) -> Option<Sample> {
        let index = usize::from(ghost.0);
        let binding = self.bound.get(index).copied().flatten()?;
        if self.own.is_some_and(|own| own.ghost == ghost) {
            return None;
        }
        let history = &self.history[index];
        let timing = self.clock.timing();
        let tick = match self.clock.server_tick(now) {
            Some(server) => {
                server - self.clock.delay() / timing.tick_seconds - (history.interval() - 1.0)
            }
            None => f64::NEG_INFINITY,
        };
        Some(history.sample(
            tick,
            &binding.held.motion,
            binding.blend,
            timing.tick_seconds,
            timing.max_extrapolation / timing.tick_seconds,
        ))
    }
}
