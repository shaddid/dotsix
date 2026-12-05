//! Per-client replication state and phases 5 and 6 (sections 4.1, 6.1, 8.1, DR-003).
//!
//! Each connected client has one [`ClientSlot`]. Phase workers borrow slots
//! mutably, one per task, so client state needs no locks. A slot reads the
//! sealed [`TickView`] and produces encoded datagrams for its connection.

use std::collections::{HashMap, HashSet, VecDeque};

use dotsix_protocol::bitstream::BitWriter;
use dotsix_protocol::ghost::{GhostAllocator, GhostError, GhostIndex};
use dotsix_protocol::ids::{ConnectionId, EntityRef};
use dotsix_protocol::msg::{
    ClientLifecycle, ControlGrant, DespawnReason, DespawnRecord, LifecycleRevision,
    ServerLifecycle, SpawnRecord, StateAck, StateEntry, StatePacket, SubscriptionRevision,
    WireConfig, WireMessage,
};
use dotsix_protocol::seq::nearest_extended;

use crate::view::TickView;
use crate::world::{GROUP_POSITION, GROUP_ROTATION, GROUP_VELOCITY, Tick};

/// Replication parameters, the same for every client in the skeleton.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ReplicationConfig {
    /// Per-connection wire parameters.
    pub wire: WireConfig,
    /// Entities within this horizontal distance of the client are relevant.
    pub radius: f32,
    /// Most entities bound for one client, nearest first (section 8.1).
    pub max_relevant: usize,
    /// Ticks between full relevance refreshes for one client; clients are
    /// staggered across ticks.
    pub refresh_interval: u64,
    /// Most spawn records sent to one client per tick.
    pub max_spawns_per_tick: usize,
    /// Payload budget for one state packet, in bits.
    pub packet_budget_bits: usize,
    /// Sent state packets remembered for acknowledgment (DR-003).
    pub sent_window: usize,
}

impl ReplicationConfig {
    /// Starting values for the skeleton: a 1,024-ghost connection, 256
    /// relevant entities (section 10.1's starting experiment), and 1,200-byte
    /// state packets (section 9.1).
    pub fn provisional(wire: WireConfig) -> Self {
        Self {
            wire,
            radius: 250.0,
            max_relevant: 256,
            refresh_interval: 10,
            max_spawns_per_tick: 16,
            packet_budget_bits: 1_200 * 8,
            sent_window: 64,
        }
    }
}

/// A replication message from the client, routed here by Ingest.
#[derive(Debug, Clone, PartialEq)]
pub enum Inbound {
    /// Spawn readiness or a despawn acknowledgment.
    Lifecycle(ClientLifecycle),
    /// State packets the client decoded and retained.
    Ack(StateAck),
}

/// What one slot produced this tick, for its connection's I/O thread.
#[derive(Debug, Default)]
pub struct Outbound {
    /// The connection.
    pub conn: Option<ConnectionId>,
    /// Encoded lifecycle messages, in order.
    pub lifecycle: Vec<Vec<u8>>,
    /// The encoded state packet, if any entry changed.
    pub state: Option<Vec<u8>>,
    /// New control bindings: Ingest resolves motion reports for this ghost to
    /// this entity.
    pub control: Vec<(GhostIndex, EntityRef)>,
}

/// Counters for one client slot.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct ClientStats {
    /// Spawn records sent.
    pub spawns: u64,
    /// Despawn records sent.
    pub despawns: u64,
    /// State packets sent.
    pub packets: u64,
    /// State entries sent.
    pub entries: u64,
    /// Bytes of lifecycle and state payload sent.
    pub bytes: u64,
    /// Acknowledged sequence numbers outside the sent window or never sent.
    pub unknown_acks: u64,
    /// Lifecycle messages that matched no binding, such as readiness for a
    /// spawn already withdrawn.
    pub stale_lifecycle: u64,
    /// Entities that had to wait because every ghost index was in use.
    pub ghosts_exhausted: u64,
    /// Nanoseconds spent in phase 5 for this client.
    pub relevance_ns: u64,
    /// Nanoseconds spent in phase 6 for this client.
    pub encode_ns: u64,
}

impl ClientStats {
    /// Adds `other` to `self`.
    pub fn add(&mut self, other: &Self) {
        self.spawns += other.spawns;
        self.despawns += other.despawns;
        self.packets += other.packets;
        self.entries += other.entries;
        self.bytes += other.bytes;
        self.unknown_acks += other.unknown_acks;
        self.stale_lifecycle += other.stale_lifecycle;
        self.ghosts_exhausted += other.ghosts_exhausted;
        self.relevance_ns += other.relevance_ns;
        self.encode_ns += other.encode_ns;
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    /// Spawn sent; waiting for the client's readiness.
    Pending,
    /// The client is ready; state flows.
    Live,
}

#[derive(Debug, Clone, Copy)]
struct Ghost {
    entity: EntityRef,
    slot: u32,
    subscription: SubscriptionRevision,
    phase: Phase,
    /// Newest tick of this binding's state the client acknowledged.
    acked: Tick,
}

#[derive(Debug, Default)]
struct SentPacket {
    seq: u64,
    tick: Tick,
    acked: bool,
    ghosts: Vec<(GhostIndex, SubscriptionRevision)>,
}

/// One client's replication state.
#[derive(Debug)]
pub struct ClientSlot {
    conn: ConnectionId,
    own: EntityRef,
    own_slot: u32,
    ghosts: GhostAllocator,
    bound: Vec<Option<Ghost>>,
    releasing: HashMap<GhostIndex, SubscriptionRevision>,
    next_subscription: u32,
    next_seq: u64,
    sent: VecDeque<SentPacket>,
    inbound: Vec<Inbound>,
    wanted: Vec<(f32, u32)>,
    wanted_set: HashSet<EntityRef>,
    to_spawn: VecDeque<u32>,
    entries: Vec<StateEntry>,
    entry_ghosts: Vec<(GhostIndex, SubscriptionRevision)>,
    rotate: usize,
    stats: ClientStats,
    /// This tick's output, taken by the pipeline after phase 6.
    pub out: Outbound,
}

/// A client's binding, for tests and diagnostics.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BindingSummary {
    /// The ghost index.
    pub ghost: GhostIndex,
    /// The bound entity.
    pub entity: EntityRef,
    /// Its subscription revision.
    pub subscription: SubscriptionRevision,
    /// Whether the client reported the spawn ready.
    pub live: bool,
}

impl ClientSlot {
    /// A slot for `conn`, whose own controlled entity `own` lives in world
    /// slot `own_slot`.
    pub fn new(
        conn: ConnectionId,
        own: EntityRef,
        own_slot: u32,
        config: &ReplicationConfig,
    ) -> Self {
        let capacity = config.wire.ghost_capacity;
        Self {
            conn,
            own,
            own_slot,
            ghosts: GhostAllocator::new(capacity).expect("ghost capacity is at least 1"),
            bound: vec![None; usize::from(capacity)],
            releasing: HashMap::new(),
            next_subscription: 0,
            next_seq: 0,
            sent: VecDeque::with_capacity(config.sent_window),
            inbound: Vec::new(),
            wanted: Vec::new(),
            wanted_set: HashSet::new(),
            to_spawn: VecDeque::new(),
            entries: Vec::new(),
            entry_ghosts: Vec::new(),
            rotate: 0,
            stats: ClientStats::default(),
            out: Outbound::default(),
        }
    }

    /// The connection.
    pub fn conn(&self) -> ConnectionId {
        self.conn
    }

    /// Counters so far.
    pub fn stats(&self) -> ClientStats {
        self.stats
    }

    /// Queues a message from Ingest for the next phase 5.
    pub fn push_inbound(&mut self, message: Inbound) {
        self.inbound.push(message);
    }

    /// Current bindings in ghost-index order.
    pub fn bindings(&self) -> Vec<BindingSummary> {
        self.bound
            .iter()
            .enumerate()
            .filter_map(|(index, ghost)| {
                ghost.map(|ghost| BindingSummary {
                    ghost: GhostIndex(index as u16),
                    entity: ghost.entity,
                    subscription: ghost.subscription,
                    live: ghost.phase == Phase::Live,
                })
            })
            .collect()
    }

    /// Number of ghost indices waiting for a despawn acknowledgment.
    pub fn releasing_count(&self) -> usize {
        self.releasing.len()
    }

    fn emit(&mut self, message: ServerLifecycle, config: &ReplicationConfig) {
        match message.to_bytes(&config.wire) {
            Ok(bytes) => {
                self.stats.bytes += bytes.len() as u64;
                self.out.lifecycle.push(bytes);
            }
            Err(error) => panic!("server produced an unencodable lifecycle message: {error}"),
        }
    }

    fn handle_inbound(&mut self) {
        let mut inbound = std::mem::take(&mut self.inbound);
        for message in inbound.drain(..) {
            match message {
                Inbound::Lifecycle(ClientLifecycle::SpawnReady {
                    ghost,
                    subscription,
                }) => match self.bound.get_mut(usize::from(ghost.0)) {
                    Some(Some(bound))
                        if bound.subscription == subscription && bound.phase == Phase::Pending =>
                    {
                        bound.phase = Phase::Live;
                    }
                    _ => self.stats.stale_lifecycle += 1,
                },
                Inbound::Lifecycle(ClientLifecycle::DespawnAck {
                    ghost,
                    subscription,
                }) => {
                    if self.releasing.get(&ghost) == Some(&subscription) {
                        self.releasing.remove(&ghost);
                        self.ghosts
                            .release_acked(ghost)
                            .expect("releasing ghosts are awaiting acknowledgment");
                    } else {
                        self.stats.stale_lifecycle += 1;
                    }
                }
                Inbound::Ack(ack) => self.apply_ack(&ack),
            }
        }
        self.inbound = inbound;
    }

    fn apply_ack(&mut self, ack: &StateAck) {
        let Some(newest_sent) = self.next_seq.checked_sub(1) else {
            self.stats.unknown_acks += ack.seqs().count() as u64;
            return;
        };
        let oldest = self.sent.front().map_or(u64::MAX, |packet| packet.seq);
        for seq in ack.seqs() {
            let Some(extended) = nearest_extended(newest_sent, seq) else {
                self.stats.unknown_acks += 1;
                continue;
            };
            let packet = extended
                .checked_sub(oldest)
                .and_then(|offset| self.sent.get_mut(offset as usize))
                .filter(|packet| packet.seq == extended);
            let Some(packet) = packet else {
                self.stats.unknown_acks += 1;
                continue;
            };
            if packet.acked {
                continue;
            }
            packet.acked = true;
            for &(ghost, subscription) in &packet.ghosts {
                if let Some(Some(bound)) = self.bound.get_mut(usize::from(ghost.0))
                    && bound.subscription == subscription
                {
                    bound.acked = bound.acked.max(packet.tick);
                }
            }
        }
    }

    fn despawn(&mut self, ghost: GhostIndex, reason: DespawnReason, config: &ReplicationConfig) {
        let Some(bound) = self.bound[usize::from(ghost.0)].take() else {
            return;
        };
        let released = self.ghosts.begin_release(bound.entity);
        debug_assert_eq!(released, Ok(ghost));
        self.releasing.insert(ghost, bound.subscription);
        self.stats.despawns += 1;
        self.emit(
            ServerLifecycle::Despawn(DespawnRecord {
                ghost,
                subscription: bound.subscription,
                reason,
            }),
            config,
        );
    }

    fn spawn(&mut self, view: &TickView, slot: u32, config: &ReplicationConfig) -> bool {
        let Some(entity) = view.entity(slot) else {
            return true;
        };
        if self.ghosts.index_of(entity).is_some() {
            return true;
        }
        let ghost = match self.ghosts.bind(entity) {
            Ok(ghost) => ghost,
            Err(GhostError::Full) => {
                self.stats.ghosts_exhausted += 1;
                return false;
            }
            Err(error) => panic!("ghost bind failed: {error}"),
        };
        self.next_subscription += 1;
        let subscription = SubscriptionRevision(self.next_subscription);
        self.bound[usize::from(ghost.0)] = Some(Ghost {
            entity,
            slot,
            subscription,
            phase: Phase::Pending,
            // The spawn carries the state as of this view.
            acked: view.tick(),
        });
        self.stats.spawns += 1;
        self.emit(
            ServerLifecycle::Spawn(SpawnRecord {
                ghost,
                entity,
                subscription,
                kind: view.kind(slot),
                model: view.model(slot),
                active_from: self.next_seq as u16,
                initial: *view.motion(slot),
            }),
            config,
        );
        if entity == self.own && view.producer(slot) == Some(self.conn) {
            self.emit(
                ServerLifecycle::Control(ControlGrant {
                    ghost,
                    subscription,
                    epoch: view.epoch(slot),
                }),
                config,
            );
            self.out.control.push((ghost, entity));
        }
        true
    }

    /// Phase 5: applies inbound messages, then updates the relevant set:
    /// destroyed entities leave at once, and a full refresh runs every
    /// `refresh_interval` ticks.
    pub fn relevance(&mut self, view: &TickView, config: &ReplicationConfig) {
        self.out.conn = Some(self.conn);
        self.handle_inbound();

        // Entities that no longer exist leave immediately.
        for index in 0..self.bound.len() {
            if let Some(bound) = self.bound[index]
                && view.entity(bound.slot) != Some(bound.entity)
            {
                self.despawn(
                    GhostIndex(index as u16),
                    DespawnReason::Destroyed(LifecycleRevision(0)),
                    config,
                );
            }
        }

        let refresh = (view.tick() + u64::from(self.conn.0))
            .is_multiple_of(config.refresh_interval)
            || self.ghosts.bound_count() == 0;
        if refresh && let Some(own_slot) = self.own_slot(view) {
            let center = view.motion(own_slot).position;
            let radius_squared = config.radius * config.radius;
            self.wanted.clear();
            let wanted = &mut self.wanted;
            view.for_each_near(center, config.radius, |slot| {
                let position = view.motion(slot).position;
                let dx = position[0] - center[0];
                let dy = position[1] - center[1];
                let distance_squared = dx * dx + dy * dy;
                if distance_squared <= radius_squared {
                    wanted.push((distance_squared, slot));
                }
            });
            self.wanted
                .sort_unstable_by(|a, b| a.0.total_cmp(&b.0).then(a.1.cmp(&b.1)));
            self.wanted.truncate(config.max_relevant);
            if !self.wanted.iter().any(|&(_, slot)| slot == own_slot) {
                self.wanted.push((0.0, own_slot));
            }

            self.wanted_set.clear();
            for &(_, slot) in &self.wanted {
                if let Some(entity) = view.entity(slot) {
                    self.wanted_set.insert(entity);
                }
            }
            for index in 0..self.bound.len() {
                if let Some(bound) = self.bound[index]
                    && !self.wanted_set.contains(&bound.entity)
                {
                    self.despawn(GhostIndex(index as u16), DespawnReason::StreamOut, config);
                }
            }
            self.to_spawn.clear();
            for &(_, slot) in &self.wanted {
                if let Some(entity) = view.entity(slot)
                    && self.ghosts.index_of(entity).is_none()
                {
                    self.to_spawn.push_back(slot);
                }
            }
        }

        let mut spawned = 0;
        while spawned < config.max_spawns_per_tick {
            let Some(slot) = self.to_spawn.pop_front() else {
                break;
            };
            if !self.spawn(view, slot, config) {
                self.to_spawn.push_front(slot);
                break;
            }
            spawned += 1;
        }
    }

    fn own_slot(&self, view: &TickView) -> Option<u32> {
        // An entity keeps its slot for life; once destroyed, the client has no center.
        (view.entity(self.own_slot) == Some(self.own)).then_some(self.own_slot)
    }

    /// Phase 6: builds this tick's state packet from every live binding whose
    /// fields changed since the client's acknowledged state (DR-003).
    pub fn encode(&mut self, view: &TickView, config: &ReplicationConfig) {
        let wire = &config.wire;
        let header_bits = 16 + 16;
        let ghost_bits = wire.ghost_bits() as usize + 3;
        let field_bits = [
            wire.position.bits() as usize,
            wire.rotation.total_bits() as usize,
            1 + 3 * 32,
        ];
        let mut budget = config.packet_budget_bits.saturating_sub(header_bits);

        self.entries.clear();
        self.entry_ghosts.clear();
        let count = self.bound.len();
        let mut last_included = None;
        for step in 0..count {
            let index = (self.rotate + step) % count;
            let Some(bound) = self.bound[index] else {
                continue;
            };
            if bound.phase != Phase::Live || bound.entity == self.own {
                continue;
            }
            let changed = view.changed(bound.slot);
            let send = |group: usize| changed[group] > bound.acked;
            if !(send(GROUP_POSITION) || send(GROUP_ROTATION) || send(GROUP_VELOCITY)) {
                continue;
            }
            let bits = ghost_bits
                + [GROUP_POSITION, GROUP_ROTATION, GROUP_VELOCITY]
                    .iter()
                    .filter(|&&group| send(group))
                    .map(|&group| field_bits[group])
                    .sum::<usize>();
            if bits > budget || self.entries.len() == usize::from(wire.max_state_entries) {
                break;
            }
            budget -= bits;
            let motion = view.motion(bound.slot);
            self.entries.push(StateEntry {
                ghost: GhostIndex(index as u16),
                position: send(GROUP_POSITION).then_some(motion.position),
                rotation: send(GROUP_ROTATION).then_some(motion.rotation),
                velocity: send(GROUP_VELOCITY).then_some(motion.velocity),
            });
            self.entry_ghosts
                .push((GhostIndex(index as u16), bound.subscription));
            last_included = Some(index);
        }
        if let Some(index) = last_included {
            self.rotate = (index + 1) % count;
        }
        if self.entries.is_empty() {
            return;
        }
        self.entries.sort_unstable_by_key(|entry| entry.ghost);

        let packet = StatePacket {
            seq: self.next_seq as u16,
            entries: std::mem::take(&mut self.entries),
        };
        let mut writer = BitWriter::with_capacity(config.packet_budget_bits / 8 + 8);
        let encoded = packet.encode(&mut writer, wire);
        self.entries = packet.entries;
        if let Err(error) = encoded {
            panic!("server produced an unencodable state packet: {error}");
        }
        let bytes = writer.finish();

        let mut record = if self.sent.len() >= config.sent_window {
            self.sent.pop_front().unwrap_or_default()
        } else {
            SentPacket::default()
        };
        record.seq = self.next_seq;
        record.tick = view.tick();
        record.acked = false;
        record.ghosts.clear();
        record.ghosts.extend_from_slice(&self.entry_ghosts);
        self.sent.push_back(record);
        self.next_seq += 1;

        self.stats.packets += 1;
        self.stats.entries += self.entries.len() as u64;
        self.stats.bytes += bytes.len() as u64;
        self.out.state = Some(bytes);
    }

    /// Records phase timings measured by the pipeline.
    pub fn record_time(&mut self, relevance_ns: u64, encode_ns: u64) {
        self.stats.relevance_ns += relevance_ns;
        self.stats.encode_ns += encode_ns;
    }
}
