//! Per-client replication state and phases 5 and 6 (sections 4.1, 6.1, 8.1, DR-003).
//!
//! Each connected client has one [`ClientSlot`]. Phase workers borrow slots
//! mutably, one per task, so client state needs no locks. A slot reads the
//! sealed [`TickView`] and produces encoded datagrams for its connection.
//!
//! Field encoding is shared: [`EncodeCache`] quantizes each changed entity
//! once per tick, and every client's packet copies those codes. Steady-state
//! encoding allocates nothing: output goes into buffers the pipeline recycles.

use std::collections::{HashMap, HashSet, VecDeque};

use dotsix_protocol::bitstream::BitWriter;
use dotsix_protocol::ghost::{GhostAllocator, GhostError, GhostIndex};
use dotsix_protocol::ids::{ConnectionId, EntityRef};
use dotsix_protocol::msg::{
    AckBlock, ClientLifecycle, ControlGrant, DespawnReason, DespawnRecord, LifecycleRevision,
    PreparedEntry, ServerLifecycle, SpawnRecord, StateAck, SubscriptionRevision, WireConfig,
    WireMessage, encode_prepared_state,
};
use dotsix_protocol::quant::FieldCode;
use dotsix_protocol::seq::nearest_extended;
use rayon::prelude::*;

use crate::view::TickView;
use crate::world::{GROUP_POSITION, GROUP_ROTATION, GROUP_VELOCITY, GROUPS, Tick};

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
    /// Reduced update rates by distance (section 8.4, L1): an entity farther
    /// than a tier's distance is sent at most every `period` ticks; the last
    /// matching tier wins. Nearer entities, and the client's own, are sent
    /// every tick (L0).
    pub rate_tiers: [RateTier; 2],
}

/// One reduced-rate tier (section 8.4, L1).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct RateTier {
    /// Entities farther than this horizontal distance use the tier.
    pub beyond: f32,
    /// Ticks between updates.
    pub period: u8,
}

impl ReplicationConfig {
    /// Ticks between updates for an entity at this squared distance.
    pub fn period_at(&self, distance_squared: f32) -> u8 {
        self.rate_tiers
            .iter()
            .filter(|tier| distance_squared > tier.beyond * tier.beyond)
            .map(|tier| tier.period.max(1))
            .next_back()
            .unwrap_or(1)
    }
}

impl ReplicationConfig {
    /// Starting values for the skeleton: a 1,024-ghost connection, 256
    /// relevant entities (section 10.1's starting experiment), and state
    /// packets of 1,162 bytes: what one QUIC datagram carries in the 1,200
    /// bytes of UDP payload every path allows (section 9.1;
    /// `dotsix_net::STATE_BUDGET`).
    pub fn provisional(wire: WireConfig) -> Self {
        Self {
            wire,
            radius: 250.0,
            max_relevant: 256,
            refresh_interval: 10,
            max_spawns_per_tick: 16,
            packet_budget_bits: 1_162 * 8,
            sent_window: 64,
            // Starting points, to be tuned against real clients' interpolation.
            rate_tiers: [
                RateTier {
                    beyond: 75.0,
                    period: 2,
                },
                RateTier {
                    beyond: 150.0,
                    period: 4,
                },
            ],
        }
    }
}

/// Most acknowledgment blocks carried inline in an [`Inbound`] message;
/// further blocks are dropped, which only delays acknowledgment.
pub const INLINE_ACK_BLOCKS: usize = 16;

/// An acknowledgment copied out of a [`StateAck`] without allocating.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InlineAck {
    blocks: [AckBlock; INLINE_ACK_BLOCKS],
    len: u8,
}

impl InlineAck {
    /// The first [`INLINE_ACK_BLOCKS`] blocks of `ack`.
    pub fn new(ack: &StateAck) -> Self {
        let mut inline = Self {
            blocks: [AckBlock { newest: 0, len: 0 }; INLINE_ACK_BLOCKS],
            len: 0,
        };
        for (slot, block) in inline.blocks.iter_mut().zip(&ack.blocks) {
            *slot = *block;
            inline.len += 1;
        }
        inline
    }

    /// Every acknowledged sequence number, newest first.
    pub fn seqs(&self) -> impl Iterator<Item = u16> + '_ {
        self.blocks[..usize::from(self.len)]
            .iter()
            .flat_map(|block| (0..block.len).map(move |i| block.newest.wrapping_sub(i)))
    }
}

/// A replication message from the client, routed here by Ingest.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Inbound {
    /// Spawn readiness or a despawn acknowledgment.
    Lifecycle(ClientLifecycle),
    /// State packets the client decoded and retained.
    Ack(InlineAck),
}

/// What one slot produced this tick, for its connection's I/O thread. The
/// pipeline recycles these, so the buffers keep their capacity.
#[derive(Debug, Default)]
pub struct Outbound {
    /// The connection.
    pub conn: Option<ConnectionId>,
    /// Encoded lifecycle messages, back to back.
    pub lifecycle: Vec<u8>,
    /// End offset of each message in `lifecycle`.
    pub lifecycle_ends: Vec<u32>,
    /// The encoded state packet; empty if no entry changed.
    pub state: Vec<u8>,
    /// New control bindings: Ingest resolves motion reports for this ghost to
    /// this entity.
    pub control: Vec<(GhostIndex, EntityRef)>,
}

impl Outbound {
    /// Whether there is nothing to send or record.
    pub fn is_empty(&self) -> bool {
        self.lifecycle_ends.is_empty() && self.state.is_empty() && self.control.is_empty()
    }

    /// Empties every buffer, keeping its capacity.
    pub fn clear(&mut self) {
        self.conn = None;
        self.lifecycle.clear();
        self.lifecycle_ends.clear();
        self.state.clear();
        self.control.clear();
    }

    /// Heap bytes reserved by the buffers.
    pub fn heap_bytes(&self) -> usize {
        use crate::memory::vec_bytes;
        vec_bytes(&self.lifecycle)
            + vec_bytes(&self.lifecycle_ends)
            + vec_bytes(&self.state)
            + vec_bytes(&self.control)
    }

    /// The encoded lifecycle messages, in order.
    pub fn lifecycle_messages(&self) -> impl Iterator<Item = &[u8]> + '_ {
        let mut start = 0;
        self.lifecycle_ends.iter().map(move |&end| {
            let message = &self.lifecycle[start..end as usize];
            start = end as usize;
            message
        })
    }

    /// The encoded state packet, if any.
    pub fn state_packet(&self) -> Option<&[u8]> {
        (!self.state.is_empty()).then_some(self.state.as_slice())
    }
}

/// Field codes for every slot of the latest processed view, so each changed
/// entity is quantized once per tick however many clients see it (DR-003).
#[derive(Debug, Default)]
pub struct EncodeCache {
    codes: Vec<[FieldCode; GROUPS]>,
    tick: Tick,
    updated: u64,
}

impl EncodeCache {
    /// An empty cache.
    pub fn new() -> Self {
        Self::default()
    }

    /// Re-encodes, on the current `rayon` pool, every live slot with a field
    /// group changed after the last update. Call once per view before phase 6.
    pub fn update(&mut self, view: &TickView, wire: &WireConfig) {
        let since = self.tick;
        self.codes
            .resize(view.slot_count(), [FieldCode::default(); GROUPS]);
        self.updated += self
            .codes
            .par_chunks_mut(512)
            .enumerate()
            .map(|(chunk, codes)| {
                let mut updated = 0;
                for (offset, code) in codes.iter_mut().enumerate() {
                    let slot = (chunk * 512 + offset) as u32;
                    if view.entity(slot).is_none()
                        || view.changed(slot).iter().all(|&tick| tick <= since)
                    {
                        continue;
                    }
                    let motion = view.motion(slot);
                    let encode = |result: Result<FieldCode, _>| {
                        result.unwrap_or_else(|error| {
                            panic!("accepted motion must be encodable: {error:?}")
                        })
                    };
                    *code = [
                        encode(wire.position.code(motion.position)),
                        encode(wire.rotation.code(motion.rotation)),
                        encode(wire.velocity.code(motion.velocity)),
                    ];
                    updated += 1;
                }
                updated
            })
            .sum::<u64>();
        self.tick = view.tick();
    }

    /// Codes of `slot`, by field group.
    pub fn codes(&self, slot: u32) -> &[FieldCode; GROUPS] {
        &self.codes[slot as usize]
    }

    /// Heap bytes reserved by the cache.
    pub fn heap_bytes(&self) -> usize {
        crate::memory::vec_bytes(&self.codes)
    }

    /// Slot encodings computed so far.
    pub fn updated(&self) -> u64 {
        self.updated
    }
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
    /// Position of the ghost index in `ClientSlot::order`.
    order_pos: u16,
    /// Ticks between state updates, from distance (section 8.4).
    period: u8,
}

#[derive(Debug, Default, Clone, Copy)]
struct SentPacket {
    seq: u64,
    tick: Tick,
    acked: bool,
    /// Where this packet's bindings start in the slot's sent-ghost stream.
    ghosts_start: u64,
    ghosts_len: u32,
}

/// One client's replication state.
#[derive(Debug)]
pub struct ClientSlot {
    conn: ConnectionId,
    own: EntityRef,
    own_slot: u32,
    ghosts: GhostAllocator,
    bound: Vec<Option<Ghost>>,
    /// Bound ghost indices, so per-tick work visits only bindings rather than
    /// every index (most of the capacity is unused).
    order: Vec<u16>,
    doomed: Vec<u16>,
    /// Bindings of every remembered sent packet, oldest first; element `i` is
    /// number `sent_ghosts_base + i` of the stream.
    sent_ghosts: VecDeque<(GhostIndex, SubscriptionRevision)>,
    sent_ghosts_base: u64,
    releasing: HashMap<GhostIndex, SubscriptionRevision>,
    next_subscription: u32,
    next_seq: u64,
    sent: VecDeque<SentPacket>,
    inbound: Vec<Inbound>,
    wanted: Vec<(f32, u32)>,
    wanted_set: HashSet<EntityRef>,
    to_spawn: VecDeque<u32>,
    entries: Vec<PreparedEntry>,
    entry_ghosts: Vec<(GhostIndex, SubscriptionRevision)>,
    scratch: Vec<u8>,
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
            order: Vec::with_capacity(config.max_relevant + 1),
            doomed: Vec::new(),
            sent_ghosts: VecDeque::new(),
            sent_ghosts_base: 0,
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
            scratch: Vec::new(),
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

    /// Heap bytes reserved by this client's replication state, estimated
    /// from container capacities.
    pub fn heap_bytes(&self) -> usize {
        use crate::memory::{deque_bytes, map_bytes, set_bytes, vec_bytes};
        self.ghosts.heap_bytes()
            + vec_bytes(&self.bound)
            + vec_bytes(&self.order)
            + vec_bytes(&self.doomed)
            + deque_bytes(&self.sent_ghosts)
            + map_bytes(&self.releasing)
            + deque_bytes(&self.sent)
            + vec_bytes(&self.inbound)
            + vec_bytes(&self.wanted)
            + set_bytes(&self.wanted_set)
            + deque_bytes(&self.to_spawn)
            + vec_bytes(&self.entries)
            + vec_bytes(&self.entry_ghosts)
            + vec_bytes(&self.scratch)
            + self.out.heap_bytes()
    }

    /// Number of ghost indices waiting for a despawn acknowledgment.
    pub fn releasing_count(&self) -> usize {
        self.releasing.len()
    }

    fn emit(&mut self, message: ServerLifecycle, config: &ReplicationConfig) {
        let mut writer = BitWriter::reuse(std::mem::take(&mut self.scratch));
        if let Err(error) = message.encode(&mut writer, &config.wire) {
            panic!("server produced an unencodable lifecycle message: {error}");
        }
        let bytes = writer.finish();
        self.stats.bytes += bytes.len() as u64;
        self.out.lifecycle.extend_from_slice(&bytes);
        self.out
            .lifecycle_ends
            .push(self.out.lifecycle.len() as u32);
        self.scratch = bytes;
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

    fn apply_ack(&mut self, ack: &InlineAck) {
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
            let start = (packet.ghosts_start - self.sent_ghosts_base) as usize;
            let end = start + packet.ghosts_len as usize;
            for &(ghost, subscription) in self.sent_ghosts.range(start..end) {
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
        let position = usize::from(bound.order_pos);
        self.order.swap_remove(position);
        if let Some(&moved) = self.order.get(position)
            && let Some(moved) = &mut self.bound[usize::from(moved)]
        {
            moved.order_pos = position as u16;
        }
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
            order_pos: self.order.len() as u16,
            period: self.period_of(view, slot, config),
        });
        self.order.push(ghost.0);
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
        let mut doomed = std::mem::take(&mut self.doomed);
        doomed.clear();
        doomed.extend(self.order.iter().copied().filter(|&ghost| {
            self.bound[usize::from(ghost)]
                .is_some_and(|bound| view.entity(bound.slot) != Some(bound.entity))
        }));
        for &ghost in &doomed {
            self.despawn(
                GhostIndex(ghost),
                DespawnReason::Destroyed(LifecycleRevision(0)),
                config,
            );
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
            doomed.clear();
            doomed.extend(self.order.iter().copied().filter(|&ghost| {
                self.bound[usize::from(ghost)]
                    .is_some_and(|bound| !self.wanted_set.contains(&bound.entity))
            }));
            for &ghost in &doomed {
                self.despawn(GhostIndex(ghost), DespawnReason::StreamOut, config);
            }
            self.to_spawn.clear();
            for &(distance_squared, slot) in &self.wanted {
                let Some(entity) = view.entity(slot) else {
                    continue;
                };
                match self.ghosts.index_of(entity) {
                    // Rates follow distance as of each refresh.
                    Some(ghost) => {
                        if let Some(bound) = &mut self.bound[usize::from(ghost.0)] {
                            bound.period = if slot == own_slot {
                                1
                            } else {
                                config.period_at(distance_squared)
                            };
                        }
                    }
                    None => self.to_spawn.push_back(slot),
                }
            }
        }
        self.doomed = doomed;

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

    /// Ticks between state updates for `slot`, from its distance to this
    /// client's own entity; every tick for the own entity or without one.
    fn period_of(&self, view: &TickView, slot: u32, config: &ReplicationConfig) -> u8 {
        let Some(own_slot) = self.own_slot(view) else {
            return 1;
        };
        if own_slot == slot {
            return 1;
        }
        let center = view.motion(own_slot).position;
        let position = view.motion(slot).position;
        let dx = position[0] - center[0];
        let dy = position[1] - center[1];
        config.period_at(dx * dx + dy * dy)
    }

    fn own_slot(&self, view: &TickView) -> Option<u32> {
        // An entity keeps its slot for life; once destroyed, the client has no center.
        (view.entity(self.own_slot) == Some(self.own)).then_some(self.own_slot)
    }

    /// Phase 6: builds this tick's state packet from every live binding whose
    /// fields changed since the client's acknowledged state (DR-003), copying
    /// field codes from `cache`, which must be updated for `view`.
    pub fn encode(&mut self, view: &TickView, cache: &EncodeCache, config: &ReplicationConfig) {
        let wire = &config.wire;
        // Sequence number and a two-byte entry count.
        let header_bits = 16 + 16;
        let entry_bits = wire.ghost_bits() + 3;
        let mut budget = config.packet_budget_bits.saturating_sub(header_bits) as u32;

        self.entries.clear();
        self.entry_ghosts.clear();
        let count = self.order.len();
        let mut last_included = None;
        for step in 0..count {
            let position = (self.rotate + step) % count;
            let index = usize::from(self.order[position]);
            let Some(bound) = self.bound[index] else {
                continue;
            };
            if bound.phase != Phase::Live || bound.entity == self.own {
                continue;
            }
            // Reduced-rate entities take turns, staggered by ghost index.
            if bound.period > 1
                && !(view.tick() + index as u64).is_multiple_of(u64::from(bound.period))
            {
                continue;
            }
            let changed = view.changed(bound.slot);
            let send = |group: usize| changed[group] > bound.acked;
            if !(send(GROUP_POSITION) || send(GROUP_ROTATION) || send(GROUP_VELOCITY)) {
                continue;
            }
            let codes = cache.codes(bound.slot);
            let entry = PreparedEntry {
                ghost: GhostIndex(index as u16),
                position: send(GROUP_POSITION).then_some(codes[GROUP_POSITION]),
                rotation: send(GROUP_ROTATION).then_some(codes[GROUP_ROTATION]),
                velocity: send(GROUP_VELOCITY).then_some(codes[GROUP_VELOCITY]),
            };
            let bits = entry.bits(wire);
            debug_assert!(bits >= entry_bits);
            if bits > budget || self.entries.len() == usize::from(wire.max_state_entries) {
                break;
            }
            budget -= bits;
            self.entries.push(entry);
            self.entry_ghosts
                .push((GhostIndex(index as u16), bound.subscription));
            last_included = Some(position);
        }
        if let Some(position) = last_included {
            self.rotate = (position + 1) % count;
        }
        if self.entries.is_empty() {
            return;
        }
        self.entries.sort_unstable_by_key(|entry| entry.ghost);

        let mut buffer = std::mem::take(&mut self.out.state);
        // Allocate a packet-sized buffer once; recycled buffers keep it.
        buffer.reserve(config.packet_budget_bits / 8 + 8);
        let mut writer = BitWriter::reuse(buffer);
        if let Err(error) =
            encode_prepared_state(&mut writer, wire, self.next_seq as u16, &self.entries)
        {
            panic!("server produced an unencodable state packet: {error}");
        }
        let bytes = writer.finish();

        if self.sent.len() >= config.sent_window
            && let Some(oldest) = self.sent.pop_front()
        {
            self.sent_ghosts.drain(..oldest.ghosts_len as usize);
            self.sent_ghosts_base += u64::from(oldest.ghosts_len);
        }
        self.sent.push_back(SentPacket {
            seq: self.next_seq,
            tick: view.tick(),
            acked: false,
            ghosts_start: self.sent_ghosts_base + self.sent_ghosts.len() as u64,
            ghosts_len: self.entry_ghosts.len() as u32,
        });
        self.sent_ghosts.extend(self.entry_ghosts.iter().copied());
        self.next_seq += 1;

        self.stats.packets += 1;
        self.stats.entries += self.entries.len() as u64;
        self.stats.bytes += bytes.len() as u64;
        self.out.state = bytes;
    }

    /// Entities bound to this client's ghost indices: its relevant set.
    pub fn relevant_count(&self) -> usize {
        self.ghosts.bound_count()
    }

    /// Records phase timings measured by the pipeline.
    pub fn record_time(&mut self, relevance_ns: u64, encode_ns: u64) {
        self.stats.relevance_ns += relevance_ns;
        self.stats.encode_ns += encode_ns;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::view::ViewPool;
    use crate::world::{REST, World, WorldConfig};
    use dotsix_protocol::ids::WorldSessionEpoch;
    use dotsix_protocol::msg::{EntityKind, MotionState};

    fn at(x: f32, y: f32) -> MotionState {
        MotionState {
            position: [x, y, 0.0],
            ..REST
        }
    }

    #[test]
    fn inline_ack_matches_and_truncates() {
        let ack = StateAck::from_received(&[10, 9, 7, 3, 2, 1], 16).unwrap();
        let inline = InlineAck::new(&ack);
        assert!(inline.seqs().eq(ack.seqs()));

        let many: Vec<u64> = (0..40).map(|i| 100 + 2 * i).collect();
        let ack = StateAck::from_received(&many, 40).unwrap();
        let inline = InlineAck::new(&ack);
        assert_eq!(inline.seqs().count(), INLINE_ACK_BLOCKS);
        assert!(inline.seqs().eq(ack.seqs().take(INLINE_ACK_BLOCKS)));
    }

    #[test]
    fn outbound_frames_lifecycle_messages_and_clears() {
        let mut out = Outbound::default();
        assert!(out.is_empty());
        out.lifecycle.extend_from_slice(&[1, 2, 3, 4, 5]);
        out.lifecycle_ends.extend_from_slice(&[2, 5]);
        out.state.extend_from_slice(&[9]);
        let messages: Vec<&[u8]> = out.lifecycle_messages().collect();
        assert_eq!(messages, vec![&[1, 2][..], &[3, 4, 5][..]]);
        assert_eq!(out.state_packet(), Some(&[9][..]));
        let capacity = out.lifecycle.capacity();
        out.clear();
        assert!(out.is_empty());
        assert_eq!(out.state_packet(), None);
        assert_eq!(out.lifecycle.capacity(), capacity);
    }

    #[test]
    fn update_period_follows_distance_tiers() {
        let config =
            ReplicationConfig::provisional(WireConfig::provisional(WorldSessionEpoch(1), 1_024));
        let period = |distance: f32| config.period_at(distance * distance);
        assert_eq!(period(0.0), 1);
        assert_eq!(period(75.0), 1);
        assert_eq!(period(75.1), 2);
        assert_eq!(period(150.0), 2);
        assert_eq!(period(150.1), 4);
        assert_eq!(period(250.0), 4);
        let flat = ReplicationConfig {
            rate_tiers: [RateTier {
                beyond: 0.0,
                period: 0,
            }; 2],
            ..config
        };
        // A zero period means every tick, never "never".
        assert_eq!(flat.period_at(100.0), 1);
    }

    #[test]
    fn encode_cache_re_encodes_only_changed_slots() {
        let wire = WireConfig::provisional(WorldSessionEpoch(1), 1_024);
        let mut world = World::new(WorldConfig::provisional(WorldSessionEpoch(1)));
        let mut pool = ViewPool::new(3);
        world.begin_tick();
        let entities: Vec<_> = (0..10)
            .map(|i| {
                world
                    .spawn(EntityKind::Ped, 1, at(i as f32 * 10.0, 0.0), None)
                    .unwrap()
            })
            .collect();
        let mut cache = EncodeCache::new();
        let view = pool.seal(&mut world);
        cache.update(&view, &wire);
        assert_eq!(cache.updated(), 10);
        drop(view);

        world.begin_tick();
        world.move_entity(entities[3], at(500.0, 7.0));
        let view = pool.seal(&mut world);
        cache.update(&view, &wire);
        assert_eq!(cache.updated(), 11);
        let slot = world.slot_of(entities[3]).unwrap();
        assert_eq!(
            cache.codes(slot)[GROUP_POSITION],
            wire.position.code([500.0, 7.0, 0.0]).unwrap()
        );
        // Re-running on the same view encodes nothing.
        cache.update(&view, &wire);
        assert_eq!(cache.updated(), 11);
    }
}
