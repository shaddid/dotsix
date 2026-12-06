//! End-to-end replication lifecycle over simulated links (plan sections 6.1,
//! 6.3, and 9.2).
//!
//! A server streams a constantly changing set of entities to one client, and
//! every message crosses the wire encoded. Lifecycle messages use ordered,
//! lossless links, because reliability is the transport's job (section 9.1).
//! State packets and acknowledgments use lossy, duplicating, reordering links.
//! There are more entities than ghost indices, so indices are reused hundreds
//! of times, and the sequence numbers cross the 16-bit wrap.

use std::collections::{BTreeSet, HashMap};

use dotsix_netsim::{LinkConfig, SimLink, SplitMix64};
use dotsix_protocol::ghost::{GhostAllocator, GhostError, GhostIndex, GhostTable};
use dotsix_protocol::ids::{EntityAllocator, EntityRef, WorldSessionEpoch};
use dotsix_protocol::msg::{
    ClientLifecycle, DespawnReason, DespawnRecord, EntityKind, MotionState, ServerLifecycle,
    SpawnRecord, StateAck, StateEntry, StatePacket, SubscriptionRevision, WireConfig, WireMessage,
};
use dotsix_protocol::seq::{SeqExtender, nearest_extended};

const TICK_MS: u64 = 33;
const GHOSTS: u16 = 16;
const ENTITIES: usize = 40;
const CHURN_TICKS: u64 = 2_500;
const SETTLE_TICKS: u64 = 500;
const SPACING: f32 = 4.0;

/// Each entity's x coordinate encodes its number, so the client can check from
/// decoded state alone that an update landed on the right entity.
fn motion(entity: EntityRef, tick: u64) -> MotionState {
    MotionState {
        position: [
            entity.number as f32 * SPACING + 0.5,
            (tick % 4_000) as f32 * 0.25,
            20.0,
        ],
        rotation: [0.0, 0.0, 0.0, 1.0],
        velocity: [0.0, 7.5, 0.0],
    }
}

fn owner_of(position: [f32; 3]) -> u64 {
    (position[0] / SPACING).floor() as u64
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Scope {
    Out,
    /// Spawn sent; waiting for the client's readiness.
    Pending(GhostIndex, SubscriptionRevision),
    /// The client is ready; state flows.
    Live(GhostIndex, SubscriptionRevision),
}

struct Server {
    config: WireConfig,
    ghosts: GhostAllocator,
    entities: Vec<(EntityRef, Scope)>,
    releasing: HashMap<GhostIndex, SubscriptionRevision>,
    next_subscription: u32,
    next_seq: u64,
    sent: BTreeSet<u64>,
    acked: BTreeSet<u64>,
    spawns: u32,
    stale_lifecycle: u32,
}

impl Server {
    fn new(config: WireConfig) -> Self {
        let mut allocator = EntityAllocator::new(config.session);
        Self {
            config,
            ghosts: GhostAllocator::new(GHOSTS).unwrap(),
            entities: (0..ENTITIES)
                .map(|_| (allocator.allocate().unwrap(), Scope::Out))
                .collect(),
            releasing: HashMap::new(),
            next_subscription: 0,
            // Start just below the wrap so the run crosses it.
            next_seq: 65_000,
            sent: BTreeSet::new(),
            acked: BTreeSet::new(),
            spawns: 0,
            stale_lifecycle: 0,
        }
    }

    /// Moves one entity into or out of scope, returning the lifecycle record.
    fn toggle(&mut self, slot: usize, tick: u64) -> Option<Vec<u8>> {
        let (entity, scope) = self.entities[slot];
        let record = match scope {
            Scope::Out => {
                let ghost = match self.ghosts.bind(entity) {
                    Ok(ghost) => ghost,
                    Err(GhostError::Full) => return None,
                    Err(error) => panic!("bind failed: {error}"),
                };
                self.next_subscription += 1;
                let subscription = SubscriptionRevision(self.next_subscription);
                self.entities[slot].1 = Scope::Pending(ghost, subscription);
                self.spawns += 1;
                ServerLifecycle::Spawn(SpawnRecord {
                    ghost,
                    entity,
                    subscription,
                    kind: EntityKind::Vehicle,
                    model: 7,
                    active_from: self.next_seq as u16,
                    initial: motion(entity, tick),
                })
            }
            Scope::Pending(ghost, subscription) | Scope::Live(ghost, subscription) => {
                assert_eq!(self.ghosts.begin_release(entity), Ok(ghost));
                self.releasing.insert(ghost, subscription);
                self.entities[slot].1 = Scope::Out;
                ServerLifecycle::Despawn(DespawnRecord {
                    ghost,
                    subscription,
                    reason: DespawnReason::StreamOut,
                })
            }
        };
        Some(record.to_bytes(&self.config).unwrap())
    }

    fn on_lifecycle(&mut self, bytes: &[u8]) {
        match ClientLifecycle::from_bytes(bytes, &self.config).unwrap() {
            ClientLifecycle::SpawnReady {
                ghost,
                subscription,
            } => {
                let pending = Scope::Pending(ghost, subscription);
                match self
                    .entities
                    .iter_mut()
                    .find(|(_, scope)| *scope == pending)
                {
                    Some((_, scope)) => *scope = Scope::Live(ghost, subscription),
                    // The entity left scope before the client finished spawning it.
                    None => self.stale_lifecycle += 1,
                }
            }
            ClientLifecycle::DespawnAck {
                ghost,
                subscription,
            } => {
                assert_eq!(self.releasing.remove(&ghost), Some(subscription));
                self.ghosts.release_acked(ghost).unwrap();
            }
        }
    }

    /// Builds this tick's state packet. Rotation and velocity never change
    /// after spawn, so entries carry only position: absent fields come from
    /// the spawn record's initial state.
    fn state(&mut self, tick: u64) -> Option<Vec<u8>> {
        let mut entries: Vec<StateEntry> = self
            .entities
            .iter()
            .filter_map(|&(entity, scope)| match scope {
                Scope::Live(ghost, _) => Some(StateEntry {
                    ghost,
                    position: Some(motion(entity, tick).position),
                    rotation: None,
                    velocity: None,
                }),
                _ => None,
            })
            .collect();
        if entries.is_empty() {
            return None;
        }
        entries.sort_by_key(|entry| entry.ghost);
        let packet = StatePacket {
            seq: self.next_seq as u16,
            tick: tick as u16,
            entries,
        };
        self.sent.insert(self.next_seq);
        self.next_seq += 1;
        Some(packet.to_bytes(&self.config).unwrap())
    }

    fn on_ack(&mut self, bytes: &[u8]) {
        let ack = StateAck::from_bytes(bytes, &self.config).unwrap();
        let newest_sent = self.next_seq - 1;
        for seq in ack.seqs() {
            let extended = nearest_extended(newest_sent, seq).unwrap();
            assert!(
                self.sent.contains(&extended),
                "acknowledged unsent packet {extended}"
            );
            self.acked.insert(extended);
        }
    }
}

#[derive(Default)]
struct Tally {
    applied: u32,
    /// State for an unbound index, or from before the current binding.
    rejected: u32,
    /// Duplicates and packets older than state already applied.
    superseded: u32,
    misapplied: u32,
}

struct Client {
    config: WireConfig,
    table: GhostTable,
    subscriptions: Vec<Option<SubscriptionRevision>>,
    extender: SeqExtender,
    last_applied: HashMap<EntityRef, u64>,
    recent: Vec<u64>,
    received: BTreeSet<u64>,
    tally: Tally,
}

impl Client {
    fn new(config: WireConfig) -> Self {
        Self {
            config,
            table: GhostTable::new(GHOSTS).unwrap(),
            subscriptions: vec![None; usize::from(GHOSTS)],
            extender: SeqExtender::new(),
            last_applied: HashMap::new(),
            recent: Vec::new(),
            received: BTreeSet::new(),
            tally: Tally::default(),
        }
    }

    fn on_lifecycle(&mut self, bytes: &[u8]) -> Vec<u8> {
        let reply = match ServerLifecycle::from_bytes(bytes, &self.config).unwrap() {
            ServerLifecycle::Spawn(spawn) => {
                // One sequence space for bindings and state packets.
                let active_from = self.extender.extend(spawn.active_from).unwrap();
                self.table
                    .bind(spawn.ghost, spawn.entity, active_from)
                    .expect("ghost index reused before its despawn was acknowledged");
                assert_eq!(owner_of(spawn.initial.position), spawn.entity.number);
                self.subscriptions[usize::from(spawn.ghost.0)] = Some(spawn.subscription);
                ClientLifecycle::SpawnReady {
                    ghost: spawn.ghost,
                    subscription: spawn.subscription,
                }
            }
            ServerLifecycle::Despawn(despawn) => {
                let slot = &mut self.subscriptions[usize::from(despawn.ghost.0)];
                assert_eq!(*slot, Some(despawn.subscription), "stale despawn");
                *slot = None;
                let entity = self.table.unbind(despawn.ghost).unwrap();
                self.last_applied.remove(&entity);
                ClientLifecycle::DespawnAck {
                    ghost: despawn.ghost,
                    subscription: despawn.subscription,
                }
            }
            ServerLifecycle::Control(_) => panic!("this server never grants control"),
        };
        reply.to_bytes(&self.config).unwrap()
    }

    fn on_state(&mut self, bytes: &[u8]) {
        let packet = StatePacket::from_bytes(bytes, &self.config).unwrap();
        let Some(seq) = self.extender.extend(packet.seq) else {
            self.tally.rejected += packet.entries.len() as u32;
            return;
        };
        self.recent.push(seq);
        self.received.insert(seq);
        for entry in &packet.entries {
            let Some(entity) = self.table.resolve(entry.ghost, seq) else {
                self.tally.rejected += 1;
                continue;
            };
            if self
                .last_applied
                .get(&entity)
                .is_some_and(|&last| last >= seq)
            {
                self.tally.superseded += 1;
                continue;
            }
            let position = entry.position.expect("server always sends position");
            if owner_of(position) == entity.number {
                self.tally.applied += 1;
            } else {
                self.tally.misapplied += 1;
            }
            self.last_applied.insert(entity, seq);
        }
    }

    fn ack(&mut self) -> Option<Vec<u8>> {
        let keep_from = self.recent.len().saturating_sub(256);
        self.recent.drain(..keep_from);
        let ack = StateAck::from_received(&self.recent, usize::from(self.config.max_ack_blocks))?;
        Some(ack.to_bytes(&self.config).unwrap())
    }
}

#[test]
fn entities_stream_in_and_out_under_faults() {
    let config = WireConfig::provisional(WorldSessionEpoch(9), GHOSTS);
    let lossy = LinkConfig {
        latency_ms: 40,
        jitter_ms: 80,
        loss: 0.1,
        duplicate: 0.05,
        reorder: 0.2,
        reorder_extra_ms: 150,
    };
    let mut lifecycle_down: SimLink<Vec<u8>> = SimLink::new(LinkConfig::with_latency(60), 1);
    let mut lifecycle_up: SimLink<Vec<u8>> = SimLink::new(LinkConfig::with_latency(60), 2);
    let mut state_down: SimLink<Vec<u8>> = SimLink::new(lossy, 3);
    let mut acks_up: SimLink<Vec<u8>> = SimLink::new(lossy, 4);
    let mut rng = SplitMix64::new(5);

    let mut server = Server::new(config);
    let mut client = Client::new(config);

    for tick in 0..CHURN_TICKS + SETTLE_TICKS {
        for bytes in lifecycle_up.advance(TICK_MS) {
            server.on_lifecycle(&bytes);
        }
        for bytes in acks_up.advance(TICK_MS) {
            server.on_ack(&bytes);
        }
        if tick < CHURN_TICKS && rng.chance(0.5) {
            let slot = rng.up_to(ENTITIES as u64 - 1) as usize;
            if let Some(record) = server.toggle(slot, tick) {
                lifecycle_down.send(record);
            }
        }
        if let Some(packet) = server.state(tick) {
            state_down.send(packet);
        }

        for bytes in lifecycle_down.advance(TICK_MS) {
            lifecycle_up.send(client.on_lifecycle(&bytes));
        }
        for bytes in state_down.advance(TICK_MS) {
            client.on_state(&bytes);
        }
        if tick % 3 == 0
            && let Some(ack) = client.ack()
        {
            acks_up.send(ack);
        }
    }

    let tally = &client.tally;
    assert_eq!(tally.misapplied, 0, "state applied to the wrong entity");

    // After the settle period, both sides agree on every binding.
    assert!(server.releasing.is_empty(), "despawns never acknowledged");
    let mut live = 0;
    for &(entity, scope) in &server.entities {
        match scope {
            Scope::Out => {}
            Scope::Pending(..) => panic!("{entity:?} never became live"),
            Scope::Live(ghost, subscription) => {
                live += 1;
                assert_eq!(client.table.resolve(ghost, u64::MAX), Some(entity));
                assert_eq!(
                    client.subscriptions[usize::from(ghost.0)],
                    Some(subscription)
                );
            }
        }
    }
    let client_bound = client.subscriptions.iter().flatten().count();
    assert_eq!(client_bound, live);
    assert_eq!(server.ghosts.bound_count(), live);

    // Acknowledgments name only packets the client really decoded.
    assert!(server.acked.is_subset(&client.received));

    // The run must exercise what it claims to.
    assert!(server.next_seq > 65_536, "sequence never wrapped");
    assert!(server.spawns > 300, "only {} spawns", server.spawns);
    assert!(
        server.stale_lifecycle > 0,
        "no spawn was cancelled in flight"
    );
    assert!(tally.applied > 20_000, "applied {}", tally.applied);
    assert!(tally.rejected > 50, "rejected {}", tally.rejected);
    assert!(tally.superseded > 500, "superseded {}", tally.superseded);
    assert!(
        server.acked.len() * 10 > server.sent.len() * 8,
        "acknowledged {} of {}",
        server.acked.len(),
        server.sent.len()
    );
}
