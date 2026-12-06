//! Headless dotsix clients (plan section 19.2).
//!
//! A [`Bot`] speaks the real protocol: it applies spawn, despawn, control, and
//! state messages, acknowledges what it retained, and reports motion for the
//! entity it controls. It checks protocol rules as it goes and counts every
//! violation, so load tests double as correctness tests.

use std::collections::VecDeque;

use dotsix_protocol::ghost::{GhostIndex, GhostTable};
use dotsix_protocol::ids::{AuthorityEpoch, EntityRef, WorldSessionEpoch};
use dotsix_protocol::msg::{
    ClientLifecycle, ClientStatePacket, MotionReport, MotionState, ServerLifecycle, StateAck,
    StatePacket, SubscriptionRevision, WireConfig, WireMessage,
};
use dotsix_protocol::seq::SeqExtender;

/// State packets remembered for acknowledgment.
const ACK_WINDOW: usize = 64;

/// Counters for one bot.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct BotStats {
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

impl BotStats {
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

/// What a bot holds for one bound ghost.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Held {
    /// The bound entity.
    pub entity: EntityRef,
    /// The binding's subscription revision.
    pub subscription: SubscriptionRevision,
    /// The newest state applied.
    pub motion: MotionState,
    /// Extended sequence of the packet that state came from, or `None` while
    /// the bot holds only the spawn record's initial state.
    pub seq: Option<u64>,
}

#[derive(Debug, Clone, Copy)]
struct Own {
    ghost: GhostIndex,
    subscription: SubscriptionRevision,
    epoch: AuthorityEpoch,
}

/// Small seeded generator (SplitMix64).
#[derive(Debug, Clone)]
struct Rng(u64);

impl Rng {
    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn unit(&mut self) -> f32 {
        (self.next_u64() >> 40) as f32 / (1u64 << 24) as f32
    }
}

/// One headless client.
#[derive(Debug, Clone)]
pub struct Bot {
    config: WireConfig,
    table: GhostTable,
    held: Vec<Option<Held>>,
    extender: SeqExtender,
    own: Option<Own>,
    motion: MotionState,
    moving: bool,
    half_extent: f32,
    recent: VecDeque<u64>,
    report_seq: u16,
    rng: Rng,
    stats: BotStats,
}

impl Bot {
    /// A bot for a connection with `config`. Its character wanders within
    /// `|x|, |y| <= half_extent` once the server grants it control.
    pub fn new(config: WireConfig, half_extent: f32, seed: u64) -> Self {
        let capacity = config.ghost_capacity;
        Self {
            config,
            table: GhostTable::new(capacity).expect("ghost capacity is at least 1"),
            held: vec![None; usize::from(capacity)],
            extender: SeqExtender::new(),
            own: None,
            motion: MotionState {
                position: [0.0; 3],
                rotation: [0.0, 0.0, 0.0, 1.0],
                velocity: [0.0; 3],
            },
            moving: true,
            half_extent,
            recent: VecDeque::with_capacity(ACK_WINDOW),
            report_seq: 0,
            rng: Rng(seed),
            stats: BotStats::default(),
        }
    }

    /// Counters so far.
    pub fn stats(&self) -> BotStats {
        self.stats
    }

    /// Starts or stops the bot's character moving.
    pub fn set_moving(&mut self, moving: bool) {
        self.moving = moving;
        if !moving {
            self.motion.velocity = [0.0; 3];
        }
    }

    /// The controlled ghost and the bot's own motion for it, once granted.
    pub fn own(&self) -> Option<(GhostIndex, MotionState)> {
        self.own.map(|own| (own.ghost, self.motion))
    }

    /// Every bound ghost and what the bot holds for it.
    pub fn bindings(&self) -> impl Iterator<Item = (GhostIndex, Held)> + '_ {
        self.held
            .iter()
            .enumerate()
            .filter_map(|(index, held)| held.map(|held| (GhostIndex(index as u16), held)))
    }

    /// Handles a lifecycle datagram and returns the reply to send, if any.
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
                let Some(active_from) = self.extender.extend(spawn.active_from) else {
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
                self.held[usize::from(spawn.ghost.0)] = Some(Held {
                    entity: spawn.entity,
                    subscription: spawn.subscription,
                    motion: spawn.initial,
                    seq: None,
                });
                self.stats.spawns += 1;
                ClientLifecycle::SpawnReady {
                    ghost: spawn.ghost,
                    subscription: spawn.subscription,
                }
            }
            ServerLifecycle::Despawn(despawn) => {
                let slot = &mut self.held[usize::from(despawn.ghost.0)];
                if slot.map(|held| held.subscription) != Some(despawn.subscription) {
                    self.stats.protocol_errors += 1;
                    return None;
                }
                *slot = None;
                if self.table.unbind(despawn.ghost).is_err() {
                    self.stats.protocol_errors += 1;
                }
                if self.own.is_some_and(|own| own.ghost == despawn.ghost) {
                    self.own = None;
                }
                self.stats.despawns += 1;
                ClientLifecycle::DespawnAck {
                    ghost: despawn.ghost,
                    subscription: despawn.subscription,
                }
            }
            ServerLifecycle::Control(grant) => {
                match self.held[usize::from(grant.ghost.0)] {
                    Some(held) if held.subscription == grant.subscription => {
                        self.own = Some(Own {
                            ghost: grant.ghost,
                            subscription: grant.subscription,
                            epoch: grant.epoch,
                        });
                        self.motion = held.motion;
                        if !self.moving {
                            self.motion.velocity = [0.0; 3];
                        }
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

    /// Handles a state datagram.
    pub fn on_state(&mut self, bytes: &[u8]) {
        let packet = match StatePacket::from_bytes(bytes, &self.config) {
            Ok(packet) => packet,
            Err(_) => {
                self.stats.decode_errors += 1;
                return;
            }
        };
        let Some(seq) = self.extender.extend(packet.seq) else {
            self.stats.rejected += packet.entries.len() as u64;
            return;
        };
        for entry in &packet.entries {
            let Some(entity) = self.table.resolve(entry.ghost, seq) else {
                self.stats.rejected += 1;
                continue;
            };
            let Some(held) = self.held[usize::from(entry.ghost.0)].as_mut() else {
                self.stats.protocol_errors += 1;
                continue;
            };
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
            self.stats.applied += 1;
        }
        // Acknowledge only after applying (section 9.2).
        if self.recent.len() == ACK_WINDOW {
            self.recent.pop_front();
        }
        self.recent.push_back(seq);
    }

    /// Advances the bot's character by `dt` seconds and returns its uplink
    /// state datagram: an acknowledgment plus a motion report.
    pub fn tick(&mut self, dt: f32) -> Option<Vec<u8>> {
        let ack = StateAck::from_received(
            self.recent.make_contiguous(),
            usize::from(self.config.max_ack_blocks),
        );
        let mut reports = Vec::new();
        if let Some(own) = self.own {
            if self.moving {
                self.wander(dt);
            }
            reports.push(MotionReport {
                ghost: own.ghost,
                epoch: own.epoch,
                motion: self.motion,
            });
            // Keep what the bot holds for its own ghost equal to what it reports.
            if let Some(held) = self.held[usize::from(own.ghost.0)].as_mut()
                && held.subscription == own.subscription
            {
                held.motion = self.motion;
            }
        }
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
                .expect("bot packets always encode"),
        )
    }

    fn wander(&mut self, dt: f32) {
        let speed_squared: f32 = self.motion.velocity.iter().map(|v| v * v).sum();
        if speed_squared < 0.01 || self.rng.unit() < 0.02 {
            let yaw = (self.rng.unit() * 2.0 - 1.0) * core::f32::consts::PI;
            let speed = 1.5 + self.rng.unit() * 5.0;
            self.motion.velocity = [yaw.cos() * speed, yaw.sin() * speed, 0.0];
            let half = yaw * 0.5;
            self.motion.rotation = [0.0, 0.0, half.sin(), half.cos()];
        }
        for axis in 0..2 {
            self.motion.position[axis] += self.motion.velocity[axis] * dt;
            if self.motion.position[axis].abs() > self.half_extent {
                self.motion.position[axis] =
                    self.motion.position[axis].clamp(-self.half_extent, self.half_extent);
                self.motion.velocity[axis] = -self.motion.velocity[axis];
            }
        }
    }
}

/// What a bot holds at the end of a run, in a form that crosses process
/// boundaries: bots on another machine send it to the server, which compares
/// it with its own final state (section 19.2).
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Snapshot {
    /// The bot's counters.
    pub stats: BotStats,
    /// The controlled ghost and the bot's own motion for it.
    pub own: Option<(GhostIndex, MotionState)>,
    /// Every bound ghost and what the bot holds for it.
    pub bindings: Vec<(GhostIndex, Held)>,
    /// Time the bot's thread spent on it, in microseconds: its share of the
    /// load generator's CPU.
    pub busy_us: u64,
}

/// A snapshot's bytes were malformed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SnapshotError;

impl core::fmt::Display for SnapshotError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.write_str("malformed bot snapshot")
    }
}

impl std::error::Error for SnapshotError {}

fn put_motion(out: &mut Vec<u8>, motion: &MotionState) {
    for value in motion
        .position
        .iter()
        .chain(&motion.rotation)
        .chain(&motion.velocity)
    {
        out.extend_from_slice(&value.to_le_bytes());
    }
}

struct Reader<'a>(&'a [u8]);

impl Reader<'_> {
    fn take<const N: usize>(&mut self) -> Result<[u8; N], SnapshotError> {
        let (head, rest) = self.0.split_first_chunk::<N>().ok_or(SnapshotError)?;
        self.0 = rest;
        Ok(*head)
    }

    fn u16(&mut self) -> Result<u16, SnapshotError> {
        self.take().map(u16::from_le_bytes)
    }

    fn u32(&mut self) -> Result<u32, SnapshotError> {
        self.take().map(u32::from_le_bytes)
    }

    fn u64(&mut self) -> Result<u64, SnapshotError> {
        self.take().map(u64::from_le_bytes)
    }

    fn f32s<const N: usize>(&mut self) -> Result<[f32; N], SnapshotError> {
        let mut out = [0.0; N];
        for value in &mut out {
            *value = f32::from_le_bytes(self.take()?);
        }
        Ok(out)
    }

    fn motion(&mut self) -> Result<MotionState, SnapshotError> {
        Ok(MotionState {
            position: self.f32s()?,
            rotation: self.f32s()?,
            velocity: self.f32s()?,
        })
    }
}

impl Snapshot {
    /// Takes a snapshot of `bot`.
    pub fn of(bot: &Bot, busy_us: u64) -> Self {
        Self {
            stats: bot.stats(),
            own: bot.own(),
            bindings: bot.bindings().collect(),
            busy_us,
        }
    }

    /// Encodes the snapshot (little-endian, fixed-width fields).
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(80 + self.bindings.len() * 63);
        let stats = &self.stats;
        for value in [
            stats.spawns,
            stats.despawns,
            stats.applied,
            stats.rejected,
            stats.superseded,
            stats.decode_errors,
            stats.protocol_errors,
            self.busy_us,
        ] {
            out.extend_from_slice(&value.to_le_bytes());
        }
        match &self.own {
            Some((ghost, motion)) => {
                out.push(1);
                out.extend_from_slice(&ghost.0.to_le_bytes());
                put_motion(&mut out, motion);
            }
            None => out.push(0),
        }
        out.extend_from_slice(&(self.bindings.len() as u32).to_le_bytes());
        for (ghost, held) in &self.bindings {
            out.extend_from_slice(&ghost.0.to_le_bytes());
            out.extend_from_slice(&held.entity.session.0.to_le_bytes());
            out.extend_from_slice(&held.entity.number.to_le_bytes());
            out.extend_from_slice(&held.subscription.0.to_le_bytes());
            put_motion(&mut out, &held.motion);
            match held.seq {
                Some(seq) => {
                    out.push(1);
                    out.extend_from_slice(&seq.to_le_bytes());
                }
                None => out.push(0),
            }
        }
        out
    }

    /// Decodes a snapshot written by [`Snapshot::to_bytes`].
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, SnapshotError> {
        let mut reader = Reader(bytes);
        let stats = BotStats {
            spawns: reader.u64()?,
            despawns: reader.u64()?,
            applied: reader.u64()?,
            rejected: reader.u64()?,
            superseded: reader.u64()?,
            decode_errors: reader.u64()?,
            protocol_errors: reader.u64()?,
        };
        let busy_us = reader.u64()?;
        let own = match reader.take::<1>()?[0] {
            0 => None,
            1 => Some((GhostIndex(reader.u16()?), reader.motion()?)),
            _ => return Err(SnapshotError),
        };
        let count = reader.u32()? as usize;
        // Each binding takes at least 58 bytes; reject counts the input cannot hold.
        if count > reader.0.len() / 58 {
            return Err(SnapshotError);
        }
        let mut bindings = Vec::with_capacity(count);
        for _ in 0..count {
            let ghost = GhostIndex(reader.u16()?);
            let entity = EntityRef {
                session: WorldSessionEpoch(reader.u32()?),
                number: reader.u64()?,
            };
            let subscription = SubscriptionRevision(reader.u32()?);
            let motion = reader.motion()?;
            let seq = match reader.take::<1>()?[0] {
                0 => None,
                1 => Some(reader.u64()?),
                _ => return Err(SnapshotError),
            };
            bindings.push((
                ghost,
                Held {
                    entity,
                    subscription,
                    motion,
                    seq,
                },
            ));
        }
        if !reader.0.is_empty() {
            return Err(SnapshotError);
        }
        Ok(Self {
            stats,
            own,
            bindings,
            busy_us,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dotsix_protocol::ids::WorldSessionEpoch;
    use dotsix_protocol::msg::{ControlGrant, EntityKind, SpawnRecord, StateEntry};

    fn config() -> WireConfig {
        WireConfig::provisional(WorldSessionEpoch(1), 64)
    }

    fn entity(number: u64) -> EntityRef {
        EntityRef {
            session: WorldSessionEpoch(1),
            number,
        }
    }

    fn spawn(ghost: u16, number: u64, subscription: u32, active_from: u16) -> Vec<u8> {
        ServerLifecycle::Spawn(SpawnRecord {
            ghost: GhostIndex(ghost),
            entity: entity(number),
            subscription: SubscriptionRevision(subscription),
            kind: EntityKind::Ped,
            model: 0,
            active_from,
            initial: MotionState {
                position: [1.0, 2.0, 3.0],
                rotation: [0.0, 0.0, 0.0, 1.0],
                velocity: [0.0; 3],
            },
        })
        .to_bytes(&config())
        .unwrap()
    }

    #[test]
    fn absent_fields_keep_held_values() {
        let mut bot = Bot::new(config(), 100.0, 1);
        assert!(bot.on_lifecycle(&spawn(3, 9, 1, 0)).is_some());
        let packet = StatePacket {
            seq: 0,
            entries: vec![StateEntry {
                ghost: GhostIndex(3),
                position: None,
                rotation: None,
                velocity: Some([2.0, 0.0, 0.0]),
            }],
        };
        bot.on_state(&packet.to_bytes(&config()).unwrap());
        let (_, held) = bot.bindings().next().unwrap();
        assert_eq!(held.motion.position, [1.0, 2.0, 3.0]);
        assert_eq!(held.motion.velocity, [2.0, 0.0, 0.0]);
        // A duplicate is superseded.
        bot.on_state(&packet.to_bytes(&config()).unwrap());
        assert_eq!(bot.stats().superseded, 1);
        assert_eq!(bot.stats().applied, 1);
    }

    #[test]
    fn control_grant_starts_motion_reports() {
        let mut bot = Bot::new(config(), 100.0, 1);
        bot.on_lifecycle(&spawn(0, 5, 1, 0));
        // Nothing to send before any state packet or control grant.
        assert!(bot.tick(0.033).is_none());
        let grant = ServerLifecycle::Control(ControlGrant {
            ghost: GhostIndex(0),
            subscription: SubscriptionRevision(1),
            epoch: AuthorityEpoch(1),
        });
        assert!(
            bot.on_lifecycle(&grant.to_bytes(&config()).unwrap())
                .is_none()
        );
        let bytes = bot.tick(0.033).unwrap();
        let packet = ClientStatePacket::from_bytes(&bytes, &config()).unwrap();
        assert_eq!(packet.reports.len(), 1);
        assert_eq!(packet.reports[0].epoch, AuthorityEpoch(1));
        assert_eq!(bot.stats().protocol_errors, 0);
    }

    #[test]
    fn protocol_violations_are_counted() {
        let mut bot = Bot::new(config(), 100.0, 1);
        bot.on_lifecycle(&spawn(0, 5, 1, 0));
        // Spawn on a bound index.
        assert!(bot.on_lifecycle(&spawn(0, 6, 2, 0)).is_none());
        // Despawn for another binding.
        let despawn = ServerLifecycle::Despawn(dotsix_protocol::msg::DespawnRecord {
            ghost: GhostIndex(0),
            subscription: SubscriptionRevision(9),
            reason: dotsix_protocol::msg::DespawnReason::StreamOut,
        });
        assert!(
            bot.on_lifecycle(&despawn.to_bytes(&config()).unwrap())
                .is_none()
        );
        bot.on_lifecycle(&[0xFF]);
        assert_eq!(bot.stats().protocol_errors, 2);
        assert_eq!(bot.stats().decode_errors, 1);
    }

    #[test]
    fn snapshots_round_trip() {
        let motion = MotionState {
            position: [1.5, -2.25, 3.0],
            rotation: [0.0, 0.0, 0.6, 0.8],
            velocity: [0.5, 0.0, -1.0],
        };
        let snapshot = Snapshot {
            stats: BotStats {
                spawns: 9,
                despawns: 4,
                applied: 1_000,
                rejected: 3,
                superseded: 2,
                decode_errors: 0,
                protocol_errors: 1,
            },
            own: Some((GhostIndex(5), motion)),
            bindings: vec![
                (
                    GhostIndex(5),
                    Held {
                        entity: EntityRef {
                            session: WorldSessionEpoch(3),
                            number: 77,
                        },
                        subscription: SubscriptionRevision(2),
                        motion,
                        seq: None,
                    },
                ),
                (
                    GhostIndex(900),
                    Held {
                        entity: EntityRef {
                            session: WorldSessionEpoch(3),
                            number: u64::MAX,
                        },
                        subscription: SubscriptionRevision(1),
                        motion,
                        seq: Some(123_456),
                    },
                ),
            ],
            busy_us: 42,
        };
        let bytes = snapshot.to_bytes();
        assert_eq!(Snapshot::from_bytes(&bytes), Ok(snapshot));
        for cut in 0..bytes.len() {
            assert_eq!(Snapshot::from_bytes(&bytes[..cut]), Err(SnapshotError));
        }
        let mut long = bytes;
        long.push(0);
        assert_eq!(Snapshot::from_bytes(&long), Err(SnapshotError));
    }
}
