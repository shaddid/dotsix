//! Replication messages (plan sections 6.1, 6.3, 9.1, and 9.2).
//!
//! Four logical streams, each carrying one message type:
//!
//! | Direction | Channel | Message |
//! |---|---|---|
//! | server → client | lifecycle (reliable) | [`ServerLifecycle`]: spawn and despawn records, control grants |
//! | server → client | state (unreliable) | [`StatePacket`]: per-entity state entries |
//! | client → server | lifecycle (reliable) | [`ClientLifecycle`]: spawn readiness and despawn acknowledgments |
//! | client → server | state (unreliable) | [`ClientStatePacket`]: a [`StateAck`] of decoded and retained state packets, plus motion reports for entities the client controls |
//!
//! Full entity references appear only in lifecycle messages; state names
//! entities by ghost index (section 6.1). The world session is implied by the
//! connection ([`WireConfig::session`]).
//!
//! Decoders handle untrusted input: they never panic, bound every count, and
//! reject non-canonical structure (unsorted or duplicate entries, empty change
//! masks, overlong integers, trailing bits). Quantized rotations are the one
//! exception: smallest-three encoding can give one rotation several encodings.
//! Encoders validate their input and return [`EncodeError`]; on error the
//! writer holds a partial message and must be cleared before reuse.
//!
//! Reliability, ordering, and retransmission of the lifecycle channel are the
//! transport's job (section 9.1); these messages only make retransmitted or
//! late copies harmless, through ghost indices and subscription revisions.

use core::fmt;

use crate::bitstream::{BitReader, BitWriter, DecodeError};
use crate::ghost::{GhostIndex, index_bits};
use crate::ids::{AuthorityEpoch, EntityRef, WorldSessionEpoch};
use crate::quant::{
    AxisQuantizer, FieldCode, PositionProfile, QuantizeError, QuatCodec, VelocityCodec,
};

/// Width of the message-type tag on the lifecycle channels; leaves room for
/// later message types without changing the framing.
const TAG_BITS: u32 = 4;

const FIELD_POSITION: u64 = 1 << 0;
const FIELD_ROTATION: u64 = 1 << 1;
const FIELD_VELOCITY: u64 = 1 << 2;
const FIELD_BITS: u32 = 3;

/// Largest number of consecutive sequence numbers one [`StateAck`] may span.
/// Beyond half the 16-bit space, sequence comparisons become ambiguous.
pub const MAX_ACK_SPAN: u32 = 0x8000;

/// Why a message could not be encoded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EncodeError {
    /// A numeric field could not be quantized.
    Quantize(QuantizeError),
    /// An entity reference belongs to a different world session.
    WrongSession,
    /// Entity number 0 is never allocated.
    InvalidEntityNumber,
    /// A ghost index is outside the connection's capacity.
    GhostOutOfRange,
    /// A model identifier is outside the negotiated dictionary.
    ModelOutOfRange,
    /// More state entries or acknowledgment blocks than the configuration allows.
    TooManyItems,
    /// State entries or motion reports are not in strictly increasing
    /// ghost-index order.
    EntriesNotSorted,
    /// A state entry carries no fields.
    EmptyEntry,
    /// Acknowledgment blocks are empty, overlap, touch, are out of order, or
    /// span more than [`MAX_ACK_SPAN`] sequence numbers.
    InvalidAck,
}

impl fmt::Display for EncodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Quantize(error) => write!(f, "cannot quantize field: {error}"),
            Self::WrongSession => f.write_str("entity belongs to another world session"),
            Self::InvalidEntityNumber => f.write_str("entity number 0 is never allocated"),
            Self::GhostOutOfRange => f.write_str("ghost index outside capacity"),
            Self::ModelOutOfRange => f.write_str("model identifier outside the dictionary"),
            Self::TooManyItems => f.write_str("more items than the configuration allows"),
            Self::EntriesNotSorted => f.write_str("state entries not sorted by ghost index"),
            Self::EmptyEntry => f.write_str("state entry carries no fields"),
            Self::InvalidAck => f.write_str("malformed acknowledgment blocks"),
        }
    }
}

impl std::error::Error for EncodeError {}

impl From<QuantizeError> for EncodeError {
    fn from(error: QuantizeError) -> Self {
        Self::Quantize(error)
    }
}

/// Per-connection encoding parameters, fixed during connection negotiation.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct WireConfig {
    /// World session that entity numbers belong to.
    pub session: WorldSessionEpoch,
    /// Number of ghost indices the client accepted.
    pub ghost_capacity: u16,
    /// Position quantization.
    pub position: PositionProfile,
    /// Velocity quantization.
    pub velocity: VelocityCodec,
    /// Orientation quantization.
    pub rotation: QuatCodec,
    /// Model identifiers must be below this value.
    pub model_dictionary_size: u32,
    /// Most entries one [`StatePacket`] may carry.
    pub max_state_entries: u16,
    /// Most blocks one [`StateAck`] may carry.
    pub max_ack_blocks: u16,
    /// Most motion reports one [`ClientStatePacket`] may carry.
    pub max_motion_reports: u16,
}

impl WireConfig {
    /// A starting profile for tests and early tooling. The ranges are
    /// placeholders, because GTA VI's world dimensions are not known yet: x and
    /// y cover ±8 km and z covers -512 m to +512 m, all at 1/256 m.
    pub fn provisional(session: WorldSessionEpoch, ghost_capacity: u16) -> Self {
        let horizontal = AxisQuantizer::new(-8192.0, 1.0 / 256.0, 22);
        let vertical = AxisQuantizer::new(-512.0, 1.0 / 256.0, 18);
        Self {
            session,
            ghost_capacity,
            position: PositionProfile::new([horizontal, horizontal, vertical]),
            velocity: VelocityCodec::default_profile(),
            rotation: QuatCodec::new(10),
            model_dictionary_size: 1 << 20,
            max_state_entries: 255,
            max_ack_blocks: 16,
            max_motion_reports: 16,
        }
    }

    /// Bits used for each ghost index.
    pub fn ghost_bits(&self) -> u32 {
        index_bits(self.ghost_capacity)
    }
}

/// A message with one encoding under a given [`WireConfig`].
pub trait WireMessage: Sized {
    /// Appends the message to `writer`.
    fn encode(&self, writer: &mut BitWriter, config: &WireConfig) -> Result<(), EncodeError>;

    /// Reads one message from untrusted input.
    fn decode(reader: &mut BitReader<'_>, config: &WireConfig) -> Result<Self, DecodeError>;

    /// Encodes the message into its own buffer.
    fn to_bytes(&self, config: &WireConfig) -> Result<Vec<u8>, EncodeError> {
        let mut writer = BitWriter::new();
        self.encode(&mut writer, config)?;
        Ok(writer.finish())
    }

    /// Decodes a buffer that must hold exactly this message.
    fn from_bytes(bytes: &[u8], config: &WireConfig) -> Result<Self, DecodeError> {
        let mut reader = BitReader::new(bytes);
        let message = Self::decode(&mut reader, config)?;
        reader.finish()?;
        Ok(message)
    }

    /// Reads one message into `self`, reusing its allocations where the
    /// message type has any, so steady-state decoding need not allocate.
    /// On error, `self` holds an unspecified but valid message.
    fn decode_into(
        &mut self,
        reader: &mut BitReader<'_>,
        config: &WireConfig,
    ) -> Result<(), DecodeError> {
        *self = Self::decode(reader, config)?;
        Ok(())
    }

    /// Like [`from_bytes`](Self::from_bytes), into `self`.
    fn decode_bytes_into(&mut self, bytes: &[u8], config: &WireConfig) -> Result<(), DecodeError> {
        let mut reader = BitReader::new(bytes);
        self.decode_into(&mut reader, config)?;
        reader.finish()
    }
}

/// Names one binding of an entity to a client: the server increments a
/// per-connection counter for every spawn record, so no two bindings on a
/// connection share a revision, even on the same ghost index. A despawn or
/// acknowledgment for an older binding cannot affect a newer one (section 6.3).
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct SubscriptionRevision(pub u32);

/// Version of an entity's canonical lifecycle, carried by destroy records.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct LifecycleRevision(pub u32);

/// Broad entity class, which selects the client-side representation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum EntityKind {
    /// A character, player-controlled or not.
    Ped,
    /// A vehicle.
    Vehicle,
    /// A prop or other object.
    Object,
}

impl EntityKind {
    fn code(self) -> u64 {
        match self {
            Self::Ped => 0,
            Self::Vehicle => 1,
            Self::Object => 2,
        }
    }

    fn from_code(code: u64) -> Result<Self, DecodeError> {
        match code {
            0 => Ok(Self::Ped),
            1 => Ok(Self::Vehicle),
            2 => Ok(Self::Object),
            _ => Err(DecodeError::InvalidValue),
        }
    }
}

/// A complete motion state: the initial state of a spawn, from which later
/// state entries may omit unchanged fields.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct MotionState {
    /// World position in meters.
    pub position: [f32; 3],
    /// Orientation as `[x, y, z, w]`.
    pub rotation: [f32; 4],
    /// Linear velocity in meters per second.
    pub velocity: [f32; 3],
}

impl MotionState {
    fn encode(&self, writer: &mut BitWriter, config: &WireConfig) -> Result<(), EncodeError> {
        config.position.write(writer, self.position)?;
        config.rotation.write(writer, self.rotation)?;
        config.velocity.write(writer, self.velocity)?;
        Ok(())
    }

    fn decode(reader: &mut BitReader<'_>, config: &WireConfig) -> Result<Self, DecodeError> {
        Ok(Self {
            position: config.position.read(reader)?,
            rotation: config.rotation.read(reader)?,
            velocity: config.velocity.read(reader)?,
        })
    }
}

/// Binds a ghost index to an entity entering the client's scope.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct SpawnRecord {
    /// Index that state packets will use for this entity.
    pub ghost: GhostIndex,
    /// The entity.
    pub entity: EntityRef,
    /// Which scope entry this is; echoed in the client's acknowledgments.
    pub subscription: SubscriptionRevision,
    /// Entity class.
    pub kind: EntityKind,
    /// Model, as an index into the negotiated model dictionary.
    pub model: u32,
    /// Sequence number of the first state packet that may use this binding.
    /// The client extends it with the same [`SeqExtender`](crate::seq::SeqExtender)
    /// it uses for state packets, so both live in one sequence space.
    pub active_from: u16,
    /// Usable initial state (section 6.3).
    pub initial: MotionState,
}

/// Why an entity left the client's view.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DespawnReason {
    /// The entity left the client's scope but still exists.
    StreamOut,
    /// The entity was destroyed at this lifecycle revision.
    Destroyed(LifecycleRevision),
}

/// Ends a ghost binding. The server reuses the index only after the client's
/// [`ClientLifecycle::DespawnAck`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DespawnRecord {
    /// The index being released.
    pub ghost: GhostIndex,
    /// Must match the binding's spawn record; otherwise the record is stale.
    pub subscription: SubscriptionRevision,
    /// Why the entity left.
    pub reason: DespawnReason,
}

/// Makes the client the simulation producer of a spawned entity at an
/// authority epoch (section 7.3). This is the minimal grant the server skeleton
/// needs for players' own characters; prepared handoff between producers is a
/// later addition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ControlGrant {
    /// The controlled entity's ghost index.
    pub ghost: GhostIndex,
    /// The binding the grant applies to; a grant for another binding is stale.
    pub subscription: SubscriptionRevision,
    /// Epoch the client's motion reports must carry.
    pub epoch: AuthorityEpoch,
}

/// Server-to-client lifecycle channel.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum ServerLifecycle {
    /// An entity entered the client's scope.
    Spawn(SpawnRecord),
    /// An entity left the client's scope or was destroyed.
    Despawn(DespawnRecord),
    /// The client now produces an entity's simulation state.
    Control(ControlGrant),
}

/// Client-to-server lifecycle channel.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClientLifecycle {
    /// The client loaded what the spawn needs and the entity is live
    /// (section 6.3); the server may now send it state.
    SpawnReady {
        /// The spawned ghost index.
        ghost: GhostIndex,
        /// The spawn record's subscription revision.
        subscription: SubscriptionRevision,
    },
    /// The client applied a despawn; the server may reuse the index.
    DespawnAck {
        /// The released ghost index.
        ghost: GhostIndex,
        /// The despawn record's subscription revision.
        subscription: SubscriptionRevision,
    },
}

/// Changed fields of one entity in a [`StatePacket`].
///
/// The baseline is per entity and implicit (DR-003): the server sends every
/// field that changed since the newest state of this binding the client has
/// acknowledged, or since the spawn record's initial state if it has
/// acknowledged none. An absent field is therefore unchanged from any state of
/// the binding the client holds that is at least that new, and the client
/// applies an entry only if its packet is newer than the state it holds.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct StateEntry {
    /// The entity, by ghost index.
    pub ghost: GhostIndex,
    /// New position, if changed.
    pub position: Option<[f32; 3]>,
    /// New orientation, if changed.
    pub rotation: Option<[f32; 4]>,
    /// New velocity, if changed.
    pub velocity: Option<[f32; 3]>,
}

impl StateEntry {
    /// An entry carrying every field.
    pub fn full(ghost: GhostIndex, state: MotionState) -> Self {
        Self {
            ghost,
            position: Some(state.position),
            rotation: Some(state.rotation),
            velocity: Some(state.velocity),
        }
    }

    fn mask(&self) -> u64 {
        let mut mask = 0;
        if self.position.is_some() {
            mask |= FIELD_POSITION;
        }
        if self.rotation.is_some() {
            mask |= FIELD_ROTATION;
        }
        if self.velocity.is_some() {
            mask |= FIELD_VELOCITY;
        }
        mask
    }
}

/// A state entry whose fields were already encoded with the connection's
/// [`WireConfig`], so one quantization can serve many clients (DR-003's
/// shared encoding cache). Written by [`encode_prepared_state`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PreparedEntry {
    /// The entity, by ghost index.
    pub ghost: GhostIndex,
    /// Position code from [`PositionProfile::code`], if changed.
    pub position: Option<FieldCode>,
    /// Rotation code from [`QuatCodec::code`], if changed.
    pub rotation: Option<FieldCode>,
    /// Velocity code from [`VelocityCodec::code`], if changed.
    pub velocity: Option<FieldCode>,
}

impl PreparedEntry {
    fn mask(&self) -> u64 {
        let mut mask = 0;
        if self.position.is_some() {
            mask |= FIELD_POSITION;
        }
        if self.rotation.is_some() {
            mask |= FIELD_ROTATION;
        }
        if self.velocity.is_some() {
            mask |= FIELD_VELOCITY;
        }
        mask
    }

    /// Bits this entry occupies in a packet.
    pub fn bits(&self, config: &WireConfig) -> u32 {
        config.ghost_bits()
            + FIELD_BITS
            + [self.position, self.rotation, self.velocity]
                .iter()
                .flatten()
                .map(FieldCode::len)
                .sum::<u32>()
    }
}

fn validate_state_entries<T>(
    entries: &[T],
    config: &WireConfig,
    ghost: impl Fn(&T) -> GhostIndex,
    mask: impl Fn(&T) -> u64,
) -> Result<(), EncodeError> {
    if entries.len() > usize::from(config.max_state_entries) {
        return Err(EncodeError::TooManyItems);
    }
    if entries
        .windows(2)
        .any(|pair| ghost(&pair[0]) >= ghost(&pair[1]))
    {
        return Err(EncodeError::EntriesNotSorted);
    }
    if entries.iter().any(|entry| mask(entry) == 0) {
        return Err(EncodeError::EmptyEntry);
    }
    Ok(())
}

fn write_state_entry(
    writer: &mut BitWriter,
    config: &WireConfig,
    ghost: GhostIndex,
    codes: [Option<FieldCode>; 3],
) -> Result<(), EncodeError> {
    write_ghost(writer, ghost, config)?;
    let mut mask = 0;
    for (bit, code) in [FIELD_POSITION, FIELD_ROTATION, FIELD_VELOCITY]
        .into_iter()
        .zip(&codes)
    {
        if code.is_some() {
            mask |= bit;
        }
    }
    writer.write_bits(mask, FIELD_BITS);
    for code in codes.iter().flatten() {
        code.write(writer);
    }
    Ok(())
}

/// Writes a [`StatePacket`] from prepared entries; the bytes are identical to
/// encoding the same entries as a `StatePacket`. Entries must be sorted by
/// ghost index, non-empty, and encoded with `config`.
pub fn encode_prepared_state(
    writer: &mut BitWriter,
    config: &WireConfig,
    seq: u16,
    tick: u16,
    entries: &[PreparedEntry],
) -> Result<(), EncodeError> {
    validate_state_entries(entries, config, |entry| entry.ghost, PreparedEntry::mask)?;
    writer.write_bits(u64::from(seq), 16);
    writer.write_bits(u64::from(tick), 16);
    writer.write_varint(entries.len() as u64);
    for entry in entries {
        write_state_entry(
            writer,
            config,
            entry.ghost,
            [entry.position, entry.rotation, entry.velocity],
        )?;
    }
    Ok(())
}

/// One unreliable state datagram's payload.
#[derive(Debug, Default, Clone, PartialEq)]
pub struct StatePacket {
    /// Packet sequence number; ghost bindings and staleness are judged by it.
    pub seq: u16,
    /// Low 16 bits of the server tick whose state the entries carry, which
    /// clients interpolate by (section 11.2). Unlike `seq`, it advances every
    /// tick whether or not a packet was sent.
    pub tick: u16,
    /// Entries in strictly increasing ghost-index order.
    pub entries: Vec<StateEntry>,
}

/// A controlling client's simulation state for one entity (section 7.1).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct MotionReport {
    /// The entity, by ghost index.
    pub ghost: GhostIndex,
    /// The epoch from the client's [`ControlGrant`]; reports from other epochs
    /// are rejected by the server's authority fence.
    pub epoch: AuthorityEpoch,
    /// The full motion state.
    pub motion: MotionState,
}

/// One unreliable client datagram: an acknowledgment and motion reports
/// share it, so neither costs a datagram of its own (section 9.5).
#[derive(Debug, Default, Clone, PartialEq)]
pub struct ClientStatePacket {
    /// Client packet sequence number; the server ignores reports older than
    /// one it has already accepted for the same entity and epoch.
    pub seq: u16,
    /// State packets decoded and retained, if any.
    pub ack: Option<StateAck>,
    /// Reports in strictly increasing ghost-index order.
    pub reports: Vec<MotionReport>,
}

/// A run of acknowledged sequence numbers: `newest`, `newest - 1`, and so on,
/// `len` in total (wrapping).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AckBlock {
    /// Newest sequence number in the run.
    pub newest: u16,
    /// Number of sequence numbers in the run, at least 1.
    pub len: u16,
}

/// Acknowledges state packets the client decoded and retained (section 9.2).
/// Transport receipt alone is not acknowledged.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct StateAck {
    /// Runs newest first, separated by at least one missing sequence number
    /// and spanning less than [`MAX_ACK_SPAN`] in total.
    pub blocks: Vec<AckBlock>,
}

impl StateAck {
    /// Builds an acknowledgment from extended sequence numbers in any order,
    /// keeping the newest `max_blocks` runs within [`MAX_ACK_SPAN`] of the
    /// newest number. Returns `None` if `received` is empty or `max_blocks` is 0.
    pub fn from_received(received: &[u64], max_blocks: usize) -> Option<Self> {
        let mut sorted = received.to_vec();
        sorted.sort_unstable_by(|a, b| b.cmp(a));
        sorted.dedup();
        let newest = *sorted.first()?;
        let mut blocks: Vec<AckBlock> = Vec::new();
        let mut oldest_in_block = 0u64;
        for seq in sorted {
            if newest - seq >= u64::from(MAX_ACK_SPAN) {
                break;
            }
            match blocks.last_mut() {
                Some(block) if oldest_in_block.checked_sub(1) == Some(seq) => {
                    block.len += 1;
                }
                _ => {
                    if blocks.len() == max_blocks {
                        break;
                    }
                    blocks.push(AckBlock {
                        newest: seq as u16,
                        len: 1,
                    });
                }
            }
            oldest_in_block = seq;
        }
        (!blocks.is_empty()).then_some(Self { blocks })
    }

    /// Every acknowledged sequence number, newest first.
    pub fn seqs(&self) -> impl Iterator<Item = u16> + '_ {
        self.blocks
            .iter()
            .flat_map(|block| (0..block.len).map(move |i| block.newest.wrapping_sub(i)))
    }

    /// Whether the blocks are non-empty runs, newest first, separated by gaps,
    /// within [`MAX_ACK_SPAN`], and at most `max_blocks` of them.
    fn is_valid(&self, max_blocks: u16) -> bool {
        let Some(first) = self.blocks.first() else {
            return false;
        };
        if self.blocks.len() > usize::from(max_blocks) {
            return false;
        }
        let mut previous_oldest: Option<u32> = None;
        for block in &self.blocks {
            if block.len == 0 {
                return false;
            }
            let newest = u32::from(first.newest.wrapping_sub(block.newest));
            // At least one missing number between runs, and no wrapping past the first.
            if previous_oldest.is_some_and(|previous| newest < previous + 2) {
                return false;
            }
            let oldest = newest + u32::from(block.len) - 1;
            if oldest >= MAX_ACK_SPAN {
                return false;
            }
            previous_oldest = Some(oldest);
        }
        true
    }
}

fn write_ghost(
    writer: &mut BitWriter,
    ghost: GhostIndex,
    config: &WireConfig,
) -> Result<(), EncodeError> {
    if ghost.0 >= config.ghost_capacity {
        return Err(EncodeError::GhostOutOfRange);
    }
    ghost.write(writer, config.ghost_bits());
    Ok(())
}

fn read_ghost(reader: &mut BitReader<'_>, config: &WireConfig) -> Result<GhostIndex, DecodeError> {
    GhostIndex::read(reader, config.ghost_bits(), config.ghost_capacity)
}

fn write_entity(
    writer: &mut BitWriter,
    entity: EntityRef,
    config: &WireConfig,
) -> Result<(), EncodeError> {
    if entity.session != config.session {
        return Err(EncodeError::WrongSession);
    }
    if entity.number == 0 {
        return Err(EncodeError::InvalidEntityNumber);
    }
    writer.write_varint(entity.number);
    Ok(())
}

fn read_entity(reader: &mut BitReader<'_>, config: &WireConfig) -> Result<EntityRef, DecodeError> {
    let number = reader.read_varint()?;
    if number == 0 {
        return Err(DecodeError::InvalidValue);
    }
    Ok(EntityRef {
        session: config.session,
        number,
    })
}

fn read_u32(reader: &mut BitReader<'_>) -> Result<u32, DecodeError> {
    let value = reader.read_varint_max(u64::from(u32::MAX))?;
    u32::try_from(value).map_err(|_| DecodeError::TooLarge)
}

fn read_u16_bits(reader: &mut BitReader<'_>) -> Result<u16, DecodeError> {
    u16::try_from(reader.read_bits(16)?).map_err(|_| DecodeError::InvalidValue)
}

const SERVER_SPAWN: u64 = 0;
const SERVER_DESPAWN: u64 = 1;
const SERVER_CONTROL: u64 = 2;
const CLIENT_SPAWN_READY: u64 = 0;
const CLIENT_DESPAWN_ACK: u64 = 1;

impl WireMessage for ServerLifecycle {
    fn encode(&self, writer: &mut BitWriter, config: &WireConfig) -> Result<(), EncodeError> {
        match self {
            Self::Spawn(spawn) => {
                if spawn.model >= config.model_dictionary_size {
                    return Err(EncodeError::ModelOutOfRange);
                }
                writer.write_bits(SERVER_SPAWN, TAG_BITS);
                write_ghost(writer, spawn.ghost, config)?;
                write_entity(writer, spawn.entity, config)?;
                writer.write_varint(u64::from(spawn.subscription.0));
                writer.write_bits(spawn.kind.code(), 2);
                writer.write_varint(u64::from(spawn.model));
                writer.write_bits(u64::from(spawn.active_from), 16);
                spawn.initial.encode(writer, config)
            }
            Self::Despawn(despawn) => {
                writer.write_bits(SERVER_DESPAWN, TAG_BITS);
                write_ghost(writer, despawn.ghost, config)?;
                writer.write_varint(u64::from(despawn.subscription.0));
                match despawn.reason {
                    DespawnReason::StreamOut => writer.write_bool(false),
                    DespawnReason::Destroyed(revision) => {
                        writer.write_bool(true);
                        writer.write_varint(u64::from(revision.0));
                    }
                }
                Ok(())
            }
            Self::Control(grant) => {
                writer.write_bits(SERVER_CONTROL, TAG_BITS);
                write_ghost(writer, grant.ghost, config)?;
                writer.write_varint(u64::from(grant.subscription.0));
                writer.write_varint(u64::from(grant.epoch.0));
                Ok(())
            }
        }
    }

    fn decode(reader: &mut BitReader<'_>, config: &WireConfig) -> Result<Self, DecodeError> {
        match reader.read_bits(TAG_BITS)? {
            SERVER_SPAWN => {
                let ghost = read_ghost(reader, config)?;
                let entity = read_entity(reader, config)?;
                let subscription = SubscriptionRevision(read_u32(reader)?);
                let kind = EntityKind::from_code(reader.read_bits(2)?)?;
                let model = read_u32(reader)?;
                if model >= config.model_dictionary_size {
                    return Err(DecodeError::InvalidValue);
                }
                let active_from = read_u16_bits(reader)?;
                let initial = MotionState::decode(reader, config)?;
                Ok(Self::Spawn(SpawnRecord {
                    ghost,
                    entity,
                    subscription,
                    kind,
                    model,
                    active_from,
                    initial,
                }))
            }
            SERVER_DESPAWN => {
                let ghost = read_ghost(reader, config)?;
                let subscription = SubscriptionRevision(read_u32(reader)?);
                let reason = if reader.read_bool()? {
                    DespawnReason::Destroyed(LifecycleRevision(read_u32(reader)?))
                } else {
                    DespawnReason::StreamOut
                };
                Ok(Self::Despawn(DespawnRecord {
                    ghost,
                    subscription,
                    reason,
                }))
            }
            SERVER_CONTROL => Ok(Self::Control(ControlGrant {
                ghost: read_ghost(reader, config)?,
                subscription: SubscriptionRevision(read_u32(reader)?),
                epoch: AuthorityEpoch(read_u32(reader)?),
            })),
            _ => Err(DecodeError::InvalidValue),
        }
    }
}

impl WireMessage for ClientLifecycle {
    fn encode(&self, writer: &mut BitWriter, config: &WireConfig) -> Result<(), EncodeError> {
        let (tag, ghost, subscription) = match *self {
            Self::SpawnReady {
                ghost,
                subscription,
            } => (CLIENT_SPAWN_READY, ghost, subscription),
            Self::DespawnAck {
                ghost,
                subscription,
            } => (CLIENT_DESPAWN_ACK, ghost, subscription),
        };
        writer.write_bits(tag, TAG_BITS);
        write_ghost(writer, ghost, config)?;
        writer.write_varint(u64::from(subscription.0));
        Ok(())
    }

    fn decode(reader: &mut BitReader<'_>, config: &WireConfig) -> Result<Self, DecodeError> {
        let tag = reader.read_bits(TAG_BITS)?;
        if tag != CLIENT_SPAWN_READY && tag != CLIENT_DESPAWN_ACK {
            return Err(DecodeError::InvalidValue);
        }
        let ghost = read_ghost(reader, config)?;
        let subscription = SubscriptionRevision(read_u32(reader)?);
        Ok(if tag == CLIENT_SPAWN_READY {
            Self::SpawnReady {
                ghost,
                subscription,
            }
        } else {
            Self::DespawnAck {
                ghost,
                subscription,
            }
        })
    }
}

impl WireMessage for StatePacket {
    fn encode(&self, writer: &mut BitWriter, config: &WireConfig) -> Result<(), EncodeError> {
        validate_state_entries(&self.entries, config, |entry| entry.ghost, StateEntry::mask)?;
        writer.write_bits(u64::from(self.seq), 16);
        writer.write_bits(u64::from(self.tick), 16);
        writer.write_varint(self.entries.len() as u64);
        for entry in &self.entries {
            let codes = [
                entry
                    .position
                    .map(|position| config.position.code(position))
                    .transpose()?,
                entry
                    .rotation
                    .map(|rotation| config.rotation.code(rotation))
                    .transpose()?,
                entry
                    .velocity
                    .map(|velocity| config.velocity.code(velocity))
                    .transpose()?,
            ];
            write_state_entry(writer, config, entry.ghost, codes)?;
        }
        Ok(())
    }

    fn decode(reader: &mut BitReader<'_>, config: &WireConfig) -> Result<Self, DecodeError> {
        let mut packet = Self::default();
        packet.decode_into(reader, config)?;
        Ok(packet)
    }

    fn decode_into(
        &mut self,
        reader: &mut BitReader<'_>,
        config: &WireConfig,
    ) -> Result<(), DecodeError> {
        self.seq = read_u16_bits(reader)?;
        self.tick = read_u16_bits(reader)?;
        let count = reader.read_varint_max(u64::from(config.max_state_entries))? as usize;
        // Each entry needs at least a ghost index and a field mask, so a claimed
        // count cannot reserve more memory than the input could fill.
        let min_entry_bits = (config.ghost_bits() + FIELD_BITS) as usize;
        let entries = &mut self.entries;
        entries.clear();
        entries.reserve(count.min(reader.remaining_bits() / min_entry_bits));
        let mut previous: Option<GhostIndex> = None;
        for _ in 0..count {
            let ghost = read_ghost(reader, config)?;
            if previous.is_some_and(|previous| ghost <= previous) {
                return Err(DecodeError::InvalidValue);
            }
            previous = Some(ghost);
            let mask = reader.read_bits(FIELD_BITS)?;
            if mask == 0 {
                return Err(DecodeError::InvalidValue);
            }
            let position = (mask & FIELD_POSITION != 0)
                .then(|| config.position.read(reader))
                .transpose()?;
            let rotation = (mask & FIELD_ROTATION != 0)
                .then(|| config.rotation.read(reader))
                .transpose()?;
            let velocity = (mask & FIELD_VELOCITY != 0)
                .then(|| config.velocity.read(reader))
                .transpose()?;
            entries.push(StateEntry {
                ghost,
                position,
                rotation,
                velocity,
            });
        }
        Ok(())
    }
}

impl WireMessage for ClientStatePacket {
    fn encode(&self, writer: &mut BitWriter, config: &WireConfig) -> Result<(), EncodeError> {
        if self.reports.len() > usize::from(config.max_motion_reports) {
            return Err(EncodeError::TooManyItems);
        }
        if self
            .reports
            .windows(2)
            .any(|pair| pair[0].ghost >= pair[1].ghost)
        {
            return Err(EncodeError::EntriesNotSorted);
        }
        writer.write_bits(u64::from(self.seq), 16);
        writer.write_bool(self.ack.is_some());
        if let Some(ack) = &self.ack {
            ack.encode(writer, config)?;
        }
        writer.write_varint(self.reports.len() as u64);
        for report in &self.reports {
            write_ghost(writer, report.ghost, config)?;
            writer.write_varint(u64::from(report.epoch.0));
            report.motion.encode(writer, config)?;
        }
        Ok(())
    }

    fn decode(reader: &mut BitReader<'_>, config: &WireConfig) -> Result<Self, DecodeError> {
        let mut packet = Self::default();
        packet.decode_into(reader, config)?;
        Ok(packet)
    }

    fn decode_into(
        &mut self,
        reader: &mut BitReader<'_>,
        config: &WireConfig,
    ) -> Result<(), DecodeError> {
        self.seq = read_u16_bits(reader)?;
        if reader.read_bool()? {
            self.ack
                .get_or_insert_with(StateAck::default)
                .decode_into(reader, config)?;
        } else {
            self.ack = None;
        }
        let count = reader.read_varint_max(u64::from(config.max_motion_reports))? as usize;
        self.reports.clear();
        let mut previous: Option<GhostIndex> = None;
        for _ in 0..count {
            let ghost = read_ghost(reader, config)?;
            if previous.is_some_and(|previous| ghost <= previous) {
                return Err(DecodeError::InvalidValue);
            }
            previous = Some(ghost);
            self.reports.push(MotionReport {
                ghost,
                epoch: AuthorityEpoch(read_u32(reader)?),
                motion: MotionState::decode(reader, config)?,
            });
        }
        Ok(())
    }
}

impl WireMessage for StateAck {
    fn encode(&self, writer: &mut BitWriter, config: &WireConfig) -> Result<(), EncodeError> {
        if !self.is_valid(config.max_ack_blocks) {
            return Err(EncodeError::InvalidAck);
        }
        writer.write_varint(self.blocks.len() as u64);
        let first = self.blocks[0].newest;
        let mut previous_oldest: Option<u32> = None;
        for block in &self.blocks {
            let newest = u32::from(first.wrapping_sub(block.newest));
            let oldest = newest + u32::from(block.len) - 1;
            match previous_oldest {
                None => writer.write_bits(u64::from(block.newest), 16),
                // Missing numbers between runs, minus the one that must exist.
                Some(previous) => writer.write_varint(u64::from(newest - previous - 2)),
            }
            writer.write_varint(u64::from(block.len - 1));
            previous_oldest = Some(oldest);
        }
        Ok(())
    }

    fn decode(reader: &mut BitReader<'_>, config: &WireConfig) -> Result<Self, DecodeError> {
        let mut ack = Self::default();
        ack.decode_into(reader, config)?;
        Ok(ack)
    }

    fn decode_into(
        &mut self,
        reader: &mut BitReader<'_>,
        config: &WireConfig,
    ) -> Result<(), DecodeError> {
        let count = reader.read_varint_max(u64::from(config.max_ack_blocks))? as usize;
        if count == 0 {
            return Err(DecodeError::InvalidValue);
        }
        let span = u64::from(MAX_ACK_SPAN);
        let blocks = &mut self.blocks;
        blocks.clear();
        let mut first_newest = 0u16;
        let mut previous_oldest: Option<u64> = None;
        for _ in 0..count {
            let newest = match previous_oldest {
                None => {
                    first_newest = read_u16_bits(reader)?;
                    0
                }
                Some(previous) => previous + 2 + reader.read_varint_max(span)?,
            };
            let len = reader.read_varint_max(span - 1)? + 1;
            let oldest = newest + len - 1;
            if oldest >= span {
                return Err(DecodeError::TooLarge);
            }
            blocks.push(AckBlock {
                // Both conversions are in range: offsets and lengths are below 2^15.
                newest: first_newest.wrapping_sub(newest as u16),
                len: len as u16,
            });
            previous_oldest = Some(oldest);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config() -> WireConfig {
        WireConfig::provisional(WorldSessionEpoch(3), 1024)
    }

    fn entity(number: u64) -> EntityRef {
        EntityRef {
            session: WorldSessionEpoch(3),
            number,
        }
    }

    fn motion() -> MotionState {
        MotionState {
            position: [1234.5, -987.25, 42.0],
            rotation: [0.0, 0.0, 0.382_683_4, 0.923_879_5],
            velocity: [12.5, -3.0, 0.25],
        }
    }

    fn assert_close<const N: usize>(a: [f32; N], b: [f32; N], tolerance: f32) {
        for (x, y) in a.iter().zip(b) {
            assert!((x - y).abs() <= tolerance, "{a:?} vs {b:?}");
        }
    }

    fn assert_motion_close(a: MotionState, b: MotionState) {
        assert_close(a.position, b.position, 1.0 / 512.0);
        assert_close(a.rotation, b.rotation, 2e-3);
        assert_close(a.velocity, b.velocity, 0.025);
    }

    fn round_trip<M: WireMessage>(message: &M) -> M {
        let config = config();
        let bytes = message.to_bytes(&config).unwrap();
        M::from_bytes(&bytes, &config).unwrap()
    }

    #[test]
    fn spawn_round_trips() {
        let spawn = SpawnRecord {
            ghost: GhostIndex(1023),
            entity: entity(70_000),
            subscription: SubscriptionRevision(4),
            kind: EntityKind::Vehicle,
            model: 812,
            active_from: 65_530,
            initial: motion(),
        };
        let ServerLifecycle::Spawn(decoded) = round_trip(&ServerLifecycle::Spawn(spawn)) else {
            panic!("decoded a different message type");
        };
        assert_eq!(decoded.ghost, spawn.ghost);
        assert_eq!(decoded.entity, spawn.entity);
        assert_eq!(decoded.subscription, spawn.subscription);
        assert_eq!(decoded.kind, spawn.kind);
        assert_eq!(decoded.model, spawn.model);
        assert_eq!(decoded.active_from, spawn.active_from);
        assert_motion_close(decoded.initial, spawn.initial);
    }

    #[test]
    fn lifecycle_records_round_trip_exactly() {
        for reason in [
            DespawnReason::StreamOut,
            DespawnReason::Destroyed(LifecycleRevision(u32::MAX)),
        ] {
            let despawn = ServerLifecycle::Despawn(DespawnRecord {
                ghost: GhostIndex(5),
                subscription: SubscriptionRevision(9),
                reason,
            });
            assert_eq!(round_trip(&despawn), despawn);
        }
        for message in [
            ClientLifecycle::SpawnReady {
                ghost: GhostIndex(0),
                subscription: SubscriptionRevision(1),
            },
            ClientLifecycle::DespawnAck {
                ghost: GhostIndex(1023),
                subscription: SubscriptionRevision(u32::MAX),
            },
        ] {
            assert_eq!(round_trip(&message), message);
        }
    }

    #[test]
    fn state_packet_round_trips_partial_entries() {
        let packet = StatePacket {
            seq: 3,
            tick: 65_535,
            entries: vec![
                StateEntry::full(GhostIndex(2), motion()),
                StateEntry {
                    ghost: GhostIndex(7),
                    position: Some([0.0, 0.0, 0.0]),
                    rotation: None,
                    velocity: None,
                },
                StateEntry {
                    ghost: GhostIndex(900),
                    position: None,
                    rotation: None,
                    velocity: Some([400.0, 0.0, -1.0]),
                },
            ],
        };
        let decoded = round_trip(&packet);
        assert_eq!(decoded.seq, packet.seq);
        assert_eq!(decoded.entries.len(), 3);
        for (a, b) in decoded.entries.iter().zip(&packet.entries) {
            assert_eq!(a.ghost, b.ghost);
            assert_eq!(a.position.is_some(), b.position.is_some());
            assert_eq!(a.rotation.is_some(), b.rotation.is_some());
            assert_eq!(a.velocity.is_some(), b.velocity.is_some());
        }
        // The fast velocity used the full-precision escape.
        assert_eq!(decoded.entries[2].velocity, Some([400.0, 0.0, -1.0]));
    }

    #[test]
    fn state_packet_encoder_rejects_bad_input() {
        let config = config();
        let entry = |ghost| StateEntry {
            ghost: GhostIndex(ghost),
            position: Some([0.0; 3]),
            rotation: None,
            velocity: None,
        };
        let packet = |entries| StatePacket {
            seq: 10,
            tick: 4,
            entries,
        };
        let cases = [
            (
                packet(vec![entry(4), entry(4)]),
                EncodeError::EntriesNotSorted,
            ),
            (
                packet(vec![entry(5), entry(4)]),
                EncodeError::EntriesNotSorted,
            ),
            (packet(vec![entry(2000)]), EncodeError::GhostOutOfRange),
            (
                packet(vec![StateEntry {
                    position: None,
                    ..entry(1)
                }]),
                EncodeError::EmptyEntry,
            ),
            (
                packet(vec![StateEntry {
                    position: Some([f32::NAN, 0.0, 0.0]),
                    ..entry(1)
                }]),
                EncodeError::Quantize(QuantizeError::NonFinite),
            ),
            (
                packet(vec![StateEntry {
                    position: Some([0.0, 0.0, 9000.0]),
                    ..entry(1)
                }]),
                EncodeError::Quantize(QuantizeError::OutOfRange),
            ),
        ];
        for (packet, expected) in cases {
            assert_eq!(packet.to_bytes(&config), Err(expected), "{packet:?}");
        }
        let too_many = packet((0..256).map(entry).collect());
        assert_eq!(too_many.to_bytes(&config), Err(EncodeError::TooManyItems));
    }

    #[test]
    fn state_packet_decoder_rejects_non_canonical_entries() {
        let config = config();
        let bits = config.ghost_bits();
        let encode = |ghosts: &[u64], mask: u64| {
            let mut writer = BitWriter::new();
            writer.write_bits(10, 16);
            writer.write_bits(4, 16);
            writer.write_varint(ghosts.len() as u64);
            for &ghost in ghosts {
                writer.write_bits(ghost, bits);
                writer.write_bits(mask, FIELD_BITS);
                if mask & FIELD_VELOCITY != 0 {
                    config.velocity.write(&mut writer, [0.0; 3]).unwrap();
                }
            }
            writer.finish()
        };
        assert!(StatePacket::from_bytes(&encode(&[1, 2], FIELD_VELOCITY), &config).is_ok());
        assert_eq!(
            StatePacket::from_bytes(&encode(&[2, 2], FIELD_VELOCITY), &config),
            Err(DecodeError::InvalidValue)
        );
        assert_eq!(
            StatePacket::from_bytes(&encode(&[3, 2], FIELD_VELOCITY), &config),
            Err(DecodeError::InvalidValue)
        );
        assert_eq!(
            StatePacket::from_bytes(&encode(&[1], 0), &config),
            Err(DecodeError::InvalidValue)
        );

        let mut trailing = encode(&[1], FIELD_VELOCITY);
        trailing.push(0);
        assert_eq!(
            StatePacket::from_bytes(&trailing, &config),
            Err(DecodeError::InvalidValue)
        );
    }

    #[test]
    fn lifecycle_decoders_reject_bad_values() {
        let config = config();
        // Unknown tag.
        let mut writer = BitWriter::new();
        writer.write_bits(15, TAG_BITS);
        writer.write_bits(0, 4);
        let bytes = writer.finish();
        assert_eq!(
            ServerLifecycle::from_bytes(&bytes, &config),
            Err(DecodeError::InvalidValue)
        );
        assert_eq!(
            ClientLifecycle::from_bytes(&bytes, &config),
            Err(DecodeError::InvalidValue)
        );

        // Entity number 0, then an invalid kind code.
        for (number, kind) in [(0u64, 0u64), (1, 3)] {
            let mut writer = BitWriter::new();
            writer.write_bits(SERVER_SPAWN, TAG_BITS);
            writer.write_bits(0, config.ghost_bits());
            writer.write_varint(number);
            writer.write_varint(0);
            writer.write_bits(kind, 2);
            writer.write_varint(0);
            writer.write_bits(0, 16);
            motion().encode(&mut writer, &config).unwrap();
            assert_eq!(
                ServerLifecycle::from_bytes(&writer.finish(), &config),
                Err(DecodeError::InvalidValue)
            );
        }
    }

    #[test]
    fn spawn_encoder_rejects_foreign_or_invalid_entities() {
        let config = config();
        let spawn = |entity, model| {
            ServerLifecycle::Spawn(SpawnRecord {
                ghost: GhostIndex(0),
                entity,
                subscription: SubscriptionRevision(0),
                kind: EntityKind::Ped,
                model,
                active_from: 0,
                initial: motion(),
            })
        };
        let foreign = EntityRef {
            session: WorldSessionEpoch(4),
            number: 1,
        };
        assert_eq!(
            spawn(foreign, 0).to_bytes(&config),
            Err(EncodeError::WrongSession)
        );
        assert_eq!(
            spawn(entity(0), 0).to_bytes(&config),
            Err(EncodeError::InvalidEntityNumber)
        );
        assert_eq!(
            spawn(entity(1), 1 << 20).to_bytes(&config),
            Err(EncodeError::ModelOutOfRange)
        );
    }

    #[test]
    fn ack_built_from_received_round_trips_across_wrap() {
        // 65,534..=65,537 and 65,540..=65,541 received; 65,538 and 65,539 lost.
        let received = [65_541, 65_534, 65_536, 65_540, 65_535, 65_537, 65_536];
        let ack = StateAck::from_received(&received, 16).unwrap();
        assert_eq!(
            ack.blocks,
            vec![
                AckBlock { newest: 5, len: 2 },
                AckBlock { newest: 1, len: 4 },
            ]
        );
        assert_eq!(round_trip(&ack), ack);
        let seqs: Vec<u16> = ack.seqs().collect();
        assert_eq!(seqs, vec![5, 4, 1, 0, 65_535, 65_534]);
    }

    #[test]
    fn ack_keeps_only_newest_blocks_within_span() {
        let received: Vec<u64> = (0..100u64).step_by(2).collect();
        let ack = StateAck::from_received(&received, 3).unwrap();
        let seqs: Vec<u16> = ack.seqs().collect();
        assert_eq!(seqs, vec![98, 96, 94]);

        let ack = StateAck::from_received(&[100_000, 100_000 - 40_000], 16).unwrap();
        assert_eq!(ack.seqs().count(), 1);
        assert_eq!(StateAck::from_received(&[], 16), None);
    }

    #[test]
    fn ack_encoder_rejects_malformed_blocks() {
        let config = config();
        let ack = |blocks: &[(u16, u16)]| StateAck {
            blocks: blocks
                .iter()
                .map(|&(newest, len)| AckBlock { newest, len })
                .collect(),
        };
        for bad in [
            ack(&[]),
            ack(&[(10, 0)]),
            // Touching runs should have been one run.
            ack(&[(10, 2), (8, 1)]),
            // Overlapping, and out of order.
            ack(&[(10, 2), (9, 1)]),
            ack(&[(10, 1), (12, 1)]),
            // Spans too far.
            ack(&[(10, 1), (10u16.wrapping_sub(0x8000), 1)]),
            ack(&[(0, 0x8001)]),
        ] {
            assert_eq!(
                bad.to_bytes(&config),
                Err(EncodeError::InvalidAck),
                "{bad:?}"
            );
        }
        let blocks: Vec<(u16, u16)> = (0..17).map(|i| (1000 - i * 2, 1)).collect();
        assert_eq!(ack(&blocks).to_bytes(&config), Err(EncodeError::InvalidAck));
        assert!(
            ack(&[(10, 2), (7, 1), (0, 0x7FF5)])
                .to_bytes(&config)
                .is_ok()
        );
    }

    #[test]
    fn ack_decoder_rejects_oversized_span() {
        let config = config();
        let mut writer = BitWriter::new();
        writer.write_varint(2);
        writer.write_bits(0, 16);
        writer.write_varint(0x4000 - 1);
        writer.write_varint(0);
        writer.write_varint(0x4000 - 1);
        assert_eq!(
            StateAck::from_bytes(&writer.finish(), &config),
            Err(DecodeError::TooLarge)
        );
        assert_eq!(
            StateAck::from_bytes(&[0], &config),
            Err(DecodeError::InvalidValue)
        );
    }

    #[test]
    fn state_entry_costs_are_as_expected() {
        let config = config();
        let packet = StatePacket {
            seq: 0,
            tick: 0,
            entries: vec![StateEntry::full(GhostIndex(0), motion())],
        };
        let mut writer = BitWriter::new();
        packet.encode(&mut writer, &config).unwrap();
        // Header: 16 seq + 16 tick + 8 count. Entry: 10 ghost + 3 mask + 62 position
        // + 32 rotation + 1 escape + 36 velocity.
        assert_eq!(writer.bit_len(), 40 + 10 + 3 + 62 + 32 + 37);
    }

    #[test]
    fn prepared_entries_encode_like_state_packets() {
        let config = config();
        let entries = vec![
            StateEntry::full(GhostIndex(2), motion()),
            StateEntry {
                ghost: GhostIndex(40),
                position: None,
                rotation: Some([0.0, 0.0, 0.0, 1.0]),
                velocity: Some([300.0, 0.0, 0.0]),
            },
        ];
        let packet = StatePacket {
            seq: 77,
            tick: 9,
            entries: entries.clone(),
        };
        let prepared: Vec<PreparedEntry> = entries
            .iter()
            .map(|entry| PreparedEntry {
                ghost: entry.ghost,
                position: entry.position.map(|p| config.position.code(p).unwrap()),
                rotation: entry.rotation.map(|r| config.rotation.code(r).unwrap()),
                velocity: entry.velocity.map(|v| config.velocity.code(v).unwrap()),
            })
            .collect();
        let mut writer = BitWriter::new();
        encode_prepared_state(&mut writer, &config, 77, 9, &prepared).unwrap();
        let bits: u32 = prepared.iter().map(|entry| entry.bits(&config)).sum();
        assert_eq!(writer.bit_len(), 16 + 16 + 8 + bits as usize);
        assert_eq!(writer.finish(), packet.to_bytes(&config).unwrap());

        let mut unsorted = prepared.clone();
        unsorted.reverse();
        assert_eq!(
            encode_prepared_state(&mut BitWriter::new(), &config, 0, 0, &unsorted),
            Err(EncodeError::EntriesNotSorted)
        );
    }

    #[test]
    fn decode_into_reuses_and_matches_decode() {
        let config = config();
        let first = StatePacket {
            seq: 1,
            tick: 1,
            entries: (0..20)
                .map(|i| StateEntry::full(GhostIndex(i), motion()))
                .collect(),
        };
        let second = StatePacket {
            seq: 2,
            tick: 3,
            entries: vec![StateEntry::full(GhostIndex(3), motion())],
        };
        let mut reused = StatePacket::default();
        reused
            .decode_bytes_into(&first.to_bytes(&config).unwrap(), &config)
            .unwrap();
        let capacity = reused.entries.capacity();
        let bytes = second.to_bytes(&config).unwrap();
        reused.decode_bytes_into(&bytes, &config).unwrap();
        assert_eq!(reused, StatePacket::from_bytes(&bytes, &config).unwrap());
        assert_eq!(reused.entries.capacity(), capacity);

        let client = ClientStatePacket {
            seq: 5,
            ack: StateAck::from_received(&[1, 2, 4], 16),
            reports: vec![],
        };
        let mut reused = ClientStatePacket::default();
        let bytes = client.to_bytes(&config).unwrap();
        reused.decode_bytes_into(&bytes, &config).unwrap();
        assert_eq!(reused.ack, client.ack);
        let mut trailing = bytes.clone();
        trailing.push(1);
        assert!(reused.decode_bytes_into(&trailing, &config).is_err());
    }

    #[test]
    fn control_grant_round_trips() {
        let grant = ServerLifecycle::Control(ControlGrant {
            ghost: GhostIndex(12),
            subscription: SubscriptionRevision(40),
            epoch: AuthorityEpoch(7),
        });
        assert_eq!(round_trip(&grant), grant);
    }

    #[test]
    fn client_state_packet_round_trips_and_validates() {
        let config = config();
        let report = |ghost| MotionReport {
            ghost: GhostIndex(ghost),
            epoch: AuthorityEpoch(3),
            motion: motion(),
        };
        let packet = ClientStatePacket {
            seq: 900,
            ack: StateAck::from_received(&[10, 11, 13], 16),
            reports: vec![report(1), report(5)],
        };
        let decoded = round_trip(&packet);
        assert_eq!(decoded.seq, packet.seq);
        assert_eq!(decoded.ack, packet.ack);
        assert_eq!(decoded.reports.len(), 2);
        for (a, b) in decoded.reports.iter().zip(&packet.reports) {
            assert_eq!((a.ghost, a.epoch), (b.ghost, b.epoch));
            assert_motion_close(a.motion, b.motion);
        }

        let empty = ClientStatePacket {
            seq: 1,
            ack: None,
            reports: vec![],
        };
        assert_eq!(round_trip(&empty), empty);

        let unsorted = ClientStatePacket {
            reports: vec![report(5), report(5)],
            ..empty.clone()
        };
        assert_eq!(
            unsorted.to_bytes(&config),
            Err(EncodeError::EntriesNotSorted)
        );
        let too_many = ClientStatePacket {
            reports: (0..17).map(report).collect(),
            ..empty
        };
        assert_eq!(too_many.to_bytes(&config), Err(EncodeError::TooManyItems));
    }
}
