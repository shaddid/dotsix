//! Per-connection ghost indices (plan section 6.1).
//!
//! State updates name entities by a small per-connection index instead of a
//! 64-bit reference. The server side ([`GhostAllocator`]) frees an index only
//! after the client acknowledges the despawn. The client side ([`GhostTable`])
//! remembers the packet sequence from which each binding is valid, so a delayed
//! update can never land on an index that has since been rebound.

use core::fmt;
use std::collections::{HashMap, VecDeque};

use crate::bitstream::{BitReader, BitWriter, DecodeError};
use crate::ids::EntityRef;

/// A connection-local entity index, valid only for one binding at a time.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct GhostIndex(pub u16);

/// Why a ghost operation was refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GhostError {
    /// Every index is bound or awaiting a despawn acknowledgment.
    Full,
    /// The entity or index is already bound.
    AlreadyBound,
    /// The entity or index is not bound.
    NotBound,
    /// The index is not waiting for a despawn acknowledgment.
    NotReleasing,
    /// The index is outside this connection's capacity.
    OutOfRange,
    /// Capacity must be at least 1.
    InvalidCapacity,
}

impl fmt::Display for GhostError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Full => "no free ghost index",
            Self::AlreadyBound => "already bound",
            Self::NotBound => "not bound",
            Self::NotReleasing => "ghost index is not awaiting a despawn acknowledgment",
            Self::OutOfRange => "ghost index outside capacity",
            Self::InvalidCapacity => "ghost capacity must be at least 1",
        })
    }
}

impl std::error::Error for GhostError {}

/// Bits needed to encode an index below `capacity` (at least 1).
pub fn index_bits(capacity: u16) -> u32 {
    let largest = u32::from(capacity.saturating_sub(1));
    (u32::BITS - largest.leading_zeros()).max(1)
}

impl GhostIndex {
    /// Writes the index using the connection's negotiated width.
    pub fn write(self, writer: &mut BitWriter, bits: u32) {
        writer.write_bits(u64::from(self.0), bits);
    }

    /// Reads an index and rejects values outside `capacity`.
    pub fn read(reader: &mut BitReader<'_>, bits: u32, capacity: u16) -> Result<Self, DecodeError> {
        let raw = reader.read_bits(bits)?;
        match u16::try_from(raw) {
            Ok(index) if index < capacity => Ok(Self(index)),
            _ => Err(DecodeError::InvalidValue),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Slot {
    Free,
    Bound(EntityRef),
    /// Despawn sent; the index stays unusable until the client acknowledges it.
    Releasing(EntityRef),
}

/// Server-side ghost index allocation for one connection.
#[derive(Debug, Clone)]
pub struct GhostAllocator {
    slots: Vec<Slot>,
    /// Free indices in release order, so a released index is reused as late as possible.
    free: VecDeque<u16>,
    bound: HashMap<EntityRef, u16>,
    index_bits: u32,
}

impl GhostAllocator {
    /// Creates an allocator for a client that can hold `capacity` ghosts.
    pub fn new(capacity: u16) -> Result<Self, GhostError> {
        if capacity == 0 {
            return Err(GhostError::InvalidCapacity);
        }
        Ok(Self {
            slots: vec![Slot::Free; usize::from(capacity)],
            free: (0..capacity).collect(),
            bound: HashMap::with_capacity(usize::from(capacity)),
            index_bits: index_bits(capacity),
        })
    }

    /// Heap bytes reserved, estimated from container capacities.
    pub fn heap_bytes(&self) -> usize {
        use std::mem::size_of;
        self.slots.capacity() * size_of::<Slot>()
            + self.free.capacity() * size_of::<u16>()
            + self.bound.capacity() * (size_of::<(EntityRef, u16)>() + 1)
    }

    /// Bits used to encode an index for this connection.
    pub fn index_bits(&self) -> u32 {
        self.index_bits
    }

    /// Number of currently bound entities.
    pub fn bound_count(&self) -> usize {
        self.bound.len()
    }

    /// Binds `entity` to a free index for a new spawn record.
    pub fn bind(&mut self, entity: EntityRef) -> Result<GhostIndex, GhostError> {
        if self.bound.contains_key(&entity) {
            return Err(GhostError::AlreadyBound);
        }
        let index = self.free.pop_front().ok_or(GhostError::Full)?;
        self.slots[usize::from(index)] = Slot::Bound(entity);
        self.bound.insert(entity, index);
        Ok(GhostIndex(index))
    }

    /// Marks `entity` as despawning. Its index stays reserved until
    /// [`release_acked`](Self::release_acked); the entity itself may be bound
    /// again immediately, and will get a different index.
    pub fn begin_release(&mut self, entity: EntityRef) -> Result<GhostIndex, GhostError> {
        let index = self.bound.remove(&entity).ok_or(GhostError::NotBound)?;
        self.slots[usize::from(index)] = Slot::Releasing(entity);
        Ok(GhostIndex(index))
    }

    /// Frees an index after the client acknowledged its despawn.
    pub fn release_acked(&mut self, index: GhostIndex) -> Result<(), GhostError> {
        let slot = self
            .slots
            .get_mut(usize::from(index.0))
            .ok_or(GhostError::OutOfRange)?;
        match *slot {
            Slot::Releasing(_) => {
                *slot = Slot::Free;
                self.free.push_back(index.0);
                Ok(())
            }
            Slot::Free | Slot::Bound(_) => Err(GhostError::NotReleasing),
        }
    }

    /// The index currently bound to `entity`.
    pub fn index_of(&self, entity: EntityRef) -> Option<GhostIndex> {
        self.bound.get(&entity).copied().map(GhostIndex)
    }

    /// The entity currently bound to `index`, if the binding is live.
    pub fn entity_at(&self, index: GhostIndex) -> Option<EntityRef> {
        match self.slots.get(usize::from(index.0)) {
            Some(Slot::Bound(entity)) => Some(*entity),
            _ => None,
        }
    }
}

/// One live binding on the client.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Binding {
    /// The entity the index refers to.
    pub entity: EntityRef,
    /// First extended packet sequence whose state may use this binding.
    pub active_from: u64,
}

/// Client-side view of a connection's ghost indices.
#[derive(Debug, Clone)]
pub struct GhostTable {
    slots: Vec<Option<Binding>>,
}

impl GhostTable {
    /// Creates a table matching the capacity negotiated with the server.
    pub fn new(capacity: u16) -> Result<Self, GhostError> {
        if capacity == 0 {
            return Err(GhostError::InvalidCapacity);
        }
        Ok(Self {
            slots: vec![None; usize::from(capacity)],
        })
    }

    /// Applies a spawn record: `index` names `entity` for state carried in
    /// packets with extended sequence `active_from` or later.
    pub fn bind(
        &mut self,
        index: GhostIndex,
        entity: EntityRef,
        active_from: u64,
    ) -> Result<(), GhostError> {
        let slot = self
            .slots
            .get_mut(usize::from(index.0))
            .ok_or(GhostError::OutOfRange)?;
        if slot.is_some() {
            return Err(GhostError::AlreadyBound);
        }
        *slot = Some(Binding {
            entity,
            active_from,
        });
        Ok(())
    }

    /// Applies a despawn record and returns the entity that was bound.
    pub fn unbind(&mut self, index: GhostIndex) -> Result<EntityRef, GhostError> {
        let slot = self
            .slots
            .get_mut(usize::from(index.0))
            .ok_or(GhostError::OutOfRange)?;
        slot.take()
            .map(|binding| binding.entity)
            .ok_or(GhostError::NotBound)
    }

    /// Resolves state for `index` carried in the packet with extended sequence
    /// `packet_seq`. Returns `None` if the index is unbound or the packet
    /// predates the current binding.
    pub fn resolve(&self, index: GhostIndex, packet_seq: u64) -> Option<EntityRef> {
        let binding = (*self.slots.get(usize::from(index.0))?)?;
        (packet_seq >= binding.active_from).then_some(binding.entity)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ids::WorldSessionEpoch;

    fn entity(number: u64) -> EntityRef {
        EntityRef {
            session: WorldSessionEpoch(1),
            number,
        }
    }

    #[test]
    fn index_bits_match_capacity() {
        assert_eq!(index_bits(1), 1);
        assert_eq!(index_bits(2), 1);
        assert_eq!(index_bits(3), 2);
        assert_eq!(index_bits(1024), 10);
        assert_eq!(index_bits(1025), 11);
        assert_eq!(index_bits(2048), 11);
        assert_eq!(index_bits(u16::MAX), 16);
    }

    #[test]
    fn index_is_not_reused_until_despawn_is_acknowledged() {
        let mut allocator = GhostAllocator::new(1).unwrap();
        let a = entity(1);
        let b = entity(2);

        let index = allocator.bind(a).unwrap();
        assert_eq!(allocator.begin_release(a), Ok(index));
        assert_eq!(allocator.bind(b), Err(GhostError::Full));
        assert_eq!(allocator.entity_at(index), None);

        allocator.release_acked(index).unwrap();
        assert_eq!(allocator.bind(b), Ok(index));
        assert_eq!(allocator.entity_at(index), Some(b));
    }

    #[test]
    fn rebinding_a_releasing_entity_uses_a_new_index() {
        let mut allocator = GhostAllocator::new(4).unwrap();
        let a = entity(1);
        let first = allocator.bind(a).unwrap();
        allocator.begin_release(a).unwrap();
        let second = allocator.bind(a).unwrap();
        assert_ne!(first, second);
        assert_eq!(allocator.index_of(a), Some(second));
        assert_eq!(allocator.bound_count(), 1);
    }

    #[test]
    fn allocator_rejects_invalid_operations() {
        let mut allocator = GhostAllocator::new(2).unwrap();
        let a = entity(1);
        let index = allocator.bind(a).unwrap();
        assert_eq!(allocator.bind(a), Err(GhostError::AlreadyBound));
        assert_eq!(
            allocator.release_acked(index),
            Err(GhostError::NotReleasing)
        );
        assert_eq!(
            allocator.release_acked(GhostIndex(9)),
            Err(GhostError::OutOfRange)
        );
        assert_eq!(
            allocator.begin_release(entity(5)),
            Err(GhostError::NotBound)
        );
        assert_eq!(
            GhostAllocator::new(0).unwrap_err(),
            GhostError::InvalidCapacity
        );
    }

    #[test]
    fn delayed_state_does_not_resolve_to_new_binding() {
        let mut table = GhostTable::new(1).unwrap();
        let index = GhostIndex(0);
        table.bind(index, entity(1), 10).unwrap();
        assert_eq!(table.resolve(index, 12), Some(entity(1)));

        assert_eq!(table.unbind(index), Ok(entity(1)));
        table.bind(index, entity(2), 20).unwrap();

        // A packet sent for entity 1 (sequence 15) arrives late.
        assert_eq!(table.resolve(index, 15), None);
        assert_eq!(table.resolve(index, 20), Some(entity(2)));
    }

    #[test]
    fn index_codec_rejects_out_of_capacity_values() {
        let capacity = 1000;
        let bits = index_bits(capacity);
        let mut writer = BitWriter::new();
        GhostIndex(999).write(&mut writer, bits);
        writer.write_bits(1000, bits);
        let bytes = writer.finish();
        let mut reader = BitReader::new(&bytes);
        assert_eq!(
            GhostIndex::read(&mut reader, bits, capacity),
            Ok(GhostIndex(999))
        );
        assert_eq!(
            GhostIndex::read(&mut reader, bits, capacity),
            Err(DecodeError::InvalidValue)
        );
    }
}
