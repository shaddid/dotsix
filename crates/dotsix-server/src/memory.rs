//! Heap use per structure (section 10.1: framework memory is reported per
//! structure). Figures are estimated from container capacities, so they
//! count reserved space, not allocator overhead.

use std::collections::{HashMap, HashSet, VecDeque};
use std::mem::size_of;

/// Bytes reserved by a vector.
pub fn vec_bytes<T>(items: &Vec<T>) -> usize {
    items.capacity() * size_of::<T>()
}

/// Bytes reserved by a double-ended queue.
pub fn deque_bytes<T>(items: &VecDeque<T>) -> usize {
    items.capacity() * size_of::<T>()
}

/// Bytes reserved by a hash map: one entry plus one control byte per bucket.
pub fn map_bytes<K, V>(map: &HashMap<K, V>) -> usize {
    map.capacity() * (size_of::<(K, V)>() + 1)
}

/// Bytes reserved by a hash set.
pub fn set_bytes<K>(set: &HashSet<K>) -> usize {
    set.capacity() * (size_of::<K>() + 1)
}

/// Heap use of the server's main structures at shutdown.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct MemoryReport {
    /// All per-client replication state.
    pub clients: usize,
    /// The largest single client's replication state.
    pub largest_client: usize,
    /// The authoritative world.
    pub world: usize,
    /// Every tick-view buffer in the pool.
    pub views: usize,
    /// The shared encoding cache.
    pub encode_cache: usize,
    /// Recycled outbound buffers waiting for reuse.
    pub spare_buffers: usize,
}

impl MemoryReport {
    /// Everything counted.
    pub fn total(&self) -> usize {
        self.clients + self.world + self.views + self.encode_cache + self.spare_buffers
    }
}
