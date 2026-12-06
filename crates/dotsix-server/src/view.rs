//! Immutable tick views and the buffer pool that publishes them (DR-003).
//!
//! Seal publishes an `Arc<TickView>`. Parallel phases read it without locks;
//! `TickView` has no interior mutability, so they cannot write to it. The pool
//! recycles a buffer once every reader has dropped it, bringing it up to date
//! by copying only the slots and cells changed in the ticks it missed.

use std::collections::HashMap;
use std::sync::Arc;

use dotsix_protocol::ids::{AuthorityEpoch, ConnectionId, EntityRef};
use dotsix_protocol::msg::{EntityKind, MotionState};

use crate::world::{CellKey, Columns, GROUPS, Pins, Tick, World, grid_bytes};

/// The world as sealed at the end of one tick's Apply phase.
#[derive(Debug, Clone, Default)]
pub struct TickView {
    tick: Tick,
    cell_size: f32,
    columns: Columns,
    grid: HashMap<CellKey, Vec<u32>>,
    pins: Arc<Pins>,
}

impl TickView {
    /// The tick this view was sealed at.
    pub fn tick(&self) -> Tick {
        self.tick
    }

    /// Number of slots, live or free.
    pub fn slot_count(&self) -> usize {
        self.columns.len()
    }

    /// The entity in `slot`, if the slot is live.
    pub fn entity(&self, slot: u32) -> Option<EntityRef> {
        self.columns.entity.get(slot as usize).copied().flatten()
    }

    /// Entity class of a live slot.
    pub fn kind(&self, slot: u32) -> EntityKind {
        self.columns.kind[slot as usize]
    }

    /// Model of a live slot.
    pub fn model(&self, slot: u32) -> u32 {
        self.columns.model[slot as usize]
    }

    /// Accepted motion of a live slot.
    pub fn motion(&self, slot: u32) -> &MotionState {
        &self.columns.motion[slot as usize]
    }

    /// Tick each field group of a live slot last changed.
    pub fn changed(&self, slot: u32) -> [Tick; GROUPS] {
        self.columns.changed[slot as usize]
    }

    /// The producing client of a live slot, if any.
    pub fn producer(&self, slot: u32) -> Option<ConnectionId> {
        self.columns.producer[slot as usize]
    }

    /// The authority epoch of a live slot.
    pub fn epoch(&self, slot: u32) -> AuthorityEpoch {
        self.columns.epoch[slot as usize]
    }

    /// Entities `conn` is pinned to, with their slots as of the pin; check
    /// [`TickView::entity`] before use (section 8.4).
    pub fn pins(&self, conn: ConnectionId) -> &[(EntityRef, u32)] {
        self.pins.get(&conn).map_or(&[], Vec::as_slice)
    }

    /// Calls `visit` for every slot in the grid cells overlapping the square
    /// of half-width `radius` around `center`. Slots may be outside the
    /// radius itself; callers filter by distance.
    pub fn for_each_near(&self, center: [f32; 3], radius: f32, mut visit: impl FnMut(u32)) {
        let low = CellKey::of(
            [center[0] - radius, center[1] - radius, 0.0],
            self.cell_size,
        );
        let high = CellKey::of(
            [center[0] + radius, center[1] + radius, 0.0],
            self.cell_size,
        );
        for x in low.0..=high.0 {
            for y in low.1..=high.1 {
                if let Some(members) = self.grid.get(&CellKey(x, y)) {
                    members.iter().copied().for_each(&mut visit);
                }
            }
        }
    }

    /// Heap bytes reserved by this view.
    pub fn heap_bytes(&self) -> usize {
        self.columns.heap_bytes() + grid_bytes(&self.grid)
    }

    fn refresh_from(&mut self, world: &World) -> bool {
        self.cell_size = world.config().cell_size;
        let incremental = self.tick > 0
            && match world.changes_since(self.tick) {
                Some(sets) => {
                    for set in sets {
                        for &slot in &set.slots {
                            self.columns.copy_row(world.columns(), slot as usize);
                        }
                        for cell in &set.cells {
                            match world.grid().get(cell) {
                                Some(members) => {
                                    self.grid.entry(*cell).or_default().clone_from(members)
                                }
                                None => {
                                    self.grid.remove(cell);
                                }
                            }
                        }
                    }
                    true
                }
                None => false,
            };
        if !incremental {
            self.columns.copy_all(world.columns());
            self.grid.clone_from(world.grid());
        }
        self.pins = Arc::clone(world.pins());
        self.tick = world.tick();
        !incremental
    }
}

/// Counters for the view pool.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct ViewPoolStats {
    /// Views sealed.
    pub sealed: u64,
    /// Buffers allocated beyond the initial pool because every buffer was
    /// still held by a reader (an overrun, DR-003).
    pub extra_buffers: u64,
    /// Seals that copied the whole world because the dirty log no longer
    /// covered the buffer's missed ticks.
    pub full_copies: u64,
}

/// Recycles view buffers between the writer and the readers.
#[derive(Debug)]
pub struct ViewPool {
    buffers: Vec<Arc<TickView>>,
    stats: ViewPoolStats,
}

impl ViewPool {
    /// A pool that starts with `buffers` empty buffers (DR-003 uses three).
    pub fn new(buffers: usize) -> Self {
        Self {
            buffers: (0..buffers.max(1))
                .map(|_| Arc::new(TickView::default()))
                .collect(),
            stats: ViewPoolStats::default(),
        }
    }

    /// Counters so far.
    pub fn stats(&self) -> ViewPoolStats {
        self.stats
    }

    /// Heap bytes reserved by every buffer in the pool.
    pub fn heap_bytes(&self) -> usize {
        self.buffers.iter().map(|buffer| buffer.heap_bytes()).sum()
    }

    /// Phase 3: closes the world's tick and publishes it as a view.
    pub fn seal(&mut self, world: &mut World) -> Arc<TickView> {
        world.close_tick();
        // Prefer the free buffer that missed the fewest ticks.
        let free = self
            .buffers
            .iter()
            .enumerate()
            .filter(|(_, buffer)| Arc::strong_count(buffer) == 1 && Arc::weak_count(buffer) == 0)
            .max_by_key(|(_, buffer)| buffer.tick)
            .map(|(index, _)| index);
        let index = free.unwrap_or_else(|| {
            self.stats.extra_buffers += 1;
            self.buffers.push(Arc::new(TickView::default()));
            self.buffers.len() - 1
        });
        let buffer = Arc::get_mut(&mut self.buffers[index])
            .expect("only the pool can clone a buffer, and it holds the only reference");
        if buffer.refresh_from(world) {
            self.stats.full_copies += 1;
        }
        self.stats.sealed += 1;
        Arc::clone(&self.buffers[index])
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::world::{REST, WorldConfig};
    use dotsix_protocol::ids::WorldSessionEpoch;

    fn at(x: f32, y: f32) -> MotionState {
        MotionState {
            position: [x, y, 0.0],
            ..REST
        }
    }

    fn assert_matches_world(view: &TickView, world: &World) {
        assert_eq!(view.tick(), world.tick());
        assert_eq!(view.columns.entity, world.columns().entity);
        for slot in 0..world.columns().len() {
            if world.columns().entity[slot].is_some() {
                assert_eq!(view.columns.motion[slot], world.columns().motion[slot]);
                assert_eq!(view.columns.changed[slot], world.columns().changed[slot]);
            }
        }
        for (cell, members) in world.grid() {
            let mut a = members.clone();
            let mut b = view.grid.get(cell).cloned().unwrap_or_default();
            a.sort_unstable();
            b.sort_unstable();
            assert_eq!(a, b, "cell {cell:?}");
        }
    }

    #[test]
    fn recycled_views_match_the_world_while_readers_hold_old_ones() {
        let mut world = World::new(WorldConfig::provisional(WorldSessionEpoch(1)));
        let mut pool = ViewPool::new(3);
        let mut entities = Vec::new();
        let mut held = Vec::new();
        for tick in 0..200u32 {
            world.begin_tick();
            if tick % 3 == 0 {
                let x = (tick % 50) as f32 * 30.0;
                entities.push(world.spawn(EntityKind::Ped, 1, at(x, 0.0), None).unwrap());
            }
            if tick % 7 == 0 && entities.len() > 2 {
                world.destroy(entities.remove(1));
            }
            for (i, &entity) in entities.iter().enumerate() {
                if (tick as usize + i).is_multiple_of(4) {
                    world.move_entity(entity, at(i as f32 * 7.0, tick as f32 * 2.0));
                }
            }
            let view = pool.seal(&mut world);
            assert_matches_world(&view, &world);
            // Readers keep up to two old views, as overlapping phases do.
            held.push(view);
            if held.len() > 2 {
                held.remove(0);
            }
        }
        let stats = pool.stats();
        assert_eq!(stats.sealed, 200);
        assert_eq!(stats.extra_buffers, 0);
        // Only the very first seal of each buffer copies everything.
        assert_eq!(stats.full_copies, 3);
    }

    #[test]
    fn pool_grows_when_every_buffer_is_held() {
        let mut world = World::new(WorldConfig::provisional(WorldSessionEpoch(1)));
        let mut pool = ViewPool::new(3);
        let mut held = Vec::new();
        for _ in 0..5 {
            world.begin_tick();
            held.push(pool.seal(&mut world));
        }
        assert_eq!(pool.stats().extra_buffers, 2);
        drop(held);
        // A buffer that missed more ticks than the log covers is copied whole.
        for _ in 0..20 {
            world.begin_tick();
            world.close_tick();
        }
        world.begin_tick();
        let before = pool.stats().full_copies;
        let view = pool.seal(&mut world);
        assert_matches_world(&view, &world);
        assert_eq!(pool.stats().full_copies, before + 1);
    }

    #[test]
    fn near_query_visits_overlapping_cells() {
        let mut world = World::new(WorldConfig::provisional(WorldSessionEpoch(1)));
        world.begin_tick();
        let near = world
            .spawn(EntityKind::Ped, 1, at(100.0, 100.0), None)
            .unwrap();
        world
            .spawn(EntityKind::Ped, 1, at(1_000.0, 0.0), None)
            .unwrap();
        let mut pool = ViewPool::new(3);
        let view = pool.seal(&mut world);
        let mut seen = Vec::new();
        view.for_each_near([0.0, 0.0, 0.0], 150.0, |slot| seen.push(view.entity(slot)));
        assert_eq!(seen, vec![Some(near)]);
    }
}
