//! The world writer's authoritative state (plan sections 4.1 and 4.2, DR-003).
//!
//! Only the world writer thread owns a [`World`]. It applies proposals and
//! commands in phase 2 and records which slots and grid cells each tick
//! changed, so phase 3 can bring a recycled [`TickView`](crate::view::TickView)
//! up to date by copying only those.

use core::fmt;
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;

use dotsix_protocol::ids::{
    AuthorityEpoch, AuthorityFence, AuthorityRejection, ConnectionId, EntityAllocator, EntityRef,
    IdExhausted, WorldSessionEpoch,
};
use dotsix_protocol::msg::{EntityKind, MotionState};

/// A world tick number. Tick 0 is the state before the first tick.
pub type Tick = u64;

/// Field groups that carry their own last-changed tick (DR-003).
pub const GROUPS: usize = 3;
/// Index of the position group.
pub const GROUP_POSITION: usize = 0;
/// Index of the rotation group.
pub const GROUP_ROTATION: usize = 1;
/// Index of the velocity group.
pub const GROUP_VELOCITY: usize = 2;

/// A motion state at the origin, at rest, with identity rotation.
pub const REST: MotionState = MotionState {
    position: [0.0; 3],
    rotation: [0.0, 0.0, 0.0, 1.0],
    velocity: [0.0; 3],
};

/// Most entities one client can have pinned at once (section 8.4): enough
/// for a full bus, a convoy, or a squad and its targets.
pub const MAX_PINS: usize = 128;

/// Entities each client interacts with, as gameplay declared them, with
/// their slots; an entity keeps its slot for life.
pub type Pins = HashMap<ConnectionId, Vec<(EntityRef, u32)>>;

/// Why a pin was not added.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PinError {
    /// The entity does not exist.
    UnknownEntity,
    /// The client already has [`MAX_PINS`] pins.
    Full,
}

/// A cell of the horizontal spatial grid.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct CellKey(pub i32, pub i32);

impl CellKey {
    /// The cell containing `position`.
    pub fn of(position: [f32; 3], cell_size: f32) -> Self {
        Self(
            (position[0] / cell_size).floor() as i32,
            (position[1] / cell_size).floor() as i32,
        )
    }
}

/// World parameters.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct WorldConfig {
    /// World session for entity references.
    pub session: WorldSessionEpoch,
    /// Grid cell edge in meters.
    pub cell_size: f32,
    /// Accepted positions have `|x|` and `|y|` at most this.
    pub horizontal_limit: f32,
    /// Accepted positions have `z` within this range.
    pub vertical_limits: (f32, f32),
    /// Ticks of dirty sets kept for refreshing recycled views.
    pub dirty_log_ticks: usize,
}

impl WorldConfig {
    /// Limits that fit [`WireConfig::provisional`](dotsix_protocol::msg::WireConfig::provisional).
    pub fn provisional(session: WorldSessionEpoch) -> Self {
        Self {
            session,
            cell_size: 128.0,
            horizontal_limit: 8_000.0,
            vertical_limits: (-500.0, 500.0),
            dirty_log_ticks: 8,
        }
    }
}

/// Component columns indexed by dense slot (section 4.2). A slot whose
/// `entity` is `None` is free; its other values are meaningless.
#[derive(Debug, Clone, Default)]
pub struct Columns {
    /// The entity in each slot.
    pub entity: Vec<Option<EntityRef>>,
    /// Entity class.
    pub kind: Vec<EntityKind>,
    /// Model identifier.
    pub model: Vec<u32>,
    /// Accepted motion state.
    pub motion: Vec<MotionState>,
    /// Tick each field group last changed; set to the spawn tick at creation.
    pub changed: Vec<[Tick; GROUPS]>,
    /// The client producing the entity's simulation, if any.
    pub producer: Vec<Option<ConnectionId>>,
    /// The current authority epoch.
    pub epoch: Vec<AuthorityEpoch>,
}

impl Columns {
    /// Number of slots.
    pub fn len(&self) -> usize {
        self.entity.len()
    }

    /// Whether there are no slots.
    pub fn is_empty(&self) -> bool {
        self.entity.is_empty()
    }

    fn grow_to(&mut self, len: usize) {
        if self.len() >= len {
            return;
        }
        self.entity.resize(len, None);
        self.kind.resize(len, EntityKind::Object);
        self.model.resize(len, 0);
        self.motion.resize(len, REST);
        self.changed.resize(len, [0; GROUPS]);
        self.producer.resize(len, None);
        self.epoch.resize(len, AuthorityEpoch::default());
    }

    /// Heap bytes reserved by the columns.
    pub fn heap_bytes(&self) -> usize {
        use crate::memory::vec_bytes;
        vec_bytes(&self.entity)
            + vec_bytes(&self.kind)
            + vec_bytes(&self.model)
            + vec_bytes(&self.motion)
            + vec_bytes(&self.changed)
            + vec_bytes(&self.producer)
            + vec_bytes(&self.epoch)
    }

    /// Copies one slot from `from`, growing if needed.
    pub fn copy_row(&mut self, from: &Self, slot: usize) {
        self.grow_to(slot + 1);
        self.entity[slot] = from.entity[slot];
        self.kind[slot] = from.kind[slot];
        self.model[slot] = from.model[slot];
        self.motion[slot] = from.motion[slot];
        self.changed[slot] = from.changed[slot];
        self.producer[slot] = from.producer[slot];
        self.epoch[slot] = from.epoch[slot];
    }

    /// Makes `self` equal to `from`, reusing allocations.
    pub fn copy_all(&mut self, from: &Self) {
        self.entity.clone_from(&from.entity);
        self.kind.clone_from(&from.kind);
        self.model.clone_from(&from.model);
        self.motion.clone_from(&from.motion);
        self.changed.clone_from(&from.changed);
        self.producer.clone_from(&from.producer);
        self.epoch.clone_from(&from.epoch);
    }
}

/// What one tick changed.
#[derive(Debug, Default)]
pub struct DirtySet {
    /// The tick.
    pub tick: Tick,
    /// Slots whose row changed, sorted and without duplicates.
    pub slots: Vec<u32>,
    /// Grid cells whose membership changed, sorted and without duplicates.
    pub cells: Vec<CellKey>,
}

/// Why a client's motion report was not applied.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReportRejection {
    /// The entity no longer exists.
    UnknownEntity,
    /// The authority fence refused the report.
    Authority(AuthorityRejection),
    /// A newer report from the same producer was already accepted.
    OutOfOrder,
    /// The motion is outside the world limits or not finite.
    OutOfBounds,
}

impl fmt::Display for ReportRejection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnknownEntity => f.write_str("entity no longer exists"),
            Self::Authority(rejection) => write!(f, "authority: {rejection}"),
            Self::OutOfOrder => f.write_str("older than an accepted report"),
            Self::OutOfBounds => f.write_str("motion outside world limits"),
        }
    }
}

impl std::error::Error for ReportRejection {}

/// Why an entity could not be created.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SpawnError {
    /// The initial motion is outside the world limits or not finite.
    OutOfBounds,
    /// Entity numbers or authority epochs ran out.
    Exhausted,
}

impl From<IdExhausted> for SpawnError {
    fn from(_: IdExhausted) -> Self {
        Self::Exhausted
    }
}

/// The authoritative world, owned by the world writer.
#[derive(Debug)]
pub struct World {
    config: WorldConfig,
    tick: Tick,
    allocator: EntityAllocator,
    columns: Columns,
    cell: Vec<CellKey>,
    fences: Vec<AuthorityFence>,
    last_report: Vec<u64>,
    free: Vec<u32>,
    index: HashMap<EntityRef, u32>,
    grid: HashMap<CellKey, Vec<u32>>,
    dirty_slots: Vec<u32>,
    dirty_cells: Vec<CellKey>,
    log: VecDeque<DirtySet>,
    live: usize,
    /// Shared with sealed views; changes copy it only while a view holds it.
    pins: Arc<Pins>,
}

impl World {
    /// An empty world at tick 0.
    pub fn new(config: WorldConfig) -> Self {
        Self {
            config,
            tick: 0,
            allocator: EntityAllocator::new(config.session),
            columns: Columns::default(),
            cell: Vec::new(),
            fences: Vec::new(),
            last_report: Vec::new(),
            free: Vec::new(),
            index: HashMap::new(),
            grid: HashMap::new(),
            dirty_slots: Vec::new(),
            dirty_cells: Vec::new(),
            log: VecDeque::with_capacity(config.dirty_log_ticks + 1),
            live: 0,
            pins: Arc::default(),
        }
    }

    /// The world's configuration.
    pub fn config(&self) -> &WorldConfig {
        &self.config
    }

    /// The current tick.
    pub fn tick(&self) -> Tick {
        self.tick
    }

    /// Number of live entities.
    pub fn live_count(&self) -> usize {
        self.live
    }

    /// Starts the next tick and returns its number.
    pub fn begin_tick(&mut self) -> Tick {
        self.tick += 1;
        self.tick
    }

    /// The slot holding `entity`, if it is alive.
    pub fn slot_of(&self, entity: EntityRef) -> Option<u32> {
        self.index.get(&entity).copied()
    }

    /// Whether `motion` is finite and inside the world limits.
    pub fn accepts(&self, motion: &MotionState) -> bool {
        let finite = motion
            .position
            .iter()
            .chain(&motion.rotation)
            .chain(&motion.velocity)
            .all(|value| value.is_finite());
        let [x, y, z] = motion.position;
        let limit = self.config.horizontal_limit;
        let (low, high) = self.config.vertical_limits;
        let rotation_length = motion.rotation.iter().map(|c| c * c).sum::<f32>();
        finite
            && x.abs() <= limit
            && y.abs() <= limit
            && (low..=high).contains(&z)
            && rotation_length > 1e-6
    }

    /// Creates an entity. With a `producer`, authority is granted to that
    /// client at the entity's first epoch.
    pub fn spawn(
        &mut self,
        kind: EntityKind,
        model: u32,
        motion: MotionState,
        producer: Option<ConnectionId>,
    ) -> Result<EntityRef, SpawnError> {
        if !self.accepts(&motion) {
            return Err(SpawnError::OutOfBounds);
        }
        let entity = self.allocator.allocate()?;
        let slot = match self.free.pop() {
            Some(slot) => slot,
            None => {
                let slot = self.columns.len() as u32;
                let len = slot as usize + 1;
                self.columns.grow_to(len);
                self.cell.resize(len, CellKey(0, 0));
                self.fences.resize(len, AuthorityFence::new());
                self.last_report.resize(len, 0);
                slot
            }
        };
        let index = slot as usize;
        let mut fence = AuthorityFence::new();
        let epoch = fence.grant(producer)?;
        self.fences[index] = fence;
        self.last_report[index] = 0;
        let columns = &mut self.columns;
        columns.entity[index] = Some(entity);
        columns.kind[index] = kind;
        columns.model[index] = model;
        columns.motion[index] = motion;
        columns.changed[index] = [self.tick; GROUPS];
        columns.producer[index] = producer;
        columns.epoch[index] = epoch;
        let cell = CellKey::of(motion.position, self.config.cell_size);
        self.cell[index] = cell;
        self.grid.entry(cell).or_default().push(slot);
        self.dirty_cells.push(cell);
        self.dirty_slots.push(slot);
        self.index.insert(entity, slot);
        self.live += 1;
        Ok(entity)
    }

    /// Destroys `entity`. Returns false if it was already gone.
    pub fn destroy(&mut self, entity: EntityRef) -> bool {
        let Some(slot) = self.index.remove(&entity) else {
            return false;
        };
        let index = slot as usize;
        let cell = self.cell[index];
        self.remove_from_cell(cell, slot);
        self.columns.entity[index] = None;
        self.columns.producer[index] = None;
        if self
            .pins
            .values()
            .any(|pins| pins.iter().any(|&(pinned, _)| pinned == entity))
        {
            for pins in Arc::make_mut(&mut self.pins).values_mut() {
                pins.retain(|&(pinned, _)| pinned != entity);
            }
            Arc::make_mut(&mut self.pins).retain(|_, pins| !pins.is_empty());
        }
        self.dirty_slots.push(slot);
        self.free.push(slot);
        self.live -= 1;
        true
    }

    fn remove_from_cell(&mut self, cell: CellKey, slot: u32) {
        if let Some(members) = self.grid.get_mut(&cell)
            && let Some(position) = members.iter().position(|&member| member == slot)
        {
            members.swap_remove(position);
        }
        self.dirty_cells.push(cell);
    }

    fn set_motion(&mut self, slot: u32, motion: MotionState) {
        let index = slot as usize;
        let old = self.columns.motion[index];
        let changed = &mut self.columns.changed[index];
        let mut any = false;
        if old.position != motion.position {
            changed[GROUP_POSITION] = self.tick;
            any = true;
        }
        if old.rotation != motion.rotation {
            changed[GROUP_ROTATION] = self.tick;
            any = true;
        }
        if old.velocity != motion.velocity {
            changed[GROUP_VELOCITY] = self.tick;
            any = true;
        }
        if !any {
            return;
        }
        self.columns.motion[index] = motion;
        self.dirty_slots.push(slot);
        let cell = CellKey::of(motion.position, self.config.cell_size);
        if cell != self.cell[index] {
            let old_cell = self.cell[index];
            self.remove_from_cell(old_cell, slot);
            self.cell[index] = cell;
            self.grid.entry(cell).or_default().push(slot);
            self.dirty_cells.push(cell);
        }
    }

    /// Moves a server-controlled entity, as a script command does. Returns
    /// false if the entity is gone or the motion is outside the world.
    pub fn move_entity(&mut self, entity: EntityRef, motion: MotionState) -> bool {
        match self.slot_of(entity) {
            Some(slot) if self.accepts(&motion) => {
                self.set_motion(slot, motion);
                true
            }
            _ => false,
        }
    }

    /// Applies a controlling client's report after the authority fence and
    /// ordering checks. `seq` is the report's extended client sequence.
    pub fn accept_report(
        &mut self,
        entity: EntityRef,
        sender: ConnectionId,
        epoch: AuthorityEpoch,
        seq: u64,
        motion: MotionState,
    ) -> Result<(), ReportRejection> {
        let slot = self.slot_of(entity).ok_or(ReportRejection::UnknownEntity)?;
        let index = slot as usize;
        self.fences[index]
            .check(epoch, sender)
            .map_err(ReportRejection::Authority)?;
        if seq <= self.last_report[index] {
            return Err(ReportRejection::OutOfOrder);
        }
        if !self.accepts(&motion) {
            return Err(ReportRejection::OutOfBounds);
        }
        self.last_report[index] = seq;
        self.set_motion(slot, motion);
        Ok(())
    }

    /// Declares that `conn` interacts with `entity` (an occupant, attacker,
    /// or mission target, for example), so it stays fully replicated to that
    /// client at any distance (section 8.4). Pinning twice is harmless; pins
    /// end with [`World::unpin`] or when the entity is destroyed.
    pub fn pin(&mut self, conn: ConnectionId, entity: EntityRef) -> Result<(), PinError> {
        let slot = self.slot_of(entity).ok_or(PinError::UnknownEntity)?;
        let current = self.pins.get(&conn).map_or(&[][..], Vec::as_slice);
        if current.iter().any(|&(pinned, _)| pinned == entity) {
            return Ok(());
        }
        if current.len() >= MAX_PINS {
            return Err(PinError::Full);
        }
        Arc::make_mut(&mut self.pins)
            .entry(conn)
            .or_default()
            .push((entity, slot));
        Ok(())
    }

    /// Ends a pin. Returns false if there was none.
    pub fn unpin(&mut self, conn: ConnectionId, entity: EntityRef) -> bool {
        let pinned = self
            .pins
            .get(&conn)
            .is_some_and(|pins| pins.iter().any(|&(pinned, _)| pinned == entity));
        if pinned {
            let pins = Arc::make_mut(&mut self.pins);
            if let Some(list) = pins.get_mut(&conn) {
                list.retain(|&(other, _)| other != entity);
                if list.is_empty() {
                    pins.remove(&conn);
                }
            }
        }
        pinned
    }

    /// Every client's pins.
    pub fn pins(&self) -> &Arc<Pins> {
        &self.pins
    }

    /// Ends the current tick's change recording and moves its dirty sets into
    /// the log. Called by Seal.
    pub fn close_tick(&mut self) {
        let mut set = if self.log.len() >= self.config.dirty_log_ticks {
            self.log.pop_front().unwrap_or_default()
        } else {
            DirtySet::default()
        };
        set.tick = self.tick;
        set.slots.clear();
        set.cells.clear();
        set.slots.append(&mut self.dirty_slots);
        set.cells.append(&mut self.dirty_cells);
        set.slots.sort_unstable();
        set.slots.dedup();
        set.cells.sort_unstable();
        set.cells.dedup();
        self.log.push_back(set);
    }

    /// The dirty sets of every tick after `tick`, if the log still covers all
    /// of them.
    pub fn changes_since(&self, tick: Tick) -> Option<impl Iterator<Item = &DirtySet>> {
        let oldest = self.log.front()?.tick;
        if tick + 1 < oldest {
            return None;
        }
        Some(self.log.iter().filter(move |set| set.tick > tick))
    }

    /// Heap bytes reserved by the world, estimated from capacities.
    pub fn heap_bytes(&self) -> usize {
        use crate::memory::{deque_bytes, map_bytes, vec_bytes};
        self.columns.heap_bytes()
            + vec_bytes(&self.cell)
            + vec_bytes(&self.fences)
            + vec_bytes(&self.last_report)
            + vec_bytes(&self.free)
            + map_bytes(&self.index)
            + grid_bytes(&self.grid)
            + vec_bytes(&self.dirty_slots)
            + vec_bytes(&self.dirty_cells)
            + deque_bytes(&self.log)
            + map_bytes(&self.pins)
            + self.pins.values().map(vec_bytes).sum::<usize>()
            + self
                .log
                .iter()
                .map(|set| vec_bytes(&set.slots) + vec_bytes(&set.cells))
                .sum::<usize>()
    }

    /// The component columns.
    pub fn columns(&self) -> &Columns {
        &self.columns
    }

    /// Slots in each grid cell.
    pub fn grid(&self) -> &HashMap<CellKey, Vec<u32>> {
        &self.grid
    }
}

/// Heap bytes reserved by a spatial grid.
pub fn grid_bytes(grid: &HashMap<CellKey, Vec<u32>>) -> usize {
    crate::memory::map_bytes(grid) + grid.values().map(crate::memory::vec_bytes).sum::<usize>()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn world() -> World {
        World::new(WorldConfig::provisional(WorldSessionEpoch(1)))
    }

    fn at(x: f32, y: f32) -> MotionState {
        MotionState {
            position: [x, y, 0.0],
            ..REST
        }
    }

    #[test]
    fn changed_ticks_follow_field_groups() {
        let mut world = world();
        world.begin_tick();
        let entity = world.spawn(EntityKind::Ped, 1, at(0.0, 0.0), None).unwrap();
        let slot = world.slot_of(entity).unwrap() as usize;
        assert_eq!(world.columns().changed[slot], [1; GROUPS]);

        world.begin_tick();
        let mut moved = at(5.0, 0.0);
        assert!(world.move_entity(entity, moved));
        assert_eq!(world.columns().changed[slot], [2, 1, 1]);

        world.begin_tick();
        moved.velocity = [1.0, 0.0, 0.0];
        assert!(world.move_entity(entity, moved));
        assert_eq!(world.columns().changed[slot], [2, 1, 3]);

        // An identical motion changes nothing and marks nothing dirty.
        world.close_tick();
        world.begin_tick();
        assert!(world.move_entity(entity, moved));
        world.close_tick();
        assert!(
            world
                .changes_since(3)
                .unwrap()
                .all(|set| set.slots.is_empty())
        );
    }

    #[test]
    fn grid_tracks_cell_changes() {
        let mut world = world();
        world.begin_tick();
        let entity = world
            .spawn(EntityKind::Ped, 1, at(10.0, 10.0), None)
            .unwrap();
        world.close_tick();
        assert_eq!(world.grid()[&CellKey(0, 0)], vec![0]);

        world.begin_tick();
        world.move_entity(entity, at(200.0, -10.0));
        world.close_tick();
        assert!(world.grid()[&CellKey(0, 0)].is_empty());
        assert_eq!(world.grid()[&CellKey(1, -1)], vec![0]);
        let set = world.changes_since(1).unwrap().next().unwrap();
        assert_eq!(set.cells, vec![CellKey(0, 0), CellKey(1, -1)]);
        assert_eq!(set.slots, vec![0]);
    }

    #[test]
    fn destroyed_slots_are_reused_with_new_entities() {
        let mut world = world();
        world.begin_tick();
        let first = world.spawn(EntityKind::Ped, 1, at(0.0, 0.0), None).unwrap();
        assert!(world.destroy(first));
        assert!(!world.destroy(first));
        let second = world.spawn(EntityKind::Ped, 1, at(0.0, 0.0), None).unwrap();
        assert_ne!(first, second);
        assert_eq!(world.slot_of(second), Some(0));
        assert_eq!(world.slot_of(first), None);
        assert_eq!(world.live_count(), 1);
        assert!(!world.move_entity(first, at(1.0, 1.0)));
    }

    #[test]
    fn reports_pass_the_fence_in_order() {
        let mut world = world();
        world.begin_tick();
        let owner = ConnectionId(3);
        let entity = world
            .spawn(EntityKind::Ped, 1, at(0.0, 0.0), Some(owner))
            .unwrap();
        let slot = world.slot_of(entity).unwrap() as usize;
        let epoch = world.columns().epoch[slot];

        assert_eq!(
            world.accept_report(entity, owner, epoch, 5, at(1.0, 0.0)),
            Ok(())
        );
        assert_eq!(
            world.accept_report(entity, owner, epoch, 4, at(2.0, 0.0)),
            Err(ReportRejection::OutOfOrder)
        );
        assert_eq!(
            world.accept_report(entity, ConnectionId(4), epoch, 6, at(2.0, 0.0)),
            Err(ReportRejection::Authority(AuthorityRejection::NotProducer))
        );
        assert_eq!(
            world.accept_report(entity, owner, AuthorityEpoch(epoch.0 + 1), 6, at(2.0, 0.0)),
            Err(ReportRejection::Authority(AuthorityRejection::UnknownEpoch))
        );
        assert_eq!(
            world.accept_report(entity, owner, epoch, 6, at(9_000.0, 0.0)),
            Err(ReportRejection::OutOfBounds)
        );
        assert_eq!(world.columns().motion[slot].position, [1.0, 0.0, 0.0]);
    }

    #[test]
    fn dirty_log_reports_missing_coverage() {
        let mut world = world();
        for _ in 0..20 {
            world.begin_tick();
            world.close_tick();
        }
        assert_eq!(world.changes_since(12).unwrap().count(), 8);
        assert!(world.changes_since(11).is_none());
        assert_eq!(world.changes_since(20).unwrap().count(), 0);
    }

    #[test]
    fn pins_are_bounded_and_end_with_their_entity() {
        let mut world = World::new(WorldConfig::provisional(WorldSessionEpoch(1)));
        world.begin_tick();
        let conn = ConnectionId(7);
        let entities: Vec<EntityRef> = (0..=MAX_PINS)
            .map(|i| {
                let motion = MotionState {
                    position: [i as f32, 0.0, 0.0],
                    ..REST
                };
                world.spawn(EntityKind::Ped, 1, motion, None).unwrap()
            })
            .collect();
        for &entity in &entities[..MAX_PINS] {
            world.pin(conn, entity).unwrap();
        }
        // Pinning again is harmless; one more is refused.
        world.pin(conn, entities[0]).unwrap();
        assert_eq!(world.pin(conn, entities[MAX_PINS]), Err(PinError::Full));
        assert_eq!(world.pins()[&conn].len(), MAX_PINS);

        // A view keeps the pins it was sealed with.
        let held = Arc::clone(world.pins());
        assert!(world.destroy(entities[1]));
        assert!(world.unpin(conn, entities[2]));
        assert!(!world.unpin(conn, entities[2]));
        assert_eq!(world.pins()[&conn].len(), MAX_PINS - 2);
        assert_eq!(held[&conn].len(), MAX_PINS);
        world.pin(conn, entities[MAX_PINS]).unwrap();
        assert_eq!(world.pin(conn, entities[1]), Err(PinError::UnknownEntity));

        for &entity in &entities {
            world.unpin(conn, entity);
        }
        assert!(world.pins().is_empty());
    }
}
