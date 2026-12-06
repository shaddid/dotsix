//! Script command buffers and a synthetic resource for the skeleton (phase 4).
//!
//! Real resources will be Luau VMs (DR-002). Until then, [`NpcWorkload`]
//! stands in for one: it reads a sealed view and emits a command buffer that
//! moves, creates, and destroys server-controlled entities, which the writer
//! applies at its next Apply in source-tick order (DR-003).

use dotsix_protocol::ids::{ConnectionId, EntityRef};
use dotsix_protocol::msg::{EntityKind, MotionState};

use crate::view::TickView;
use crate::world::Tick;

/// One write requested by a script.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Command {
    /// Set a server-controlled entity's motion.
    Move {
        /// The entity.
        entity: EntityRef,
        /// Its new motion.
        motion: MotionState,
    },
    /// Create a server-controlled entity.
    Spawn {
        /// Entity class.
        kind: EntityKind,
        /// Model identifier.
        model: u32,
        /// Initial motion.
        motion: MotionState,
    },
    /// Destroy an entity; applied last in Apply (DR-003).
    Destroy {
        /// The entity.
        entity: EntityRef,
    },
    /// Declare that a client interacts with an entity, so it stays fully
    /// replicated to that client at any distance (section 8.4).
    Pin {
        /// The client.
        conn: ConnectionId,
        /// The entity.
        entity: EntityRef,
    },
    /// End a pin.
    Unpin {
        /// The client.
        conn: ConnectionId,
        /// The entity.
        entity: EntityRef,
    },
}

/// The commands one resource produced from one view.
#[derive(Debug, Clone, PartialEq)]
pub struct CommandBuffer {
    /// The tick of the view the resource read.
    pub source_tick: Tick,
    /// The resource, in load order.
    pub resource: u32,
    /// Commands in the order the resource issued them.
    pub commands: Vec<Command>,
}

/// Small seeded generator (SplitMix64).
#[derive(Debug, Clone)]
pub struct Rng(u64);

impl Rng {
    /// A generator from `seed`.
    pub fn new(seed: u64) -> Self {
        Self(seed)
    }

    /// Next 64 random bits.
    pub fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// Uniform in `[0, 1)`.
    pub fn unit(&mut self) -> f32 {
        (self.next_u64() >> 40) as f32 / (1u64 << 24) as f32
    }

    /// Uniform in `[-1, 1)`.
    pub fn signed(&mut self) -> f32 {
        self.unit() * 2.0 - 1.0
    }

    /// Uniform in `0..n`; `n` must be positive.
    pub fn below(&mut self, n: usize) -> usize {
        (self.next_u64() % n as u64) as usize
    }
}

/// A rotation about the vertical axis by `yaw` radians, as `[x, y, z, w]`.
pub fn yaw_rotation(yaw: f32) -> [f32; 4] {
    let half = yaw * 0.5;
    [0.0, 0.0, half.sin(), half.cos()]
}

/// Parameters of the synthetic resource.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct NpcWorkloadConfig {
    /// Server-controlled entities moved per tick.
    pub moves_per_tick: usize,
    /// Probability per tick of destroying one entity and creating another.
    pub churn_per_tick: f32,
    /// Entities stay within `|x|, |y| <= half_extent`.
    pub half_extent: f32,
    /// Generator seed.
    pub seed: u64,
}

/// The synthetic resource.
#[derive(Debug, Clone)]
pub struct NpcWorkload {
    config: NpcWorkloadConfig,
    rng: Rng,
}

impl NpcWorkload {
    /// A resource with the given parameters.
    pub fn new(config: NpcWorkloadConfig) -> Self {
        Self {
            rng: Rng::new(config.seed),
            config,
        }
    }

    /// Reads `view` and appends this tick's commands to `out`.
    pub fn run(&mut self, view: &TickView, out: &mut Vec<Command>) {
        let slots = view.slot_count();
        if slots == 0 {
            return;
        }
        let extent = self.config.half_extent;
        for _ in 0..self.config.moves_per_tick {
            let slot = self.rng.below(slots) as u32;
            let Some(entity) = view.entity(slot) else {
                continue;
            };
            if view.producer(slot).is_some() {
                continue;
            }
            let mut motion = *view.motion(slot);
            if self.rng.unit() < 0.1 {
                let yaw = self.rng.signed() * core::f32::consts::PI;
                let speed = 1.5 + self.rng.unit() * 6.0;
                motion.velocity = [yaw.cos() * speed, yaw.sin() * speed, 0.0];
                motion.rotation = yaw_rotation(yaw);
            }
            for axis in 0..2 {
                motion.position[axis] += motion.velocity[axis] * 0.1;
                if motion.position[axis].abs() > extent {
                    motion.position[axis] = motion.position[axis].clamp(-extent, extent);
                    motion.velocity[axis] = -motion.velocity[axis];
                }
            }
            out.push(Command::Move { entity, motion });
        }
        if self.rng.unit() < self.config.churn_per_tick {
            let slot = self.rng.below(slots) as u32;
            if let Some(entity) = view.entity(slot)
                && view.producer(slot).is_none()
            {
                out.push(Command::Destroy { entity });
                let yaw = self.rng.signed() * core::f32::consts::PI;
                out.push(Command::Spawn {
                    kind: EntityKind::Ped,
                    model: 1,
                    motion: MotionState {
                        position: [self.rng.signed() * extent, self.rng.signed() * extent, 0.0],
                        rotation: yaw_rotation(yaw),
                        velocity: [0.0; 3],
                    },
                });
            }
        }
    }
}
