//! dotsix server core: the tick pipeline skeleton of plan section 4.1, built
//! as DR-003 records.
//!
//! - [`world`]: the world writer's authoritative state and dirty tracking
//! - [`view`]: immutable tick views and the three-buffer pool
//! - [`replication`]: per-client relevance and encoding (phases 5 and 6)
//! - [`script`]: script command buffers and a synthetic resource (phase 4)
//! - [`pipeline`]: threads, queues, pacing, and the loopback transport
//! - [`metrics`]: fixed-size histograms for per-phase timings

pub mod memory;
pub mod metrics;
pub mod pipeline;
pub mod replication;
pub mod script;
pub mod view;
pub mod world;
