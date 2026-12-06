//! The engine-independent half of a dotsix client (plan sections 5, 11.1,
//! 11.2; DR-001).
//!
//! A game client's engine adapter owns the transport and the engine. It hands
//! received bytes to a [`Session`], sends what the session returns, applies
//! the session's [`Event`]s to engine entities, and each frame places remote
//! entities where [`Session::sample`] says. For the entity it controls, it
//! gives the session the locally simulated motion with
//! [`Session::set_own_motion`], and the session reports it upstream.
//!
//! Nothing here reads a clock, opens a socket, or starts a thread: time is
//! passed in, in seconds from any monotonic origin, so the same code runs in
//! the game, in headless bots, and in deterministic tests.

mod clock;
mod remote;
mod session;

pub use clock::{Clock, Timing};
pub use remote::{Blend, Sample};
pub use session::{Event, Held, Session, SessionStats};
