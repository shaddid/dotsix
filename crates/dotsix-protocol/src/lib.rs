//! dotsix wire protocol.
//!
//! Shared by the server, the headless bots, and the client (plan DR-001). Every
//! decoder in this crate handles untrusted input and must return an error rather
//! than panic; writers handle trusted local data and may assert on misuse.
//!
//! Modules map to sections of the consolidated plan:
//!
//! - [`bitstream`]: bit-level packing (section 9.4)
//! - [`ids`]: entity references and authority epochs (sections 6.1, 7.3)
//! - [`seq`]: wrapping packet sequence numbers (section 9.2)
//! - [`ghost`]: per-connection ghost indices (section 6.1)
//! - [`quant`]: position, velocity, and orientation quantization (section 9.4)
//! - [`msg`]: spawn, despawn, state, and acknowledgment messages (sections 6.3, 9.2)

pub mod bitstream;
pub mod ghost;
pub mod ids;
pub mod msg;
pub mod quant;
pub mod seq;
