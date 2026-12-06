//! Control messages between the distributed harness's server and bot
//! processes, carried on the transport's control channel.

use dotsix_bots::Snapshot;
use dotsix_protocol::ids::WorldSessionEpoch;
use dotsix_protocol::msg::WireConfig;

const WELCOME: u8 = 1;
const SETTLE: u8 = 2;
const END: u8 = 3;
const SNAPSHOT: u8 = 4;

/// What a bot needs to know before the first tick.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Welcome {
    /// The world session; the wire configuration is the provisional one for it.
    pub session: WorldSessionEpoch,
    /// Ghost indices per client.
    pub ghost_capacity: u16,
    /// Bots wander within `|x|, |y| <= half_extent`.
    pub half_extent: f32,
    /// Microseconds between ticks.
    pub tick_us: u32,
    /// Seed for bot behavior.
    pub seed: u64,
}

impl Welcome {
    /// The wire configuration both sides use.
    pub fn wire(&self) -> WireConfig {
        WireConfig::provisional(self.session, self.ghost_capacity)
    }
}

/// One control message.
#[derive(Debug, Clone, PartialEq)]
pub enum Control {
    /// Server to bot, first message on the connection.
    Welcome(Welcome),
    /// Server to bot: stop moving, the run is settling.
    Settle,
    /// Server to bot: the server has stopped; reply with a snapshot.
    End,
    /// Bot to server: what the bot holds.
    Snapshot(Snapshot),
}

impl Control {
    /// Encodes the message.
    pub fn to_bytes(&self) -> Vec<u8> {
        match self {
            Self::Welcome(welcome) => {
                let mut out = vec![WELCOME];
                out.extend_from_slice(&welcome.session.0.to_le_bytes());
                out.extend_from_slice(&welcome.ghost_capacity.to_le_bytes());
                out.extend_from_slice(&welcome.half_extent.to_le_bytes());
                out.extend_from_slice(&welcome.tick_us.to_le_bytes());
                out.extend_from_slice(&welcome.seed.to_le_bytes());
                out
            }
            Self::Settle => vec![SETTLE],
            Self::End => vec![END],
            Self::Snapshot(snapshot) => {
                let mut out = vec![SNAPSHOT];
                out.extend_from_slice(&snapshot.to_bytes());
                out
            }
        }
    }

    /// Decodes a message; `None` if malformed.
    pub fn from_bytes(bytes: &[u8]) -> Option<Self> {
        let (&tag, rest) = bytes.split_first()?;
        match tag {
            WELCOME => {
                let rest: &[u8; 22] = rest.try_into().ok()?;
                Some(Self::Welcome(Welcome {
                    session: WorldSessionEpoch(u32::from_le_bytes(rest[0..4].try_into().ok()?)),
                    ghost_capacity: u16::from_le_bytes(rest[4..6].try_into().ok()?),
                    half_extent: f32::from_le_bytes(rest[6..10].try_into().ok()?),
                    tick_us: u32::from_le_bytes(rest[10..14].try_into().ok()?),
                    seed: u64::from_le_bytes(rest[14..22].try_into().ok()?),
                }))
            }
            SETTLE if rest.is_empty() => Some(Self::Settle),
            END if rest.is_empty() => Some(Self::End),
            SNAPSHOT => Snapshot::from_bytes(rest).ok().map(Self::Snapshot),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn control_messages_round_trip() {
        let messages = [
            Control::Welcome(Welcome {
                session: WorldSessionEpoch(9),
                ghost_capacity: 1_024,
                half_extent: 1_414.2,
                tick_us: 33_333,
                seed: u64::MAX - 3,
            }),
            Control::Settle,
            Control::End,
            Control::Snapshot(Snapshot::default()),
        ];
        for message in messages {
            assert_eq!(Control::from_bytes(&message.to_bytes()), Some(message));
        }
        assert_eq!(Control::from_bytes(&[]), None);
        assert_eq!(Control::from_bytes(&[SETTLE, 0]), None);
        assert_eq!(Control::from_bytes(&[WELCOME, 1, 2]), None);
        assert_eq!(Control::from_bytes(&[99]), None);
    }
}
