//! Entity identity and authority epochs (plan sections 6.1 and 7.3).

use core::fmt;

/// Identifies one run of a world. Entity numbers mean nothing outside it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct WorldSessionEpoch(pub u32);

/// A server-side entity reference. Numbers increase and are never reused
/// within a world session, so a stale reference can never name a new entity.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct EntityRef {
    /// The world session the number belongs to.
    pub session: WorldSessionEpoch,
    /// Session-scoped entity number; 0 is never allocated.
    pub number: u64,
}

/// A connected client, as identified by the server's session layer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ConnectionId(pub u32);

/// An identifier space ran out. With 64-bit entity numbers this means a bug.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IdExhausted;

impl fmt::Display for IdExhausted {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("identifier space exhausted")
    }
}

impl std::error::Error for IdExhausted {}

/// Hands out entity references for one world session.
#[derive(Debug)]
pub struct EntityAllocator {
    session: WorldSessionEpoch,
    next: u64,
}

impl EntityAllocator {
    /// Starts allocating at entity number 1 for `session`.
    pub fn new(session: WorldSessionEpoch) -> Self {
        Self { session, next: 1 }
    }

    /// Returns a reference that has never been handed out in this session.
    pub fn allocate(&mut self) -> Result<EntityRef, IdExhausted> {
        let number = self.next;
        self.next = number.checked_add(1).ok_or(IdExhausted)?;
        Ok(EntityRef {
            session: self.session,
            number,
        })
    }
}

/// Version of an entity's simulation authority. Each grant increases it, so
/// reports carrying an older epoch are recognizably stale.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct AuthorityEpoch(pub u32);

impl AuthorityEpoch {
    /// The epoch after this one, or `None` if the counter is exhausted.
    pub fn successor(self) -> Option<Self> {
        self.0.checked_add(1).map(Self)
    }
}

/// Why a simulation report was not accepted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuthorityRejection {
    /// The report carries an epoch older than the current grant.
    StaleEpoch,
    /// The report carries an epoch the server never granted.
    UnknownEpoch,
    /// The sender is not the current producer for this epoch.
    NotProducer,
}

impl fmt::Display for AuthorityRejection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::StaleEpoch => "report from a superseded authority epoch",
            Self::UnknownEpoch => "report from an epoch that was never granted",
            Self::NotProducer => "sender is not the current producer",
        })
    }
}

impl std::error::Error for AuthorityRejection {}

/// Server-side fence for one simulation bundle: at most one accepted producer
/// per epoch (plan invariants 1 and 2).
#[derive(Debug, Default, Clone)]
pub struct AuthorityFence {
    epoch: AuthorityEpoch,
    producer: Option<ConnectionId>,
}

impl AuthorityFence {
    /// A fence held by the server, with no client producer.
    pub fn new() -> Self {
        Self::default()
    }

    /// The current epoch.
    pub fn epoch(&self) -> AuthorityEpoch {
        self.epoch
    }

    /// The client currently allowed to produce simulation state, if any.
    pub fn producer(&self) -> Option<ConnectionId> {
        self.producer
    }

    /// Commits a new grant (`None` returns authority to the server) and
    /// returns its epoch. Reports from every earlier epoch become stale.
    pub fn grant(&mut self, producer: Option<ConnectionId>) -> Result<AuthorityEpoch, IdExhausted> {
        let epoch = self.epoch.successor().ok_or(IdExhausted)?;
        self.epoch = epoch;
        self.producer = producer;
        Ok(epoch)
    }

    /// Checks whether a report from `sender` carrying `epoch` may be accepted.
    pub fn check(
        &self,
        epoch: AuthorityEpoch,
        sender: ConnectionId,
    ) -> Result<(), AuthorityRejection> {
        if epoch < self.epoch {
            return Err(AuthorityRejection::StaleEpoch);
        }
        if epoch > self.epoch {
            return Err(AuthorityRejection::UnknownEpoch);
        }
        if self.producer != Some(sender) {
            return Err(AuthorityRejection::NotProducer);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn allocator_never_reuses_numbers() {
        let mut allocator = EntityAllocator::new(WorldSessionEpoch(7));
        let first = allocator.allocate().unwrap();
        let second = allocator.allocate().unwrap();
        assert_eq!(first.number, 1);
        assert_eq!(second.number, 2);
        assert_eq!(first.session, WorldSessionEpoch(7));
    }

    #[test]
    fn allocator_reports_exhaustion() {
        let mut allocator = EntityAllocator {
            session: WorldSessionEpoch(1),
            next: u64::MAX,
        };
        assert_eq!(allocator.allocate(), Err(IdExhausted));
    }

    #[test]
    fn fence_rejects_old_producer_after_handoff() {
        let old = ConnectionId(1);
        let new = ConnectionId(2);
        let mut fence = AuthorityFence::new();

        let first = fence.grant(Some(old)).unwrap();
        assert_eq!(fence.check(first, old), Ok(()));

        let second = fence.grant(Some(new)).unwrap();
        assert!(second > first);
        // A late packet from the previous producer cannot win.
        assert_eq!(fence.check(first, old), Err(AuthorityRejection::StaleEpoch));
        // The old producer cannot claim the new epoch either.
        assert_eq!(
            fence.check(second, old),
            Err(AuthorityRejection::NotProducer)
        );
        assert_eq!(fence.check(second, new), Ok(()));
        // An epoch from the future was never granted.
        assert_eq!(
            fence.check(AuthorityEpoch(second.0 + 1), new),
            Err(AuthorityRejection::UnknownEpoch)
        );
    }

    #[test]
    fn server_held_fence_accepts_no_client() {
        let mut fence = AuthorityFence::new();
        let epoch = fence.grant(None).unwrap();
        assert_eq!(fence.producer(), None);
        assert_eq!(
            fence.check(epoch, ConnectionId(1)),
            Err(AuthorityRejection::NotProducer)
        );
    }
}
