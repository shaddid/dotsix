//! Wrapping packet sequence numbers (plan section 9.2).
//!
//! Packets carry a 16-bit sequence number to save bandwidth. Comparisons are
//! only meaningful within half the sequence space, so receivers extend each
//! number to 64 bits with [`SeqExtender`] before using it for ordering
//! decisions such as ghost binding checks.

/// Returns whether `a` is newer than `b`, treating the 16-bit space as a circle.
pub fn seq_newer(a: u16, b: u16) -> bool {
    a != b && a.wrapping_sub(b) < 0x8000
}

/// Places `seq` at the 64-bit value nearest `reference` that has the same low
/// 16 bits. Returns `None` if that value would be negative.
pub fn nearest_extended(reference: u64, seq: u16) -> Option<u64> {
    let distance = i64::from(seq.wrapping_sub(reference as u16) as i16);
    let extended = i64::try_from(reference).ok()?.checked_add(distance)?;
    u64::try_from(extended).ok()
}

/// Turns wrapping 16-bit sequence numbers into monotonic 64-bit ones.
///
/// Each incoming number is placed at the value nearest the highest number seen
/// so far, so delayed and reordered packets keep their true position as long as
/// they are less than 32,768 packets out of place.
#[derive(Debug, Default, Clone)]
pub struct SeqExtender {
    highest: Option<u64>,
}

impl SeqExtender {
    /// Creates an extender that has seen no packets.
    pub fn new() -> Self {
        Self::default()
    }

    /// Extends `seq`. Returns `None` for a packet that would fall before the
    /// start of the stream, which can only be a stale or forged packet.
    pub fn extend(&mut self, seq: u16) -> Option<u64> {
        let Some(highest) = self.highest else {
            self.highest = Some(u64::from(seq));
            return Some(u64::from(seq));
        };
        let extended = nearest_extended(highest, seq)?;
        if extended > highest {
            self.highest = Some(extended);
        }
        Some(extended)
    }

    /// The highest extended sequence number seen, if any.
    pub fn highest(&self) -> Option<u64> {
        self.highest
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn newer_handles_wraparound() {
        assert!(seq_newer(1, 0));
        assert!(seq_newer(0, u16::MAX));
        assert!(!seq_newer(u16::MAX, 0));
        assert!(!seq_newer(5, 5));
        assert!(seq_newer(0x7FFF, 0));
        assert!(!seq_newer(0x8000, 0));
    }

    #[test]
    fn extender_crosses_wrap_and_keeps_late_packets_in_place() {
        let mut extender = SeqExtender::new();
        assert_eq!(extender.extend(65_534), Some(65_534));
        assert_eq!(extender.extend(65_535), Some(65_535));
        assert_eq!(extender.extend(1), Some(65_537));
        // A late packet from before the wrap stays before it.
        assert_eq!(extender.extend(65_533), Some(65_533));
        assert_eq!(extender.extend(0), Some(65_536));
        assert_eq!(extender.highest(), Some(65_537));
    }

    #[test]
    fn extender_follows_many_wraps() {
        let mut extender = SeqExtender::new();
        for true_seq in 0u64..300_000 {
            assert_eq!(extender.extend(true_seq as u16), Some(true_seq));
        }
    }

    #[test]
    fn nearest_extended_picks_closest_wrap() {
        assert_eq!(nearest_extended(65_535, 1), Some(65_537));
        assert_eq!(nearest_extended(65_537, 65_535), Some(65_535));
        assert_eq!(nearest_extended(200_000, 200_000u64 as u16), Some(200_000));
        assert_eq!(nearest_extended(3, 65_000), None);
    }

    #[test]
    fn extender_rejects_packets_before_stream_start() {
        let mut extender = SeqExtender::new();
        assert_eq!(extender.extend(3), Some(3));
        assert_eq!(extender.extend(65_000), None);
    }
}
