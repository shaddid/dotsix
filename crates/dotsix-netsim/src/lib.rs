//! Deterministic network fault simulator (plan section 20.1, backlog item 5).
//!
//! A [`SimLink`] carries messages one way with configurable latency, jitter,
//! loss, duplication, and reordering. Time is simulated and every random
//! decision comes from a seeded generator, so a failing test replays exactly.

use std::cmp::Ordering;
use std::collections::BinaryHeap;

/// Seeded SplitMix64 generator: small, fast, and reproducible across platforms.
#[derive(Debug, Clone)]
pub struct SplitMix64(u64);

impl SplitMix64 {
    /// Creates a generator from `seed`.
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
    pub fn next_f64(&mut self) -> f64 {
        (self.next_u64() >> 11) as f64 / (1u64 << 53) as f64
    }

    /// Uniform in `0..=max`.
    pub fn up_to(&mut self, max: u64) -> u64 {
        match max.checked_add(1) {
            Some(bound) => self.next_u64() % bound,
            None => self.next_u64(),
        }
    }

    /// Returns true with probability `p`.
    pub fn chance(&mut self, p: f64) -> bool {
        p > 0.0 && self.next_f64() < p
    }
}

/// Fault profile for one direction of a link.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct LinkConfig {
    /// One-way base latency.
    pub latency_ms: u64,
    /// Extra uniform random delay in `0..=jitter_ms`.
    pub jitter_ms: u64,
    /// Probability a message is lost.
    pub loss: f64,
    /// Probability a delivered message arrives twice.
    pub duplicate: f64,
    /// Probability a message is held back by `reorder_extra_ms`.
    pub reorder: f64,
    /// Extra delay for reordered messages.
    pub reorder_extra_ms: u64,
}

impl LinkConfig {
    /// No latency and no faults.
    pub const PERFECT: Self = Self {
        latency_ms: 0,
        jitter_ms: 0,
        loss: 0.0,
        duplicate: 0.0,
        reorder: 0.0,
        reorder_extra_ms: 0,
    };

    /// Fixed latency and no faults.
    pub fn with_latency(latency_ms: u64) -> Self {
        Self {
            latency_ms,
            ..Self::PERFECT
        }
    }
}

/// Counters for one link.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct LinkStats {
    /// Messages handed to [`SimLink::send`].
    pub sent: u64,
    /// Messages lost.
    pub dropped: u64,
    /// Extra copies created by duplication.
    pub duplicated: u64,
    /// Messages (including copies) returned by [`SimLink::advance`].
    pub delivered: u64,
}

struct InFlight<T> {
    deliver_at: u64,
    id: u64,
    payload: T,
}

impl<T> PartialEq for InFlight<T> {
    fn eq(&self, other: &Self) -> bool {
        (self.deliver_at, self.id) == (other.deliver_at, other.id)
    }
}

impl<T> Eq for InFlight<T> {}

impl<T> PartialOrd for InFlight<T> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl<T> Ord for InFlight<T> {
    /// Reversed so `BinaryHeap` pops the earliest delivery first; ties keep send order.
    fn cmp(&self, other: &Self) -> Ordering {
        (other.deliver_at, other.id).cmp(&(self.deliver_at, self.id))
    }
}

/// One direction of a simulated network link.
pub struct SimLink<T> {
    config: LinkConfig,
    rng: SplitMix64,
    now_ms: u64,
    next_id: u64,
    in_flight: BinaryHeap<InFlight<T>>,
    stats: LinkStats,
}

impl<T: Clone> SimLink<T> {
    /// Creates a link with the given fault profile and random seed.
    ///
    /// # Panics
    ///
    /// Panics if a probability is outside `[0, 1]`.
    pub fn new(config: LinkConfig, seed: u64) -> Self {
        for p in [config.loss, config.duplicate, config.reorder] {
            assert!(
                (0.0..=1.0).contains(&p),
                "probabilities must be within [0, 1]"
            );
        }
        Self {
            config,
            rng: SplitMix64::new(seed),
            now_ms: 0,
            next_id: 0,
            in_flight: BinaryHeap::new(),
            stats: LinkStats::default(),
        }
    }

    /// Current simulated time.
    pub fn now_ms(&self) -> u64 {
        self.now_ms
    }

    /// Messages sent but not yet delivered.
    pub fn in_flight(&self) -> usize {
        self.in_flight.len()
    }

    /// Counters so far.
    pub fn stats(&self) -> LinkStats {
        self.stats
    }

    /// Sends `payload` at the current simulated time.
    pub fn send(&mut self, payload: T) {
        self.stats.sent += 1;
        if self.rng.chance(self.config.loss) {
            self.stats.dropped += 1;
            return;
        }
        if self.rng.chance(self.config.duplicate) {
            self.stats.duplicated += 1;
            self.enqueue(payload.clone());
        }
        self.enqueue(payload);
    }

    fn enqueue(&mut self, payload: T) {
        let mut delay = self.config.latency_ms + self.rng.up_to(self.config.jitter_ms);
        if self.rng.chance(self.config.reorder) {
            delay += self.config.reorder_extra_ms;
        }
        self.in_flight.push(InFlight {
            deliver_at: self.now_ms + delay,
            id: self.next_id,
            payload,
        });
        self.next_id += 1;
    }

    /// Advances time by `ms` and returns every message due by then, in delivery order.
    pub fn advance(&mut self, ms: u64) -> Vec<T> {
        self.now_ms += ms;
        let mut delivered = Vec::new();
        while self
            .in_flight
            .peek()
            .is_some_and(|next| next.deliver_at <= self.now_ms)
        {
            if let Some(message) = self.in_flight.pop() {
                delivered.push(message.payload);
            }
        }
        self.stats.delivered += delivered.len() as u64;
        delivered
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn latency_delays_delivery_and_keeps_order() {
        let mut link = SimLink::new(LinkConfig::with_latency(50), 1);
        link.send(1);
        link.send(2);
        assert!(link.advance(49).is_empty());
        assert_eq!(link.advance(1), vec![1, 2]);
        assert_eq!(link.in_flight(), 0);
    }

    #[test]
    fn total_loss_drops_everything() {
        let config = LinkConfig {
            loss: 1.0,
            ..LinkConfig::PERFECT
        };
        let mut link = SimLink::new(config, 1);
        for i in 0..100 {
            link.send(i);
        }
        assert!(link.advance(1_000).is_empty());
        assert_eq!(link.stats().dropped, 100);
    }

    #[test]
    fn same_seed_replays_exactly() {
        let config = LinkConfig {
            latency_ms: 30,
            jitter_ms: 40,
            loss: 0.1,
            duplicate: 0.1,
            reorder: 0.2,
            reorder_extra_ms: 100,
        };
        let run = |seed| {
            let mut link = SimLink::new(config, seed);
            let mut out = Vec::new();
            for i in 0..500 {
                link.send(i);
                out.extend(link.advance(10));
            }
            out.extend(link.advance(10_000));
            out
        };
        assert_eq!(run(9), run(9));
        assert_ne!(run(9), run(10));
    }

    #[test]
    fn faults_actually_occur() {
        let config = LinkConfig {
            latency_ms: 20,
            jitter_ms: 30,
            loss: 0.2,
            duplicate: 0.2,
            reorder: 0.3,
            reorder_extra_ms: 200,
        };
        let mut link = SimLink::new(config, 3);
        let mut received = Vec::new();
        for i in 0..2_000u32 {
            link.send(i);
            received.extend(link.advance(5));
        }
        received.extend(link.advance(10_000));

        let stats = link.stats();
        assert!(stats.dropped > 300 && stats.dropped < 500, "{stats:?}");
        assert!(stats.duplicated > 250, "{stats:?}");
        assert_eq!(
            stats.delivered,
            stats.sent - stats.dropped + stats.duplicated
        );
        let out_of_order = received.windows(2).filter(|pair| pair[1] < pair[0]).count();
        assert!(out_of_order > 100, "only {out_of_order} reorderings");
    }
}
