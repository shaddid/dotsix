//! The server's tick, as seen from the client, and the interpolation delay.

/// Timing parameters (section 11.2). The defaults are starting points, to be
/// tuned with real clients.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Timing {
    /// Seconds per server tick.
    pub tick_seconds: f64,
    /// Smallest interpolation delay, seconds.
    pub min_delay: f64,
    /// Largest interpolation delay, seconds, however bad the jitter.
    pub max_delay: f64,
    /// Jitter multiples added to the smallest delay.
    pub jitter_margin: f64,
    /// Longest a moving entity is extrapolated past its newest state,
    /// seconds; past it, the entity is held there and reported stale.
    pub max_extrapolation: f64,
}

impl Timing {
    /// Starting values for a 30 Hz server: about 100 ms of delay, at most
    /// 300 ms, and 250 ms of extrapolation (section 11.2).
    pub fn provisional() -> Self {
        Self {
            tick_seconds: 1.0 / 30.0,
            min_delay: 0.1,
            max_delay: 0.3,
            jitter_margin: 2.0,
            max_extrapolation: 0.25,
        }
    }
}

impl Default for Timing {
    fn default() -> Self {
        Self::provisional()
    }
}

/// Estimates the server's current tick from the tick stamps of arriving
/// state packets, and how far behind it to render.
///
/// Each packet gives an offset: its arrival time less its tick's nominal
/// time. The smallest offset seen is the fastest path, so the clock follows
/// new minimums at once and lets the baseline rise slowly, which absorbs
/// clock drift and route changes. Jitter is the average lateness beyond the
/// baseline.
#[derive(Debug, Clone)]
pub struct Clock {
    timing: Timing,
    baseline: Option<f64>,
    jitter: f64,
}

/// How fast the baseline rises toward later arrivals, per packet.
const BASELINE_RISE: f64 = 0.002;
/// Weight of the newest packet in the jitter average.
const JITTER_WEIGHT: f64 = 0.05;

impl Clock {
    /// A clock that has seen no packets.
    pub fn new(timing: Timing) -> Self {
        Self {
            timing,
            baseline: None,
            jitter: 0.0,
        }
    }

    /// The timing parameters.
    pub fn timing(&self) -> &Timing {
        &self.timing
    }

    /// Records a state packet stamped `tick` arriving at `now`.
    pub fn observe(&mut self, tick: u64, now: f64) {
        let offset = now - tick as f64 * self.timing.tick_seconds;
        let Some(baseline) = self.baseline else {
            self.baseline = Some(offset);
            return;
        };
        // Every packet counts toward jitter, on time or late.
        let late = (offset - baseline).max(0.0);
        self.jitter += (late - self.jitter) * JITTER_WEIGHT;
        self.baseline = Some(if offset < baseline {
            offset
        } else {
            baseline + late * BASELINE_RISE
        });
    }

    /// Whether any packet has been seen.
    pub fn is_synchronized(&self) -> bool {
        self.baseline.is_some()
    }

    /// The server tick at `now`, fractional, if synchronized.
    pub fn server_tick(&self, now: f64) -> Option<f64> {
        self.baseline
            .map(|baseline| (now - baseline) / self.timing.tick_seconds)
    }

    /// Average lateness beyond the fastest path, seconds.
    pub fn jitter(&self) -> f64 {
        self.jitter
    }

    /// Interpolation delay for entities sent every tick, seconds: the
    /// smallest delay plus a margin for jitter, bounded.
    pub fn delay(&self) -> f64 {
        let timing = &self.timing;
        (timing.min_delay + timing.jitter_margin * self.jitter)
            .clamp(timing.min_delay, timing.max_delay)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn follows_the_fastest_path_and_measures_jitter() {
        let timing = Timing::provisional();
        let mut clock = Clock::new(timing);
        assert_eq!(clock.server_tick(1.0), None);
        // 50 ms one way, every other packet 20 ms late.
        for tick in 0..300u64 {
            let late = if tick % 2 == 0 { 0.0 } else { 0.02 };
            clock.observe(tick, 0.05 + tick as f64 * timing.tick_seconds + late);
        }
        let now = 0.05 + 300.0 * timing.tick_seconds;
        let tick = clock.server_tick(now).unwrap();
        assert!((tick - 300.0).abs() < 0.2, "tick {tick}");
        assert!(
            (clock.jitter() - 0.01).abs() < 0.003,
            "jitter {}",
            clock.jitter()
        );
        assert!(clock.delay() > timing.min_delay && clock.delay() < 0.13);
    }

    #[test]
    fn delay_stays_bounded() {
        let timing = Timing::provisional();
        let mut clock = Clock::new(timing);
        clock.observe(0, 0.0);
        for tick in 1..100u64 {
            // Every packet a second late: the baseline keeps the first.
            clock.observe(tick, tick as f64 * timing.tick_seconds + 1.0);
        }
        assert_eq!(clock.delay(), timing.max_delay);
    }
}
