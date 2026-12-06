//! Remote entities' recent states and where to draw them (section 11.2).

use std::collections::VecDeque;

use dotsix_protocol::msg::MotionState;

/// States kept per entity: enough to cover the largest delay at the lowest
/// update rate (300 ms at every 4th tick of 30 Hz is under 3 updates).
const HISTORY: usize = 8;

/// How positions are blended between two states.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Blend {
    /// Straight lines between states.
    Linear,
    /// Cubic Hermite curves through states, shaped by their velocities:
    /// smoother for vehicles, whose velocities are reliable (section 11.2).
    Hermite,
}

/// Where to draw a remote entity now.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Sample {
    /// The motion to show.
    pub motion: MotionState,
    /// The entity is moving past its newest state, predicted from velocity.
    pub extrapolated: bool,
    /// It has been past its newest state longer than extrapolation allows,
    /// and is held where extrapolation stopped (section 11.2: the documented
    /// fallback is the engine adapter's choice).
    pub stale: bool,
}

/// One entity's recent states, by server tick.
#[derive(Debug, Clone, Default)]
pub(crate) struct History {
    states: VecDeque<(u64, MotionState)>,
    /// Average ticks between updates, which sets this entity's extra delay.
    interval: f64,
}

impl History {
    pub(crate) fn clear(&mut self) {
        self.states.clear();
        self.interval = 1.0;
    }

    /// Records the state as of `tick`; older or repeated ticks are ignored.
    pub(crate) fn push(&mut self, tick: u64, motion: MotionState) {
        if let Some(&(newest, _)) = self.states.back() {
            if tick <= newest {
                return;
            }
            let gap = (tick - newest).min(30) as f64;
            self.interval += (gap - self.interval) * 0.25;
        }
        if self.states.len() == HISTORY {
            self.states.pop_front();
        }
        self.states.push_back((tick, motion));
    }

    /// Ticks between this entity's updates, on average.
    pub(crate) fn interval(&self) -> f64 {
        self.interval.max(1.0)
    }

    /// The motion at fractional server tick `tick`. `fallback` is what is
    /// held when no state has a tick yet (the spawn's initial state).
    pub(crate) fn sample(
        &self,
        tick: f64,
        fallback: &MotionState,
        blend: Blend,
        tick_seconds: f64,
        max_extrapolation_ticks: f64,
    ) -> Sample {
        let held = |motion: MotionState| Sample {
            motion,
            extrapolated: false,
            stale: false,
        };
        let (Some(&(oldest_tick, oldest)), Some(&(newest_tick, newest))) =
            (self.states.front(), self.states.back())
        else {
            return held(*fallback);
        };
        if tick <= oldest_tick as f64 {
            return held(oldest);
        }
        if tick >= newest_tick as f64 {
            let moving = newest.velocity.iter().any(|v| *v != 0.0);
            if !moving {
                return held(newest);
            }
            let ahead = tick - newest_tick as f64;
            let capped = ahead.min(max_extrapolation_ticks);
            let seconds = (capped * tick_seconds) as f32;
            let mut motion = newest;
            for axis in 0..3 {
                motion.position[axis] += newest.velocity[axis] * seconds;
            }
            return Sample {
                motion,
                extrapolated: true,
                stale: ahead > max_extrapolation_ticks,
            };
        }
        // Newest pair bracketing `tick`; the history is short.
        let mut pairs = self.states.iter().zip(self.states.iter().skip(1));
        let Some((&(a_tick, a), &(b_tick, b))) =
            pairs.find(|(_, (b_tick, _))| *b_tick as f64 >= tick)
        else {
            return held(newest);
        };
        let span = (b_tick - a_tick) as f64;
        let t = ((tick - a_tick as f64) / span) as f32;
        let mut motion = b;
        motion.position = match blend {
            Blend::Linear => lerp3(a.position, b.position, t),
            Blend::Hermite => hermite3(
                a.position,
                a.velocity,
                b.position,
                b.velocity,
                (span * tick_seconds) as f32,
                t,
            ),
        };
        motion.velocity = lerp3(a.velocity, b.velocity, t);
        motion.rotation = nlerp(a.rotation, b.rotation, t);
        held(motion)
    }
}

fn lerp3(a: [f32; 3], b: [f32; 3], t: f32) -> [f32; 3] {
    [0, 1, 2].map(|i| a[i] + (b[i] - a[i]) * t)
}

/// Cubic Hermite between `p0` and `p1` with velocities `v0` and `v1`, over
/// `duration` seconds.
fn hermite3(
    p0: [f32; 3],
    v0: [f32; 3],
    p1: [f32; 3],
    v1: [f32; 3],
    duration: f32,
    t: f32,
) -> [f32; 3] {
    let t2 = t * t;
    let t3 = t2 * t;
    let h00 = 2.0 * t3 - 3.0 * t2 + 1.0;
    let h10 = t3 - 2.0 * t2 + t;
    let h01 = -2.0 * t3 + 3.0 * t2;
    let h11 = t3 - t2;
    [0, 1, 2].map(|i| h00 * p0[i] + h10 * duration * v0[i] + h01 * p1[i] + h11 * duration * v1[i])
}

/// Normalized linear blend of two rotations, along the shorter arc.
fn nlerp(a: [f32; 4], b: [f32; 4], t: f32) -> [f32; 4] {
    let dot: f32 = (0..4).map(|i| a[i] * b[i]).sum();
    let sign = if dot < 0.0 { -1.0 } else { 1.0 };
    let q = [0, 1, 2, 3].map(|i| a[i] + (sign * b[i] - a[i]) * t);
    let length = q.iter().map(|v| v * v).sum::<f32>().sqrt();
    if length > 0.0 {
        q.map(|v| v / length)
    } else {
        b
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const DT: f64 = 1.0 / 30.0;

    fn moving(x: f32, vx: f32) -> MotionState {
        MotionState {
            position: [x, 0.0, 0.0],
            rotation: [0.0, 0.0, 0.0, 1.0],
            velocity: [vx, 0.0, 0.0],
        }
    }

    fn history(states: &[(u64, MotionState)]) -> History {
        let mut history = History::default();
        history.clear();
        for &(tick, motion) in states {
            history.push(tick, motion);
        }
        history
    }

    #[test]
    fn interpolates_between_bracketing_states() {
        // 30 m/s, a state every 4 ticks.
        let history = history(&[
            (0, moving(0.0, 30.0)),
            (4, moving(4.0, 30.0)),
            (8, moving(8.0, 30.0)),
        ]);
        let fallback = moving(-1.0, 0.0);
        for blend in [Blend::Linear, Blend::Hermite] {
            let sample = history.sample(5.0, &fallback, blend, DT, 7.5);
            assert!((sample.motion.position[0] - 5.0).abs() < 1e-4, "{blend:?}");
            assert!(!sample.extrapolated && !sample.stale);
        }
        // Gaps of 4 pull the average up from 1: 1.75, then 2.3125.
        assert!((history.interval() - 2.3125).abs() < 1e-9);
        // Before the oldest: the oldest.
        assert_eq!(
            history
                .sample(-3.0, &fallback, Blend::Linear, DT, 7.5)
                .motion,
            moving(0.0, 30.0)
        );
        // Nothing yet: the fallback.
        let empty = self::history(&[]);
        assert_eq!(
            empty.sample(5.0, &fallback, Blend::Linear, DT, 7.5).motion,
            fallback
        );
    }

    #[test]
    fn hermite_follows_curved_motion() {
        // Turning: velocity rotates from +x to +y over a quarter circle of
        // radius 10 m in 1 s.
        let r = 10.0f32;
        let speed = r * core::f32::consts::FRAC_PI_2;
        let a = MotionState {
            position: [0.0, 0.0, 0.0],
            rotation: [0.0, 0.0, 0.0, 1.0],
            velocity: [speed, 0.0, 0.0],
        };
        let b = MotionState {
            position: [r, r, 0.0],
            rotation: [0.0, 0.0, 0.0, 1.0],
            velocity: [0.0, speed, 0.0],
        };
        let history = history(&[(0, a), (30, b)]);
        let mid = |blend| history.sample(15.0, &a, blend, DT, 7.5).motion.position;
        let on_arc = [
            r * core::f32::consts::FRAC_1_SQRT_2,
            r - r * core::f32::consts::FRAC_1_SQRT_2,
        ];
        let error = |p: [f32; 3]| ((p[0] - on_arc[0]).powi(2) + (p[1] - on_arc[1]).powi(2)).sqrt();
        assert!(error(mid(Blend::Hermite)) < 0.3);
        assert!(error(mid(Blend::Linear)) > 2.0);
    }

    #[test]
    fn extrapolation_is_bounded_and_then_stale() {
        let history = history(&[(0, moving(0.0, 30.0)), (1, moving(1.0, 30.0))]);
        let fallback = moving(0.0, 0.0);
        let sample = history.sample(4.0, &fallback, Blend::Linear, DT, 7.5);
        assert!(sample.extrapolated && !sample.stale);
        assert!((sample.motion.position[0] - 4.0).abs() < 1e-4);
        let sample = history.sample(30.0, &fallback, Blend::Linear, DT, 7.5);
        assert!(sample.extrapolated && sample.stale);
        assert!((sample.motion.position[0] - 8.5).abs() < 1e-4);
        // A still entity is simply held, not extrapolated.
        let still = self::history(&[(0, moving(3.0, 0.0))]);
        let sample = still.sample(100.0, &fallback, Blend::Linear, DT, 7.5);
        assert!(!sample.extrapolated && !sample.stale);
    }

    #[test]
    fn rotations_blend_along_the_shorter_arc() {
        let half = core::f32::consts::FRAC_1_SQRT_2;
        let a = [0.0, 0.0, 0.0, 1.0];
        // The same 90° yaw written both ways.
        for b in [[0.0, 0.0, half, half], [0.0, 0.0, -half, -half]] {
            let q = nlerp(a, b, 0.5);
            let yaw = 2.0 * q[2].atan2(q[3]);
            assert!(
                (yaw.abs() - core::f32::consts::FRAC_PI_4).abs() < 1e-4,
                "{q:?}"
            );
        }
        // Older or repeated ticks are ignored.
        let mut history = self::history(&[(5, moving(5.0, 0.0))]);
        history.push(5, moving(9.0, 0.0));
        history.push(3, moving(9.0, 0.0));
        assert_eq!(history.states.len(), 1);
    }
}
