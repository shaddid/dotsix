//! Quantization of positions, velocities, and orientations (plan section 9.4).
//!
//! Ranges and precisions are profiles, not facts about GTA VI: the world's real
//! dimensions are still unknown, and precision is meant to vary by distance
//! tier (section 9.5). Encoders reject non-finite input; decoders never panic.

use core::fmt;

use crate::bitstream::{BitReader, BitWriter, DecodeError};

/// Why a value could not be quantized.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QuantizeError {
    /// The value is NaN or infinite.
    NonFinite,
    /// The value lies outside the profile's range.
    OutOfRange,
}

impl fmt::Display for QuantizeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::NonFinite => "value is not finite",
            Self::OutOfRange => "value is outside the quantization range",
        })
    }
}

impl std::error::Error for QuantizeError {}

/// Maps a real range onto `bits`-bit codes with a fixed step.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct AxisQuantizer {
    min: f64,
    step: f64,
    bits: u32,
}

impl AxisQuantizer {
    /// Codes cover `min ..= min + (2^bits - 1) * step`.
    ///
    /// # Panics
    ///
    /// Panics if `min` or `step` is not finite, `step` is not positive, or
    /// `bits` is not in `1..=32`.
    pub fn new(min: f64, step: f64, bits: u32) -> Self {
        assert!(
            min.is_finite() && step.is_finite() && step > 0.0,
            "invalid quantizer range"
        );
        assert!(
            (1..=32).contains(&bits),
            "quantizer width must be 1 to 32 bits"
        );
        Self { min, step, bits }
    }

    /// Code width in bits.
    pub fn bits(&self) -> u32 {
        self.bits
    }

    /// Distance between adjacent codes; the worst-case error is half of it.
    pub fn step(&self) -> f64 {
        self.step
    }

    fn max_code(&self) -> u64 {
        (1u64 << self.bits) - 1
    }

    /// Largest representable value.
    pub fn max_value(&self) -> f64 {
        self.dequantize(self.max_code())
    }

    /// Returns the code nearest to `value`.
    pub fn quantize(&self, value: f64) -> Result<u64, QuantizeError> {
        if !value.is_finite() {
            return Err(QuantizeError::NonFinite);
        }
        let code = ((value - self.min) / self.step).round();
        if !(0.0..=self.max_code() as f64).contains(&code) {
            return Err(QuantizeError::OutOfRange);
        }
        Ok(code as u64)
    }

    /// Returns the value a code stands for.
    pub fn dequantize(&self, code: u64) -> f64 {
        self.min + code as f64 * self.step
    }

    /// Quantizes and writes `value`.
    pub fn write(&self, writer: &mut BitWriter, value: f64) -> Result<(), QuantizeError> {
        writer.write_bits(self.quantize(value)?, self.bits);
        Ok(())
    }

    /// Reads a code and returns its value.
    pub fn read(&self, reader: &mut BitReader<'_>) -> Result<f64, DecodeError> {
        Ok(self.dequantize(reader.read_bits(self.bits)?))
    }
}

/// Quantizes a world position axis by axis.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct PositionProfile {
    axes: [AxisQuantizer; 3],
}

impl PositionProfile {
    /// One quantizer per axis (x, y, z).
    pub fn new(axes: [AxisQuantizer; 3]) -> Self {
        Self { axes }
    }

    /// Total bits per position.
    pub fn bits(&self) -> u32 {
        self.axes.iter().map(AxisQuantizer::bits).sum()
    }

    /// Writes `position`, or writes nothing and returns an error if any axis
    /// is out of range (the caller then uses a coarser profile or full precision).
    pub fn write(&self, writer: &mut BitWriter, position: [f32; 3]) -> Result<(), QuantizeError> {
        let mut codes = [0u64; 3];
        for ((code, axis), value) in codes.iter_mut().zip(&self.axes).zip(position) {
            *code = axis.quantize(f64::from(value))?;
        }
        for (code, axis) in codes.into_iter().zip(&self.axes) {
            writer.write_bits(code, axis.bits);
        }
        Ok(())
    }

    /// Reads a position.
    pub fn read(&self, reader: &mut BitReader<'_>) -> Result<[f32; 3], DecodeError> {
        let mut position = [0.0f32; 3];
        for (value, axis) in position.iter_mut().zip(&self.axes) {
            *value = axis.read(reader)? as f32;
        }
        Ok(position)
    }
}

/// Velocity encoding with an escape to full precision, so legitimate fast
/// motion is never silently clamped (plan section 9.4).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct VelocityCodec {
    axis: AxisQuantizer,
}

impl VelocityCodec {
    /// Uses `axis` for every component.
    pub fn new(axis: AxisQuantizer) -> Self {
        Self { axis }
    }

    /// The v0.1 starting profile: 12 bits at 0.05 m/s, about -102.4 to +102.35 m/s.
    pub fn default_profile() -> Self {
        Self::new(AxisQuantizer::new(-102.4, 0.05, 12))
    }

    /// Writes a 1-bit escape flag, then either quantized components or raw `f32`s.
    pub fn write(&self, writer: &mut BitWriter, velocity: [f32; 3]) -> Result<(), QuantizeError> {
        if velocity.iter().any(|component| !component.is_finite()) {
            return Err(QuantizeError::NonFinite);
        }
        let mut codes = [0u64; 3];
        let mut fits = true;
        for (code, value) in codes.iter_mut().zip(velocity) {
            match self.axis.quantize(f64::from(value)) {
                Ok(quantized) => *code = quantized,
                Err(_) => {
                    fits = false;
                    break;
                }
            }
        }
        writer.write_bool(!fits);
        if fits {
            for code in codes {
                writer.write_bits(code, self.axis.bits);
            }
        } else {
            for value in velocity {
                writer.write_f32(value);
            }
        }
        Ok(())
    }

    /// Reads a velocity written by [`write`](Self::write). Rejects an escaped
    /// velocity whose every component would have fit the quantized form, which
    /// the writer never produces.
    pub fn read(&self, reader: &mut BitReader<'_>) -> Result<[f32; 3], DecodeError> {
        let escaped = reader.read_bool()?;
        let mut velocity = [0.0f32; 3];
        for value in &mut velocity {
            *value = if escaped {
                reader.read_finite_f32()?
            } else {
                self.axis.read(reader)? as f32
            };
        }
        if escaped
            && velocity
                .iter()
                .all(|&component| self.axis.quantize(f64::from(component)).is_ok())
        {
            return Err(DecodeError::InvalidValue);
        }
        Ok(velocity)
    }
}

/// Smallest-three quaternion encoding: a 2-bit index of the largest component,
/// then the other three quantized to `bits` each (plan section 9.4).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QuatCodec {
    bits: u32,
}

const QUAT_RANGE: f32 = core::f32::consts::FRAC_1_SQRT_2;

impl QuatCodec {
    /// # Panics
    ///
    /// Panics if `bits` is not in `2..=16`.
    pub fn new(bits: u32) -> Self {
        assert!(
            (2..=16).contains(&bits),
            "quaternion components need 2 to 16 bits"
        );
        Self { bits }
    }

    /// Total bits per orientation.
    pub fn total_bits(&self) -> u32 {
        2 + 3 * self.bits
    }

    fn max_code(&self) -> f32 {
        ((1u32 << self.bits) - 1) as f32
    }

    /// Writes a rotation given as `[x, y, z, w]`. The input need not be
    /// normalized but must not be zero-length.
    pub fn write(&self, writer: &mut BitWriter, rotation: [f32; 4]) -> Result<(), QuantizeError> {
        if rotation.iter().any(|component| !component.is_finite()) {
            return Err(QuantizeError::NonFinite);
        }
        let length = rotation.iter().map(|c| c * c).sum::<f32>().sqrt();
        if length < 1e-6 {
            return Err(QuantizeError::OutOfRange);
        }
        let normalized = rotation.map(|c| c / length);
        let (largest, _) = normalized
            .iter()
            .enumerate()
            .fold((0, -1.0f32), |best, (i, c)| {
                if c.abs() > best.1 { (i, c.abs()) } else { best }
            });
        // q and -q are the same rotation; make the dropped component positive.
        let sign = if normalized[largest] < 0.0 { -1.0 } else { 1.0 };

        writer.write_bits(largest as u64, 2);
        for (i, component) in normalized.iter().enumerate() {
            if i == largest {
                continue;
            }
            let value = (component * sign).clamp(-QUAT_RANGE, QUAT_RANGE);
            let code = ((value + QUAT_RANGE) / (2.0 * QUAT_RANGE) * self.max_code()).round();
            writer.write_bits(code as u64, self.bits);
        }
        Ok(())
    }

    /// Reads a rotation as a normalized `[x, y, z, w]`.
    pub fn read(&self, reader: &mut BitReader<'_>) -> Result<[f32; 4], DecodeError> {
        let largest = reader.read_bits(2)? as usize;
        let mut rotation = [0.0f32; 4];
        let mut sum_of_squares = 0.0f32;
        for (i, component) in rotation.iter_mut().enumerate() {
            if i == largest {
                continue;
            }
            let code = reader.read_bits(self.bits)? as f32;
            let value = code / self.max_code() * 2.0 * QUAT_RANGE - QUAT_RANGE;
            *component = value;
            sum_of_squares += value * value;
        }
        rotation[largest] = (1.0 - sum_of_squares).max(0.0).sqrt();
        // Arbitrary input can encode components whose squares exceed 1; renormalize.
        let length = rotation.iter().map(|c| c * c).sum::<f32>().sqrt();
        if !(length.is_finite() && length > 1e-6) {
            return Err(DecodeError::InvalidValue);
        }
        Ok(rotation.map(|c| c / length))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Small deterministic generator for test inputs.
    struct TestRng(u64);

    impl TestRng {
        fn next_u64(&mut self) -> u64 {
            self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut z = self.0;
            z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            z ^ (z >> 31)
        }

        /// Uniform in [-1, 1).
        fn signed_unit(&mut self) -> f32 {
            (self.next_u64() >> 40) as f32 / (1u64 << 24) as f32 * 2.0 - 1.0
        }
    }

    #[test]
    fn axis_error_is_within_half_a_step() {
        let axis = AxisQuantizer::new(-4096.0, 1.0 / 256.0, 21);
        let mut rng = TestRng(1);
        for _ in 0..10_000 {
            let value = f64::from(rng.signed_unit()) * 4000.0;
            let code = axis.quantize(value).unwrap();
            assert!((axis.dequantize(code) - value).abs() <= axis.step() / 2.0 + 1e-9);
        }
    }

    #[test]
    fn axis_rejects_out_of_range_and_non_finite() {
        let axis = AxisQuantizer::new(0.0, 1.0, 4);
        assert_eq!(axis.max_value(), 15.0);
        assert_eq!(axis.quantize(15.4), Ok(15));
        assert_eq!(axis.quantize(15.6), Err(QuantizeError::OutOfRange));
        assert_eq!(axis.quantize(-0.6), Err(QuantizeError::OutOfRange));
        assert_eq!(axis.quantize(f64::NAN), Err(QuantizeError::NonFinite));
    }

    #[test]
    fn position_round_trip() {
        let axis = AxisQuantizer::new(-8192.0, 1.0 / 256.0, 22);
        let height = AxisQuantizer::new(-512.0, 1.0 / 64.0, 16);
        let profile = PositionProfile::new([axis, axis, height]);
        let position = [1234.567f32, -4321.25, 87.5];

        let mut writer = BitWriter::new();
        profile.write(&mut writer, position).unwrap();
        assert_eq!(writer.bit_len(), profile.bits() as usize);
        let bytes = writer.finish();
        let decoded = profile.read(&mut BitReader::new(&bytes)).unwrap();
        for (a, b) in decoded.iter().zip(position) {
            assert!((a - b).abs() < 0.01, "{a} vs {b}");
        }
    }

    #[test]
    fn position_out_of_range_writes_nothing() {
        let axis = AxisQuantizer::new(0.0, 1.0, 8);
        let profile = PositionProfile::new([axis; 3]);
        let mut writer = BitWriter::new();
        assert_eq!(
            profile.write(&mut writer, [1.0, 999.0, 1.0]),
            Err(QuantizeError::OutOfRange)
        );
        assert_eq!(writer.bit_len(), 0);
    }

    #[test]
    fn velocity_uses_escape_for_fast_motion() {
        let codec = VelocityCodec::default_profile();
        let slow = [12.3f32, -4.5, 0.0];
        let fast = [180.0f32, 0.0, -2.0];

        let mut writer = BitWriter::new();
        codec.write(&mut writer, slow).unwrap();
        let slow_bits = writer.bit_len();
        codec.write(&mut writer, fast).unwrap();
        assert_eq!(slow_bits, 1 + 36);
        assert_eq!(writer.bit_len() - slow_bits, 1 + 96);

        let bytes = writer.finish();
        let mut reader = BitReader::new(&bytes);
        let decoded_slow = codec.read(&mut reader).unwrap();
        for (a, b) in decoded_slow.iter().zip(slow) {
            assert!((a - b).abs() <= 0.025 + 1e-4);
        }
        assert_eq!(codec.read(&mut reader).unwrap(), fast);
        assert_eq!(
            codec.write(&mut BitWriter::new(), [f32::NAN, 0.0, 0.0]),
            Err(QuantizeError::NonFinite)
        );

        // An escape the writer would never produce is rejected.
        let mut writer = BitWriter::new();
        writer.write_bool(true);
        for value in slow {
            writer.write_f32(value);
        }
        let bytes = writer.finish();
        assert_eq!(
            codec.read(&mut BitReader::new(&bytes)),
            Err(DecodeError::InvalidValue)
        );
    }

    fn angle_between(a: [f32; 4], b: [f32; 4]) -> f32 {
        let dot: f32 = a.iter().zip(b).map(|(x, y)| x * y).sum();
        2.0 * dot.abs().min(1.0).acos()
    }

    #[test]
    fn quaternion_angular_error_is_small() {
        let codec = QuatCodec::new(9);
        assert_eq!(codec.total_bits(), 29);
        let mut rng = TestRng(42);
        let mut worst = 0.0f32;
        for _ in 0..10_000 {
            let raw = [
                rng.signed_unit(),
                rng.signed_unit(),
                rng.signed_unit(),
                rng.signed_unit(),
            ];
            let length = raw.iter().map(|c| c * c).sum::<f32>().sqrt();
            if length < 1e-3 {
                continue;
            }
            let rotation = raw.map(|c| c / length);
            let mut writer = BitWriter::new();
            codec.write(&mut writer, rotation).unwrap();
            let bytes = writer.finish();
            let decoded = codec.read(&mut BitReader::new(&bytes)).unwrap();
            worst = worst.max(angle_between(rotation, decoded));
        }
        assert!(worst < 0.01, "worst angular error {worst} rad");
    }

    #[test]
    fn quaternion_rejects_degenerate_input() {
        let codec = QuatCodec::new(9);
        let mut writer = BitWriter::new();
        assert_eq!(
            codec.write(&mut writer, [0.0; 4]),
            Err(QuantizeError::OutOfRange)
        );
        assert_eq!(
            codec.write(&mut writer, [f32::INFINITY, 0.0, 0.0, 1.0]),
            Err(QuantizeError::NonFinite)
        );
    }
}
