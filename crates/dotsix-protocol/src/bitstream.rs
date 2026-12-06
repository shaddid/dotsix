//! Bit-level writer and reader.
//!
//! Bits are packed least-significant first. The writer works on trusted, locally
//! produced data, so misuse (such as asking for more than 64 bits) is a
//! programming error and panics. The reader handles untrusted network input and
//! never panics: every failure is a [`DecodeError`].

use core::fmt;

/// Why decoding untrusted input failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DecodeError {
    /// The input ended before the value was complete.
    UnexpectedEnd,
    /// The bits were present but do not form a valid value.
    InvalidValue,
    /// A length or variable-length integer exceeded its allowed maximum.
    TooLarge,
}

impl fmt::Display for DecodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::UnexpectedEnd => "input ended before the value was complete",
            Self::InvalidValue => "decoded bits do not form a valid value",
            Self::TooLarge => "value exceeds its allowed maximum",
        })
    }
}

impl std::error::Error for DecodeError {}

fn low_mask(bits: u32) -> u64 {
    if bits >= 64 {
        u64::MAX
    } else {
        (1u64 << bits) - 1
    }
}

/// Returns whether `value` fits in a two's-complement field of `bits` bits.
pub fn fits_signed(value: i64, bits: u32) -> bool {
    match bits {
        0 => value == 0,
        64.. => true,
        _ => {
            let max = (1i64 << (bits - 1)) - 1;
            (-max - 1..=max).contains(&value)
        }
    }
}

/// Packs values into a byte buffer bit by bit.
#[derive(Debug, Default, Clone)]
pub struct BitWriter {
    bytes: Vec<u8>,
    /// Pending bits not yet flushed to `bytes`; always fewer than 8 between calls.
    scratch: u64,
    scratch_bits: u32,
}

impl BitWriter {
    /// Creates an empty writer.
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates an empty writer with room for `bytes` bytes, so steady-state
    /// encoding can reuse one allocation (plan section 4.2).
    pub fn with_capacity(bytes: usize) -> Self {
        Self {
            bytes: Vec::with_capacity(bytes),
            ..Self::default()
        }
    }

    /// Creates an empty writer that writes into `buffer`, keeping its
    /// allocation; [`finish`](Self::finish) hands the buffer back.
    pub fn reuse(mut buffer: Vec<u8>) -> Self {
        buffer.clear();
        Self {
            bytes: buffer,
            scratch: 0,
            scratch_bits: 0,
        }
    }

    /// Clears the writer but keeps its allocation.
    pub fn clear(&mut self) {
        self.bytes.clear();
        self.scratch = 0;
        self.scratch_bits = 0;
    }

    /// Writes the low `bits` bits of `value`. Higher bits are ignored.
    ///
    /// # Panics
    ///
    /// Panics if `bits` is greater than 64.
    pub fn write_bits(&mut self, value: u64, bits: u32) {
        assert!(bits <= 64, "cannot write more than 64 bits at once");
        let value = value & low_mask(bits);
        if bits > 32 {
            self.write_chunk(value & 0xFFFF_FFFF, 32);
            self.write_chunk(value >> 32, bits - 32);
        } else {
            self.write_chunk(value, bits);
        }
    }

    fn write_chunk(&mut self, value: u64, bits: u32) {
        debug_assert!(bits <= 32 && self.scratch_bits < 8);
        self.scratch |= value << self.scratch_bits;
        self.scratch_bits += bits;
        while self.scratch_bits >= 8 {
            self.bytes.push(self.scratch as u8);
            self.scratch >>= 8;
            self.scratch_bits -= 8;
        }
    }

    /// Writes one bit.
    pub fn write_bool(&mut self, value: bool) {
        self.write_bits(u64::from(value), 1);
    }

    /// Writes a signed value in two's complement using `bits` bits.
    ///
    /// # Panics
    ///
    /// Panics if `bits` is 0 or greater than 64, or if `value` does not fit.
    pub fn write_signed(&mut self, value: i64, bits: u32) {
        assert!((1..=64).contains(&bits), "signed fields need 1 to 64 bits");
        assert!(
            fits_signed(value, bits),
            "{value} does not fit in {bits} signed bits"
        );
        self.write_bits(value as u64, bits);
    }

    /// Writes an unsigned integer in 7-bit groups with a continuation bit
    /// (LEB128 layout, 1 to 10 bytes).
    pub fn write_varint(&mut self, mut value: u64) {
        loop {
            let group = value & 0x7F;
            value >>= 7;
            if value == 0 {
                self.write_bits(group, 8);
                return;
            }
            self.write_bits(group | 0x80, 8);
        }
    }

    /// Writes the raw bits of an `f32`.
    pub fn write_f32(&mut self, value: f32) {
        self.write_bits(u64::from(value.to_bits()), 32);
    }

    /// Number of bits written so far.
    pub fn bit_len(&self) -> usize {
        self.bytes.len() * 8 + self.scratch_bits as usize
    }

    /// Number of bytes the output will occupy, including the final partial byte.
    pub fn byte_len(&self) -> usize {
        self.bit_len().div_ceil(8)
    }

    /// Returns the packed bytes. The final partial byte is padded with zero bits.
    pub fn finish(mut self) -> Vec<u8> {
        if self.scratch_bits > 0 {
            self.bytes.push(self.scratch as u8);
        }
        self.bytes
    }
}

/// Reads values packed by [`BitWriter`] from untrusted input.
#[derive(Debug, Clone)]
pub struct BitReader<'a> {
    bytes: &'a [u8],
    bit_pos: usize,
}

impl<'a> BitReader<'a> {
    /// Starts reading at the first bit of `bytes`.
    pub fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, bit_pos: 0 }
    }

    /// Bits not yet consumed, including any zero padding in the final byte.
    pub fn remaining_bits(&self) -> usize {
        self.bytes.len() * 8 - self.bit_pos
    }

    /// Bits consumed so far.
    pub fn bit_position(&self) -> usize {
        self.bit_pos
    }

    /// Confirms that only the final byte's zero padding remains, so a message
    /// decoded from a whole buffer has exactly one valid encoding.
    pub fn finish(&self) -> Result<(), DecodeError> {
        let remaining = self.remaining_bits();
        if remaining >= 8 {
            return Err(DecodeError::InvalidValue);
        }
        if self.clone().read_bits(remaining as u32)? != 0 {
            return Err(DecodeError::InvalidValue);
        }
        Ok(())
    }

    /// Reads `bits` bits as an unsigned value.
    pub fn read_bits(&mut self, bits: u32) -> Result<u64, DecodeError> {
        if bits > 64 {
            return Err(DecodeError::InvalidValue);
        }
        if self.remaining_bits() < bits as usize {
            return Err(DecodeError::UnexpectedEnd);
        }
        let mut value = 0u64;
        let mut done = 0u32;
        while done < bits {
            // In bounds: the remaining-bits check above covers every byte touched.
            let byte = u64::from(self.bytes[self.bit_pos / 8]);
            let offset = (self.bit_pos % 8) as u32;
            let take = (8 - offset).min(bits - done);
            value |= ((byte >> offset) & low_mask(take)) << done;
            done += take;
            self.bit_pos += take as usize;
        }
        Ok(value)
    }

    /// Reads one bit.
    pub fn read_bool(&mut self) -> Result<bool, DecodeError> {
        Ok(self.read_bits(1)? == 1)
    }

    /// Reads a two's-complement value of `bits` bits and sign-extends it.
    pub fn read_signed(&mut self, bits: u32) -> Result<i64, DecodeError> {
        if !(1..=64).contains(&bits) {
            return Err(DecodeError::InvalidValue);
        }
        let raw = self.read_bits(bits)?;
        let shift = 64 - bits;
        Ok(((raw << shift) as i64) >> shift)
    }

    /// Reads a varint written by [`BitWriter::write_varint`]. Rejects overlong
    /// and non-canonical encodings, so each value has exactly one encoding.
    pub fn read_varint(&mut self) -> Result<u64, DecodeError> {
        let mut result = 0u64;
        for group_index in 0..10u32 {
            let byte = self.read_bits(8)?;
            let group = byte & 0x7F;
            let shift = group_index * 7;
            if shift == 63 && group > 1 {
                return Err(DecodeError::TooLarge);
            }
            result |= group << shift;
            if byte & 0x80 == 0 {
                if group_index > 0 && group == 0 {
                    return Err(DecodeError::InvalidValue);
                }
                return Ok(result);
            }
        }
        Err(DecodeError::TooLarge)
    }

    /// Reads a varint and rejects values above `max`.
    pub fn read_varint_max(&mut self, max: u64) -> Result<u64, DecodeError> {
        let value = self.read_varint()?;
        if value > max {
            return Err(DecodeError::TooLarge);
        }
        Ok(value)
    }

    /// Reads the raw bits of an `f32`, including NaN and infinities.
    pub fn read_f32(&mut self) -> Result<f32, DecodeError> {
        Ok(f32::from_bits(self.read_bits(32)? as u32))
    }

    /// Reads an `f32` and rejects NaN and infinities.
    pub fn read_finite_f32(&mut self) -> Result<f32, DecodeError> {
        let value = self.read_f32()?;
        if value.is_finite() {
            Ok(value)
        } else {
            Err(DecodeError::InvalidValue)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mixed_widths_round_trip() {
        let fields: &[(u64, u32)] = &[
            (1, 1),
            (0, 1),
            (5, 3),
            (0x3FF, 10),
            (0xDEAD_BEEF, 32),
            (0x1_2345_6789, 33),
            (u64::MAX, 64),
            (0, 0),
            (0x7F, 7),
        ];
        let mut writer = BitWriter::new();
        for &(value, bits) in fields {
            writer.write_bits(value, bits);
        }
        let expected_bits: u32 = fields.iter().map(|&(_, bits)| bits).sum();
        assert_eq!(writer.bit_len(), expected_bits as usize);

        let bytes = writer.finish();
        let mut reader = BitReader::new(&bytes);
        for &(value, bits) in fields {
            assert_eq!(reader.read_bits(bits), Ok(value), "{bits}-bit field");
        }
    }

    #[test]
    fn write_ignores_bits_above_width() {
        let mut writer = BitWriter::new();
        writer.write_bits(0xFF, 4);
        let bytes = writer.finish();
        assert_eq!(BitReader::new(&bytes).read_bits(8), Ok(0x0F));
    }

    #[test]
    fn signed_round_trip_and_bounds() {
        let cases = [
            (-1i64, 1),
            (0, 1),
            (-2048, 12),
            (2047, 12),
            (i64::MIN, 64),
            (i64::MAX, 64),
        ];
        let mut writer = BitWriter::new();
        for &(value, bits) in &cases {
            writer.write_signed(value, bits);
        }
        let bytes = writer.finish();
        let mut reader = BitReader::new(&bytes);
        for &(value, bits) in &cases {
            assert_eq!(reader.read_signed(bits), Ok(value));
        }
        assert!(!fits_signed(2048, 12));
        assert!(!fits_signed(-2049, 12));
        assert!(fits_signed(0, 0));
    }

    #[test]
    fn varint_round_trip() {
        let values = [
            0,
            1,
            127,
            128,
            300,
            16_383,
            16_384,
            u64::from(u32::MAX),
            u64::MAX,
        ];
        let mut writer = BitWriter::new();
        for &value in &values {
            writer.write_varint(value);
        }
        let bytes = writer.finish();
        let mut reader = BitReader::new(&bytes);
        for &value in &values {
            assert_eq!(reader.read_varint(), Ok(value));
        }
    }

    #[test]
    fn varint_rejects_bad_encodings() {
        // Non-canonical: 0 encoded in two bytes.
        assert_eq!(
            BitReader::new(&[0x80, 0x00]).read_varint(),
            Err(DecodeError::InvalidValue)
        );
        // Eleven continuation bytes.
        assert_eq!(
            BitReader::new(&[0xFF; 11]).read_varint(),
            Err(DecodeError::TooLarge)
        );
        // Tenth byte carries more than the one remaining bit.
        let mut overflow = [0xFF; 10];
        overflow[9] = 0x02;
        assert_eq!(
            BitReader::new(&overflow).read_varint(),
            Err(DecodeError::TooLarge)
        );
        // Truncated.
        assert_eq!(
            BitReader::new(&[0x80]).read_varint(),
            Err(DecodeError::UnexpectedEnd)
        );
        // Above the caller's limit.
        assert_eq!(
            BitReader::new(&[0x7F]).read_varint_max(100),
            Err(DecodeError::TooLarge)
        );
    }

    #[test]
    fn reader_reports_end_without_consuming() {
        let mut reader = BitReader::new(&[0xAB]);
        assert_eq!(reader.read_bits(9), Err(DecodeError::UnexpectedEnd));
        assert_eq!(reader.bit_position(), 0);
        assert_eq!(reader.read_bits(8), Ok(0xAB));
        assert_eq!(reader.read_bits(65), Err(DecodeError::InvalidValue));
    }

    #[test]
    fn finish_rejects_trailing_data_and_nonzero_padding() {
        let mut reader = BitReader::new(&[0b0000_0101]);
        assert_eq!(reader.read_bits(3), Ok(5));
        assert_eq!(reader.finish(), Ok(()));

        let mut reader = BitReader::new(&[0b0000_1101]);
        assert_eq!(reader.read_bits(3), Ok(5));
        assert_eq!(reader.finish(), Err(DecodeError::InvalidValue));

        let reader = BitReader::new(&[0, 0]);
        assert_eq!(reader.finish(), Err(DecodeError::InvalidValue));
        assert_eq!(BitReader::new(&[]).finish(), Ok(()));
    }

    #[test]
    fn finite_f32_rejects_nan_and_infinity() {
        let mut writer = BitWriter::new();
        writer.write_f32(1.5);
        writer.write_f32(f32::NAN);
        writer.write_f32(f32::INFINITY);
        let bytes = writer.finish();
        let mut reader = BitReader::new(&bytes);
        assert_eq!(reader.read_finite_f32(), Ok(1.5));
        assert_eq!(reader.read_finite_f32(), Err(DecodeError::InvalidValue));
        assert_eq!(reader.read_finite_f32(), Err(DecodeError::InvalidValue));
    }

    #[test]
    fn clear_keeps_writer_reusable() {
        let mut writer = BitWriter::with_capacity(64);
        writer.write_bits(0b101, 3);
        writer.clear();
        writer.write_bits(0xAA, 8);
        assert_eq!(writer.byte_len(), 1);
        assert_eq!(writer.finish(), vec![0xAA]);
    }
}
