//! Decoders must never panic on arbitrary bytes (plan section 12.2, DR-001).
//!
//! This is a stable-toolchain stand-in for coverage-guided fuzzing, which will
//! be added with `cargo-fuzz` once the message formats exist.

use dotsix_protocol::bitstream::BitReader;
use dotsix_protocol::ghost::{GhostIndex, index_bits};
use dotsix_protocol::quant::{AxisQuantizer, PositionProfile, QuatCodec, VelocityCodec};

struct Rng(u64);

impl Rng {
    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
}

#[test]
fn decoders_survive_random_bytes() {
    let mut rng = Rng(0x5EED);
    let position = PositionProfile::new([AxisQuantizer::new(-8192.0, 1.0 / 256.0, 22); 3]);
    let velocity = VelocityCodec::default_profile();
    let rotation = QuatCodec::new(9);
    let ghost_capacity = 1500;
    let ghost_bits = index_bits(ghost_capacity);

    for _ in 0..20_000 {
        let len = (rng.next_u64() % 48) as usize;
        let bytes: Vec<u8> = (0..len).map(|_| rng.next_u64() as u8).collect();
        let mut reader = BitReader::new(&bytes);

        // Decode a random sequence of field types until the input runs out.
        for _ in 0..32 {
            let outcome = match rng.next_u64() % 8 {
                0 => reader.read_bits((rng.next_u64() % 70) as u32).map(drop),
                1 => reader.read_signed((rng.next_u64() % 70) as u32).map(drop),
                2 => reader.read_varint().map(drop),
                3 => reader.read_finite_f32().map(drop),
                4 => position.read(&mut reader).map(drop),
                5 => velocity.read(&mut reader).map(drop),
                6 => rotation.read(&mut reader).map(|q| {
                    let length: f32 = q.iter().map(|c| c * c).sum::<f32>().sqrt();
                    assert!(
                        (length - 1.0).abs() < 1e-3,
                        "decoded rotation not normalized"
                    );
                }),
                _ => GhostIndex::read(&mut reader, ghost_bits, ghost_capacity).map(|index| {
                    assert!(index.0 < ghost_capacity);
                }),
            };
            if outcome.is_err() && reader.remaining_bits() == 0 {
                break;
            }
        }
    }
}
