//! Fast per-query seeded non-cryptographic hasher for internal cache-resident
//! aggregation and hash-join execution.
//!
//! Each query draws a fresh 64-bit seed from `std::collections::hash_map::RandomState`,
//! preventing static HashDoS collisions while avoiding SipHash's ~40-cycle per-key
//! overhead on high-cardinality `GROUP BY` and `HASH JOIN` hot paths.

use std::collections::hash_map::RandomState;
use std::collections::HashMap;
use std::hash::{BuildHasher, Hash, Hasher};

const FX_K: u64 = 0x517c_c1b7_2722_0a95;

#[derive(Clone, Copy)]
pub(crate) struct SeededFastBuildHasher {
    seed: u64,
}

impl SeededFastBuildHasher {
    #[inline]
    pub(crate) fn new() -> Self {
        let seed = RandomState::new().hash_one(0x9e37_79b9_7f4a_7c15u64);
        Self { seed }
    }

    #[inline]
    pub(crate) fn hash_val<T: Hash + ?Sized>(&self, value: &T) -> u64 {
        let mut h = self.build_hasher();
        value.hash(&mut h);
        h.finish()
    }

    #[inline]
    pub(crate) fn hash_i64(&self, value: i64) -> u64 {
        mix64((value as u64).wrapping_add(self.seed))
    }
}

impl Default for SeededFastBuildHasher {
    fn default() -> Self {
        Self::new()
    }
}

impl BuildHasher for SeededFastBuildHasher {
    type Hasher = FastHasher;

    #[inline]
    fn build_hasher(&self) -> Self::Hasher {
        FastHasher { state: self.seed }
    }
}

pub(crate) struct FastHasher {
    state: u64,
}

impl FastHasher {
    #[inline]
    fn mix_word(&mut self, word: u64) {
        self.state = (self.state.rotate_left(5) ^ word).wrapping_mul(FX_K);
    }
}

impl Hasher for FastHasher {
    #[inline]
    fn finish(&self) -> u64 {
        mix64(self.state)
    }

    #[inline]
    fn write(&mut self, mut bytes: &[u8]) {
        while bytes.len() >= 8 {
            let word = u64::from_ne_bytes([
                bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
            ]);
            self.mix_word(word);
            bytes = &bytes[8..];
        }
        if bytes.len() >= 4 {
            let word = u32::from_ne_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]);
            self.mix_word(u64::from(word));
            bytes = &bytes[4..];
        }
        if bytes.len() >= 2 {
            let word = u16::from_ne_bytes([bytes[0], bytes[1]]);
            self.mix_word(u64::from(word));
            bytes = &bytes[2..];
        }
        if let Some(&b) = bytes.first() {
            self.mix_word(u64::from(b));
        }
    }

    #[inline]
    fn write_u8(&mut self, i: u8) {
        self.mix_word(u64::from(i));
    }

    #[inline]
    fn write_u16(&mut self, i: u16) {
        self.mix_word(u64::from(i));
    }

    #[inline]
    fn write_u32(&mut self, i: u32) {
        self.mix_word(u64::from(i));
    }

    #[inline]
    fn write_u64(&mut self, i: u64) {
        self.mix_word(i);
    }

    #[inline]
    fn write_i64(&mut self, i: i64) {
        self.mix_word(i as u64);
    }

    #[inline]
    fn write_usize(&mut self, i: usize) {
        self.mix_word(i as u64);
    }
}

/// SplitMix64 finalizer — provides strong avalanche across all 64 bits so both
/// high bits (used for radix partitioning) and low bits (used for HashMap
/// probing) are uniformly distributed.
#[inline(always)]
pub(crate) fn mix64(mut x: u64) -> u64 {
    x ^= x >> 30;
    x = x.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x ^= x >> 27;
    x = x.wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

pub(crate) type FastHashMap<K, V> = HashMap<K, V, SeededFastBuildHasher>;
