#![deny(
    clippy::unwrap_used,
    clippy::too_many_lines,
    clippy::cast_possible_truncation
)]

use std::ops::Range;

/// Pure-Rust SplitMix64 + xoshiro256++ deterministic PRNG.
///
/// Identical seeds always emit byte-for-byte identical event sequences across platforms.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SimRng {
    seed: u64,
    state: [u64; 4],
}

fn splitmix64_step(state: &mut u64) -> u64 {
    *state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
    let mut z = *state;
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

impl SimRng {
    pub fn from_seed(seed: u64) -> Self {
        let mut sm = seed;
        let state = [
            splitmix64_step(&mut sm),
            splitmix64_step(&mut sm),
            splitmix64_step(&mut sm),
            splitmix64_step(&mut sm),
        ];
        assert!(
            state != [0, 0, 0, 0],
            "invariant: xoshiro256++ state seeded by SplitMix64 must be non-zero"
        );
        Self { seed, state }
    }

    pub const fn seed(&self) -> u64 {
        self.seed
    }

    pub fn next_u64(&mut self) -> u64 {
        let result = self.state[0]
            .wrapping_add(self.state[3])
            .rotate_left(23)
            .wrapping_add(self.state[0]);
        let t = self.state[1] << 17;
        self.state[2] ^= self.state[0];
        self.state[3] ^= self.state[1];
        self.state[1] ^= self.state[2];
        self.state[0] ^= self.state[3];
        self.state[2] ^= t;
        self.state[3] = self.state[3].rotate_left(45);
        result
    }

    pub fn next_u128(&mut self) -> u128 {
        let hi = u128::from(self.next_u64());
        let lo = u128::from(self.next_u64());
        (hi << 64) | lo
    }

    pub fn gen_range(&mut self, range: Range<u64>) -> u64 {
        assert!(
            range.start < range.end,
            "invariant: SimRng::gen_range requires non-empty range ({}..{})",
            range.start,
            range.end
        );
        let span = range.end - range.start;
        if span == 1 {
            return range.start;
        }
        let threshold = u64::MAX - (u64::MAX % span);
        loop {
            let sample = self.next_u64();
            if sample < threshold {
                return range.start + (sample % span);
            }
        }
    }

    pub fn gen_usize(&mut self, range: Range<usize>) -> usize {
        assert!(
            range.start < range.end,
            "invariant: SimRng::gen_usize requires non-empty range ({}..{})",
            range.start,
            range.end
        );
        let start = u64::try_from(range.start).expect("invariant: usize fits u64");
        let end = u64::try_from(range.end).expect("invariant: usize fits u64");
        let drawn = self.gen_range(start..end);
        usize::try_from(drawn).expect("invariant: drawn value fits usize")
    }

    pub fn gen_i64_inclusive(&mut self, min: i64, max: i64) -> i64 {
        assert!(
            min <= max,
            "invariant: SimRng::gen_i64_inclusive requires min ({min}) <= max ({max})"
        );
        let span = min.abs_diff(max);
        if span == u64::MAX {
            return i64::from_le_bytes(self.next_u64().to_le_bytes());
        }
        let offset = self.gen_range(0..(span + 1));
        min.checked_add_unsigned(offset)
            .expect("invariant: offset within inclusive [min, max] cannot overflow i64")
    }

    pub fn chance_pct(&mut self, pct: u8) -> bool {
        assert!(
            pct <= 100,
            "invariant: SimRng::chance_pct requires percentage in 0..=100, got {pct}"
        );
        if pct == 0 {
            return false;
        }
        if pct == 100 {
            return true;
        }
        self.gen_range(0..100) < u64::from(pct)
    }

    pub fn shuffle<T>(&mut self, slice: &mut [T]) {
        for index in (1..slice.len()).rev() {
            let swap_index = self.gen_usize(0..(index + 1));
            slice.swap(index, swap_index);
        }
    }

    pub fn pick<'a, T>(&mut self, slice: &'a [T]) -> Option<&'a T> {
        if slice.is_empty() {
            return None;
        }
        let index = self.gen_usize(0..slice.len());
        Some(&slice[index])
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn identical_seeds_produce_identical_streams() {
        let mut left = SimRng::from_seed(0xdead_beef_cafe_0001);
        let mut right = SimRng::from_seed(0xdead_beef_cafe_0001);
        assert_eq!(left.seed(), right.seed());
        for _ in 0..256 {
            assert_eq!(left.next_u64(), right.next_u64());
        }
    }

    #[test]
    fn ranges_percentages_and_slice_helpers_respect_bounds() {
        let mut rng = SimRng::from_seed(42);
        for _ in 0..200 {
            let val = rng.gen_range(10..25);
            assert!((10..25).contains(&val));
            let signed = rng.gen_i64_inclusive(-250, 250);
            assert!((-250..=250).contains(&signed));
            assert!(!rng.chance_pct(0));
            assert!(rng.chance_pct(100));
        }

        let mut items = [1u32, 2, 3, 4, 5, 6];
        rng.shuffle(&mut items);
        let mut sorted = items;
        sorted.sort_unstable();
        assert_eq!(sorted, [1, 2, 3, 4, 5, 6]);

        let empty: [u32; 0] = [];
        assert_eq!(rng.pick(&empty), None);
        let chosen = rng.pick(&items).expect("non-empty slice yields element");
        assert!(items.contains(chosen));
    }
}
