const SALTS: [u32; 8] = [
    0x47b6137b, 0x44974d91, 0x8824ad5b, 0xa2b7289d, 0x705495c7, 0x2df1424b, 0x9efc4947, 0x5c6bfb31,
];

#[repr(align(32))]
#[derive(Clone, Default, PartialEq, Eq)]
pub struct Block {
    words: [u32; 8],
}

impl std::fmt::Debug for Block {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Block({:08x?})", &self.words)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SplitBlockBloom {
    blocks: Vec<Block>,
    mask: usize,
}

impl SplitBlockBloom {
    pub fn with_capacity(n: usize) -> Self {
        let bits_needed = (n * 10).max(256);
        let blocks_needed = bits_needed.div_ceil(256);
        let num_blocks = blocks_needed.next_power_of_two();
        Self {
            blocks: vec![Block::default(); num_blocks],
            mask: num_blocks - 1,
        }
    }

    #[inline]
    pub fn insert(&mut self, key: u32) {
        let block_idx = (key as usize) & self.mask;
        let block = &mut self.blocks[block_idx];
        for (i, &salt) in SALTS.iter().enumerate() {
            let bit = key.wrapping_mul(salt) >> 27;
            block.words[i] |= 1u32 << bit;
        }
    }

    #[inline]
    pub fn insert_bytes(&mut self, key: &[u8]) {
        let h = stable_hash64(key);
        let block_idx = ((h >> 32) as usize) & self.mask;
        let probe_word = h as u32;
        let block = &mut self.blocks[block_idx];
        for (i, &salt) in SALTS.iter().enumerate() {
            let bit = probe_word.wrapping_mul(salt) >> 27;
            block.words[i] |= 1u32 << bit;
        }
    }

    #[inline]
    pub fn probe(&self, key: u32) -> bool {
        let block_idx = (key as usize) & self.mask;
        let block = &self.blocks[block_idx];
        for (i, &salt) in SALTS.iter().enumerate() {
            let bit = key.wrapping_mul(salt) >> 27;
            if block.words[i] & (1u32 << bit) == 0 {
                return false;
            }
        }
        true
    }

    #[inline]
    pub fn probe_bytes(&self, key: &[u8]) -> bool {
        let h = stable_hash64(key);
        let block_idx = ((h >> 32) as usize) & self.mask;
        let probe_word = h as u32;
        let block = &self.blocks[block_idx];
        for (i, &salt) in SALTS.iter().enumerate() {
            let bit = probe_word.wrapping_mul(salt) >> 27;
            if block.words[i] & (1u32 << bit) == 0 {
                return false;
            }
        }
        true
    }

    pub(crate) fn compact(&mut self) {
        let original_len = self.blocks.len();
        while self.blocks.len() > 1 {
            let half = self.blocks.len() / 2;
            let can_fold =
                self.blocks[..half]
                    .iter()
                    .zip(&self.blocks[half..])
                    .all(|(left, right)| {
                        left.words
                            .iter()
                            .zip(right.words)
                            .all(|(left, right)| (left | right).count_ones() <= u32::BITS / 2)
                    });
            if !can_fold {
                break;
            }
            for index in 0..half {
                for word in 0..8 {
                    self.blocks[index].words[word] |= self.blocks[index + half].words[word];
                }
            }
            self.blocks.truncate(half);
            self.mask = half - 1;
        }
        if self.blocks.len() != original_len {
            self.blocks.shrink_to_fit();
        }
    }

    pub fn num_blocks(&self) -> usize {
        self.blocks.len()
    }

    pub fn byte_size(&self) -> usize {
        self.blocks.len() * 32
    }

    pub fn union_inplace(&mut self, other: &SplitBlockBloom) -> bool {
        if self.blocks.len() != other.blocks.len() {
            return false;
        }
        for (left, right) in self.blocks.iter_mut().zip(&other.blocks) {
            for (left_word, right_word) in left.words.iter_mut().zip(right.words) {
                *left_word |= right_word;
            }
        }
        true
    }

    pub fn fill_ratio(&self) -> f64 {
        let total_words = self.blocks.len() * 8;
        if total_words == 0 {
            return 0.0;
        }
        let filled_words = self
            .blocks
            .iter()
            .flat_map(|block| block.words)
            .filter(|word| *word != 0)
            .count();
        filled_words as f64 / total_words as f64
    }

    pub fn to_bytes(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(4 + self.blocks.len() * 32);
        out.extend_from_slice(&(self.blocks.len() as u32).to_le_bytes());
        for block in &self.blocks {
            for &w in &block.words {
                out.extend_from_slice(&w.to_le_bytes());
            }
        }
        out
    }

    pub fn from_bytes(bytes: &[u8]) -> Option<Self> {
        if bytes.len() < 4 {
            return None;
        }
        let num_blocks = u32::from_le_bytes(bytes[0..4].try_into().ok()?) as usize;
        if num_blocks == 0 || !num_blocks.is_power_of_two() {
            return None;
        }
        if bytes.len() < 4 + num_blocks * 32 {
            return None;
        }
        let mut blocks = Vec::with_capacity(num_blocks);
        let mut cur = 4;
        for _ in 0..num_blocks {
            let mut words = [0u32; 8];
            for w in &mut words {
                *w = u32::from_le_bytes(bytes[cur..cur + 4].try_into().ok()?);
                cur += 4;
            }
            blocks.push(Block { words });
        }
        Some(Self {
            blocks,
            mask: num_blocks - 1,
        })
    }
}

pub fn stable_hash64(bytes: &[u8]) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325u64;
    for &byte in bytes {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash ^= hash >> 33;
    hash = hash.wrapping_mul(0xff51_afd7_ed55_8ccd);
    hash ^= hash >> 33;
    hash = hash.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
    hash ^ (hash >> 33)
}

pub fn hash_bytes_u32(bytes: &[u8]) -> u32 {
    use std::hash::{Hash, Hasher};
    let mut h = std::collections::hash_map::DefaultHasher::new();
    bytes.hash(&mut h);
    let bits = h.finish();
    (bits ^ (bits >> 32)) as u32
}

pub fn hash_value_u32(v: &reddb_types::Value) -> u32 {
    use std::hash::{Hash, Hasher};
    let mut h = std::collections::hash_map::DefaultHasher::new();
    v.hash(&mut h);
    let bits = h.finish();
    (bits ^ (bits >> 32)) as u32
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_insert_then_probe() {
        let mut bloom = SplitBlockBloom::with_capacity(100);
        for i in 0u32..100 {
            bloom.insert(i);
        }
        for i in 0u32..100 {
            assert!(bloom.probe(i), "false negative for key {i}");
        }
    }

    #[test]
    fn test_absent_key_may_return_false() {
        let mut bloom = SplitBlockBloom::with_capacity(1000);
        for i in 0u32..1000 {
            bloom.insert(i * 2);
        }
        for i in 0u32..1000 {
            assert!(bloom.probe(i * 2), "false negative for key {}", i * 2);
        }
    }

    #[test]
    fn to_bytes_from_bytes_round_trips_and_keeps_no_false_negatives() {
        let mut bloom = SplitBlockBloom::with_capacity(500);
        for i in 0u32..500 {
            bloom.insert(i.wrapping_mul(2_654_435_761));
        }
        let blob = bloom.to_bytes();
        let restored = SplitBlockBloom::from_bytes(&blob).expect("round-trips");
        assert_eq!(restored, bloom);
        for i in 0u32..500 {
            assert!(restored.probe(i.wrapping_mul(2_654_435_761)));
        }
    }

    #[test]
    fn compact_preserves_keys_and_serialized_routing() {
        for distinct in [1u64, 4, 16, 64, 128, 200, 255, 256] {
            let mut bloom = SplitBlockBloom::with_capacity(8192);
            for value in 0u64..8192 {
                bloom.insert(hash_bytes_u32(&(value % distinct).to_le_bytes()));
            }
            let original_size = bloom.byte_size();
            bloom.compact();
            assert!(bloom.byte_size() < original_size);
            let restored = SplitBlockBloom::from_bytes(&bloom.to_bytes()).expect("compacted bloom");
            for value in 0..distinct {
                assert!(restored.probe(hash_bytes_u32(&value.to_le_bytes())));
            }
            let compacted = bloom.clone();
            bloom.compact();
            assert_eq!(bloom, compacted);
        }
    }

    #[test]
    fn compact_preserves_byte_key_routing_and_dense_filters() {
        let mut sparse = SplitBlockBloom::with_capacity(8192);
        for value in 0u64..16 {
            sparse.insert_bytes(&value.to_le_bytes());
        }
        sparse.compact();
        let restored =
            SplitBlockBloom::from_bytes(&sparse.to_bytes()).expect("compacted byte bloom");
        for value in 0u64..16 {
            assert!(restored.probe_bytes(&value.to_le_bytes()));
        }

        let mut dense = SplitBlockBloom::with_capacity(128);
        for value in 0u64..128 {
            dense.insert(hash_bytes_u32(&value.to_le_bytes()));
        }
        let original = dense.clone();
        dense.compact();
        assert_eq!(
            dense, original,
            "dense filters should not pay for a rebuild"
        );
    }

    #[test]
    fn from_bytes_rejects_truncated_or_non_power_of_two() {
        assert!(SplitBlockBloom::from_bytes(&[]).is_none());
        assert!(SplitBlockBloom::from_bytes(&[1, 2, 3]).is_none());
        assert!(SplitBlockBloom::from_bytes(&3u32.to_le_bytes()).is_none());
        assert!(SplitBlockBloom::from_bytes(&2u32.to_le_bytes()).is_none());
    }

    #[test]
    fn hash_bytes_u32_is_stable_across_calls() {
        let a = hash_bytes_u32(&7u64.to_le_bytes());
        let b = hash_bytes_u32(&7u64.to_le_bytes());
        assert_eq!(a, b);
    }

    #[test]
    fn test_false_positive_rate_approximately_one_percent() {
        const N: usize = 10_000;
        let mut bloom = SplitBlockBloom::with_capacity(N);
        for i in 0u32..N as u32 {
            bloom.insert(i);
        }
        let mut fp = 0usize;
        let probes = 10_000usize;
        for i in N as u32..(N as u32 + probes as u32) {
            if bloom.probe(i) {
                fp += 1;
            }
        }
        let fpr = fp as f64 / probes as f64;
        assert!(fpr < 0.05, "FPR too high: {fpr:.3}");
    }

    #[test]
    fn insert_bytes_has_no_false_negatives() {
        const N: usize = 10_000;
        let mut bloom = SplitBlockBloom::with_capacity(N);
        for i in 0..N as u64 {
            bloom.insert_bytes(&byte_key(i));
        }
        for i in 0..N as u64 {
            assert!(
                bloom.probe_bytes(&byte_key(i)),
                "false negative for key {i}"
            );
        }
    }

    #[test]
    fn insert_bytes_false_positive_rate_stays_below_two_percent() {
        const N: usize = 10_000;
        let mut bloom = SplitBlockBloom::with_capacity(N);
        for i in 0..N as u64 {
            bloom.insert_bytes(&byte_key(i));
        }
        let mut fp = 0usize;
        let probes = 10_000usize;
        for i in N as u64..(N + probes) as u64 {
            if bloom.probe_bytes(&byte_key(i)) {
                fp += 1;
            }
        }
        let fpr = fp as f64 / probes as f64;
        assert!(fpr < 0.02, "FPR too high: {fpr:.3}");
    }

    #[test]
    fn bytes_round_trip_keeps_no_false_negatives() {
        const N: usize = 10_000;
        let mut bloom = SplitBlockBloom::with_capacity(N);
        for i in 0..N as u64 {
            bloom.insert_bytes(&byte_key(i));
        }
        let blob = bloom.to_bytes();
        let restored = SplitBlockBloom::from_bytes(&blob).expect("round-trips");
        assert_eq!(restored, bloom);
        for i in 0..N as u64 {
            assert!(
                restored.probe_bytes(&byte_key(i)),
                "false negative for key {i}"
            );
        }
    }

    #[test]
    fn bytes_hashing_agrees_across_filters() {
        const N: usize = 10_000;
        let mut a = SplitBlockBloom::with_capacity(N);
        let mut b = SplitBlockBloom::with_capacity(N);
        for i in 0..N as u64 {
            let key = byte_key(i);
            a.insert_bytes(&key);
            b.insert_bytes(&key);
        }
        assert_eq!(a, b);
        for i in 0..N as u64 {
            let key = byte_key(i);
            assert_eq!(a.probe_bytes(&key), b.probe_bytes(&key));
            assert!(a.probe_bytes(&key), "false negative for key {i}");
        }
    }

    #[test]
    fn union_inplace_merges_matching_block_counts() {
        let mut a = SplitBlockBloom::with_capacity(1024);
        let mut b = SplitBlockBloom::with_capacity(1024);
        a.insert_bytes(b"one");
        b.insert_bytes(b"two");

        assert!(a.union_inplace(&b));
        assert!(a.probe_bytes(b"one"));
        assert!(a.probe_bytes(b"two"));
    }

    #[test]
    fn union_inplace_rejects_mismatched_block_counts() {
        let mut a = SplitBlockBloom::with_capacity(1024);
        let b = SplitBlockBloom::with_capacity(4096);

        assert!(!a.union_inplace(&b));
    }

    fn byte_key(i: u64) -> [u8; 16] {
        let mut key = [0u8; 16];
        key[..8].copy_from_slice(&i.to_le_bytes());
        key[8..].copy_from_slice(&i.wrapping_mul(0x9e37_79b9_7f4a_7c15).to_le_bytes());
        key
    }
}
