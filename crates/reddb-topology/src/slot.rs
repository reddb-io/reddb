pub const PRODUCTION_HASH_SLOT_COUNT: u16 = 16_384;

pub const HASH_SLOT_GOLDEN_VECTORS: &[(&[u8], u16)] = &[
    (b"", 8614),
    (b"a", 9299),
    (b"tenant-1", 14328),
    (b"tenant-2", 7800),
    (b"user:42", 14733),
    (b"orders:1001", 5554),
    (b"caf\xc3\xa9", 6232),
    (b"\x00\x01\x02\xff", 13669),
    (
        b"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef-long",
        7421,
    ),
];

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct HashSlot(u16);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HashSlotError {
    attempted: u16,
}

impl HashSlotError {
    pub fn attempted(self) -> u16 {
        self.attempted
    }
}

impl std::fmt::Display for HashSlotError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "hash slot {} is outside the valid 0..{} range",
            self.attempted, PRODUCTION_HASH_SLOT_COUNT
        )
    }
}

impl std::error::Error for HashSlotError {}

impl HashSlot {
    pub fn new(value: u16) -> Result<Self, HashSlotError> {
        if value >= PRODUCTION_HASH_SLOT_COUNT {
            return Err(HashSlotError { attempted: value });
        }
        Ok(Self(value))
    }
    pub fn value(self) -> u16 {
        self.0
    }
    pub fn range_key(self) -> [u8; 2] {
        self.0.to_be_bytes()
    }
}

pub fn hash_shard_key_to_slot(shard_key: &[u8]) -> HashSlot {
    let digest = blake3::hash(shard_key);
    let mut prefix = [0u8; 8];
    prefix.copy_from_slice(&digest.as_bytes()[..8]);
    let slot = (u64::from_be_bytes(prefix) % u64::from(PRODUCTION_HASH_SLOT_COUNT)) as u16;
    HashSlot(slot)
}

pub fn hash_shard_key_to_range_key(shard_key: &[u8]) -> [u8; 2] {
    hash_shard_key_to_slot(shard_key).range_key()
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn hash_slots_are_bounded_by_the_production_slot_count() {
        assert_eq!(HashSlot::new(0).unwrap().value(), 0);
        assert_eq!(
            HashSlot::new(PRODUCTION_HASH_SLOT_COUNT - 1)
                .unwrap()
                .value(),
            PRODUCTION_HASH_SLOT_COUNT - 1
        );
        let err = HashSlot::new(PRODUCTION_HASH_SLOT_COUNT).unwrap_err();
        assert_eq!(err.attempted(), PRODUCTION_HASH_SLOT_COUNT);
    }
    #[test]
    fn range_key_preserves_numeric_slot_order() {
        let before = HashSlot::new(255).unwrap().range_key();
        let after = HashSlot::new(256).unwrap().range_key();
        assert!(before < after);
    }
    #[test]
    fn shard_key_hashing_is_stable_and_in_range() {
        let first = hash_shard_key_to_slot(b"tenant:42");
        let second = hash_shard_key_to_slot(b"tenant:42");
        assert_eq!(first, second);
        assert!(first.value() < PRODUCTION_HASH_SLOT_COUNT);
    }
}
