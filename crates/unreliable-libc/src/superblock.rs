pub const SLOT_BYTES: usize = 64;
pub const SUPERBLOCK_BYTES: usize = SLOT_BYTES * 2;
const MAGIC: &[u8; 8] = b"DSTSBLK1";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Superblock {
    pub generation: u64,
    pub committed_lsn: u64,
}

impl Superblock {
    pub fn encode(&self) -> [u8; SLOT_BYTES] {
        let mut slot = [0u8; SLOT_BYTES];
        slot[0..8].copy_from_slice(MAGIC);
        slot[8..16].copy_from_slice(&self.generation.to_le_bytes());
        slot[16..24].copy_from_slice(&self.committed_lsn.to_le_bytes());
        let crc = crc32(&slot[0..24]);
        slot[24..28].copy_from_slice(&crc.to_le_bytes());
        slot
    }

    pub fn decode(slot: &[u8]) -> Option<Self> {
        if slot.len() < 28 || &slot[0..8] != MAGIC {
            return None;
        }
        let stored_crc = u32::from_le_bytes([slot[24], slot[25], slot[26], slot[27]]);
        if crc32(&slot[0..24]) != stored_crc {
            return None;
        }
        let generation = u64::from_le_bytes(slot[8..16].try_into().ok()?);
        let committed_lsn = u64::from_le_bytes(slot[16..24].try_into().ok()?);
        Some(Self {
            generation,
            committed_lsn,
        })
    }
}

pub fn slot_offset(generation: u64) -> u64 {
    (generation % 2) * SLOT_BYTES as u64
}

pub fn recover(bytes: &[u8]) -> Option<Superblock> {
    let mut best: Option<Superblock> = None;
    for slot in 0..2usize {
        let start = slot * SLOT_BYTES;
        let end = start + SLOT_BYTES;
        if end > bytes.len() {
            continue;
        }
        if let Some(sb) = Superblock::decode(&bytes[start..end]) {
            if best.is_none_or(|b| sb.generation > b.generation) {
                best = Some(sb);
            }
        }
    }
    best
}

fn crc32(bytes: &[u8]) -> u32 {
    let mut hasher = crc32fast::Hasher::new();
    hasher.update(bytes);
    hasher.finalize()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_decodes() {
        let sb = Superblock {
            generation: 5,
            committed_lsn: 42,
        };
        let bytes = sb.encode();
        assert_eq!(Superblock::decode(&bytes), Some(sb));
    }

    #[test]
    fn torn_slot_rejected() {
        let sb = Superblock {
            generation: 1,
            committed_lsn: 1,
        };
        let mut bytes = sb.encode();
        bytes[20] ^= 0xFF;
        assert_eq!(Superblock::decode(&bytes), None);
    }

    #[test]
    fn slots_alternate() {
        assert_eq!(slot_offset(0), 0);
        assert_eq!(slot_offset(1), SLOT_BYTES as u64);
        assert_eq!(slot_offset(2), 0);
        assert_eq!(slot_offset(3), SLOT_BYTES as u64);
    }

    #[test]
    fn recover_picks_highest_intact_generation() {
        let mut img = vec![0u8; SUPERBLOCK_BYTES];
        let gen0 = Superblock {
            generation: 4,
            committed_lsn: 40,
        };
        let gen1 = Superblock {
            generation: 5,
            committed_lsn: 50,
        };
        img[0..SLOT_BYTES].copy_from_slice(&gen0.encode());
        img[SLOT_BYTES..].copy_from_slice(&gen1.encode());
        assert_eq!(recover(&img), Some(gen1));

        img[SLOT_BYTES + 18] ^= 0xFF;
        assert_eq!(recover(&img), Some(gen0));
    }

    #[test]
    fn recover_none_when_empty() {
        assert_eq!(recover(&[0u8; SUPERBLOCK_BYTES]), None);
        assert_eq!(recover(&[]), None);
    }
}
