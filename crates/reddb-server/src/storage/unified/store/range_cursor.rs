//! Durable position of a cluster range on this node.
//!
//! A hot mirror writes the position in the WAL capture of the batch that
//! reached it. After a restart the store holds that batch and its position,
//! or neither of them.

pub(super) const RANGE_CURSOR_COLLECTION: &str = "red.cluster.range_cursor";

/// The last record applied to one range.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct RangeCursor {
    pub(crate) epoch: u64,
    pub(crate) term: u64,
    pub(crate) lsn: u64,
    /// Payload hash of that record. Absent when the owner vouched for a whole
    /// image, because then this node applied no record at `lsn`.
    pub(crate) tail: Option<[u8; 32]>,
}

impl RangeCursor {
    const BINARY_MAGIC: [u8; 2] = *b"RC";
    const BINARY_FLAG_NO_TAIL: u8 = 0;
    const BINARY_FLAG_WITH_TAIL: u8 = 1;
    const BINARY_HEADER_LEN: usize = 2 + 1 + 8 + 8 + 8;

    pub(super) fn key(collection: &str, range_id: u64) -> String {
        format!("{range_id}/{collection}")
    }

    /// Compact binary encoding (`27` bytes without tail, `59` bytes with 32-byte
    /// blake3 tail) — eliminates per-batch ASCII formatting & 64-char hex bloat
    /// in hot-mirror WAL records (`M-08` Part 3B).
    pub(super) fn encode_binary(self) -> Vec<u8> {
        let len = Self::BINARY_HEADER_LEN + if self.tail.is_some() { 32 } else { 0 };
        let mut out = Vec::with_capacity(len);
        out.extend_from_slice(&Self::BINARY_MAGIC);
        out.push(if self.tail.is_some() {
            Self::BINARY_FLAG_WITH_TAIL
        } else {
            Self::BINARY_FLAG_NO_TAIL
        });
        out.extend_from_slice(&self.epoch.to_le_bytes());
        out.extend_from_slice(&self.term.to_le_bytes());
        out.extend_from_slice(&self.lsn.to_le_bytes());
        if let Some(tail) = self.tail {
            out.extend_from_slice(&tail);
        }
        out
    }

    pub(super) fn decode_binary(bytes: &[u8]) -> Option<Self> {
        if bytes.len() < Self::BINARY_HEADER_LEN || bytes[..2] != Self::BINARY_MAGIC {
            return None;
        }
        let flags = bytes[2];
        let tail = match flags {
            Self::BINARY_FLAG_NO_TAIL if bytes.len() == Self::BINARY_HEADER_LEN => None,
            Self::BINARY_FLAG_WITH_TAIL if bytes.len() == Self::BINARY_HEADER_LEN + 32 => {
                let mut hash = [0u8; 32];
                hash.copy_from_slice(&bytes[Self::BINARY_HEADER_LEN..]);
                Some(hash)
            }
            _ => return None,
        };
        let epoch = u64::from_le_bytes(bytes[3..11].try_into().ok()?);
        let term = u64::from_le_bytes(bytes[11..19].try_into().ok()?);
        let lsn = u64::from_le_bytes(bytes[19..27].try_into().ok()?);
        Some(Self {
            epoch,
            term,
            lsn,
            tail,
        })
    }

    pub(super) fn encode(self) -> String {
        let position = format!("{}:{}:{}", self.epoch, self.term, self.lsn);
        match self.tail {
            Some(tail) => format!("{position}:{}", blake3::Hash::from(tail).to_hex()),
            None => position,
        }
    }

    pub(super) fn decode(text: &str) -> Option<Self> {
        let mut parts = text.split(':');
        let mut number = || parts.next()?.parse::<u64>().ok();
        let (epoch, term, lsn) = (number()?, number()?, number()?);
        let tail = match parts.next() {
            Some(tail) => Some(*blake3::Hash::from_hex(tail).ok()?.as_bytes()),
            None => None,
        };
        parts.next().is_none().then_some(Self {
            epoch,
            term,
            lsn,
            tail,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::super::UnifiedStore;
    use super::*;

    fn cursor(lsn: u64) -> RangeCursor {
        RangeCursor {
            epoch: 3,
            term: 7,
            lsn,
            tail: (lsn % 2 == 0).then_some([lsn as u8; 32]),
        }
    }

    #[test]
    fn cursor_accepts_legacy_positions_and_rejects_invalid_hashes() {
        for lsn in [41, 42] {
            assert_eq!(
                RangeCursor::decode(&cursor(lsn).encode()),
                Some(cursor(lsn))
            );
        }
        let hashed = cursor(42).encode();
        assert_eq!(hashed, format!("3:7:42:{}", "2a".repeat(32)));
        assert_eq!(RangeCursor::decode(&hashed.replace('a', "x")), None);
        for text in ["", "3:7", "3:7:41:0", "3:7:41:", "3:7:-1", "3:x:41"] {
            assert_eq!(RangeCursor::decode(text), None, "{text}");
        }
        assert_eq!(RangeCursor::decode(&format!("{hashed}:0")), None);
        assert_eq!(RangeCursor::decode(&hashed[..hashed.len() - 2]), None);
    }

    #[test]
    fn staged_cursor_replaces_the_previous_one_per_range() {
        let store = UnifiedStore::new();
        assert_eq!(store.range_cursor("items", 2).unwrap(), None);
        for (range_id, lsn) in [(2, 41), (5, 9), (2, 42)] {
            store
                .stage_range_cursor("items", range_id, Some(cursor(lsn)))
                .unwrap();
        }
        assert_eq!(store.range_cursor("items", 2).unwrap(), Some(cursor(42)));
        assert_eq!(store.range_cursor("items", 5).unwrap(), Some(cursor(9)));
        assert_eq!(store.range_cursor("other", 2).unwrap(), None);
        store.stage_range_cursor("items", 5, None).unwrap();
        assert_eq!(store.range_cursor("items", 5).unwrap(), None);
        let rows = store
            .get_collection(RANGE_CURSOR_COLLECTION)
            .expect("cursor collection")
            .count();
        assert_eq!(rows, 2, "an update must not leave the stale row behind");
    }

    #[test]
    fn binary_cursor_roundtrips_and_decodes_legacy_text() {
        for lsn in [41, 42] {
            let expected = cursor(lsn);
            let encoded = expected.encode_binary();
            assert_eq!(encoded.len(), if expected.tail.is_some() { 59 } else { 27 });
            assert_eq!(RangeCursor::decode_binary(&encoded), Some(expected));
        }
        assert_eq!(RangeCursor::decode_binary(&[]), None);
        assert_eq!(RangeCursor::decode_binary(b"XX\x00"), None);
        let mut bad_flag = cursor(41).encode_binary();
        bad_flag[2] = 9;
        assert_eq!(RangeCursor::decode_binary(&bad_flag), None);
        let truncated = cursor(42).encode_binary();
        assert_eq!(
            RangeCursor::decode_binary(&truncated[..truncated.len() - 1]),
            None
        );

        // Legacy Value::Text rows persisted by earlier releases still decode cleanly.
        let store = UnifiedStore::new();
        let legacy = cursor(77);
        store
            .try_set_key_value_pairs(
                RANGE_CURSOR_COLLECTION,
                &RangeCursor::key("legacy_items", 3),
                vec![(
                    RangeCursor::key("legacy_items", 3),
                    reddb_types::Value::text(legacy.encode()),
                )],
                None,
            )
            .unwrap();
        assert_eq!(store.range_cursor("legacy_items", 3).unwrap(), Some(legacy));
    }
}
