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
    const BINARY_FLAG_HAS_TAIL: u8 = 1 << 0;
    const BINARY_FLAG_HAS_COMMITTED_LSN: u8 = 1 << 1;
    const BINARY_KNOWN_FLAGS: u8 = Self::BINARY_FLAG_HAS_TAIL | Self::BINARY_FLAG_HAS_COMMITTED_LSN;
    const BINARY_HEADER_LEN: usize = 2 + 1 + 8 + 8 + 8;
    const BINARY_TAIL_LEN: usize = 32;
    const BINARY_COMMITTED_LSN_LEN: usize = 8;

    pub(super) fn key(collection: &str, range_id: u64) -> String {
        format!("{range_id}/{collection}")
    }

    /// Compact binary encoding (`27` bytes without tail, `59` bytes with 32-byte
    /// blake3 tail) — eliminates per-batch ASCII formatting & 64-char hex bloat
    /// in hot-mirror WAL records (`M-08` Part 3B). Emits legacy v1 format
    /// (`committed_lsn == 0`).
    pub(super) fn encode_binary(self) -> Vec<u8> {
        self.encode_binary_v2(0)
    }

    /// Version-2 binary encoding carrying an optional durable `committed_lsn`
    /// watermark (ADR 0089 Step 4):
    /// - `committed_lsn == 0`: exact legacy v1 layout (`0x00` = 27B, `0x01` = 59B)
    ///   for full rolling-upgrade compatibility.
    /// - `committed_lsn > 0`: sets `BINARY_FLAG_HAS_COMMITTED_LSN` (`0x02` = 35B
    ///   without tail, `0x03` = 67B with tail) and appends `committed_lsn` LE.
    pub(super) fn encode_binary_v2(self, committed_lsn: u64) -> Vec<u8> {
        let has_tail = self.tail.is_some();
        let has_committed = committed_lsn > 0;
        let expected_len = Self::BINARY_HEADER_LEN
            + usize::from(has_tail) * Self::BINARY_TAIL_LEN
            + usize::from(has_committed) * Self::BINARY_COMMITTED_LSN_LEN;
        let mut flags = 0u8;
        if has_tail {
            flags |= Self::BINARY_FLAG_HAS_TAIL;
        }
        if has_committed {
            flags |= Self::BINARY_FLAG_HAS_COMMITTED_LSN;
        }
        let mut out = Vec::with_capacity(expected_len);
        out.extend_from_slice(&Self::BINARY_MAGIC);
        out.push(flags);
        out.extend_from_slice(&self.epoch.to_le_bytes());
        out.extend_from_slice(&self.term.to_le_bytes());
        out.extend_from_slice(&self.lsn.to_le_bytes());
        if let Some(tail) = self.tail {
            out.extend_from_slice(&tail);
        }
        if has_committed {
            out.extend_from_slice(&committed_lsn.to_le_bytes());
        }
        assert_eq!(
            out.len(),
            expected_len,
            "invariant: RangeCursor binary encoding length matches header and flags"
        );
        out
    }

    /// Decode either legacy v1 (`0x00`/`0x01`) or v2 (`0x02`/`0x03`) binary
    /// range cursor bytes, returning `(cursor, committed_lsn)` where v1 payloads
    /// decode with `committed_lsn = 0`. Fails closed on unknown flags or length
    /// mismatch.
    pub(super) fn decode_binary_v2(bytes: &[u8]) -> Option<(Self, u64)> {
        if bytes.len() < Self::BINARY_HEADER_LEN || bytes[..2] != Self::BINARY_MAGIC {
            return None;
        }
        let flags = bytes[2];
        if (flags & !Self::BINARY_KNOWN_FLAGS) != 0 {
            return None;
        }
        let has_tail = (flags & Self::BINARY_FLAG_HAS_TAIL) != 0;
        let has_committed = (flags & Self::BINARY_FLAG_HAS_COMMITTED_LSN) != 0;
        let expected_len = Self::BINARY_HEADER_LEN
            + usize::from(has_tail) * Self::BINARY_TAIL_LEN
            + usize::from(has_committed) * Self::BINARY_COMMITTED_LSN_LEN;
        if bytes.len() != expected_len {
            return None;
        }
        let epoch = u64::from_le_bytes(bytes[3..11].try_into().ok()?);
        let term = u64::from_le_bytes(bytes[11..19].try_into().ok()?);
        let lsn = u64::from_le_bytes(bytes[19..27].try_into().ok()?);
        let mut offset = Self::BINARY_HEADER_LEN;
        let tail = if has_tail {
            let mut hash = [0u8; Self::BINARY_TAIL_LEN];
            hash.copy_from_slice(&bytes[offset..offset + Self::BINARY_TAIL_LEN]);
            offset += Self::BINARY_TAIL_LEN;
            Some(hash)
        } else {
            None
        };
        let committed_lsn = if has_committed {
            u64::from_le_bytes(
                bytes[offset..offset + Self::BINARY_COMMITTED_LSN_LEN]
                    .try_into()
                    .ok()?,
            )
        } else {
            0
        };
        Some((
            Self {
                epoch,
                term,
                lsn,
                tail,
            },
            committed_lsn,
        ))
    }

    pub(super) fn decode_binary(bytes: &[u8]) -> Option<Self> {
        Self::decode_binary_v2(bytes).map(|(cursor, _)| cursor)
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

const _: () = assert!(RangeCursor::BINARY_HEADER_LEN == 27);
const _: () = assert!(RangeCursor::BINARY_HEADER_LEN + RangeCursor::BINARY_TAIL_LEN == 59);
const _: () = assert!(RangeCursor::BINARY_HEADER_LEN + RangeCursor::BINARY_COMMITTED_LSN_LEN == 35);
const _: () = assert!(
    RangeCursor::BINARY_HEADER_LEN
        + RangeCursor::BINARY_TAIL_LEN
        + RangeCursor::BINARY_COMMITTED_LSN_LEN
        == 67
);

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
        assert_eq!(
            store
                .range_cursor_with_committed_lsn("legacy_items", 3)
                .expect("read legacy text cursor"),
            Some((legacy, 0))
        );
    }

    #[test]
    fn binary_cursor_v2_committed_lsn_roundtrips_and_preserves_legacy_v1_layout() {
        // committed_lsn == 0 emits exact legacy v1 bytes (0x00=27B, 0x01=59B).
        for (lsn, expected_flag, expected_len) in [(41, 0x00u8, 27usize), (42, 0x01u8, 59usize)] {
            let expected = cursor(lsn);
            let encoded = expected.encode_binary_v2(0);
            assert_eq!(encoded, expected.encode_binary());
            assert_eq!(encoded[2], expected_flag);
            assert_eq!(encoded.len(), expected_len);
            assert_eq!(RangeCursor::decode_binary_v2(&encoded), Some((expected, 0)));
            assert_eq!(RangeCursor::decode_binary(&encoded), Some(expected));
        }

        // committed_lsn > 0 emits v2 bytes (0x02=35B no-tail, 0x03=67B with-tail).
        for (lsn, committed_lsn, expected_flag, expected_len) in
            [(41, 39, 0x02u8, 35usize), (42, 42, 0x03u8, 67usize)]
        {
            let expected = cursor(lsn);
            let encoded = expected.encode_binary_v2(committed_lsn);
            assert_eq!(encoded[2], expected_flag);
            assert_eq!(encoded.len(), expected_len);
            assert_eq!(
                RangeCursor::decode_binary_v2(&encoded),
                Some((expected, committed_lsn))
            );
            // Transparent legacy reader still decodes the RangeCursor prefix.
            assert_eq!(RangeCursor::decode_binary(&encoded), Some(expected));
            // Truncated or extra trailing bytes fail closed.
            assert_eq!(
                RangeCursor::decode_binary_v2(&encoded[..encoded.len() - 1]),
                None
            );
            let mut extended = encoded.clone();
            extended.push(0);
            assert_eq!(RangeCursor::decode_binary_v2(&extended), None);
        }

        // Unknown flags fail closed.
        let mut unknown_flag = cursor(41).encode_binary_v2(39);
        unknown_flag[2] = 0x04;
        assert_eq!(RangeCursor::decode_binary_v2(&unknown_flag), None);
    }

    #[test]
    fn store_range_cursor_preserves_and_monotonically_advances_committed_lsn() {
        let store = UnifiedStore::new();
        assert_eq!(
            store
                .range_committed_lsn("orders", 7)
                .expect("read initial committed_lsn"),
            0
        );
        // Advancing committed_lsn before any cursor exists is a safe no-op returning 0.
        assert_eq!(
            store
                .stage_range_committed_lsn("orders", 7, 10)
                .expect("advance absent cursor"),
            0
        );

        store
            .stage_range_cursor_with_committed_lsn("orders", 7, Some((cursor(42), 40)))
            .expect("stage cursor v2");
        assert_eq!(
            store
                .range_cursor_with_committed_lsn("orders", 7)
                .expect("read cursor v2"),
            Some((cursor(42), 40))
        );
        assert_eq!(
            store
                .range_committed_lsn("orders", 7)
                .expect("read committed_lsn"),
            40
        );

        // Plain stage_range_cursor preserves previously persisted committed_lsn.
        store
            .stage_range_cursor("orders", 7, Some(cursor(45)))
            .expect("update cursor");
        assert_eq!(
            store
                .range_cursor_with_committed_lsn("orders", 7)
                .expect("read preserved committed_lsn"),
            Some((cursor(45), 40))
        );

        // Monotonic advance refuses regression and clamps to applied lsn.
        assert_eq!(
            store
                .stage_range_committed_lsn("orders", 7, 30)
                .expect("refuse regression"),
            40
        );
        assert_eq!(
            store
                .stage_range_committed_lsn("orders", 7, 44)
                .expect("advance committed_lsn"),
            44
        );
        assert_eq!(
            store
                .stage_range_committed_lsn("orders", 7, 999)
                .expect("clamp to applied lsn"),
            45
        );
        assert_eq!(
            store
                .range_committed_lsn("orders", 7)
                .expect("read clamped committed_lsn"),
            45
        );

        // Clearing the cursor clears committed_lsn too.
        store
            .stage_range_cursor("orders", 7, None)
            .expect("clear cursor");
        assert_eq!(
            store
                .range_cursor_with_committed_lsn("orders", 7)
                .expect("read cleared cursor"),
            None
        );
        assert_eq!(
            store
                .range_committed_lsn("orders", 7)
                .expect("read cleared committed_lsn"),
            0
        );
    }
}
