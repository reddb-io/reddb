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
    pub(super) fn key(collection: &str, range_id: u64) -> String {
        format!("{range_id}/{collection}")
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
}
