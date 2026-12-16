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
}

impl RangeCursor {
    pub(super) fn key(collection: &str, range_id: u64) -> String {
        format!("{range_id}/{collection}")
    }

    pub(super) fn encode(self) -> String {
        format!("{}:{}:{}", self.epoch, self.term, self.lsn)
    }

    pub(super) fn decode(text: &str) -> Option<Self> {
        let mut parts = text.split(':').map(str::parse::<u64>);
        let cursor = Self {
            epoch: parts.next()?.ok()?,
            term: parts.next()?.ok()?,
            lsn: parts.next()?.ok()?,
        };
        parts.next().is_none().then_some(cursor)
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
        }
    }

    #[test]
    fn decode_accepts_only_three_unsigned_fields() {
        assert_eq!(RangeCursor::decode(&cursor(41).encode()), Some(cursor(41)));
        for text in ["", "3:7", "3:7:41:0", "3:7:-1", "3:x:41"] {
            assert_eq!(RangeCursor::decode(text), None, "{text}");
        }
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
