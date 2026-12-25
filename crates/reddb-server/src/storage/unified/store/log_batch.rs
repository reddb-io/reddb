//! The log batch of a statement that changes many rows.
//!
//! Its rows are in memory once in the batch and once more in the encoded
//! batch, while the log copies the latter into its buffer. A batch of many
//! rows gives up the first copy.

use super::checkpoint_delta::rows_to_remember;
use super::commit::StoreWalAction;
use crate::storage::unified::segment::CHECKPOINT_MUTATIONS_MAX;

/// The bytes of the changed rows of each collection.
pub(super) type RowBytes = Vec<(String, u64)>;

/// Encodes `actions` and frees the rows in them, one action after the other.
/// The actions stay, with empty rows.
///
/// `None`, and all rows stay, if they are still needed. The next save writes
/// the rows of a batch with up to [`CHECKPOINT_MUTATIONS_MAX`] from memory. A
/// batch without an action for several rows can choose its log file by a row.
pub(super) fn encode_and_free(actions: &mut [StoreWalAction]) -> Option<(Vec<Vec<u8>>, RowBytes)> {
    let several = |action: &StoreWalAction| {
        matches!(action, StoreWalAction::BulkUpsertEntityRecords { records, .. }
            if records.len() > 1)
    };
    if rows_to_remember(actions) <= CHECKPOINT_MUTATIONS_MAX || !actions.iter().any(several) {
        return None;
    }
    let mut encoded = Vec::with_capacity(actions.len());
    let mut bytes = RowBytes::new();
    let mut count = |collection: &str, record: Vec<u8>| {
        let size = record.len() as u64;
        match bytes.last_mut() {
            Some((last, total)) if last.as_str() == collection => *total += size,
            _ => bytes.push((collection.to_string(), size)),
        }
    };
    for action in actions {
        encoded.push(action.encode());
        match action {
            StoreWalAction::UpsertEntityRecord { collection, record } => {
                count(collection, std::mem::take(record));
            }
            StoreWalAction::BulkUpsertEntityRecords {
                collection,
                records,
            } => {
                for record in records {
                    count(collection, std::mem::take(record));
                }
            }
            _ => {}
        }
    }
    Some((encoded, bytes))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rows(collection: &str, count: usize) -> StoreWalAction {
        StoreWalAction::BulkUpsertEntityRecords {
            collection: collection.to_string(),
            records: (0..count).map(|n| vec![n as u8; 3]).collect(),
        }
    }

    fn row(collection: &str) -> StoreWalAction {
        StoreWalAction::UpsertEntityRecord {
            collection: collection.to_string(),
            record: vec![7; 5],
        }
    }

    fn encode(actions: &[StoreWalAction]) -> Vec<Vec<u8>> {
        actions.iter().map(StoreWalAction::encode).collect()
    }

    #[test]
    fn a_batch_of_many_rows_gives_them_up_and_logs_the_same_bytes() {
        let many = CHECKPOINT_MUTATIONS_MAX;
        let removed = StoreWalAction::DeleteEntityRecord {
            collection: "a".to_string(),
            entity_id: 9,
        };
        let mut actions = vec![rows("a", many), rows("a", 2), removed, row("b")];
        let before = encode(&actions);
        let (encoded, bytes) = encode_and_free(&mut actions).expect("many rows");
        assert_eq!(encoded, before);
        let expected = [
            ("a".to_string(), (many as u64 + 2) * 3),
            ("b".to_string(), 5),
        ];
        assert_eq!(bytes, expected);
        // A save decides by the number of rows.
        assert_eq!(rows_to_remember(&actions), many + 3);
        for action in &actions {
            match action {
                StoreWalAction::BulkUpsertEntityRecords { records, .. } => {
                    assert!(records.iter().all(|record| record.capacity() == 0));
                }
                StoreWalAction::UpsertEntityRecord { record, .. } => {
                    assert_eq!(record.capacity(), 0);
                }
                other => assert!(matches!(
                    other,
                    StoreWalAction::DeleteEntityRecord { entity_id: 9, .. }
                )),
            }
        }
    }

    #[test]
    fn a_batch_keeps_rows_that_are_needed_later() {
        let few = vec![rows("a", CHECKPOINT_MUTATIONS_MAX - 1), row("a")];
        let single: Vec<_> = (0..=CHECKPOINT_MUTATIONS_MAX).map(|_| row("a")).collect();
        for mut actions in [few, single] {
            let before = encode(&actions);
            assert!(encode_and_free(&mut actions).is_none());
            assert_eq!(encode(&actions), before);
        }
    }
}
