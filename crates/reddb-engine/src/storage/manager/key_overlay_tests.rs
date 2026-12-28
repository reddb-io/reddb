//! Reads of one key while many other rows changed since the last checkpoint.

use super::*;
use crate::storage::btree::BTree;
use crate::storage::collection_key_read::tests::Pages;
use crate::storage::collection_read::PagedCollection;
use crate::storage::entity::{EntityData, RowData};
use crate::storage::metadata_codec::serialize_entity_record;
use crate::transaction::snapshot::{Snapshot, SnapshotManager};
use reddb_file::native_key_index;
use reddb_types::Value;

const FORMAT: u32 = 11;

#[derive(Clone, Copy, Debug, PartialEq)]
enum Saved {
    Never,
    WithKeyIndex,
    WithoutKeyIndex,
}

fn row(id: u64, key: &str) -> UnifiedEntity {
    let mut entity = UnifiedEntity::table_row(EntityId::new(id), "keys", id, vec![]);
    entity.data = EntityData::Row(RowData::with_names(
        vec![Value::text(key), Value::Integer(id as i64)],
        vec!["key".into(), "value".into()],
    ));
    entity
}

/// Six rows before the checkpoint, and changes to them and to `others` after it.
fn collection(saved: Saved, others: u64) -> SegmentManager {
    let manager = SegmentManager::new("keys");
    let first = [
        (1, "kept"),
        (2, "renamed"),
        (3, "removed"),
        (4, "twice"),
        (5, "twice"),
        (6, "replaced"),
    ];
    if saved == Saved::Never {
        for (id, key) in first {
            manager.insert(row(id, key)).expect("first row");
        }
    } else {
        let pages = Arc::new(Pages::default());
        let rows = Arc::new(BTree::new(Arc::clone(&pages)));
        let keys = Arc::new(BTree::new(pages));
        for (id, key) in first {
            let record = serialize_entity_record(&row(id, key), None, FORMAT);
            rows.insert(&id.to_be_bytes(), &record).expect("saved row");
            let candidate =
                native_key_index::encode_candidate(&native_key_index::fingerprint(key), id);
            keys.insert(&candidate, b"").expect("saved key");
        }
        let base = match saved {
            Saved::WithKeyIndex => PagedCollection::with_key_index(rows, keys),
            _ => PagedCollection::new(rows),
        };
        manager.install_backing(Arc::new(base), 1, FORMAT, 64 * 1024, first.len() as u64);
    }

    manager.update(row(2, "new name")).expect("renamed row");
    manager.delete(EntityId::new(3)).expect("removed row");
    manager.update(row(6, "replaced")).expect("replaced row");
    for id in 100..100 + others {
        manager
            .insert(row(id, &format!("other {id}")))
            .expect("other row");
        if id == 100 + others / 2 {
            manager.force_seal().expect("second segment");
        }
    }
    for (id, key) in [
        (1_000_001, "twice"),
        (1_000_002, "new"),
        (1_000_003, "short"),
    ] {
        manager.insert(row(id, key)).expect("new row");
    }
    manager
        .delete(EntityId::new(1_000_003))
        .expect("short life");
    manager
}

fn see_everything() -> SnapshotContext {
    SnapshotContext {
        branch: None,
        snapshot: Snapshot {
            xid: 10,
            in_progress: Default::default(),
        },
        manager: Arc::new(SnapshotManager::new()),
        own_xids: Default::default(),
        requires_index_fallback: false,
        hidden_writers_only: false,
        serializable_reader: None,
    }
}

/// The rows of `key`, and how many rows in memory were gone through for them.
fn read_visible(manager: &SegmentManager, key: &str) -> (Vec<u64>, u64) {
    let before = manager.rows_walked_in_memory();
    let rows = manager
        .try_visible_key_entities(key, &see_everything())
        .expect("rows of the key");
    let walked = manager.rows_walked_in_memory() - before;
    let mut ids: Vec<u64> = rows.iter().map(|(entity, _)| entity.id.raw()).collect();
    ids.sort_unstable();
    (ids, walked)
}

const EXPECTED: [(&str, &[u64]); 9] = [
    ("kept", &[1]),
    ("renamed", &[]),
    ("new name", &[2]),
    ("removed", &[]),
    ("twice", &[4, 5, 1_000_001]),
    ("replaced", &[6]),
    ("new", &[1_000_002]),
    ("short", &[]),
    ("absent", &[]),
];

#[test]
fn a_key_is_found_without_reading_the_other_changed_rows() {
    for saved in [Saved::Never, Saved::WithKeyIndex] {
        for others in [0, 1_000, 100_000] {
            let manager = collection(saved, others);
            for (key, ids) in EXPECTED {
                let found = read_visible(&manager, key);
                assert_eq!(found, (ids.to_vec(), 0), "{saved:?}, {others}, {key}");
            }
        }
    }

    // The same for readers of every stored version.
    let manager = collection(Saved::WithKeyIndex, 10_000);
    for (key, ids) in EXPECTED {
        let before = manager.rows_walked_in_memory();
        let mut found = Vec::new();
        manager
            .try_for_each_key_entity(key, |entity| {
                found.push(entity.id.raw());
                true
            })
            .expect("versions of the key");
        assert_eq!(found, ids, "{key}");
        assert_eq!(manager.rows_walked_in_memory(), before, "{key}");
    }
}

#[test]
fn a_saved_collection_without_a_key_index_gives_the_same_rows() {
    let manager = collection(Saved::WithoutKeyIndex, 10);
    for (key, ids) in EXPECTED {
        assert_eq!(read_visible(&manager, key).0, ids, "{key}");
    }
}

#[test]
fn a_row_without_column_names_is_found_by_its_key() {
    for replaced in [false, true] {
        let manager = collection(Saved::WithKeyIndex, 10);
        manager.set_column_schema_if_empty(vec!["key".into(), "value".into()]);
        let positional = |id: u64| {
            UnifiedEntity::table_row(
                EntityId::new(id),
                "keys",
                id,
                vec![Value::text("by position"), Value::Integer(1)],
            )
        };
        let id = if replaced {
            // The row had no key before, so no key changes.
            let mut without_key = row(1_000_100, "");
            without_key.data = EntityData::Row(RowData::with_names(
                vec![Value::Integer(1)],
                vec!["value".into()],
            ));
            manager.insert(without_key).expect("row without a key");
            manager.update(positional(1_000_100)).expect("replaced");
            1_000_100
        } else {
            manager.insert(positional(1_000_200)).expect("inserted");
            1_000_200
        };
        let mut found = Vec::new();
        manager
            .try_for_each_key_entity("by position", |entity| {
                found.push(entity.id.raw());
                true
            })
            .expect("rows of the key");
        assert_eq!(found, [id], "replaced: {replaced}");
    }
}
