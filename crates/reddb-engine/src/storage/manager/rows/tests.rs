use super::*;
use crate::storage::btree::BTree;
use crate::storage::collection_key_read::tests::Pages;
use crate::storage::collection_read::PagedCollection;
use crate::storage::entity::RowData;
use crate::storage::metadata_codec::serialize_entity_record;
use crate::transaction::snapshot::{Snapshot, SnapshotManager};

const FORMAT: u32 = 11;

fn row(id: u64, ts: i64) -> UnifiedEntity {
    let mut row = UnifiedEntity::table_row(EntityId::new(id), "items", id, vec![]);
    row.data = EntityData::Row(RowData::with_names(
        vec![Value::Integer(ts)],
        vec!["ts".into()],
    ));
    row
}

fn marker(id: u64) -> Metadata {
    let mut metadata = Metadata::new();
    metadata.set("marker", MetadataValue::Int(id as i64));
    metadata
}

fn collection(paged: bool, rows: Vec<UnifiedEntity>) -> SegmentManager {
    let manager = SegmentManager::new("items");
    if paged {
        let tree = Arc::new(BTree::new(Arc::new(Pages::default())));
        for row in &rows {
            let id = row.id.raw();
            tree.insert(
                &id.to_be_bytes(),
                &serialize_entity_record(row, Some(&marker(id)), FORMAT),
            )
            .unwrap();
        }
        manager.install_backing(
            Arc::new(PagedCollection::new(tree)),
            1,
            FORMAT,
            65536,
            rows.len() as u64,
        );
    } else {
        for row in rows {
            let id = manager.insert(row).unwrap();
            manager.set_metadata(id, marker(id.raw())).unwrap();
        }
    }
    manager
}

fn ids(rows: Rows<'_>) -> Vec<u64> {
    let mut ids = Vec::new();
    rows.in_id_order()
        .each(|row| {
            ids.push(row.id.raw());
            true
        })
        .unwrap();
    ids
}

#[test]
fn ordered_overlay_visits_each_surviving_id_with_its_own_metadata() {
    for paged in [false, true] {
        let manager = collection(paged, vec![row(2, 20), row(4, 40), row(6, 60)]);
        manager.update(row(4, 45)).unwrap();
        manager.set_metadata(EntityId::new(4), marker(44)).unwrap();
        assert!(manager.delete(EntityId::new(6)).unwrap());
        manager.insert(row(1, 10)).unwrap();
        manager.force_seal().unwrap();
        manager.insert(row(5, 50)).unwrap();
        let mut found = Vec::new();
        manager
            .rows(Versions::Latest)
            .in_id_order()
            .each_with_metadata(|row, metadata| {
                let ts = row.data.as_row().unwrap().get_field("ts").cloned();
                let marker = metadata.and_then(|m| m.get("marker")).cloned();
                found.push((row.id.raw(), ts, marker));
                true
            })
            .unwrap();
        assert_eq!(
            found,
            [
                (1, Some(Value::Integer(10)), None),
                (2, Some(Value::Integer(20)), Some(MetadataValue::Int(2))),
                (4, Some(Value::Integer(45)), Some(MetadataValue::Int(44))),
                (5, Some(Value::Integer(50)), None),
            ]
        );
        let mut resident = Vec::new();
        manager.resident_rows().each(|row| {
            resident.push(row.id.raw());
            true
        });
        resident.sort_unstable();
        assert_eq!(
            resident,
            if paged {
                vec![1, 4, 5]
            } else {
                vec![1, 2, 4, 5]
            }
        );
        let range = SealedTimeFilter {
            column: Some("ts"),
            start_ns: 20,
            end_ns: 45,
        };
        assert_eq!(
            ids(manager.rows(Versions::Latest).in_time_range(range)),
            [2, 4]
        );
    }
}

#[test]
fn a_physical_cursor_freezes_the_overlay_and_metadata_before_the_first_read() {
    let manager = collection(true, vec![row(1, 10), row(2, 20), row(3, 30)]);
    manager.update(row(2, 21)).unwrap();
    manager.set_metadata(EntityId::new(2), marker(21)).unwrap();
    assert!(manager.delete(EntityId::new(3)).unwrap());
    manager.insert(row(4, 40)).unwrap();
    let cursor = manager.try_paged_physical_cursor().unwrap().unwrap();
    manager.update(row(2, 22)).unwrap();
    manager.set_metadata(EntityId::new(2), marker(22)).unwrap();
    assert!(manager.delete(EntityId::new(4)).unwrap());
    manager.insert(row(5, 50)).unwrap();
    let frozen = cursor
        .map(|entry| {
            let (row, metadata) = entry.unwrap();
            let ts = row.data.as_row().unwrap().get_field("ts").cloned();
            let marker = metadata.and_then(|m| m.get("marker").cloned());
            (row.id.raw(), ts, marker)
        })
        .collect::<Vec<_>>();
    assert_eq!(
        frozen,
        [
            (1, Some(Value::Integer(10)), Some(MetadataValue::Int(1))),
            (2, Some(Value::Integer(21)), Some(MetadataValue::Int(21))),
            (4, Some(Value::Integer(40)), None),
        ]
    );
    let mut current = Vec::new();
    manager
        .rows(Versions::All)
        .in_id_order()
        .each_with_metadata(|row, metadata| {
            let ts = row.data.as_row().unwrap().get_field("ts").cloned();
            let marker = metadata.and_then(|m| m.get("marker")).cloned();
            current.push((row.id.raw(), ts, marker));
            true
        })
        .unwrap();
    assert_eq!(
        current,
        [
            (1, Some(Value::Integer(10)), Some(MetadataValue::Int(1))),
            (2, Some(Value::Integer(22)), Some(MetadataValue::Int(22))),
            (5, Some(Value::Integer(50)), None),
        ]
    );
}

#[test]
fn snapshot_latest_and_physical_reads_distinguish_versions_and_moderation() {
    let ctx = SnapshotContext {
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
    };
    for paged in [false, true] {
        let mut before = row(1, 1);
        before.set_xmax(15);
        let mut hidden = row(2, 2);
        hidden.data = EntityData::Row(RowData::with_names(
            vec![Value::text("pending")],
            vec!["__moderation_status".into()],
        ));
        let manager = collection(paged, vec![before, hidden]);
        let mut after = row(3, 3);
        after.set_xmin(15);
        manager.insert(after).unwrap();
        assert_eq!(ids(manager.rows(Versions::VisibleTo(&ctx))), [1]);
        assert_eq!(ids(manager.rows(Versions::Latest)), [3]);
        assert_eq!(ids(manager.rows(Versions::All)), [1, 2, 3]);
        let physical = manager.resident_rows().collect(|_| true);
        assert_eq!(physical.len(), if paged { 1 } else { 3 });
        let visible = manager
            .resident_rows()
            .collect_visible(Some(&ctx), |_| true);
        assert_eq!(visible.len(), usize::from(!paged));
        if let Some(row) = visible.first() {
            assert_eq!(row.id.raw(), 1);
        }
    }
}

#[test]
fn a_broken_record_is_reported_unless_the_visitor_stops_before_it() {
    let tree = Arc::new(BTree::new(Arc::new(Pages::default())));
    tree.insert(
        &1u64.to_be_bytes(),
        &serialize_entity_record(&row(1, 1), None, FORMAT),
    )
    .unwrap();
    tree.insert(&2u64.to_be_bytes(), b"bad").unwrap();
    let manager = SegmentManager::new("items");
    manager.install_backing(Arc::new(PagedCollection::new(tree)), 1, FORMAT, 65536, 2);
    let mut seen = Vec::new();
    manager
        .rows(Versions::All)
        .each(|row| {
            seen.push(row.id.raw());
            false
        })
        .unwrap();
    assert_eq!(seen, [1]);
    assert!(manager.rows(Versions::All).collect(|_| true).is_err());
    assert!(manager
        .rows(Versions::Latest)
        .each_with_metadata(|_, _| true)
        .is_err());
}

#[test]
fn byte_limit_applies_to_both_sources_and_collect_restores_column_names() {
    for paged in [false, true] {
        let manager = collection(
            paged,
            vec![UnifiedEntity::table_row(
                EntityId::new(1),
                "items",
                1,
                vec![Value::Integer(7)],
            )],
        );
        manager.set_column_schema_if_empty(vec!["n".into()]);
        assert!(matches!(
            manager
                .rows(Versions::All)
                .at_most_bytes(1)
                .each(|_| panic!("over limit")),
            Err(StoreError::ReadLimitExceeded { .. })
        ));
        let kept = manager
            .rows(Versions::Latest)
            .collect(|row| row.data.as_row().unwrap().get_field("n") == Some(&Value::Integer(7)))
            .unwrap();
        assert_eq!(kept.len(), 1);
        assert_eq!(
            kept[0].data.as_row().unwrap().get_field("n"),
            Some(&Value::Integer(7))
        );
    }
}
