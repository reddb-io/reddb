//! Physical deletion already updates the paged tree; unchanged survivors need no re-encoding.
#[path = "support/tracked_alloc.rs"]
mod tracked_alloc;

use reddb_server::storage::{EntityId, UnifiedEntity, UnifiedStore, UnifiedStoreConfig};
use reddb_types::Value;

#[test]
fn physical_delete_checkpoint_does_not_reencode_wide_survivors() {
    let directory = tempfile::tempdir().expect("isolated fixture");
    let path = directory.path().join("data.rdb");
    let store = UnifiedStore::open_with_config(
        &path,
        UnifiedStoreConfig::default().with_page_cache_slots(8),
    )
    .expect("open paged store");
    store.create_collection("rows").expect("create collection");
    for id in 1..=128 {
        store
            .insert(
                "rows",
                UnifiedEntity::table_row(
                    EntityId::new(id),
                    "rows",
                    id,
                    vec![Value::text("x".repeat(64 * 1024))],
                ),
            )
            .expect("seed wide row");
    }
    store.persist().expect("initial checkpoint");
    assert_eq!(
        store
            .delete_batch(
                "rows",
                &[EntityId::new(1), EntityId::new(64), EntityId::new(128)]
            )
            .expect("physical deletes"),
        [EntityId::new(1), EntityId::new(64), EntityId::new(128)]
    );

    let (checkpoint, _, allocated) = tracked_alloc::measure(|| store.persist());
    checkpoint.expect("checkpoint after physical deletion");
    eprintln!("checkpoint_after_delete_allocated_bytes={allocated}");
    assert!(
        allocated < 4 * 1024 * 1024,
        "checkpoint re-encoded unchanged wide survivors: {allocated} allocated bytes"
    );

    // A direct manager edit is not covered by the preceding paged generation.
    // A later physical delete must not hide that edit by advancing its proof.
    store
        .get_collection("rows")
        .expect("collection")
        .update(UnifiedEntity::table_row(
            EntityId::new(2),
            "rows",
            2,
            vec![Value::text("changed")],
        ))
        .expect("untracked manager edit");
    assert_eq!(
        store
            .delete_batch("rows", &[EntityId::new(3)])
            .expect("delete after untracked edit"),
        [EntityId::new(3)]
    );
    store
        .persist()
        .expect("checkpoint must retain untracked edit");
    drop(store);
    let reopened = UnifiedStore::open(&path).expect("reopen checkpoint");
    assert_eq!(
        reopened.get_collection("rows").expect("collection").count(),
        124
    );
    for id in [1, 3, 64, 128] {
        assert!(reopened.get("rows", EntityId::new(id)).is_none());
    }
    assert_eq!(
        reopened
            .get("rows", EntityId::new(2))
            .expect("changed row")
            .data
            .as_row()
            .expect("row")
            .columns,
        [Value::text("changed")]
    );
    let survivor = reopened.get("rows", EntityId::new(4)).expect("survivor");
    assert_eq!(
        survivor.data.as_row().expect("row").columns,
        [Value::text("x".repeat(64 * 1024))]
    );
}
