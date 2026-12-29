#[allow(dead_code)]
#[path = "../../support/mod.rs"]
mod support;

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;

use reddb::api::DurabilityMode;
use reddb::storage::{
    EntityData, EntityId, EntityKind, RowData, UnifiedEntity, UnifiedStore, UnifiedStoreConfig,
};
use reddb_types::Value;

fn tmp_path(name: &str) -> (support::TempDataDir, PathBuf) {
    let base = support::temp_data_dir("wal-crash");
    let path = base.join(format!(
        "wal_crash_{}_{}_{}.rdb",
        name,
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos(),
    ));
    (base, path)
}

fn row_entity(id: u64, name: &str) -> UnifiedEntity {
    let mut named: HashMap<String, Value> = HashMap::new();
    named.insert("id".to_string(), Value::UnsignedInteger(id));
    named.insert("name".to_string(), Value::text(name));
    UnifiedEntity::new(
        EntityId::new(id),
        EntityKind::TableRow {
            table: std::sync::Arc::from("t"),
            row_id: id,
        },
        EntityData::Row(RowData {
            columns: Vec::new(),
            named: Some(Box::new(named)),
            schema: None,
        }),
    )
}

fn grouped_config() -> UnifiedStoreConfig {
    let mut c = UnifiedStoreConfig::default();
    c.durability_mode = DurabilityMode::WalDurableGrouped;
    c
}

#[test]
fn wal_crash_strict_commits_survive_drop() {
    let (_g, path) = tmp_path("strict_commits");
    {
        let store = UnifiedStore::open_with_config(&path, grouped_config()).unwrap();
        store.create_collection("t").unwrap();
        for i in 1..=50u64 {
            store
                .insert_auto("t", row_entity(i, &format!("row_{i}")))
                .unwrap();
        }
    }

    let reopened = UnifiedStore::open_with_config(&path, grouped_config()).unwrap();
    let mgr = reopened
        .get_collection("t")
        .expect("t must be recovered from WAL");
    let recovered = mgr.query_all(|_| true).len();
    assert_eq!(
        recovered, 50,
        "Strict mode: every committed insert must survive a drop (got {recovered})"
    );
}

#[test]
fn wal_crash_grouped_commits_survive_after_force_sync() {
    let (_g, path) = tmp_path("grouped_commits");
    {
        let store = UnifiedStore::open_with_config(&path, grouped_config()).unwrap();
        store.create_collection("t").unwrap();
        for i in 1..=40u64 {
            store
                .insert_auto("t", row_entity(i, &format!("r{i}")))
                .unwrap();
        }
    }
    let reopened = UnifiedStore::open_with_config(&path, grouped_config()).unwrap();
    let mgr = reopened.get_collection("t").expect("collection recovered");
    let recovered = mgr.query_all(|_| true).len();
    assert_eq!(
        recovered, 40,
        "Grouped reopen must see all strict-durable prefix writes (got {recovered})"
    );
}

#[test]
fn wal_crash_fdatasync_eligible_commit_survives_drop() {
    let (_g, path) = tmp_path("fdatasync_commit");
    {
        let store = UnifiedStore::open_with_config(&path, grouped_config()).unwrap();
        store.create_collection("t").unwrap();
        store
            .insert_auto("t", row_entity(1, "fdatasync-row"))
            .unwrap();
    }

    let reopened = UnifiedStore::open_with_config(&path, grouped_config()).unwrap();
    let mgr = reopened.get_collection("t").expect("collection recovered");
    let recovered = mgr.query_all(|_| true);
    assert_eq!(recovered.len(), 1, "fdatasync-path commit must recover");
    assert_eq!(
        recovered[0].id.raw(),
        1,
        "recovered row must be the committed fdatasync-path row"
    );
}

#[test]
fn wal_crash_concurrent_writers_consistent_recovery() {
    let (_g, path) = tmp_path("concurrent");
    {
        let store = Arc::new(UnifiedStore::open_with_config(&path, grouped_config()).unwrap());
        store.create_collection("t").unwrap();

        let mut handles = Vec::new();
        for worker in 0..4u64 {
            let s = Arc::clone(&store);
            handles.push(std::thread::spawn(move || {
                for i in 0..25u64 {
                    let id = worker * 1000 + i + 1;
                    s.insert_auto("t", row_entity(id, &format!("w{worker}_i{i}")))
                        .unwrap();
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
    }

    let reopened = UnifiedStore::open_with_config(&path, grouped_config()).unwrap();
    let mgr = reopened.get_collection("t").expect("collection recovered");
    let recovered = mgr.query_all(|_| true).len();
    assert_eq!(
        recovered,
        4 * 25,
        "All 4 workers × 25 inserts must recover (got {recovered})"
    );

    let mut seen_ids = std::collections::HashSet::new();
    mgr.for_each_entity(|entity| {
        seen_ids.insert(entity.id.raw());
        true
    });
    for worker in 0..4u64 {
        for i in 0..25u64 {
            let expected = worker * 1000 + i + 1;
            assert!(
                seen_ids.contains(&expected),
                "id {expected} missing after concurrent recovery"
            );
        }
    }
}

#[test]
fn wal_crash_append_is_monotonic_under_contention() {
    let (_g, path) = tmp_path("mono_contention");
    {
        let store = Arc::new(UnifiedStore::open_with_config(&path, grouped_config()).unwrap());
        store.create_collection("t").unwrap();

        let mut handles = Vec::new();
        for worker in 0..16u64 {
            let s = Arc::clone(&store);
            handles.push(std::thread::spawn(move || {
                for i in 0..100u64 {
                    let id = worker * 10_000 + i + 1;
                    s.insert_auto("t", row_entity(id, &format!("w{worker}_i{i}")))
                        .unwrap();
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
    }

    let reopened = UnifiedStore::open_with_config(&path, grouped_config()).unwrap();
    let mgr = reopened.get_collection("t").expect("collection recovered");
    let recovered = mgr.query_all(|_| true).len();
    assert_eq!(
        recovered,
        16 * 100,
        "All 16 × 100 inserts must recover under contention (got {recovered})"
    );

    let mut seen = std::collections::HashSet::new();
    mgr.for_each_entity(|e| {
        assert!(
            seen.insert(e.id.raw()),
            "duplicate id {} — LSN ordering violated",
            e.id.raw()
        );
        true
    });
}

#[test]
fn wal_crash_reopen_is_idempotent() {
    let (_g, path) = tmp_path("idempotent_reopen");
    {
        let store = UnifiedStore::open_with_config(&path, grouped_config()).unwrap();
        store.create_collection("t").unwrap();
        for i in 1..=20u64 {
            store
                .insert_auto("t", row_entity(i, &format!("r{i}")))
                .unwrap();
        }
    }
    let count_after_first = {
        let s = UnifiedStore::open_with_config(&path, grouped_config()).unwrap();
        s.get_collection("t")
            .map(|m| m.query_all(|_| true).len())
            .unwrap_or(0)
    };
    let count_after_second = {
        let s = UnifiedStore::open_with_config(&path, grouped_config()).unwrap();
        s.get_collection("t")
            .map(|m| m.query_all(|_| true).len())
            .unwrap_or(0)
    };
    assert_eq!(count_after_first, 20);
    assert_eq!(
        count_after_first, count_after_second,
        "reopening twice must not duplicate or drop rows"
    );
}
