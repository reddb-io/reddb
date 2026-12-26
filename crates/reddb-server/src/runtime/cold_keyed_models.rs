//! Runtime regressions over real published generations, without enabling the
//! unfinished managed profile in the runtime factory.
use super::*;
use crate::storage::engine::BTree;
use crate::storage::RowData;
use reddb_engine::storage::collection_read::{CollectionCursor, PagedCollection};
use std::collections::BTreeMap;
use std::sync::Arc;

fn expire_rows(rt: &RedDBRuntime, name: &str) {
    let manager = rt.db().store().get_collection(name).unwrap();
    for mut entity in manager.query_all(|_| true) {
        entity.created_at = 1;
        if let EntityData::Row(row) = &mut entity.data {
            if let Some(named) = &mut row.named {
                named.insert("created_at".into(), Value::UnsignedInteger(1));
            }
            if let Some(schema) = &row.schema {
                let index = schema
                    .iter()
                    .position(|field| field == "created_at")
                    .unwrap();
                row.columns[index] = Value::UnsignedInteger(1);
            }
        }
        manager.update(entity).unwrap();
    }
}

#[test]
fn mutable_retention_ties_are_bounded_and_resume_after_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("retention.rdb");
    {
        let mut rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).unwrap();
        rt.stop_background_tasks_for_test();
        rt.execute_query("CREATE TABLE events (id INTEGER) WITH timestamps = true")
            .unwrap();
        rt.execute_query("INSERT INTO events (id) VALUES (1), (2), (3), (4), (5)")
            .unwrap();
        expire_rows(&rt, "events");
        rt.flush().unwrap();
        rt.execute_query("ALTER COLLECTION events SET RETENTION 1 s")
            .unwrap();
        rt.sweep_retention_tick(2);
        rt.execute_query("ALTER COLLECTION events UNSET RETENTION")
            .unwrap();
        let rows = rt.execute_query("SELECT id FROM events").unwrap();
        assert_eq!(
            rows.result.records.len(),
            3,
            "one tick removes exactly two tied rows"
        );
        rt.execute_query("ALTER COLLECTION events SET RETENTION 1 s")
            .unwrap();
    }
    {
        let mut rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).unwrap();
        rt.stop_background_tasks_for_test();
        let mut previous = 3;
        for _ in 0..10 {
            rt.sweep_retention_tick(2);
            rt.execute_query("ALTER COLLECTION events UNSET RETENTION")
                .unwrap();
            let remaining = rt
                .execute_query("SELECT id FROM events")
                .unwrap()
                .result
                .records
                .len();
            assert!(remaining <= previous && previous - remaining <= 2);
            previous = remaining;
            if remaining <= 1 {
                break;
            }
            rt.execute_query("ALTER COLLECTION events SET RETENTION 1 s")
                .unwrap();
        }
        assert_eq!(
            previous, 1,
            "the cursor eventually passes old versions after boot"
        );
        rt.execute_query("ALTER COLLECTION events SET RETENTION 1 s")
            .unwrap();
    }
    {
        let mut rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).unwrap();
        rt.stop_background_tasks_for_test();
        for _ in 0..10 {
            rt.sweep_retention_tick(2);
        }
        rt.execute_query("ALTER COLLECTION events UNSET RETENTION")
            .unwrap();
        assert!(rt
            .execute_query("SELECT id FROM events")
            .unwrap()
            .result
            .records
            .is_empty());
    }
}

#[test]
fn mutable_scan_budget_is_shared_and_rotates_between_collections() {
    let rt = RedDBRuntime::in_memory().unwrap();
    rt.background_tasks.as_ref().unwrap().shutdown();
    for name in ["events", "logs"] {
        rt.execute_query(&format!(
            "CREATE TABLE {name} (id INTEGER) WITH timestamps = true"
        ))
        .unwrap();
        rt.execute_query(&format!("INSERT INTO {name} (id) VALUES (1), (2)"))
            .unwrap();
        expire_rows(&rt, name);
        rt.execute_query(&format!("ALTER COLLECTION {name} SET RETENTION 1 d"))
            .unwrap();
    }
    for expected in [[1, 2], [1, 1]] {
        rt.sweep_retention_tick(1);
        for name in ["events", "logs"] {
            rt.execute_query(&format!("ALTER COLLECTION {name} UNSET RETENTION"))
                .unwrap();
        }
        let counts = ["events", "logs"].map(|name| {
            rt.execute_query(&format!("SELECT id FROM {name}"))
                .unwrap()
                .result
                .records
                .len()
        });
        assert_eq!(counts, expected);
        for name in ["events", "logs"] {
            rt.execute_query(&format!("ALTER COLLECTION {name} SET RETENTION 1 d"))
                .unwrap();
        }
    }
}

#[test]
fn retention_scan_advances_past_live_rows_in_bounded_ticks() {
    let rt = RedDBRuntime::in_memory().unwrap();
    rt.background_tasks.as_ref().unwrap().shutdown();
    // The tick budget below is exact; keep the ledger's default policy out of it.
    rt.execute_query("SET CONFIG control_events.retention = 'off'")
        .unwrap();
    rt.execute_query("CREATE TABLE events (id INTEGER) WITH timestamps = true")
        .unwrap();
    rt.execute_query("INSERT INTO events (id) VALUES (1), (2), (3), (4), (5), (6)")
        .unwrap();
    let manager = rt.db().store().get_collection("events").unwrap();
    let mut entities = manager.query_all(|_| true);
    entities.sort_by_key(|entity| entity.id);
    for mut entity in entities.into_iter().skip(4) {
        entity.created_at = 1;
        if let EntityData::Row(row) = &mut entity.data {
            if let Some(named) = &mut row.named {
                named.insert("created_at".into(), Value::UnsignedInteger(1));
            }
            if let Some(schema) = &row.schema {
                let index = schema
                    .iter()
                    .position(|field| field == "created_at")
                    .unwrap();
                row.columns[index] = Value::UnsignedInteger(1);
            }
        }
        manager.update(entity).unwrap();
    }
    rt.execute_query("ALTER COLLECTION events SET RETENTION 1 d")
        .unwrap();
    for expected in [6, 6, 4] {
        rt.sweep_retention_tick(2);
        rt.execute_query("ALTER COLLECTION events UNSET RETENTION")
            .unwrap();
        assert_eq!(
            rt.execute_query("SELECT id FROM events")
                .unwrap()
                .result
                .records
                .len(),
            expected
        );
        rt.execute_query("ALTER COLLECTION events SET RETENTION 1 d")
            .unwrap();
    }
}

#[test]
fn cold_retention_sweeps_persisted_rows_in_bounded_batches() {
    for append_only in ["", "APPEND ONLY"] {
        let directory = tempfile::tempdir().unwrap();
        let options = RedDBOptions::persistent(directory.path().join("retention.rdb"))
            .with_memory_budget(64 * 1024 * 1024)
            .with_storage_profile(
                crate::storage::profile::StorageDeployPreset::PrimaryReplicaDev.selection(),
            )
            .unwrap();
        {
            let rt = RedDBRuntime::with_options(options.clone()).unwrap();
            rt.background_tasks.as_ref().unwrap().shutdown();
            rt.execute_query(&format!(
                "CREATE TABLE events (id INTEGER) WITH timestamps = true {append_only}"
            ))
            .unwrap();
            rt.execute_query("INSERT INTO events (id) VALUES (1), (2), (3), (4), (5)")
                .unwrap();
            let manager = rt.db().store().get_collection("events").unwrap();
            for mut row in manager.query_all(|_| true) {
                row.created_at = 1;
                if let EntityData::Row(data) = &mut row.data {
                    if let Some(named) = &mut data.named {
                        named.insert("created_at".into(), Value::UnsignedInteger(1));
                    }
                    if let Some(schema) = &data.schema {
                        let index = schema.iter().position(|name| name == "created_at").unwrap();
                        data.columns[index] = Value::UnsignedInteger(1);
                    }
                    assert_eq!(
                        data.get_field("created_at"),
                        Some(&Value::UnsignedInteger(1))
                    );
                }
                manager.update(row).unwrap();
            }
            rt.flush().unwrap();
        }
        for (previous, expected) in [(5, 3), (3, 1), (1, 0)] {
            let rt = crate::storage::RedDB::with_disk_residency_for_qualification(|| {
                RedDBRuntime::with_options(options.clone())
            })
            .unwrap();
            rt.background_tasks.as_ref().unwrap().shutdown();
            assert!(rt
                .db()
                .store()
                .get_collection("events")
                .unwrap()
                .has_backing());
            let before = rt.execute_query("SELECT id FROM events").unwrap();
            assert_eq!(before.result.records.len(), previous, "before sweep");
            rt.execute_query("ALTER COLLECTION events SET RETENTION 1 s")
                .unwrap();
            let mut remaining = previous;
            for _ in 0..10 {
                rt.sweep_retention_tick(2);
                rt.execute_query("ALTER COLLECTION events UNSET RETENTION")
                    .unwrap();
                let next = rt
                    .execute_query("SELECT id FROM events")
                    .unwrap()
                    .result
                    .records
                    .len();
                assert!(next <= remaining && remaining - next <= 2);
                remaining = next;
                if remaining <= expected {
                    break;
                }
                rt.execute_query("ALTER COLLECTION events SET RETENTION 1 s")
                    .unwrap();
            }
            assert_eq!(
                remaining, expected,
                "cold cursor must advance past deleted versions"
            );
            rt.flush().unwrap();
        }
    }
}

fn runtime() -> (tempfile::TempDir, RedDBRuntime) {
    let directory = tempfile::tempdir().expect("cold model fixture");
    let options = RedDBOptions::persistent(directory.path().join("models.rdb"))
        .with_memory_budget(128 * 1024 * 1024)
        .with_storage_profile(
            crate::storage::profile::StorageDeployPreset::PrimaryReplicaDev.selection(),
        )
        .expect("profile");
    let runtime = RedDBRuntime::with_options(options).expect("runtime");
    (directory, runtime)
}

#[test]
fn complete_runtime_reopens_cold_tables_and_preserves_committed_crud() {
    let directory = tempfile::tempdir().expect("cold boot fixture");
    let options = RedDBOptions::persistent(directory.path().join("runtime.rdb"))
        .with_memory_budget(64 * 1024 * 1024)
        .with_storage_profile(
            crate::storage::profile::StorageDeployPreset::PrimaryReplicaDev.selection(),
        )
        .expect("profile");
    let rows = |runtime: &RedDBRuntime| {
        runtime.invalidate_result_cache();
        runtime
            .execute_query("SELECT id, payload FROM cold_boot_rows ORDER BY id")
            .expect("complete SQL read")
            .result
            .records
            .iter()
            .map(|row| {
                (
                    row.get("id").expect("id").clone(),
                    row.get("payload").expect("payload").clone(),
                )
            })
            .collect::<Vec<_>>()
    };
    let seed = RedDBRuntime::with_options(options.clone()).expect("ordinary seed runtime");
    seed.execute_query("CREATE TABLE cold_boot_rows (id INTEGER, payload TEXT)")
        .expect("table");
    for id in 1..=64 {
        seed.execute_query_with_params(
            "INSERT INTO cold_boot_rows (id, payload) VALUES ($1, $2)",
            &[Value::Integer(id), Value::text("x".repeat(2048))],
        )
        .expect("seed row");
    }
    let expected = rows(&seed);
    seed.flush().expect("durable source");
    drop(seed);

    let cold_open = || {
        crate::storage::RedDB::with_disk_residency_for_qualification(|| {
            RedDBRuntime::with_options(options.clone())
        })
        .expect("complete cold runtime boot")
    };
    let cold = cold_open();
    let store = cold.db().store();
    assert!(store.config().resident_memory_bytes_max.is_some());
    assert!(store
        .get_collection("cold_boot_rows")
        .expect("table")
        .has_backing());
    let actual = rows(&cold);
    assert_eq!(actual.len(), expected.len(), "cold SQL row count");
    assert_eq!(actual, expected);
    drop(store);
    for sql in [
        "UPDATE cold_boot_rows SET payload = 'changed' WHERE id = 64",
        "DELETE FROM cold_boot_rows WHERE id = 1",
        "INSERT INTO cold_boot_rows (id, payload) VALUES (65, 'next')",
    ] {
        assert_eq!(
            cold.execute_query(sql)
                .expect("cold committed mutation")
                .affected_rows,
            1,
            "{sql}"
        );
    }
    let mut changed = expected[1..].to_vec();
    changed.last_mut().expect("updated row").1 = Value::text("changed");
    changed.push((Value::Integer(65), Value::text("next")));
    assert_eq!(rows(&cold), changed, "all committed mutations are visible");
    cold.flush().expect("cold checkpoint");
    drop(cold);
    let reopened = cold_open();
    assert!(reopened
        .db()
        .store()
        .startup_xid_high_water_mark()
        .is_some());
    assert_eq!(
        rows(&reopened),
        changed,
        "checkpoint preserves complete SQL values"
    );
    let count = reopened
        .execute_query("SELECT COUNT(*) AS n FROM cold_boot_rows")
        .expect("logical count");
    assert_eq!(count.result.records[0].get("n"), Some(&Value::Integer(64)));
}

#[test]
fn cold_indexed_table_drop_completes_before_a_follow_up_lookup() {
    let directory = tempfile::tempdir().expect("cold drop fixture");
    let options = RedDBOptions::persistent(directory.path().join("drop.rdb"))
        .with_memory_budget(64 * 1024 * 1024)
        .with_storage_profile(
            crate::storage::profile::StorageDeployPreset::PrimaryReplicaDev.selection(),
        )
        .expect("profile");
    let seed = RedDBRuntime::with_options(options.clone()).expect("seed runtime");
    seed.execute_query("CREATE TABLE dropped_rows (id INTEGER PRIMARY KEY, payload TEXT)")
        .expect("table");
    seed.execute_query("CREATE INDEX dropped_rows_payload ON dropped_rows (payload)")
        .expect("index");
    seed.execute_query_with_params(
        "INSERT INTO dropped_rows (id, payload) VALUES ($1, $2)",
        &[Value::Integer(1), Value::text("x".repeat(16 * 1024))],
    )
    .expect("row");
    seed.execute_query("CREATE TABLE unrelated_rows (id INTEGER PRIMARY KEY, payload TEXT)")
        .expect("unrelated table");
    for id in 1..=64 {
        seed.execute_query_with_params(
            "INSERT INTO unrelated_rows (id, payload) VALUES ($1, $2)",
            &[Value::Integer(id), Value::text("unrelated")],
        )
        .expect("unrelated row");
    }
    seed.flush().expect("durable source");
    drop(seed);

    let runtime = crate::storage::RedDB::with_disk_residency_for_qualification(|| {
        RedDBRuntime::with_options(options.clone())
    })
    .expect("cold runtime");
    assert!(runtime
        .db()
        .store()
        .get_collection("dropped_rows")
        .expect("cold table")
        .has_backing());
    let (done_tx, done_rx) = std::sync::mpsc::sync_channel(1);
    let worker = std::thread::spawn(move || {
        let drop_result = runtime.execute_query("DROP TABLE dropped_rows");
        let lookup_result = runtime.execute_query("SELECT id FROM dropped_rows LIMIT 1");
        let _ = done_tx.send((drop_result, lookup_result));
    });
    let (drop_result, lookup_result) = done_rx
        .recv_timeout(std::time::Duration::from_secs(10))
        .expect("cold DROP and missing-table lookup must complete within ten seconds");
    drop_result.expect("cold drop");
    let error = lookup_result.expect_err("dropped table must be missing");
    assert!(
        error.to_string().contains("dropped_rows")
            && error.to_string().to_ascii_lowercase().contains("not found"),
        "unexpected missing-table error: {error}"
    );
    worker.join().expect("cold drop worker");

    let reopened = crate::storage::RedDB::with_disk_residency_for_qualification(|| {
        RedDBRuntime::with_options(options)
    })
    .expect("reopen after drop");
    assert!(
        reopened
            .execute_query("SELECT id FROM dropped_rows LIMIT 1")
            .is_err(),
        "the targeted metadata publication must preserve the drop across reopen"
    );
    let unrelated = reopened
        .execute_query("SELECT COUNT(*) AS n FROM unrelated_rows")
        .expect("unrelated collection survives drop and reopen");
    assert_eq!(
        unrelated.result.records[0].get("n"),
        Some(&Value::Integer(64))
    );
}

#[test]
fn complete_runtime_cold_reopen_restores_unique_secondary_indexes() {
    let directory = tempfile::tempdir().expect("indexed cold boot fixture");
    let options = RedDBOptions::persistent(directory.path().join("indexes.rdb"))
        .with_memory_budget(64 * 1024 * 1024)
        .with_storage_profile(
            crate::storage::profile::StorageDeployPreset::PrimaryReplicaDev.selection(),
        )
        .expect("profile");
    let seed = RedDBRuntime::with_options(options.clone()).expect("seed runtime");
    for sql in [
        "CREATE TABLE cold_indexed_rows (id INTEGER, email TEXT)",
        "CREATE UNIQUE INDEX cold_email_unique ON cold_indexed_rows (email) USING HASH",
        "INSERT INTO cold_indexed_rows (id, email) VALUES (1, 'first@example.test')",
        "INSERT INTO cold_indexed_rows (id, email) VALUES (2, 'second@example.test')",
    ] {
        seed.execute_query(sql).expect("indexed source");
    }
    let duplicate = "INSERT INTO cold_indexed_rows (id, email) VALUES (3, 'first@example.test')";
    assert!(
        seed.execute_query(duplicate).is_err(),
        "source enforces uniqueness"
    );
    seed.flush().expect("indexed checkpoint");
    drop(seed);
    let cold = crate::storage::RedDB::with_disk_residency_for_qualification(|| {
        RedDBRuntime::with_options(options)
    })
    .expect("real indexed cold constructor");
    let collection_names = cold.db().store().list_collections();
    assert!(
        collection_names
            .iter()
            .any(|name| name == "red.index.registry"),
        "the canonical registry identity must be published: {collection_names:?}"
    );
    assert!(
        collection_names
            .iter()
            .all(|name| name != "red_index_registry"),
        "the legacy registry name is an input alias, not a second authority: {collection_names:?}"
    );
    let registry = cold
        .db()
        .store()
        .get_collection("red.index.registry")
        .expect("persisted index registry");
    let mut persisted = false;
    registry
        .rows(crate::storage::Versions::All)
        .at_most_bytes(64 * 1024)
        .each(|entity| {
            if let EntityData::Row(row) = &entity.data {
                if let Some(named) = &row.named {
                    if named.get("name") == Some(&Value::text("cold_email_unique")) {
                        assert_eq!(
                            named.get("collection"),
                            Some(&Value::text("cold_indexed_rows"))
                        );
                        assert_eq!(named.get("columns"), Some(&Value::text("email")));
                        assert_eq!(named.get("method"), Some(&Value::text("hash")));
                        assert_eq!(named.get("unique"), Some(&Value::Boolean(true)));
                        persisted = true;
                    }
                }
            }
            true
        })
        .expect("physical descriptor read");
    assert!(persisted, "the original unique descriptor must be durable");
    let indices = cold.index_store_ref().list_indices("cold_indexed_rows");
    assert!(
        indices
            .iter()
            .any(|index| index.name == "cold_email_unique" && index.unique),
        "cold runtime must restore the durable descriptor: {indices:?}"
    );
    let error = cold
        .execute_query(duplicate)
        .err()
        .expect("cold boot must retain unique admission");
    assert!(
        error.to_string().to_lowercase().contains("unique"),
        "{error}"
    );
    assert!(cold
        .index_store_ref()
        .list_indices("cold_indexed_rows")
        .iter()
        .any(|index| index.name == "cold_email_unique" && index.unique));
    let statuses = cold.index_statuses();
    let status = statuses
        .iter()
        .find(|status| {
            status.collection.as_deref() == Some("cold_indexed_rows") && status.kind == "btree"
        })
        .expect("reopened physical B-tree status");
    assert_eq!(status.lifecycle_state, "ready");
    assert!(
        status.queryable,
        "reopened physical index must remain queryable"
    );
    let result = cold
        .execute_query("SELECT COUNT(*) AS n FROM cold_indexed_rows")
        .expect("unchanged source rows");
    assert_eq!(result.result.records[0].get("n"), Some(&Value::Integer(2)));
}

#[test]
fn cold_mvcc_indexes_restore_visible_heads_before_and_after_vacuum() {
    let directory = tempfile::tempdir().expect("MVCC index restart fixture");
    let options = RedDBOptions::persistent(directory.path().join("mvcc-indexes.rdb"))
        .with_memory_budget(64 * 1024 * 1024)
        .with_storage_profile(
            crate::storage::profile::StorageDeployPreset::PrimaryReplicaDev.selection(),
        )
        .expect("profile");
    let seed = RedDBRuntime::with_options(options.clone()).expect("seed runtime");
    for sql in [
        "CREATE TABLE mvcc_indexed_rows (id TEXT, org_id TEXT, payload TEXT)",
        "CREATE UNIQUE INDEX mvcc_by_id ON mvcc_indexed_rows (id) USING HASH",
        "CREATE INDEX mvcc_by_org ON mvcc_indexed_rows (org_id) USING BTREE",
        "INSERT INTO mvcc_indexed_rows (id, org_id, payload) VALUES ('db-1', 'org-a', 'v0')",
    ] {
        seed.execute_query(sql).expect(sql);
    }
    for version in 1..=3 {
        seed.execute_query("BEGIN").expect("begin update");
        seed.execute_query(&format!(
            "UPDATE mvcc_indexed_rows SET payload = 'v{version}' WHERE id = 'db-1'"
        ))
        .expect("versioned update");
        seed.execute_query("COMMIT").expect("commit update");
    }
    let manager = seed
        .db()
        .store()
        .get_collection("mvcc_indexed_rows")
        .expect("seed table");
    assert_eq!(
        manager
            .query_all(|entity| entity.logical_id() != entity.id || entity.xmax != 0)
            .len(),
        4,
        "fixture must retain the full physical MVCC chain"
    );
    seed.flush().expect("MVCC checkpoint");
    drop(seed);

    let open = || {
        crate::storage::RedDB::with_disk_residency_for_qualification(|| {
            RedDBRuntime::with_options(options.clone())
        })
        .expect("cold MVCC runtime")
    };
    let assert_reads = |runtime: &RedDBRuntime, phase: &str| {
        runtime.invalidate_result_cache();
        for sql in [
            "SELECT payload FROM mvcc_indexed_rows WHERE id = 'db-1'",
            "SELECT payload FROM mvcc_indexed_rows WHERE org_id >= 'org-a'",
            "SELECT payload FROM mvcc_indexed_rows WHERE payload = 'v3'",
        ] {
            let result = runtime.execute_query(sql).unwrap_or_else(|error| {
                panic!("{phase}: {sql}: {error}");
            });
            assert_eq!(result.result.records.len(), 1, "{phase}: {sql}");
            assert_eq!(
                result.result.records[0].get("payload"),
                Some(&Value::text("v3")),
                "{phase}: {sql}"
            );
        }
    };

    let cold = open();
    assert!(cold
        .index_store_ref()
        .hash
        .is_paged("mvcc_indexed_rows", "mvcc_by_id"));
    assert!(cold
        .index_store_ref()
        .paged_btree_lookup(
            "mvcc_indexed_rows",
            &reddb_rql::ast::Filter::Compare {
                field: reddb_rql::ast::FieldRef::column("mvcc_indexed_rows", "org_id"),
                op: reddb_rql::ast::CompareOp::Ge,
                value: Value::text("org-a"),
            },
        )
        .expect("cold BTREE probe")
        .is_some());
    assert_reads(&cold, "cold before scan");
    cold.execute_query("VACUUM mvcc_indexed_rows")
        .expect("vacuum history");
    cold.flush().expect("post-vacuum checkpoint");
    drop(cold);

    let reopened = open();
    assert_reads(&reopened, "cold after vacuum and reopen");
}

#[test]
fn long_engine_rollout_id_survives_crash_during_checkpoint_publication() {
    const CHILD_PATH: &str = "REDDB_LONG_INDEX_CRASH_PATH";
    const CHILD_HOOK: &str = "REDDB_LONG_INDEX_CRASH_HOOK";
    const AFFECTED_ID: &str = "er_68bcf520c3287be18076c5cd39a1572c680005faa6b290cb43c6f3db94e33dcd";
    let options = |path: std::path::PathBuf| {
        RedDBOptions::persistent(path)
            .with_memory_budget(64 * 1024 * 1024)
            .with_storage_profile(
                crate::storage::profile::StorageDeployPreset::PrimaryReplicaDev.selection(),
            )
            .expect("profile")
    };
    let open = |path| {
        crate::storage::RedDB::with_disk_residency_for_qualification(|| {
            RedDBRuntime::with_options(options(path))
        })
        .expect("open runtime")
    };
    if let Some(path) = std::env::var_os(CHILD_PATH) {
        let runtime = open(path.into());
        for sql in [
            "SET CONFIG runtime.mvcc.autovacuum.enabled = false",
            "BEGIN",
        ] {
            runtime.execute_query(sql).expect(sql);
        }
        runtime
            .execute_query_with_params(
                "UPDATE database_engine_rollouts SET status = 'failed' WHERE id = $1",
                &[Value::text(AFFECTED_ID)],
            )
            .expect("update affected rollout");
        runtime.execute_query("COMMIT").expect("commit update");
        // The crash hook is set only after opening and committing, so it
        // cannot fire in an unrelated startup checkpoint.
        let hook = std::env::var(CHILD_HOOK).expect("child crash hook");
        std::env::set_var(hook, "1");
        runtime.checkpoint().expect("checkpoint reaches crash hook");
        panic!("checkpoint crash hook was not reached");
    }

    for (hook, exit_code) in [
        ("REDDB_TEST_EXIT_AFTER_SECONDARY_INDEX_BUILD", 196),
        ("REDDB_TEST_EXIT_AFTER_UNDO_CATALOG_PUBLICATION", 195),
    ] {
        let directory = tempfile::tempdir().expect("crash fixture");
        let path = directory.path().join("index-crash.rdb");
        {
            let runtime = open(path.clone());
            for sql in [
                "SET CONFIG runtime.mvcc.autovacuum.enabled = false",
                "CREATE TABLE database_engine_rollouts (id TEXT, status TEXT, org_id TEXT, hash_key TEXT)",
                "CREATE UNIQUE INDEX database_engine_rollouts_id ON database_engine_rollouts (id)",
                "CREATE UNIQUE INDEX database_engine_rollouts_hash ON database_engine_rollouts (hash_key) USING HASH",
                "CREATE INDEX database_engine_rollouts_org ON database_engine_rollouts (org_id) USING BTREE",
            ] {
                runtime.execute_query(sql).expect(sql);
            }
            for ordinal in 0..9 {
                runtime
                    .execute_query_with_params(
                        "INSERT INTO database_engine_rollouts (id,status,org_id,hash_key) \
                         VALUES ($1,'complete','org-other',$2)",
                        &[
                            Value::text(format!("er_{ordinal:064x}")),
                            Value::text(format!("hash-{ordinal}")),
                        ],
                    )
                    .expect("insert neighboring rollout");
            }
            runtime
                .execute_query_with_params(
                    "INSERT INTO database_engine_rollouts (id,status,org_id,hash_key) \
                     VALUES ($1,'running','org-a','hash-affected')",
                    &[Value::text(AFFECTED_ID)],
                )
                .expect("insert affected rollout");
            runtime.checkpoint().expect("baseline checkpoint");
        }
        let output = std::process::Command::new(std::env::current_exe().expect("test binary"))
            .args([
                "--exact",
                "runtime::cold_keyed_models::long_engine_rollout_id_survives_crash_during_checkpoint_publication",
                "--nocapture",
            ])
            .env(CHILD_PATH, &path)
            .env(CHILD_HOOK, hook)
            .output()
            .expect("run crash child");
        assert_eq!(
            output.status.code(),
            Some(exit_code),
            "{hook}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        for phase in ["recovery", "second reopen"] {
            let runtime = open(path.clone());
            // Probe the index before the authoritative scan can warm stale
            // postings left by recovery of the interrupted checkpoint.
            let range = runtime
                .execute_query(
                    "SELECT id,status FROM database_engine_rollouts \
                     WHERE id >= 'er_' AND id < 'es_' ORDER BY id",
                )
                .expect("indexed rollout range");
            assert_eq!(range.result.records.len(), 10, "{hook}: {phase}: range");

            let org_range = runtime
                .execute_query(
                    "SELECT id,status FROM database_engine_rollouts WHERE org_id >= 'org-a' AND org_id < 'org-b'",
                )
                .expect("secondary BTREE rollout range");
            assert_eq!(
                org_range.result.records.len(),
                1,
                "{hook}: {phase}: secondary BTREE"
            );

            let hash = runtime
                .execute_query(
                    "SELECT id,status FROM database_engine_rollouts WHERE hash_key = 'hash-affected'",
                )
                .expect("HASH rollout lookup");
            assert_eq!(hash.result.records.len(), 1, "{hook}: {phase}: HASH");

            let literal = runtime
                .execute_query(&format!(
                    "SELECT id,status FROM database_engine_rollouts WHERE id = '{AFFECTED_ID}'"
                ))
                .expect("literal rollout lookup");
            assert_eq!(literal.result.records.len(), 1, "{hook}: {phase}: literal");
            assert_eq!(
                literal.result.records[0].get("status"),
                Some(&Value::text("failed")),
                "{hook}: {phase}: literal"
            );

            let parameterized = runtime
                .execute_query_with_params(
                    "SELECT id,status FROM database_engine_rollouts WHERE id = $1",
                    &[Value::text(AFFECTED_ID)],
                )
                .expect("parameterized rollout lookup");
            assert_eq!(
                parameterized.result.records.len(),
                1,
                "{hook}: {phase}: parameterized"
            );
            assert_eq!(
                parameterized.result.records[0].get("status"),
                Some(&Value::text("failed")),
                "{hook}: {phase}: parameterized"
            );

            let scan = runtime
                .execute_query("SELECT id,status FROM database_engine_rollouts")
                .expect("authoritative rollout scan");
            assert_eq!(scan.result.records.len(), 10, "{hook}: {phase}: scan");
            runtime.checkpoint().expect("checkpoint recovered state");
        }
    }
}

#[test]
fn cold_open_rebuilds_incomplete_legacy_runtime_indexes_before_queries() {
    use crate::storage::compact::scrub_paged;
    use crate::storage::engine::{Pager, PagerConfig};

    const INDEX: &str = "database_engine_rollouts_id";
    const AFFECTED_ID: &str = "er_68bcf520c3287be18076c5cd39a1572c680005faa6b290cb43c6f3db94e33dcd";
    const LITERAL_QUERY: &str = "SELECT id,status FROM database_engine_rollouts WHERE id = \
        'er_68bcf520c3287be18076c5cd39a1572c680005faa6b290cb43c6f3db94e33dcd'";
    const L2_QUERY: &str = "SELECT status,id FROM database_engine_rollouts WHERE id = \
        'er_68bcf520c3287be18076c5cd39a1572c680005faa6b290cb43c6f3db94e33dcd'";

    let directory = tempfile::tempdir().expect("legacy index fixture");
    let path = directory.path().join("platform.rdb");
    let options = RedDBOptions::persistent(path.clone())
        .with_memory_budget(64 * 1024 * 1024)
        .with_storage_profile(
            crate::storage::profile::StorageDeployPreset::PrimaryReplicaDev.selection(),
        )
        .expect("profile");
    let open = || {
        crate::storage::RedDB::with_disk_residency_for_qualification(|| {
            RedDBRuntime::with_options(options.clone())
        })
        .expect("open runtime")
    };

    let legacy = crate::storage::unified::store::secondary_index::
        use_legacy_runtime_secondary_index_identity();
    let target_entity_id = {
        let runtime = RedDBRuntime::with_options(options.clone()).expect("seed runtime");
        for sql in [
            "CREATE TABLE database_engine_rollouts (id TEXT, status TEXT)",
            "CREATE UNIQUE INDEX database_engine_rollouts_id ON database_engine_rollouts (id) USING BTREE",
        ] {
            runtime.execute_query(sql).expect(sql);
        }
        for ordinal in 0..9 {
            runtime
                .execute_query_with_params(
                    "INSERT INTO database_engine_rollouts (id,status) VALUES ($1,'complete')",
                    &[Value::text(format!("er_{ordinal:064x}"))],
                )
                .expect("insert neighboring rollout");
        }
        runtime
            .execute_query_with_params(
                "INSERT INTO database_engine_rollouts (id,status) VALUES ($1,'running')",
                &[Value::text(AFFECTED_ID)],
            )
            .expect("insert affected rollout");
        let target = runtime
            .db()
            .store()
            .get_collection("database_engine_rollouts")
            .expect("rollout collection")
            .query_all(|entity| {
                crate::application::ports::entity_row_fields_snapshot(entity)
                    .iter()
                    .any(|(name, value)| name == "id" && value.as_text() == Some(AFFECTED_ID))
            })
            .into_iter()
            .next()
            .expect("affected rollout");
        runtime.flush().expect("publish seed checkpoint");
        target.id.raw()
    };

    {
        let runtime = open();
        let status = runtime
            .index_statuses()
            .into_iter()
            .find(|status| {
                status.collection.as_deref() == Some("database_engine_rollouts")
                    && status.kind == "btree"
            })
            .expect("legacy index status before corruption");
        assert_eq!(status.lifecycle_state, "ready");
        assert!(status.queryable, "legacy v2 fixture must be queryable");
        let equality = super::paged_btree_index::equality_storage_name(INDEX);
        runtime
            .db()
            .store()
            .rebuild_secondary_indices_on_next_checkpoint(
                "database_engine_rollouts",
                &[INDEX, equality.as_str()],
            );
        let _skip = crate::storage::unified::store::secondary_index::
            checkpoint_secondary_indices_without_entity(
                "database_engine_rollouts",
                target_entity_id,
            );
        runtime
            .checkpoint()
            .expect("publish physically valid incomplete v2 indexes");
        runtime
            .graceful_shutdown(false)
            .expect("close physically valid incomplete v2 fixture");
    }

    let physical = scrub_paged(&path).expect("physical scrub of incomplete v2 fixture");
    assert!(
        physical.trees.findings.is_empty(),
        "missing postings must retain valid tree structure and checksums: {:?}",
        physical.trees.findings
    );
    assert!(
        physical.assets_verified,
        "missing postings must leave physical assets valid"
    );

    {
        let mut runtime = open();
        // Only this thread has the simulated legacy codec. Drive promotion here.
        runtime.stop_background_tasks_for_test();
        let status = runtime
            .index_statuses()
            .into_iter()
            .find(|status| {
                status.collection.as_deref() == Some("database_engine_rollouts")
                    && status.kind == "btree"
            })
            .expect("reopened legacy index status");
        assert_eq!(status.lifecycle_state, "ready");
        assert!(
            status.queryable,
            "incomplete v2 artifact remained falsely queryable"
        );
        let findings = runtime
            .verify_persisted_indexes("database_engine_rollouts")
            .expect("logical verification of incomplete v2 fixture");
        assert_eq!(findings.len(), 2, "{findings:?}");
        assert!(findings.iter().all(|finding| {
            finding.index == INDEX && finding.reason.contains("missing or invalid posting")
        }));
        let literal = runtime
            .execute_query(LITERAL_QUERY)
            .expect("legacy literal lookup");
        assert_eq!(
            literal.result.records.len(),
            0,
            "v2 ordered candidates remained authoritative for literal equality"
        );
        let parameterized = runtime
            .execute_query_with_params(
                "SELECT id,status FROM database_engine_rollouts WHERE id = $1",
                &[Value::text(AFFECTED_ID)],
            )
            .expect("legacy parameterized lookup");
        assert_eq!(
            parameterized.result.records.len(),
            0,
            "v2 ordered candidates remained authoritative for parameterized equality"
        );
        let range = runtime
            .execute_query(
                "SELECT id,status FROM database_engine_rollouts \
                 WHERE id >= 'er_' AND id < 'es_' ORDER BY id",
            )
            .expect("legacy range lookup");
        assert_eq!(
            range.result.records.len(),
            9,
            "v2 must reproduce the missing ordered posting"
        );
        let missed_update = runtime
            .execute_query_with_params(
                "UPDATE database_engine_rollouts SET status = 'missed-v2' WHERE id = $1",
                &[Value::text(AFFECTED_ID)],
            )
            .expect("legacy DML lookup");
        assert_eq!(
            missed_update.affected_rows, 0,
            "v2 equality candidates remained authoritative for DML"
        );

        // Refill both cache paths after DML invalidation. The v2 artifact
        // supplies the real false miss seen by the control-plane query.
        for query in [LITERAL_QUERY, L2_QUERY] {
            let result = runtime.execute_query(query).expect("cache legacy miss");
            assert!(result.result.records.is_empty(), "{query}");
        }
        let before_cached_read = runtime.result_cache_metrics();
        assert!(runtime
            .execute_query(LITERAL_QUERY)
            .expect("cached legacy miss")
            .result
            .records
            .is_empty());
        assert_eq!(
            runtime.result_cache_metrics().0,
            before_cached_read.0 + 1,
            "legacy miss must be cached before the lifecycle gate closes"
        );

        // The quiet period begins at insertion. Advance just this fixture's
        // deadline and drive one promotion per entry without a wall-clock race.
        runtime.inner.result_blob_entries.write().5 = Some(std::time::Instant::now());
        runtime.promote_volatile_result_cache_entry();
        runtime.promote_volatile_result_cache_entry();
        // Keep the literal in volatile L1 and evict the second query only from
        // the process map, leaving its encoded Blob Cache entry in L2.
        {
            let mut cache = runtime.inner.result_blob_entries.write();
            let literal_key = cache
                .0
                .iter()
                .find_map(|(key, entry)| (entry.result.query == LITERAL_QUERY).then(|| key.clone()))
                .expect("volatile L1 fixture entry");
            let l2_key = cache
                .0
                .iter()
                .find_map(|(key, entry)| (entry.result.query == L2_QUERY).then(|| key.clone()))
                .expect("durable L2 fixture entry");
            assert!(
                !cache.4.contains(&l2_key),
                "L2 fixture must be durably published"
            );
            cache.4.insert(literal_key);
            assert!(cache.0.remove(&l2_key).is_some());
            cache.1.retain(|key| key != &l2_key);
            cache.4.remove(&l2_key);
        }

        // Model the exact gate-close -> invalidation window. Neither L1 nor a
        // just-decoded L2 entry may replay the false miss; both must scan.
        runtime
            .index_store_ref()
            .mark_collection_non_queryable("database_engine_rollouts");
        let before_fallback = runtime.result_cache_metrics();
        for query in [LITERAL_QUERY, L2_QUERY] {
            let result = runtime.execute_query(query).expect("gated source scan");
            assert_eq!(result.result.records.len(), 1, "{query}");
        }
        let after_fallback = runtime.result_cache_metrics();
        assert_eq!(after_fallback.0, before_fallback.0);
        assert_eq!(after_fallback.1, before_fallback.1 + 2);
        runtime
            .graceful_shutdown(false)
            .expect("close incomplete v2 fixture without repair");
    }
    drop(legacy);

    let runtime = open();
    // Optional projections must not serve stale misses while waiting for
    // their first checkpoint. Exercise both paths on either side of it.
    for query in [LITERAL_QUERY, L2_QUERY] {
        let result = runtime.execute_query(query).expect("read before rebuild");
        assert_eq!(result.result.records.len(), 1, "{query}");
    }
    runtime.checkpoint().expect("publish optional indexes");
    runtime.invalidate_result_cache();
    assert!(
        runtime
            .verify_persisted_indexes("database_engine_rollouts")
            .expect("verify rebuilt indexes")
            .is_empty(),
        "first checkpoint must rebuild both ordered and equality artifacts"
    );
    let range = runtime
        .execute_query(
            "SELECT id,status FROM database_engine_rollouts \
             WHERE id >= 'er_' AND id < 'es_' ORDER BY id",
        )
        .expect("rebuilt range");
    assert_eq!(range.result.records.len(), 10);
    for result in [
        runtime
            .execute_query(&format!(
                "SELECT id,status FROM database_engine_rollouts WHERE id = '{AFFECTED_ID}'"
            ))
            .expect("literal lookup"),
        runtime
            .execute_query_with_params(
                "SELECT id,status FROM database_engine_rollouts WHERE id = $1",
                &[Value::text(AFFECTED_ID)],
            )
            .expect("parameterized lookup"),
    ] {
        assert_eq!(result.result.records.len(), 1);
    }
    let updated = runtime
        .execute_query_with_params(
            "UPDATE database_engine_rollouts SET status = 'failed' WHERE id = $1",
            &[Value::text(AFFECTED_ID)],
        )
        .expect("updated through rebuilt equality index");
    assert_eq!(updated.affected_rows, 1);
    runtime
        .graceful_shutdown(false)
        .expect("publish current indexes");
    drop(runtime);

    let pager = Pager::open(
        &path,
        PagerConfig {
            read_only: true,
            create: false,
            ..PagerConfig::default()
        },
    )
    .expect("current pager");
    let manifest = pager.read_manifest_page().expect("current manifest");
    let resume = reddb_file::native_resume::decode_catalog_resume(manifest.content())
        .expect("decode current catalog")
        .expect("current catalog");
    let collection = &resume.collections["database_engine_rollouts"];
    let equality = super::paged_btree_index::equality_storage_name(INDEX);
    for name in [INDEX, equality.as_str()] {
        assert_eq!(
            collection.secondary_indices[name].codec_version,
            crate::storage::unified::store::secondary_index::RUNTIME_SECONDARY_INDEX_CODEC_VERSION,
            "{name}: current generation"
        );
    }
}

#[test]
fn non_queryable_index_lifecycle_invalidates_cached_candidates_and_falls_back_to_scan() {
    const TABLE: &str = "lifecycle_gate_rows";
    const INDEX: &str = "lifecycle_gate_rows_id";
    const TARGET: &str = "row-target";
    const QUERY: &str = "SELECT id,status FROM lifecycle_gate_rows WHERE id = 'row-target'";

    let directory = tempfile::tempdir().expect("lifecycle gate directory");
    let options = RedDBOptions::persistent(directory.path().join("lifecycle-gate.rdb"))
        .with_memory_budget(64 * 1024 * 1024)
        .with_storage_profile(
            crate::storage::profile::StorageDeployPreset::PrimaryReplicaDev.selection(),
        )
        .expect("lifecycle gate profile");
    let open = || {
        crate::storage::RedDB::with_disk_residency_for_qualification(|| {
            RedDBRuntime::with_options(options.clone())
        })
        .expect("lifecycle gate runtime")
    };
    let runtime = open();
    for sql in [
        "CREATE TABLE lifecycle_gate_rows (id TEXT, status TEXT)",
        "CREATE INDEX lifecycle_gate_rows_id ON lifecycle_gate_rows (id) USING BTREE",
        "INSERT INTO lifecycle_gate_rows (id,status) VALUES ('row-other','complete')",
        "INSERT INTO lifecycle_gate_rows (id,status) VALUES ('row-target','running')",
        "SET CONFIG runtime.result_cache.enabled = true",
    ] {
        runtime.execute_query(sql).expect(sql);
    }
    runtime.flush().expect("publish lifecycle gate fixture");
    runtime
        .graceful_shutdown(false)
        .expect("close lifecycle gate fixture");
    drop(runtime);

    let runtime = open();
    assert!(runtime
        .index_store_ref()
        .list_indices(TABLE)
        .iter()
        .any(|index| index.name == INDEX));
    assert!(super::query_exec::runtime_indexes_queryable(
        TABLE,
        runtime.index_store_ref()
    ));
    let first = runtime
        .execute_query(QUERY)
        .expect("initial indexed lookup");
    assert_eq!(first.result.records.len(), 1);
    let before_cached_read = runtime.result_cache_metrics();
    let cached = runtime.execute_query(QUERY).expect("cached indexed lookup");
    assert_eq!(cached.result.records.len(), 1);
    let after_cached_read = runtime.result_cache_metrics();
    assert_eq!(
        after_cached_read.0,
        before_cached_read.0 + 1,
        "second result must come from the result cache"
    );

    let ddl_epoch = runtime.ddl_epoch();
    runtime.close_runtime_index_collection_gate(TABLE);
    assert!(
        runtime.ddl_epoch() > ddl_epoch,
        "plan cache was not invalidated"
    );
    assert!(
        !super::query_exec::runtime_indexes_queryable(TABLE, runtime.index_store_ref()),
        "collection candidate gate must be closed"
    );
    let before_fallback = runtime.result_cache_metrics();
    let fallback = runtime.execute_query(QUERY).expect("scan fallback select");
    assert_eq!(fallback.result.records.len(), 1);
    let after_fallback = runtime.result_cache_metrics();
    assert_eq!(after_fallback.0, before_fallback.0);
    assert_eq!(after_fallback.1, before_fallback.1 + 1);
    let parameterized = runtime
        .execute_query_with_params(
            "SELECT id,status FROM lifecycle_gate_rows WHERE id = $1",
            &[Value::text(TARGET)],
        )
        .expect("parameterized scan fallback select");
    assert_eq!(parameterized.result.records.len(), 1);
    let range = runtime
        .execute_query(
            "SELECT id,status FROM lifecycle_gate_rows \
             WHERE id >= 'row-target' AND id <= 'row-target'",
        )
        .expect("range scan fallback select");
    assert_eq!(range.result.records.len(), 1);

    let runtime = Arc::new(runtime);
    let start = Arc::new(std::sync::Barrier::new(7));
    let (done_tx, done_rx) = std::sync::mpsc::channel();
    let mut workers = Vec::new();
    for (name, query) in [
        ("literal", QUERY),
        (
            "range",
            "SELECT id,status FROM lifecycle_gate_rows \
             WHERE id >= 'row-target' AND id <= 'row-target'",
        ),
    ] {
        let runtime = Arc::clone(&runtime);
        let start = Arc::clone(&start);
        let done = done_tx.clone();
        workers.push(std::thread::spawn(move || {
            start.wait();
            let result = runtime
                .execute_query(query)
                .map(|result| result.result.records.len())
                .map_err(|error| error.to_string());
            done.send((name, result)).expect("report SELECT result");
        }));
    }
    {
        let runtime = Arc::clone(&runtime);
        let start = Arc::clone(&start);
        let done = done_tx.clone();
        workers.push(std::thread::spawn(move || {
            start.wait();
            let result = runtime
                .execute_query_with_params(
                    "SELECT id,status FROM lifecycle_gate_rows WHERE id = $1",
                    &[Value::text(TARGET)],
                )
                .map(|result| result.result.records.len())
                .map_err(|error| error.to_string());
            done.send(("parameterized", result))
                .expect("report parameterized SELECT result");
        }));
    }
    {
        let runtime = Arc::clone(&runtime);
        let start = Arc::clone(&start);
        let done = done_tx.clone();
        workers.push(std::thread::spawn(move || {
            start.wait();
            let result = runtime
                .execute_query_with_params(
                    "UPDATE lifecycle_gate_rows SET status = 'failed' WHERE id = $1",
                    &[Value::text(TARGET)],
                )
                .map(|result| usize::try_from(result.affected_rows).expect("affected row count"))
                .map_err(|error| error.to_string());
            done.send(("update", result)).expect("report UPDATE result");
        }));
    }
    for name in ["stale", "building"] {
        let runtime = Arc::clone(&runtime);
        let start = Arc::clone(&start);
        let done = done_tx.clone();
        workers.push(std::thread::spawn(move || {
            start.wait();
            runtime.close_runtime_index_collection_gate(TABLE);
            done.send((name, Ok(1)))
                .expect("report lifecycle transition");
        }));
    }
    drop(done_tx);
    start.wait();
    for _ in 0..6 {
        let (operation, result) = done_rx
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("lifecycle/query race must not deadlock");
        assert_eq!(
            result.unwrap_or_else(|error| panic!("{operation}: {error}")),
            1
        );
    }
    for worker in workers {
        worker.join().expect("lifecycle/query race worker");
    }
    assert!(
        !super::query_exec::runtime_indexes_queryable(TABLE, runtime.index_store_ref()),
        "racing non-queryable transitions must keep the gate closed"
    );

    let updated = runtime
        .execute_query_with_params(
            "SELECT id,status FROM lifecycle_gate_rows WHERE id = $1",
            &[Value::text(TARGET)],
        )
        .expect("updated row remains visible through scan fallback");
    assert_eq!(updated.result.records.len(), 1);
    assert_eq!(
        updated.result.records[0].get("status"),
        Some(&Value::text("failed"))
    );

    runtime
        .rebuild_runtime_indexes_for_table(TABLE)
        .expect("repair runtime indexes while gate is closed");
    runtime.refresh_runtime_index_queryability();
    assert!(
        super::query_exec::runtime_indexes_queryable(TABLE, runtime.index_store_ref()),
        "ready transition must reopen the collection candidate gate"
    );
    let repaired = runtime
        .execute_query(QUERY)
        .expect("repaired indexed lookup");
    assert_eq!(repaired.result.records.len(), 1);
    assert_eq!(
        repaired.result.records[0].get("status"),
        Some(&Value::text("failed"))
    );
    runtime
        .graceful_shutdown(false)
        .expect("close lifecycle gate runtime");
}

#[test]
fn unique_indexes_survive_process_death_during_private_rebuild() {
    const CHILD_PATH: &str = "REDDB_UNIQUE_REBUILD_CRASH_PATH";
    const CHILD_HOOK: &str = "REDDB_TEST_EXIT_DURING_UNIQUE_INDEX_REBUILD";
    const CRASH_EXIT: i32 = 215;
    let options = |path: std::path::PathBuf| {
        RedDBOptions::persistent(path)
            .with_bounded_disk_residency(false)
            .with_memory_budget(128 * 1024 * 1024)
    };
    let open = |path| RedDBRuntime::with_options(options(path)).expect("open runtime");

    if let Some(path) = std::env::var_os(CHILD_PATH) {
        let runtime = open(path.into());
        runtime
            .background_tasks
            .as_ref()
            .expect("background tasks")
            .shutdown();
        assert_eq!(
            runtime
                .index_store_ref()
                .list_indices("unique_rebuild_rows")
                .len(),
            2,
            "fixture must rebuild two indexes"
        );
        std::env::set_var(CHILD_HOOK, "unique_rebuild_rows");
        runtime
            .rebuild_runtime_indexes_for_table("unique_rebuild_rows")
            .expect("rebuild reaches crash hook");
        panic!("unique rebuild crash hook was not reached");
    }

    let directory = tempfile::tempdir().expect("unique rebuild crash fixture");
    let path = directory.path().join("unique-rebuild.rdb");
    {
        let runtime = open(path.clone());
        for sql in [
            "CREATE TABLE unique_rebuild_rows (id INTEGER, email TEXT, payload TEXT)",
            "CREATE UNIQUE INDEX unique_rebuild_id ON unique_rebuild_rows (id) USING HASH",
            "CREATE UNIQUE INDEX unique_rebuild_email ON unique_rebuild_rows (email) USING BTREE",
            "INSERT INTO unique_rebuild_rows (id,email,payload) VALUES (1,'alpha','one'),(2,'beta','two'),(3,'gamma','three')",
        ] {
            runtime.execute_query(sql).expect(sql);
        }
        runtime.checkpoint().expect("baseline checkpoint");
    }

    let output = std::process::Command::new(std::env::current_exe().expect("test binary"))
        .args([
            "--exact",
            "runtime::cold_keyed_models::unique_indexes_survive_process_death_during_private_rebuild",
            "--nocapture",
        ])
        .env(CHILD_PATH, &path)
        .output()
        .expect("run rebuild crash child");
    assert_eq!(
        output.status.code(),
        Some(CRASH_EXIT),
        "{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );

    for (phase, rows_before, new_id, new_email) in [
        ("recovery", 3, 4, "delta"),
        ("second reopen", 4, 5, "epsilon"),
    ] {
        let runtime = open(path.clone());
        for (sql, payload) in [
            (
                "SELECT payload FROM unique_rebuild_rows WHERE id = 2",
                "two",
            ),
            (
                "SELECT payload FROM unique_rebuild_rows WHERE email = 'gamma'",
                "three",
            ),
        ] {
            let result = runtime.execute_query(sql).expect(sql);
            assert_eq!(result.result.records.len(), 1, "{phase}: {sql}");
            assert_eq!(
                result.result.records[0].get("payload"),
                Some(&Value::text(payload)),
                "{phase}: {sql}"
            );
        }
        if phase == "second reopen" {
            let result = runtime
                .execute_query("SELECT payload FROM unique_rebuild_rows WHERE email = 'delta'")
                .expect("read post-recovery insert through UNIQUE index");
            assert_eq!(result.result.records.len(), 1);
            assert_eq!(
                result.result.records[0].get("payload"),
                Some(&Value::text("after-recovery"))
            );
        }
        let duplicate_id = format!(
            "INSERT INTO unique_rebuild_rows (id,email,payload) VALUES (2,'{new_email}-id-probe','duplicate-id')"
        );
        let duplicate_email = format!(
            "INSERT INTO unique_rebuild_rows (id,email,payload) VALUES ({},'beta','duplicate-email')",
            new_id + 100
        );
        for duplicate in [duplicate_id, duplicate_email] {
            let error = runtime
                .execute_query(&duplicate)
                .err()
                .expect("UNIQUE must reject duplicate after crash");
            assert!(
                error.to_string().to_lowercase().contains("unique"),
                "{phase}: {error}"
            );
        }
        let count = runtime
            .execute_query("SELECT COUNT(*) AS n FROM unique_rebuild_rows")
            .expect("count authoritative rows");
        assert_eq!(
            count.result.records[0].get("n"),
            Some(&Value::Integer(rows_before)),
            "{phase}"
        );
        runtime
            .execute_query(&format!(
                "INSERT INTO unique_rebuild_rows (id,email,payload) VALUES ({new_id},'{new_email}','after-recovery')"
            ))
            .expect("non-conflicting write after rebuild crash");
        let count = runtime
            .execute_query("SELECT COUNT(*) AS n FROM unique_rebuild_rows")
            .expect("count accepted row");
        assert_eq!(
            count.result.records[0].get("n"),
            Some(&Value::Integer(rows_before + 1)),
            "{phase}"
        );
        runtime
            .rebuild_runtime_indexes_for_table("unique_rebuild_rows")
            .expect("rebuild remains retryable");
        runtime.checkpoint().expect("checkpoint recovered indexes");
    }
}

#[test]
fn disk_full_wal_recovers_committed_rows_and_indexes_before_accepting_retry() {
    use crate::api::DurabilityMode;
    const CHILD_PATH: &str = "REDDB_DISK_FULL_PATH";
    const CHILD_MODE: &str = "REDDB_DISK_FULL_MODE";
    const CHILD_BYTES: &str = "REDDB_DISK_FULL_BYTES";
    const CHILD_BATCH: &str = "REDDB_DISK_FULL_BATCH";
    const CHILD_BOUNDED: &str = "REDDB_DISK_FULL_BOUNDED";
    const CHILD_KILLED: &str = "REDDB_DISK_FULL_KILLED";
    let open = |path: std::path::PathBuf, mode, bounded| {
        let create = || {
            RedDBRuntime::with_options(
                RedDBOptions::persistent(path)
                    .with_memory_budget(64 * 1024 * 1024)
                    .with_storage_profile(
                        crate::storage::profile::StorageDeployPreset::PrimaryReplicaDev.selection(),
                    )
                    .expect("profile")
                    .with_durability_mode(mode),
            )
        };
        let runtime = if bounded {
            crate::storage::RedDB::with_disk_residency_for_qualification(create)
        } else {
            create()
        }
        .expect("open runtime");
        runtime
            .background_tasks
            .as_ref()
            .expect("workers")
            .shutdown();
        runtime
    };
    let assert_rows = |runtime: &RedDBRuntime, retried: bool| {
        // Probe each index before an unindexed scan can warm stale postings.
        for predicate in [
            "id = 1",
            "org_id >= 'org-a' AND org_id < 'org-b'",
            "payload = 'committed'",
        ] {
            let result = runtime
                .execute_query(&format!(
                    "SELECT id,payload FROM disk_full_rows WHERE {predicate}"
                ))
                .expect("read confirmed row");
            assert_eq!(result.result.records.len(), 1, "{predicate}");
            assert_eq!(
                result.result.records[0].get("payload"),
                Some(&Value::text("committed"))
            );
        }
        for predicate in ["id = 2", "org_id >= 'org-b'"] {
            let result = runtime
                .execute_query(&format!(
                    "SELECT id,payload FROM disk_full_rows WHERE {predicate}"
                ))
                .expect("retried row by index");
            assert_eq!(result.result.records.len(), usize::from(retried));
            if retried {
                assert_eq!(
                    result.result.records[0].get("payload"),
                    Some(&Value::text("retry"))
                );
            }
        }
        // The second batch member is never retried. Check its unique key
        // independently, including after the successful retry and reopen.
        let rejected = runtime
            .execute_query("SELECT payload FROM disk_full_rows WHERE id = 3")
            .expect("probe rejected batch member");
        assert!(rejected.result.records.is_empty());
        let result = runtime
            .execute_query("SELECT id FROM disk_full_rows")
            .expect("scan rows");
        assert_eq!(result.result.records.len(), if retried { 2 } else { 1 });
    };
    if let Some(path) = std::env::var_os(CHILD_PATH) {
        let mode = if std::env::var(CHILD_MODE).expect("mode") == "strict" {
            DurabilityMode::Strict
        } else {
            DurabilityMode::WalDurableGrouped
        };
        let bounded = std::env::var(CHILD_BOUNDED).expect("residency") == "true";
        let runtime = open(path.into(), mode, bounded);
        for sql in [
            "BEGIN",
            "UPDATE disk_full_rows SET payload = 'committed' WHERE id = 1",
            "COMMIT",
        ] {
            runtime.execute_query(sql).expect(sql);
        }
        // The confirmed update above has no checkpoint; it must survive WAL replay.
        let bytes = std::env::var(CHILD_BYTES)
            .expect("prefix")
            .parse()
            .expect("byte count");
        runtime.db().store().test_fail_wal_flush_after(bytes);
        let sql = if std::env::var(CHILD_BATCH).expect("batch mode") == "true" {
            "INSERT INTO disk_full_rows (id,org_id,payload) VALUES (2,'org-b','retry'),(3,'org-c','rejected')"
        } else {
            "INSERT INTO disk_full_rows (id,org_id,payload) VALUES (2,'org-b','retry')"
        };
        let error = runtime
            .execute_query(sql)
            .err()
            .expect("disk full must reject INSERT");
        assert!(error.to_string().contains("disk full"), "{error}");
        assert_rows(&runtime, false);
        // The one-shot fault is gone, but this writer cannot safely continue.
        assert!(runtime.execute_query(sql).is_err());
        assert!(runtime.checkpoint().is_err());
        assert_rows(&runtime, false);
        if std::env::var(CHILD_KILLED).expect("end") == "true" {
            // As a kill does: no destructor runs.
            std::process::abort();
        }
        // Exercise Drop as well: it must not flush the rejected batch. Exiting
        // then ensures the parent validates a genuinely cold recovery.
        drop(runtime);
        std::process::exit(197);
    }

    for (mode_name, mode) in [
        ("strict", DurabilityMode::Strict),
        ("grouped", DurabilityMode::WalDurableGrouped),
    ] {
        // The write stops before, inside of and behind the mark at its beginning.
        for (bytes, batch, killed, bounded) in [false, true].into_iter().flat_map(|bounded| {
            [
                (0, false, false),
                (17, false, false),
                (0, true, false),
                (17, true, false),
                (17, false, true),
                (50, true, true),
            ]
            .map(|(bytes, batch, killed)| (bytes, batch, killed, bounded))
        }) {
            let directory = tempfile::tempdir().expect("disk full fixture");
            let path = directory.path().join("disk-full.rdb");
            {
                let runtime = open(path.clone(), mode, bounded);
                for sql in [
                    "SET CONFIG runtime.mvcc.autovacuum.enabled = false",
                    "CREATE TABLE disk_full_rows (id INT, org_id TEXT, payload TEXT)",
                    "CREATE UNIQUE INDEX disk_full_id ON disk_full_rows (id) USING HASH",
                    "CREATE INDEX disk_full_org ON disk_full_rows (org_id) USING BTREE",
                    "INSERT INTO disk_full_rows (id,org_id,payload) VALUES (1,'org-a','original')",
                ] {
                    runtime.execute_query(sql).expect(sql);
                }
                runtime.checkpoint().expect("baseline checkpoint");
            }
            let output = std::process::Command::new(std::env::current_exe().expect("test binary"))
                .args(["--exact", "runtime::cold_keyed_models::disk_full_wal_recovers_committed_rows_and_indexes_before_accepting_retry", "--nocapture"])
                .env(CHILD_PATH, &path)
                .env(CHILD_MODE, mode_name)
                .env(CHILD_BYTES, bytes.to_string())
                .env(CHILD_BATCH, batch.to_string())
                .env(CHILD_BOUNDED, bounded.to_string())
                .env(CHILD_KILLED, killed.to_string())
                .output().expect("disk full child");
            // 101 is a failed assertion in the child, 0 a child that ran no test.
            let ended = match output.status.code() {
                Some(197) => !killed,
                Some(0 | 101) => false,
                _ => killed,
            };
            assert!(
                ended,
                "{mode_name}/{bytes}/batch={batch}/killed={killed}/bounded={bounded}: {}\n{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            {
                let runtime = open(path.clone(), mode, bounded);
                assert_rows(&runtime, false);
                runtime
                    .execute_query(
                        "INSERT INTO disk_full_rows (id,org_id,payload) VALUES (2,'org-b','retry')",
                    )
                    .expect("space restored and WAL recovered");
                assert_rows(&runtime, true);
                runtime.checkpoint().expect("checkpoint recovered state");
                if bounded {
                    assert!(runtime
                        .verify_persisted_indexes("disk_full_rows")
                        .expect("index integrity")
                        .is_empty());
                }
            }
            let runtime = open(path.clone(), mode, bounded);
            assert_rows(&runtime, true);
        }
    }
}

#[test]
fn disk_full_checkpoint_recovers_pages_catalog_and_indexes() {
    const CHILD_PATH: &str = "REDDB_CHECKPOINT_FULL_PATH";
    const CHILD_TARGET: &str = "REDDB_CHECKPOINT_FULL_TARGET";
    const CHILD_PREFIX: &str = "REDDB_CHECKPOINT_FULL_PREFIX";
    let open = |path: std::path::PathBuf| {
        let runtime = crate::storage::RedDB::with_disk_residency_for_qualification(|| {
            RedDBRuntime::with_options(
                RedDBOptions::persistent(path)
                    .with_memory_budget(64 * 1024 * 1024)
                    .with_storage_profile(
                        crate::storage::profile::StorageDeployPreset::PrimaryReplicaDev.selection(),
                    )
                    .expect("profile"),
            )
        })
        .expect("open runtime");
        runtime
            .background_tasks
            .as_ref()
            .expect("workers")
            .shutdown();
        runtime
    };
    let assert_rows = |runtime: &RedDBRuntime| {
        // Exercise both index methods before an authoritative scan can warm them.
        let by_id = runtime
            .execute_query("SELECT payload FROM checkpoint_full_rows WHERE id = 1")
            .expect("HASH read");
        assert_eq!(by_id.result.records.len(), 1);
        assert_eq!(
            by_id.result.records[0].get("payload"),
            Some(&Value::text("committed"))
        );
        let by_org = runtime.execute_query(
            "SELECT id FROM checkpoint_full_rows WHERE org_id >= 'org-a' AND org_id < 'org-d'",
        );
        if std::env::var(CHILD_TARGET).as_deref() == Ok("seal") {
            // A failed generation proof fences this tree, including reads, until reopen.
            let error = by_org.expect_err("must not read through a failed proof seal");
            assert!(
                error.to_string().contains("proof mutation failed"),
                "{error}"
            );
            return;
        }
        let by_org = by_org.expect("BTREE read");
        assert_eq!(by_org.result.records.len(), 3);
        let rejected = runtime
            .execute_query("SELECT id FROM checkpoint_full_rows WHERE id = 4")
            .expect("rejected row read");
        assert!(rejected.result.records.is_empty());
        let scan = runtime
            .execute_query("SELECT id FROM checkpoint_full_rows")
            .expect("authoritative scan");
        assert_eq!(scan.result.records.len(), 3);
    };

    if let Some(path) = std::env::var_os(CHILD_PATH) {
        let runtime = open(path.into());
        for sql in [
            "BEGIN",
            "UPDATE checkpoint_full_rows SET payload = 'committed' WHERE id = 1",
            "INSERT INTO checkpoint_full_rows (id,org_id,payload) VALUES (3,'org-c','new')",
            "COMMIT",
        ] {
            runtime.execute_query(sql).expect(sql);
        }
        let prefix = std::env::var(CHILD_PREFIX).expect("prefix");
        let faults = runtime.db().store().pager().expect("pager").faults.clone();
        match std::env::var(CHILD_TARGET).expect("target").as_str() {
            // The catalog is published to a newly allocated root on each generation.
            "catalog" => std::env::set_var("REDDB_TEST_CATALOG_HOME_IO_PREFIX", &prefix),
            "page" => {
                // This single-leaf table is rewritten in place. Earlier I/O can belong
                // to the proof seal, which has a different read fence.
                let leaf = runtime
                    .db()
                    .store()
                    .get_collection("checkpoint_full_rows")
                    .expect("collection")
                    .backing_root_page()
                    .expect("leaf");
                faults.fail_next_write(
                    Some(u64::from(leaf) * crate::storage::engine::PAGE_SIZE as u64),
                    prefix.parse().expect("prefix bytes"),
                );
            }
            "seal" => faults.fail_next_write(None, prefix.parse().expect("prefix bytes")),
            target => panic!("unknown checkpoint target {target}"),
        }
        let error = runtime
            .checkpoint()
            .expect_err("disk full must fail checkpoint");
        assert!(
            error.to_string().contains("injected pager disk full"),
            "{error}"
        );
        std::env::remove_var("REDDB_TEST_CATALOG_HOME_IO_PREFIX");
        let fenced = runtime
            .checkpoint()
            .expect_err("failed writeback requires reopen");
        assert!(fenced.to_string().contains("reopen"), "{fenced}");
        let rejected = runtime
            .execute_query(
                "INSERT INTO checkpoint_full_rows (id,org_id,payload) VALUES (4,'org-d','rejected')",
            )
            .expect_err("writes must remain fenced after failed checkpoint");
        assert!(rejected.to_string().contains("reopen"), "{rejected}");
        assert_rows(&runtime);
        drop(runtime);
        std::process::exit(198);
    }

    for target in ["page", "catalog", "seal"] {
        for prefix_bytes in [0, 17] {
            let directory = tempfile::tempdir().expect("checkpoint full fixture");
            let path = directory.path().join("checkpoint-full.rdb");
            {
                let runtime = open(path.clone());
                for sql in [
                    "SET CONFIG runtime.mvcc.autovacuum.enabled = false",
                    "CREATE TABLE checkpoint_full_rows (id INT, org_id TEXT, payload TEXT)",
                    "CREATE UNIQUE INDEX checkpoint_full_id ON checkpoint_full_rows (id) USING HASH",
                    "CREATE INDEX checkpoint_full_org ON checkpoint_full_rows (org_id) USING BTREE",
                    "INSERT INTO checkpoint_full_rows (id,org_id,payload) VALUES (1,'org-a','original'),(2,'org-b','keep')",
                ] {
                    runtime.execute_query(sql).expect(sql);
                }
                runtime.checkpoint().expect("baseline checkpoint");
            }
            let output = std::process::Command::new(std::env::current_exe().expect("test binary"))
                .args(["--exact", "runtime::cold_keyed_models::disk_full_checkpoint_recovers_pages_catalog_and_indexes", "--nocapture"])
                .env(CHILD_PATH, &path)
                .env(CHILD_TARGET, target)
                .env(CHILD_PREFIX, prefix_bytes.to_string())
                .output()
                .expect("checkpoint full child");
            assert_eq!(
                output.status.code(),
                Some(198),
                "target={target} prefix={prefix_bytes}: {}\n{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            {
                let runtime = open(path.clone());
                assert_rows(&runtime);
                runtime
                    .checkpoint()
                    .expect("checkpoint after space returns");
                assert!(runtime
                    .verify_persisted_indexes("checkpoint_full_rows")
                    .expect("index integrity")
                    .is_empty());
            }
            let runtime = open(path.clone());
            assert_rows(&runtime);
        }
    }
}

/// A published page a delta rewrites in place goes home without a
/// double-write frame: its first image is in the WAL before the file is
/// touched. Tear that home write and stop. Recovery must put the first image
/// back, and replay the rows the checkpoint was writing.
#[test]
fn a_torn_home_write_of_a_rewritten_page_is_undone_by_recovery() {
    const CHILD_PATH: &str = "REDDB_TORN_REWRITE_PATH";
    const CHILD_PAGE: &str = "REDDB_TORN_REWRITE_PAGE";
    let open = |path: std::path::PathBuf| {
        let runtime = crate::storage::RedDB::with_disk_residency_for_qualification(|| {
            RedDBRuntime::with_options(
                RedDBOptions::persistent(path)
                    .with_memory_budget(64 * 1024 * 1024)
                    .with_storage_profile(
                        crate::storage::profile::StorageDeployPreset::PrimaryReplicaDev.selection(),
                    )
                    .expect("profile"),
            )
        })
        .expect("open runtime");
        runtime
            .background_tasks
            .as_ref()
            .expect("workers")
            .shutdown();
        runtime
    };
    let payloads = |runtime: &RedDBRuntime| -> Vec<String> {
        let mut found = Vec::new();
        for id in 1..=3 {
            let rows = runtime
                .execute_query(&format!("SELECT payload FROM torn_rows WHERE id = {id}"))
                .expect("HASH read")
                .result
                .records;
            assert_eq!(rows.len(), 1, "id {id}");
            found.push(rows[0].get("payload").expect("payload").display_string());
        }
        let scan = runtime
            .execute_query("SELECT id FROM torn_rows")
            .expect("scan");
        assert_eq!(scan.result.records.len(), 3);
        found
    };

    if let Some(path) = std::env::var_os(CHILD_PATH) {
        let runtime = open(path.into());
        for sql in [
            "UPDATE torn_rows SET payload = 'second' WHERE id = 1",
            "INSERT INTO torn_rows (id,payload) VALUES (3,'third')",
        ] {
            runtime.execute_query(sql).expect(sql);
        }
        let page: u64 = std::env::var(CHILD_PAGE)
            .expect("page")
            .parse()
            .expect("page id");
        let faults = runtime.db().store().pager().expect("pager").faults.clone();
        faults.fail_next_write(Some(page * crate::storage::engine::PAGE_SIZE as u64), 17);
        let error = runtime
            .checkpoint()
            .expect_err("the torn write must fail the checkpoint");
        assert!(
            error.to_string().contains("injected pager disk full"),
            "{error}"
        );
        drop(runtime);
        std::process::exit(197);
    }

    let directory = tempfile::tempdir().expect("torn rewrite fixture");
    let path = directory.path().join("torn-rewrite.rdb");
    let page = {
        let runtime = open(path.clone());
        for sql in [
            "SET CONFIG runtime.mvcc.autovacuum.enabled = false",
            "CREATE TABLE torn_rows (id INT, payload TEXT)",
            "CREATE UNIQUE INDEX torn_rows_id ON torn_rows (id) USING HASH",
            "INSERT INTO torn_rows (id,payload) VALUES (1,'first'),(2,'keep')",
        ] {
            runtime.execute_query(sql).expect(sql);
        }
        runtime.checkpoint().expect("baseline checkpoint");
        // A table this small is one leaf: the page the delta rewrites.
        runtime
            .db()
            .store()
            .get_collection("torn_rows")
            .expect("collection")
            .backing_root_page()
            .expect("rows on disk")
    };
    let output = std::process::Command::new(std::env::current_exe().expect("test binary"))
        .args([
            "--exact",
            "runtime::cold_keyed_models::a_torn_home_write_of_a_rewritten_page_is_undone_by_recovery",
            "--nocapture",
        ])
        .env(CHILD_PATH, &path)
        .env(CHILD_PAGE, page.to_string())
        .output()
        .expect("torn rewrite child");
    assert_eq!(
        output.status.code(),
        Some(197),
        "{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    // The file holds 17 bytes of the new image over the old one.
    {
        use std::io::{Read, Seek, SeekFrom};
        let mut file = std::fs::File::open(&path).expect("database file");
        let mut image = [0_u8; crate::storage::engine::PAGE_SIZE];
        file.seek(SeekFrom::Start(
            u64::from(page) * crate::storage::engine::PAGE_SIZE as u64,
        ))
        .expect("seek");
        file.read_exact(&mut image).expect("page");
        assert!(
            crate::storage::engine::Page::from_bytes(image)
                .verify_checksum()
                .is_err(),
            "the home write was not torn"
        );
    }
    {
        let runtime = open(path.clone());
        assert_eq!(payloads(&runtime), ["'second'", "'keep'", "'third'"]);
        runtime.checkpoint().expect("checkpoint after recovery");
        assert!(runtime
            .verify_persisted_indexes("torn_rows")
            .expect("index integrity")
            .is_empty());
    }
    let runtime = open(path.clone());
    assert_eq!(payloads(&runtime), ["'second'", "'keep'", "'third'"]);
}

#[test]
fn repeated_cold_boot_reuses_published_index_pages() {
    let directory = tempfile::tempdir().expect("cold growth fixture");
    let path = directory.path().join("cold-growth.rdb");
    let options = RedDBOptions::persistent(path.clone())
        .with_memory_budget(64 * 1024 * 1024)
        .with_storage_profile(
            crate::storage::profile::StorageDeployPreset::PrimaryReplicaDev.selection(),
        )
        .expect("profile");
    let seed = RedDBRuntime::with_options(options.clone()).expect("seed runtime");
    seed.execute_query("CREATE TABLE cold_growth_rows (id INTEGER, email TEXT)")
        .expect("table");
    seed.execute_query(
        "CREATE UNIQUE INDEX cold_growth_email ON cold_growth_rows (email) USING HASH",
    )
    .expect("index");
    for id in 0..512 {
        seed.execute_query_with_params(
            "INSERT INTO cold_growth_rows (id, email) VALUES ($1, $2)",
            &[
                Value::Integer(id),
                Value::text(format!("cold-growth-{id:04}@example.test")),
            ],
        )
        .expect("source row");
    }
    seed.flush().expect("seed checkpoint");
    drop(seed);

    let mut warmed_pages = 0;
    let mut warmed_bytes = 0;
    for boot in 0..8 {
        let runtime = crate::storage::RedDB::with_disk_residency_for_qualification(|| {
            RedDBRuntime::with_options(options.clone())
        })
        .expect("cold runtime");
        let count = runtime
            .execute_query("SELECT COUNT(*) AS n FROM cold_growth_rows")
            .expect("indexed source survives boot");
        assert_eq!(count.result.records[0].get("n"), Some(&Value::Integer(512)));
        runtime.flush().expect("cold checkpoint");
        let pages = runtime
            .db()
            .store()
            .pager()
            .expect("paged store")
            .page_count()
            .expect("page count");
        let bytes = std::fs::metadata(&path).expect("database file").len();
        if boot == 2 {
            warmed_pages = pages;
            warmed_bytes = bytes;
        } else if boot > 2 {
            assert!(
                pages <= warmed_pages + 32,
                "unchanged cold boot grew from {warmed_pages} to {pages} pages at boot {boot}"
            );
            assert!(
                bytes <= warmed_bytes + 32 * crate::storage::engine::PAGE_SIZE as u64,
                "unchanged cold boot grew from {warmed_bytes} to {bytes} bytes at boot {boot}"
            );
        }
        drop(runtime);
    }
}

#[test]
fn cold_hash_indexes_do_not_retain_a_posting_map_on_reopen() {
    let directory = tempfile::tempdir().expect("paged hash fixture");
    let options = RedDBOptions::persistent(directory.path().join("hash.rdb"))
        .with_memory_budget(64 * 1024 * 1024)
        .with_storage_profile(
            crate::storage::profile::StorageDeployPreset::PrimaryReplicaDev.selection(),
        )
        .expect("profile");
    let seed = RedDBRuntime::with_options(options.clone()).expect("seed");
    seed.execute_query("CREATE TABLE paged_hash_rows (id INTEGER, email TEXT)")
        .expect("table");
    seed.execute_query("CREATE UNIQUE INDEX paged_email ON paged_hash_rows (email) USING HASH")
        .expect("index");
    for id in 1..=128 {
        seed.execute_query_with_params(
            "INSERT INTO paged_hash_rows (id, email) VALUES ($1, $2)",
            &[
                Value::Integer(id),
                Value::text(format!("{id}-{}", "x".repeat(256))),
            ],
        )
        .expect("row");
    }
    seed.flush().expect("seed checkpoint");
    drop(seed);
    for _ in 0..2 {
        let runtime = crate::storage::RedDB::with_disk_residency_for_qualification(|| {
            RedDBRuntime::with_options(options.clone())
        })
        .expect("cold open");
        let bytes = runtime.index_store_ref().hash.memory_bytes();
        eprintln!("cold HASH metadata bytes: {bytes}");
        assert!(
            bytes < 8192,
            "cold HASH retains {bytes} bytes for 128 postings"
        );
        let result = runtime
            .execute_query_with_params(
                "SELECT id FROM paged_hash_rows WHERE email = $1",
                &[Value::text(format!("128-{}", "x".repeat(256)))],
            )
            .expect("indexed read");
        assert_eq!(result.result.records.len(), 1);
        assert_eq!(
            result.result.records[0].get("id"),
            Some(&Value::Integer(128))
        );
        runtime.flush().expect("checkpoint");
    }
}

#[test]
fn cold_secondary_index_history_and_null_keys_survive_reopen() {
    for method in ["HASH", "BTREE"] {
        let directory = tempfile::tempdir().expect("cold index history");
        let options = RedDBOptions::persistent(directory.path().join("history.rdb"))
            .with_memory_budget(64 * 1024 * 1024)
            .with_storage_profile(
                crate::storage::profile::StorageDeployPreset::PrimaryReplicaDev.selection(),
            )
            .expect("profile");
        let seed = RedDBRuntime::with_options(options.clone()).expect("seed");
        for sql in [
            "CREATE TABLE cold_index_history (id INTEGER, tenant_id INTEGER, email TEXT)",
            "CREATE INDEX reused_index ON cold_index_history (tenant_id) USING HASH",
            "DROP INDEX reused_index ON cold_index_history",
            "INSERT INTO cold_index_history (id, tenant_id, email) VALUES (1, 10, 'one')",
            "INSERT INTO cold_index_history (id, tenant_id, email) VALUES (2, 20, 'one')",
            "INSERT INTO cold_index_history (id, tenant_id, email) VALUES (3, 10, NULL)",
            "INSERT INTO cold_index_history (id, tenant_id, email) VALUES (4, 10, NULL)",
        ] {
            seed.execute_query(sql).expect(sql);
        }
        seed.execute_query(&format!("CREATE UNIQUE INDEX reused_index ON cold_index_history (tenant_id, email) USING {method}"))
            .expect("composite unique source with NULLs");
        seed.flush().expect("checkpoint");
        drop(seed);
        let cold = crate::storage::RedDB::with_disk_residency_for_qualification(|| {
            RedDBRuntime::with_options(options.clone())
        })
        .expect("restore composite index with NULLs");
        let registered = cold.index_store_ref().list_indices("cold_index_history");
        let index = registered
            .iter()
            .find(|index| index.name == "reused_index")
            .expect("latest descriptor");
        assert_eq!(index.columns, ["tenant_id", "email"]);
        assert!(index.unique);
        assert!(cold
            .execute_query(
                "INSERT INTO cold_index_history (id, tenant_id, email) VALUES (5, 10, 'one')"
            )
            .is_err());
        cold.execute_query(
            "INSERT INTO cold_index_history (id, tenant_id, email) VALUES (6, 10, NULL)",
        )
        .expect("NULL is distinct in a composite unique key");
        cold.execute_query(
            "INSERT INTO cold_index_history (id, tenant_id, email) VALUES (7, 30, 'one')",
        )
        .expect("different complete tuple");
        for sql in [
            "BEGIN",
            "UPDATE cold_index_history SET email = 'pending' WHERE id = 7",
            "ROLLBACK",
            "UPDATE cold_index_history SET email = 'changed' WHERE id = 1",
            "DELETE FROM cold_index_history WHERE id = 2",
            "INSERT INTO cold_index_history (id, tenant_id, email) VALUES (8, 20, 'one')",
            "INSERT INTO cold_index_history (id, tenant_id, email) VALUES (9, 10, 'one')",
        ] {
            cold.execute_query(sql).expect(sql);
        }
        cold.flush()
            .expect("checkpoint committed updates and rollback");
        drop(cold);
        let reopened = crate::storage::RedDB::with_disk_residency_for_qualification(|| {
            RedDBRuntime::with_options(options)
        })
        .expect("restore historical unique keys after update, delete and rollback");
        for (tenant, email) in [(10, "one"), (20, "one"), (30, "one"), (10, "changed")] {
            let duplicate = format!("INSERT INTO cold_index_history (id, tenant_id, email) VALUES (100, {tenant}, '{email}')");
            let error = reopened
                .execute_query(&duplicate)
                .err()
                .expect("restored UNIQUE must reject a live duplicate");
            assert!(
                error.to_string().to_lowercase().contains("unique"),
                "{method}: {error}"
            );
        }
        let count = reopened
            .execute_query("SELECT COUNT(*) AS n FROM cold_index_history")
            .expect("visible count");
        assert_eq!(count.result.records[0].get("n"), Some(&Value::Integer(7)));
    }
}

#[test]
fn cold_index_backfill_failure_preserves_complete_indexes_and_is_retryable() {
    use reddb_engine::storage::collection_read::{CollectionRead, EncodedRecord};
    use std::sync::atomic::{AtomicUsize, Ordering};
    struct FailSecondPass {
        source: Arc<dyn CollectionRead + Send + Sync>,
        opened: AtomicUsize,
    }
    impl CollectionRead for FailSecondPass {
        fn get_record(
            &self,
            id: EntityId,
            limit: usize,
        ) -> Result<Option<EncodedRecord>, crate::storage::StoreError> {
            self.source.get_record(id, limit)
        }
        fn cursor(&self) -> Result<Box<dyn CollectionCursor + '_>, crate::storage::StoreError> {
            if self.opened.fetch_add(1, Ordering::SeqCst) == 1 {
                return Err(crate::storage::StoreError::Io(std::io::Error::other(
                    "injected index backfill failure",
                )));
            }
            self.source.cursor()
        }
        fn owned_cursor(&self) -> Result<Box<dyn CollectionCursor>, crate::storage::StoreError> {
            self.source.owned_cursor()
        }
    }
    for method in ["HASH", "BTREE", "BITMAP"] {
        let (_directory, runtime) = runtime();
        for sql in [
            "CREATE TABLE cold_index_retry (id INTEGER, score INTEGER)",
            "INSERT INTO cold_index_retry (id, score) VALUES (1, 10)",
            "INSERT INTO cold_index_retry (id, score) VALUES (2, 20)",
        ] {
            runtime.execute_query(sql).expect(sql);
        }
        runtime
            .execute_query(&format!(
                "CREATE INDEX retry_index ON cold_index_retry (score) USING {method}"
            ))
            .expect("index");
        runtime.flush().expect("checkpoint");
        let store = runtime.db().store();
        let root = store
            .collection_root_page("cold_index_retry")
            .expect("root");
        let source = Arc::new(FailSecondPass {
            source: Arc::new(PagedCollection::new(Arc::new(BTree::with_root(
                Arc::clone(store.pager().expect("pager")),
                root,
            )))),
            opened: AtomicUsize::new(0),
        });
        let manager = store.get_collection("cold_index_retry").expect("table");
        manager.install_backing(source.clone(), root, store.format_version(), 1024 * 1024, 2);
        let before = runtime.index_store_ref().memory_bytes();
        let error = runtime
            .rebuild_runtime_indexes_for_table("cold_index_retry")
            .expect_err("second pass fails");
        assert!(
            error
                .to_string()
                .contains("injected index backfill failure"),
            "{error}"
        );
        assert_eq!(
            runtime.index_store_ref().memory_bytes(),
            before,
            "old physical indexes survive"
        );
        assert!(runtime
            .index_store_ref()
            .list_indices("cold_index_retry")
            .iter()
            .any(|index| index.name == "retry_index"));
        runtime
            .rebuild_runtime_indexes_for_table("cold_index_retry")
            .expect("retry backfill");
        let result = runtime
            .execute_query("SELECT id FROM cold_index_retry WHERE score = 20")
            .expect("restored indexed lookup");
        assert_eq!(result.result.records.len(), 1);
        assert_eq!(result.result.records[0].get("id"), Some(&Value::Integer(2)));
        runtime.refresh_memory_accounting();
        let budget = runtime.memory_accounting().budget().resolved_bytes;
        let available = budget.saturating_sub(runtime.memory_accounting().total_used_bytes());
        let reservation = runtime
            .admit_non_evictable_growth(
                crate::storage::memory_pools::MemoryPool::IndexMemory,
                "test index workspace denial",
                available.saturating_sub(1024),
            )
            .expect("occupy headroom");
        let before = runtime.index_store_ref().memory_bytes();
        let opened = source.opened.load(Ordering::SeqCst);
        let error = runtime
            .rebuild_runtime_indexes_for_table("cold_index_retry")
            .expect_err("workspace denied before reading");
        assert!(error.to_string().contains("memory budget"), "{error}");
        assert_eq!(source.opened.load(Ordering::SeqCst), opened);
        assert_eq!(runtime.index_store_ref().memory_bytes(), before);
        drop(reservation);
        runtime
            .rebuild_runtime_indexes_for_table("cold_index_retry")
            .expect("retry after headroom release");
    }
}

fn install_cold(runtime: &RedDBRuntime, collection: &str, read_bytes_max: usize) {
    let store = runtime.db().store();
    let manager = store.get_collection(collection).expect("collection");
    let root = store
        .collection_root_page(collection)
        .expect("published root");
    let tree = BTree::with_root(Arc::clone(store.pager().expect("pager")), root);
    manager.install_backing(
        Arc::new(PagedCollection::new(Arc::new(tree))),
        root,
        store.format_version(),
        read_bytes_max,
        manager.count() as u64,
    );
}

fn install_indexed_cold(runtime: &RedDBRuntime, collection: &str, read_bytes_max: usize) {
    let store = runtime.db().store();
    let manager = store.get_collection(collection).expect("collection");
    let pager = Arc::clone(store.pager().expect("pager"));
    let keys = Arc::new(BTree::new(Arc::clone(&pager)));
    let data = Arc::new(BTree::new(Arc::clone(&pager)));
    let root = store
        .collection_root_page(collection)
        .expect("published root");
    // The ordinary writer remains enabled in this fixture. Copy the published
    // bytes into a private base so later ordinary writes cannot mutate a pinned
    // experimental generation in place.
    let published = PagedCollection::new(Arc::new(BTree::with_root(pager, root)));
    let mut cursor = published.scan().expect("published cursor");
    while let Some(record) = cursor.next_record(usize::MAX).expect("published record") {
        let (entity, _) = record
            .decode(store.format_version())
            .expect("native record");
        if let Some(key) = reddb_engine::storage::segment_key_lookup::SegmentKeyLookup::key(&entity)
        {
            let fingerprint = reddb_file::native_key_index::fingerprint(key);
            keys.insert(
                &reddb_file::native_key_index::encode_candidate(&fingerprint, entity.id.raw()),
                &[],
            )
            .expect("key candidate");
        }
        data.insert(&record.id.raw().to_be_bytes(), &record.bytes)
            .expect("private base");
    }
    let root = data.root_page_id();
    manager.install_backing(
        Arc::new(PagedCollection::with_key_index(data, keys)),
        root,
        store.format_version(),
        read_bytes_max,
        manager.count() as u64,
    );
}

fn insert_unrelated_overlay(runtime: &RedDBRuntime, collection: &str) {
    let mut entity = UnifiedEntity::table_row(EntityId::new(0), collection, 0, vec![]);
    entity.data = EntityData::Row(RowData::with_names(
        vec![
            Value::text("unrelated-overlay"),
            Value::text("x".repeat(32 * 1024)),
        ],
        vec!["key".into(), "value".into()],
    ));
    runtime
        .db()
        .store()
        .insert_auto(collection, entity)
        .expect("dirty unrelated row");
}

#[test]
fn cold_indexed_config_history_skips_unrelated_base_and_dirty_payloads() {
    let (_directory, runtime) = runtime();
    for sql in [
        format!(
            "PUT CONFIG settings unrelated = '{}'",
            "x".repeat(32 * 1024)
        ),
        "PUT CONFIG settings wanted = 'first'".into(),
        "ROTATE CONFIG settings wanted = 'second'".into(),
    ] {
        runtime.execute_query(&sql).expect("seed config");
    }
    let expected = observe(&runtime, "HISTORY CONFIG settings wanted");
    assert_eq!(expected.len(), 2);
    runtime.db().store().persist().expect("publish config");
    // Config's named columns/metadata require more than 4 KiB even for a
    // small value. This remains well below either unrelated 32 KiB payload.
    install_indexed_cold(&runtime, "settings", 8192);
    insert_unrelated_overlay(&runtime, "settings");
    assert_eq!(
        observe(&runtime, "HISTORY CONFIG settings wanted"),
        expected
    );
    runtime
        .execute_query("PUT CONFIG settings wanted = 'third'")
        .expect("append keyed version");
    assert_eq!(observe(&runtime, "HISTORY CONFIG settings wanted").len(), 3);
    runtime.invalidate_result_cache();
    assert!(runtime
        .execute_query("GET CONFIG settings unrelated")
        .is_err());
}

#[test]
fn cold_indexed_store_config_reads_and_replaces_only_the_target_key() {
    let (_directory, runtime) = runtime();
    let store = runtime.db().store();
    store
        .try_set_config_tree(
            "fixture",
            &crate::serde_json::json!({
                "unrelated": "x".repeat(32 * 1024), "wanted": "first"
            }),
        )
        .expect("seed store config");
    store.persist().expect("publish store config");
    install_indexed_cold(&runtime, "red.config", 4096);
    insert_unrelated_overlay(&runtime, "red.config");
    assert_eq!(
        store
            .try_get_config("fixture.wanted")
            .expect("small config"),
        Some(Value::text("first"))
    );
    assert_eq!(
        store
            .try_get_config("fixture.absent")
            .expect("absent config"),
        None
    );
    store
        .try_set_config_tree("fixture.wanted", &crate::serde_json::json!("second"))
        .expect("keyed replacement");
    assert_eq!(
        store.try_get_config("fixture.wanted").expect("new config"),
        Some(Value::text("second"))
    );
    assert!(store.try_get_config("fixture.unrelated").is_err());
}

#[test]
fn cold_indexed_vault_history_retains_metadata_and_tenant_scope() {
    let (_directory, runtime) = runtime();
    let store = runtime.db().store();
    runtime.set_auth_store(Arc::new(
        crate::auth::AuthStore::with_vault_certificate(
            crate::auth::AuthConfig::default(),
            Arc::clone(store.pager().expect("pager")),
            "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f",
        )
        .expect("vault certificate"),
    ));
    // Values are compressed before encryption. Use deterministic noise so the
    // encrypted base payload itself exceeds the cursor's 4 KiB allowance.
    let alphabet = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut state = 0x1234_5678_u32;
    let large: String = (0..32 * 1024)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 17;
            state ^= state << 5;
            alphabet[(state & 63) as usize] as char
        })
        .collect();
    for sql in [
        "CREATE VAULT secrets WITH OWN MASTER KEY".to_string(),
        format!("VAULT PUT secrets.unrelated = '{large}'"),
        "VAULT PUT secrets.wanted = 'first' TAGS [scope:prod]".into(),
        "ROTATE VAULT secrets.wanted = 'second' TAGS [scope:prod]".into(),
        "WITHIN TENANT 'another' VAULT PUT secrets.wanted = 'tenant-only'".into(),
    ] {
        runtime.execute_query(&sql).expect("seed vault");
    }
    let queries = [
        "VAULT HISTORY secrets.wanted",
        "VAULT GET secrets.wanted",
        "VAULT REVEAL secrets.wanted",
        "WITHIN TENANT 'another' VAULT HISTORY secrets.wanted",
    ];
    let expected: Vec<_> = queries.iter().map(|sql| observe(&runtime, sql)).collect();
    assert_eq!(expected[0].len(), 2);
    assert_eq!(expected[3].len(), 1);
    store.persist().expect("publish encrypted vault");
    install_indexed_cold(&runtime, "secrets", 4096);
    insert_unrelated_overlay(&runtime, "secrets");
    let manager = store.get_collection("secrets").expect("secrets");
    let mut oversized = manager
        .try_paged_key_physical_cursor("unrelated")
        .expect("oversized base cursor")
        .expect("cold secrets");
    assert!(oversized
        .next()
        .expect("existing oversized secret")
        .is_err());
    runtime.invalidate_result_cache();
    assert!(
        runtime
            .execute_query("VAULT REVEAL secrets.unrelated")
            .is_err(),
        "before rotation"
    );
    for (query, expected) in queries.into_iter().zip(expected) {
        assert_eq!(observe(&runtime, query), expected, "{query}");
    }
    runtime
        .execute_query("ROTATE VAULT secrets.wanted = 'third' TAGS [scope:prod]")
        .expect("rotate indexed vault");
    assert_eq!(observe(&runtime, "VAULT HISTORY secrets.wanted").len(), 3);
    runtime.invalidate_result_cache();
    assert!(manager.has_backing(), "rotation must retain cold backing");
    assert!(
        runtime
            .execute_query("VAULT REVEAL secrets.unrelated")
            .is_err(),
        "after rotation"
    );
}

#[test]
fn cold_vault_compressed_plaintext_must_fit_the_read_allowance() {
    let (_directory, runtime) = runtime();
    let store = runtime.db().store();
    runtime.set_auth_store(Arc::new(
        crate::auth::AuthStore::with_vault_certificate(
            crate::auth::AuthConfig::default(),
            Arc::clone(store.pager().expect("pager")),
            "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f",
        )
        .expect("vault certificate"),
    ));
    runtime
        .execute_query("CREATE VAULT packed WITH OWN MASTER KEY")
        .expect("vault");
    runtime
        .execute_query(&format!(
            "VAULT PUT packed.large = '{}'",
            "x".repeat(32 * 1024)
        ))
        .expect("compressed value");
    let expected = observe(&runtime, "VAULT REVEAL packed.large");
    assert_eq!(
        expected[0].get("value"),
        Some(&Value::text("x".repeat(32 * 1024)))
    );
    store.persist().expect("publish sealed value");
    install_indexed_cold(&runtime, "packed", 4096);
    let manager = store.get_collection("packed").expect("packed");
    let record = manager
        .try_paged_key_physical_cursor("large")
        .expect("key cursor")
        .expect("cold")
        .next()
        .expect("sealed record")
        .expect("encrypted row fits 4 KiB");
    assert!(
        matches!(record.0.data.as_row().and_then(|row| row.get_field("value")), Some(Value::Secret(bytes)) if bytes.len() < 512)
    );
    runtime.invalidate_result_cache();
    let error = match runtime.execute_query("VAULT REVEAL packed.large") {
        Err(error) => error,
        Ok(_) => {
            panic!("a tiny sealed record must not expand to 32 KiB within a 4 KiB read allowance")
        }
    };
    assert!(error.to_string().contains("read memory limit"), "{error}");
    install_indexed_cold(&runtime, "packed", 128 * 1024);
    assert_eq!(observe(&runtime, "VAULT REVEAL packed.large"), expected);
}

fn observe(runtime: &RedDBRuntime, query: &str) -> Vec<BTreeMap<String, Value>> {
    runtime.invalidate_result_cache();
    runtime
        .execute_query(query)
        .expect(query)
        .result
        .records
        .iter()
        .map(|row| {
            row.iter_fields()
                .map(|(key, value)| (key.to_string(), value.clone()))
                .collect()
        })
        .collect()
}

#[test]
fn cold_config_reads_preserve_history_tombstones_and_failures() {
    let (_directory, runtime) = runtime();
    for sql in [
        "PUT CONFIG cold_settings theme = 'dark'",
        "PUT CONFIG cold_settings theme = 'light'",
        "ROTATE CONFIG cold_settings theme = 'blue'",
        "PUT CONFIG cold_settings removed = 'old'",
        "DELETE CONFIG cold_settings removed",
    ] {
        runtime.execute_query(sql).expect(sql);
    }
    let queries = [
        "GET CONFIG cold_settings theme",
        "HISTORY CONFIG cold_settings theme",
        "LIST CONFIG cold_settings",
        "LIST CONFIG cold_settings PREFIX 'th'",
        "LIST CONFIG cold_settings PREFIX 'absent'",
        "GET CONFIG cold_settings removed",
    ];
    let expected: Vec<_> = queries.iter().map(|sql| observe(&runtime, sql)).collect();
    assert_eq!(expected[1].len(), 3);
    runtime
        .db()
        .store()
        .persist()
        .expect("publish config history");
    install_cold(&runtime, "cold_settings", 128 * 1024);
    for (query, expected) in queries.into_iter().zip(expected) {
        assert_eq!(observe(&runtime, query), expected, "{query}");
    }
    install_cold(&runtime, "cold_settings", 1);
    for sql in queries {
        runtime.invalidate_result_cache();
        assert!(
            runtime.execute_query(sql).is_err(),
            "{sql}: failed reads must not return empty history"
        );
    }
    assert!(runtime
        .execute_query("PUT CONFIG cold_settings theme = 'lost-history'")
        .is_err());
    assert_eq!(
        runtime
            .db()
            .store()
            .get_collection("cold_settings")
            .expect("settings")
            .count(),
        5
    );
}

#[test]
fn cold_vault_reads_preserve_encrypted_history_and_export() {
    let (_directory, runtime) = runtime();
    let store = runtime.db().store();
    let auth = Arc::new(
        crate::auth::AuthStore::with_vault_certificate(
            crate::auth::AuthConfig::default(),
            Arc::clone(store.pager().expect("pager")),
            "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f",
        )
        .expect("test vault"),
    );
    runtime.set_auth_store(auth);
    for sql in [
        "CREATE VAULT cold_secrets WITH OWN MASTER KEY",
        "VAULT PUT cold_secrets.api_key = 'synthetic-first' TAGS [scope:prod]",
        "ROTATE VAULT cold_secrets.api_key = 'synthetic-second' TAGS [scope:prod]",
        "VAULT PUT cold_secrets.removed = 'synthetic-removed'",
        "VAULT DELETE cold_secrets.removed",
    ] {
        runtime.execute_query(sql).expect(sql);
    }
    let queries = [
        "VAULT GET cold_secrets.api_key",
        "VAULT HISTORY cold_secrets.api_key",
        "LIST VAULT cold_secrets",
        "LIST VAULT cold_secrets PREFIX 'api'",
        "VAULT REVEAL cold_secrets.api_key",
    ];
    let expected: Vec<_> = queries.iter().map(|sql| observe(&runtime, sql)).collect();
    assert_eq!(expected[1].len(), 2);
    let encrypted = runtime
        .export_vault_collection_records("cold_secrets")
        .expect("resident export");
    assert_eq!(encrypted.len(), 4);
    store.persist().expect("publish vault history");
    install_cold(&runtime, "cold_secrets", 128 * 1024);
    for (query, expected) in queries.into_iter().zip(expected) {
        assert_eq!(observe(&runtime, query), expected, "{query}");
    }
    assert_eq!(
        runtime
            .export_vault_collection_records("cold_secrets")
            .expect("cold export"),
        encrypted
    );
    install_cold(&runtime, "cold_secrets", 1);
    for sql in queries {
        runtime.invalidate_result_cache();
        assert!(
            runtime.execute_query(sql).is_err(),
            "{sql}: failed reads must not return absent secrets"
        );
    }
    assert!(runtime
        .export_vault_collection_records("cold_secrets")
        .is_err());
    assert!(runtime
        .execute_query("VAULT PUT cold_secrets.api_key = 'lost-history'")
        .is_err());
    assert_eq!(
        store
            .get_collection("cold_secrets")
            .expect("secrets")
            .count(),
        4
    );
}

#[test]
fn cold_store_config_reads_and_idempotent_boot_reseed() {
    let (_directory, runtime) = runtime();
    let store = runtime.db().store();
    let marker = crate::serde_json::json!(true);
    assert_eq!(
        store.set_config_tree("system.bootstrap.completed", &marker),
        1
    );
    assert_eq!(
        store.get_config("system.bootstrap.completed"),
        Some(Value::Boolean(true))
    );
    store.persist().expect("publish bootstrap marker");
    install_cold(&runtime, "red.config", 128 * 1024);
    assert_eq!(
        store.get_config("system.bootstrap.completed"),
        Some(Value::Boolean(true))
    );
    let manager = store.get_collection("red.config").expect("config");
    let count = manager.count();
    assert_eq!(
        store.set_config_tree("system.bootstrap.completed", &marker),
        1
    );
    assert_eq!(
        manager.count(),
        count,
        "boot reseeding must not duplicate paged config"
    );
    install_cold(&runtime, "red.config", 1);
    assert!(store.try_get_config("system.bootstrap.completed").is_err());
    assert!(store
        .try_set_config_tree("system.bootstrap.completed", &marker)
        .is_err());
    assert_eq!(
        manager.count(),
        count,
        "failed config scans must not mutate boot state"
    );
}

#[test]
fn cold_vcs_settings_keep_listing_opt_out_and_idempotent_reenable() {
    let (_directory, runtime) = runtime();
    for collection in ["first_history", "second_history"] {
        runtime.vcs_set_versioned(collection, true).expect("opt in");
    }
    runtime
        .db()
        .store()
        .persist()
        .expect("publish VCS settings");
    let collection = crate::application::vcs_collections::SETTINGS;
    install_cold(&runtime, collection, 128 * 1024);
    assert_eq!(
        runtime
            .vcs_list_versioned()
            .expect("cold versioning inventory"),
        vec!["first_history", "second_history"]
    );
    runtime
        .vcs_set_versioned("first_history", false)
        .expect("explicit opt out");
    assert!(!runtime
        .vcs_is_versioned("first_history")
        .expect("cold opt out"));
    runtime
        .vcs_set_versioned("first_history", true)
        .expect("reenable");
    runtime
        .vcs_set_versioned("first_history", true)
        .expect("idempotent opt in");
    let store = runtime.db().store();
    assert_eq!(
        store.get_collection(collection).expect("settings").count(),
        2
    );
    store.persist().expect("publish changed settings");
    install_cold(&runtime, collection, 1);
    assert!(runtime.vcs_list_versioned().is_err());
    assert!(runtime.vcs_set_versioned("first_history", false).is_err());
    assert_eq!(
        store.get_collection(collection).expect("settings").count(),
        2
    );
}

#[test]
fn cold_counter_mutations_keep_ttl_and_tags() {
    let (_directory, runtime) = runtime();
    runtime
        .execute_query("KV PUT cold_counters.item = 1 EXPIRE 10m TAGS [scope:prod]")
        .expect("expiring counter");
    runtime.db().store().persist().expect("publish counter");
    install_cold(&runtime, "cold_counters", 128 * 1024);
    runtime
        .execute_query("KV INCR cold_counters.item BY 1")
        .expect("cold increment");
    let cas = runtime
        .execute_query("KV CAS cold_counters.item EXPECT 2 SET 3")
        .expect("cold compare and set");
    assert_eq!(cas.result.records[0].get("ok"), Some(&Value::Boolean(true)));
    let result = runtime
        .execute_query("KV GET cold_counters.item")
        .expect("incremented counter");
    let id = match result.result.records[0].get("rid") {
        Some(Value::UnsignedInteger(id)) => crate::storage::EntityId::new(*id),
        other => panic!("counter identity: {other:?}"),
    };
    let store = runtime.db().store();
    let manager = store.get_collection("cold_counters").expect("counter");
    let metadata = manager
        .try_get_metadata(id, 128 * 1024)
        .expect("metadata read")
        .expect("metadata");
    assert_eq!(
        metadata.get("_ttl_ms"),
        Some(&crate::storage::MetadataValue::Int(600_000))
    );
    assert_eq!(
        runtime
            .inner
            .kv_tag_index
            .tags_for_key("cold_counters", "item"),
        vec!["scope:prod"]
    );
    store.persist().expect("publish tagged counter");
    install_cold(&runtime, "cold_counters", 1);
    let ops = super::impl_kv::KvAtomicOps::new(&runtime);
    assert!(ops.try_tags_for_key("cold_counters", "item").is_err());
    assert_eq!(
        ops.invalidate_tags("cold_counters", &[])
            .expect("empty tags are a no-op"),
        0
    );
    assert!(ops
        .invalidate_tags("cold_counters", &["scope:prod".into()])
        .is_err());
}

#[test]
fn cold_signed_write_registry_preserves_allowed_signers() {
    let (_directory, runtime) = runtime();
    let store = runtime.db().store();
    runtime
        .execute_query("CREATE TABLE signed_events (id INTEGER)")
        .expect("table");
    super::signed_writes_kind::install(&store, "signed_events", &[[7; 32]], "fixture");
    assert_eq!(
        super::signed_writes_kind::registry(&store, "signed_events").allowed_len(),
        1
    );
    store.persist().expect("publish signer registry");
    install_cold(&runtime, "red.config", 128 * 1024);
    assert_eq!(
        super::signed_writes_kind::registry(&store, "signed_events").allowed_len(),
        1,
        "paging config must not turn an existing signer registry into an empty registry"
    );
}

#[test]
fn cold_unreadable_signature_policy_blocks_an_unsigned_insert() {
    let (_directory, runtime) = runtime();
    let store = runtime.db().store();
    runtime
        .execute_query("CREATE TABLE signed_events (id INTEGER)")
        .expect("table");
    super::signed_writes_kind::install(&store, "signed_events", &[[7; 32]], "fixture");
    assert!(runtime
        .execute_query("INSERT INTO signed_events (id) VALUES (1)")
        .is_err());
    store.persist().expect("publish signature policy");
    install_cold(&runtime, "red.config", 1);
    let error = runtime
        .execute_query("INSERT INTO signed_events (id) VALUES (2)")
        .expect_err("unreadable policy must not become an unsigned collection");
    assert!(error.to_string().contains("read memory limit"), "{error}");
    assert!(super::signed_writes_kind::try_is_signed(&store, "signed_events").is_err());
    assert!(super::signed_writes_kind::try_registry(&store, "signed_events").is_err());
    assert!(
        super::signed_writes_kind::is_signed(&store, "signed_events"),
        "the legacy boolean probe must also require verification when policy reads fail"
    );
    assert_eq!(
        store
            .get_collection("signed_events")
            .expect("events")
            .count(),
        0
    );
}

#[test]
fn cold_vault_listing_keeps_own_pending_version_over_newer_committed_versions() {
    use super::execution_context::{clear_current_connection_id, set_current_connection_id};
    struct Scope;
    impl Drop for Scope {
        fn drop(&mut self) {
            clear_current_connection_id();
        }
    }
    let _scope = Scope;
    let (_directory, runtime) = runtime();
    let store = runtime.db().store();
    runtime.set_auth_store(Arc::new(
        crate::auth::AuthStore::with_vault_certificate(
            crate::auth::AuthConfig::default(),
            Arc::clone(store.pager().expect("pager")),
            "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f",
        )
        .expect("vault certificate"),
    ));
    runtime
        .execute_query("CREATE VAULT shadow WITH OWN MASTER KEY")
        .expect("vault");
    runtime
        .execute_query("VAULT PUT shadow.token = 'initial'")
        .expect("initial version");
    store.persist().expect("publish initial version");
    install_indexed_cold(&runtime, "shadow", 128 * 1024);
    set_current_connection_id(6001);
    runtime
        .execute_query("BEGIN ISOLATION LEVEL READ COMMITTED")
        .expect("transaction");
    runtime
        .execute_query("ROTATE VAULT shadow.token = 'pending'")
        .expect("own pending version");
    set_current_connection_id(6002);
    runtime
        .execute_query("ROTATE VAULT shadow.token = 'committed'")
        .expect("concurrent version");
    runtime
        .execute_query("ROTATE VAULT shadow.token = 'committed-newer'")
        .expect("higher committed version");
    set_current_connection_id(6001);
    assert_eq!(
        observe(&runtime, "VAULT REVEAL shadow.token VERSION 3")[0].get("value"),
        Some(&Value::text("committed-newer"))
    );
    assert_eq!(
        observe(&runtime, "LIST VAULT shadow PREFIX 'tok'")[0].get("version"),
        Some(&Value::Integer(2))
    );
    assert_eq!(
        observe(&runtime, "VAULT REVEAL shadow.token")[0].get("value"),
        Some(&Value::text("pending"))
    );
    runtime
        .execute_query("ROLLBACK")
        .expect("discard pending version");
    assert_eq!(
        observe(&runtime, "LIST VAULT shadow")[0].get("version"),
        Some(&Value::Integer(3))
    );
}

#[test]
fn cold_integrity_tombstones_filter_persisted_rows() {
    let (_directory, runtime) = runtime();
    runtime
        .execute_query("CREATE TABLE cold_ingest (value INT)")
        .expect("table");
    runtime
        .execute_query("INSERT INTO cold_ingest (value) VALUES (1), (2), (3)")
        .expect("rows");
    let rows = runtime
        .execute_query("SELECT * FROM cold_ingest ORDER BY value")
        .expect("rows");
    let hidden = super::integrity_tombstone::record_rid(&rows.result.records[1]).expect("row id");
    let store = runtime.db().store();
    let ranges = vec![super::integrity_tombstone::TombstoneRange::new(
        "cold_ingest",
        hidden,
        hidden,
    )];
    store
        .try_set_config_tree(
            super::integrity_tombstone::TOMBSTONE_KEY,
            &crate::serde_json::Value::String(super::integrity_tombstone::serialize_ranges(
                &ranges,
            )),
        )
        .expect("tombstones");
    store.persist().expect("publish tombstones");
    install_indexed_cold(&runtime, "red.config", 128 * 1024);
    // The seed SELECT initialized the empty cache; simulate first load after boot.
    runtime
        .inner
        .integrity_tombstones_state
        .store(0, std::sync::atomic::Ordering::Relaxed);
    runtime.invalidate_result_cache();
    let visible = runtime
        .execute_query("SELECT * FROM cold_ingest ORDER BY value")
        .expect("filtered rows");
    assert_eq!(
        visible.result.records.len(),
        2,
        "persisted integrity tombstones must survive paging"
    );
    assert_eq!(
        visible.result.records[0].get("value"),
        Some(&Value::Integer(1))
    );
    assert_eq!(
        visible.result.records[1].get("value"),
        Some(&Value::Integer(3))
    );
}

#[test]
fn cold_integrity_read_failure_is_not_cached_as_an_empty_list() {
    let (_directory, runtime) = runtime();
    runtime
        .execute_query("CREATE TABLE cold_ingest (value INT)")
        .expect("table");
    runtime
        .execute_query("INSERT INTO cold_ingest (value) VALUES (1)")
        .expect("rows");
    let store = runtime.db().store();
    store
        .try_set_config_tree(
            super::integrity_tombstone::TOMBSTONE_KEY,
            &crate::serde_json::Value::String("[]".to_string()),
        )
        .expect("tombstones");
    store.persist().expect("publish tombstones");
    install_indexed_cold(&runtime, "red.config", 1);
    runtime
        .inner
        .integrity_tombstones_state
        .store(0, std::sync::atomic::Ordering::Relaxed);
    for _ in 0..2 {
        runtime.invalidate_result_cache();
        assert!(
            runtime.execute_query("SELECT * FROM cold_ingest").is_err(),
            "integrity state unavailable must fail the read"
        );
        assert_eq!(
            runtime
                .inner
                .integrity_tombstones_state
                .load(std::sync::atomic::Ordering::Relaxed),
            0,
            "failed hydration must remain retryable"
        );
    }
    install_indexed_cold(&runtime, "red.config", 128 * 1024);
    runtime.invalidate_result_cache();
    assert_eq!(
        runtime
            .execute_query("SELECT * FROM cold_ingest")
            .expect("read after recovery")
            .result
            .records
            .len(),
        1
    );
}

#[test]
fn cold_integrity_malformed_persisted_list_refuses_reads() {
    for invalid in [
        crate::serde_json::Value::String("not JSON".into()),
        crate::serde_json::Value::String("[{\"table\":\"cold_ingest\",\"lo\":10}]".into()),
        crate::serde_json::Value::Bool(false),
    ] {
        let (_directory, runtime) = runtime();
        runtime
            .execute_query("CREATE TABLE cold_ingest (value INT)")
            .expect("table");
        let store = runtime.db().store();
        store
            .try_set_config_tree(super::integrity_tombstone::TOMBSTONE_KEY, &invalid)
            .expect("seed corrupt list");
        store.persist().expect("publish fixture");
        install_indexed_cold(&runtime, "red.config", 128 * 1024);
        runtime
            .inner
            .integrity_tombstones_state
            .store(0, std::sync::atomic::Ordering::Relaxed);
        assert!(
            runtime.execute_query("SELECT * FROM cold_ingest").is_err(),
            "invalid quarantine config must not silently expose rows"
        );
    }
}

#[test]
fn cold_integrity_persist_failure_is_reported_and_keeps_local_quarantine() {
    let (_directory, runtime) = runtime();
    runtime
        .execute_query("CREATE TABLE cold_ingest (value INT)")
        .expect("table");
    runtime
        .execute_query("INSERT INTO cold_ingest (value) VALUES (1)")
        .expect("rows");
    let rows = runtime
        .execute_query("SELECT * FROM cold_ingest")
        .expect("empty integrity cache loaded");
    let id = super::integrity_tombstone::record_rid(&rows.result.records[0]).expect("id");
    let store = runtime.db().store();
    store
        .try_set_config_tree(
            super::integrity_tombstone::TOMBSTONE_KEY,
            &crate::serde_json::Value::String("[]".to_string()),
        )
        .expect("seed config");
    store.persist().expect("publish config");
    install_indexed_cold(&runtime, "red.config", 1);
    assert!(
        runtime
            .record_integrity_tombstone("cold_ingest", id, id)
            .is_err(),
        "must report failed durable quarantine"
    );
    runtime.invalidate_result_cache();
    let visible = runtime
        .execute_query("SELECT * FROM cold_ingest")
        .expect("local quarantine remains applied");
    assert!(visible.result.records.is_empty());
    assert_eq!(
        runtime.integrity_tombstone_ranges().expect("local ranges"),
        vec![super::integrity_tombstone::TombstoneRange::new(
            "cold_ingest",
            id,
            id
        )]
    );
}

#[test]
fn cold_stream_config_keeps_persisted_limits_and_integrity_mode() {
    let (_directory, runtime) = runtime();
    let store = runtime.db().store();
    for (key, value) in [
        ("stream.snapshot.ttl_ms", crate::serde_json::json!(1234)),
        ("stream.chunk.max_rows", crate::serde_json::json!(7)),
        ("stream.max_global", crate::serde_json::json!(3)),
        ("stream.max_per_principal", crate::serde_json::json!(2)),
        (
            "stream.integrity.default_verify",
            crate::serde_json::json!("sha256"),
        ),
    ] {
        store
            .try_set_config_tree(key, &value)
            .expect("stream setting");
    }
    store.persist().expect("publish settings");
    install_indexed_cold(&runtime, "red.config", 128 * 1024);
    let config =
        crate::server::output_stream::StreamConfig::load(&runtime).expect("cold stream config");
    assert_eq!(
        config.default_verify,
        super::integrity_tombstone::VerifyMode::Sha256
    );
    assert_eq!(config.snapshot_ttl_ms, 1234);
    assert_eq!(config.chunk_max_rows, 7);
    assert_eq!(config.max_global_streams, 3);
    assert_eq!(config.max_per_principal_streams, 2);
    let lease = crate::server::output_stream::open_stream(
        config,
        0,
        false,
        &crate::server::output_stream::SystemClock,
    )
    .expect("open frozen lease");
    store
        .try_set_config_tree(
            "stream.chunk.max_rows",
            &crate::serde_json::Value::Integer(1),
        )
        .expect("next lease setting");
    assert_eq!(
        lease.config.chunk_max_rows, 7,
        "an open lease keeps its settings"
    );
    assert_eq!(
        crate::server::output_stream::StreamConfig::load(&runtime)
            .expect("next config")
            .chunk_max_rows,
        1
    );
}

#[test]
fn cold_stream_config_read_failure_remains_retryable() {
    let (_directory, runtime) = runtime();
    let store = runtime.db().store();
    store
        .try_set_config_tree(
            "stream.integrity.default_verify",
            &crate::serde_json::Value::String("sha256".into()),
        )
        .expect("verification setting");
    store.persist().expect("publish setting");
    install_indexed_cold(&runtime, "red.config", 1);
    assert!(crate::server::output_stream::StreamConfig::load(&runtime).is_err());
    install_indexed_cold(&runtime, "red.config", 128 * 1024);
    assert_eq!(
        crate::server::output_stream::StreamConfig::load(&runtime)
            .expect("recovered config")
            .default_verify,
        super::integrity_tombstone::VerifyMode::Sha256
    );
}

#[test]
fn cold_stream_config_rejects_invalid_limits_and_verification_modes() {
    for (key, value) in [
        ("stream.max_global", crate::serde_json::Value::Bool(true)),
        (
            "stream.chunk.max_rows",
            crate::serde_json::Value::Integer(-1),
        ),
        (
            "stream.snapshot.ttl_ms",
            crate::serde_json::Value::String("not-a-number".into()),
        ),
        (
            "stream.integrity.default_verify",
            crate::serde_json::Value::String("unknown".into()),
        ),
        (
            "stream.integrity.default_verify",
            crate::serde_json::Value::Bool(false),
        ),
    ] {
        let (_directory, runtime) = runtime();
        let store = runtime.db().store();
        store
            .try_set_config_tree(key, &value)
            .expect("invalid persisted setting");
        store.persist().expect("publish fixture");
        install_indexed_cold(&runtime, "red.config", 128 * 1024);
        let error = crate::server::output_stream::StreamConfig::load(&runtime)
            .expect_err("must not silently fall back");
        assert!(error.to_string().contains(key), "{error}");
    }
}

#[tokio::test]
async fn cold_stream_config_redwire_refuses_before_open_ack() {
    use crate::wire::redwire::output_stream::{parse_open_stream, run_output_stream, FrameTx};
    let (_directory, runtime) = runtime();
    let store = runtime.db().store();
    store
        .try_set_config_tree(
            "stream.integrity.default_verify",
            &crate::serde_json::Value::String("sha256".into()),
        )
        .expect("verification setting");
    store.persist().expect("publish setting");
    install_indexed_cold(&runtime, "red.config", 1);
    let (send, mut receive) = tokio::sync::mpsc::channel(8);
    let (_cancel, cancel) = tokio::sync::oneshot::channel();
    let runtime = Arc::new(runtime);
    run_output_stream(
        Arc::clone(&runtime),
        37,
        11,
        parse_open_stream(br#"{"sql":"SELECT 1"}"#).expect("open request"),
        false,
        cancel,
        FrameTx::new(send, runtime),
        crate::application::OperationContext::read_only("fixture"),
        crate::auth::Role::Read,
    )
    .await;
    let bytes = receive.recv().await.expect("configuration error frame");
    let (frame, consumed) =
        reddb_wire::redwire::decode_frame(&bytes).expect("encoded RedWire response");
    assert_eq!(consumed, bytes.len());
    assert_eq!(frame.kind, reddb_wire::redwire::MessageKind::StreamError);
    assert_eq!(frame.correlation_id, 37);
    assert_eq!(frame.stream_id, 11);
    assert!(String::from_utf8_lossy(&frame.payload).contains("stream_config_unavailable"));
    assert!(
        receive.recv().await.is_none(),
        "unavailable config must not accept a lease or execute a query"
    );
}

#[test]
fn cold_chain_tip_does_not_disappear_with_persisted_rows() {
    let (_directory, runtime) = runtime();
    runtime
        .execute_query("CREATE COLLECTION cold_chain KIND blockchain")
        .expect("chain");
    runtime
        .execute_query("INSERT INTO cold_chain (actor) VALUES ('first')")
        .expect("block");
    let expected = runtime
        .chain_tip_for_collection("cold_chain")
        .expect("resident tip");
    runtime.db().store().persist().expect("publish chain");
    install_indexed_cold(&runtime, "cold_chain", 128 * 1024);
    runtime.inner.chain_tip_cache.lock().clear();
    assert_eq!(
        runtime.chain_tip_for_collection("cold_chain"),
        Some(expected),
        "cold physical blocks remain authoritative"
    );
}

#[test]
fn cold_chain_verification_cannot_verify_an_empty_resident_subset() {
    let (_directory, runtime) = runtime();
    runtime
        .execute_query("CREATE COLLECTION cold_chain KIND blockchain")
        .expect("chain");
    runtime
        .execute_query("INSERT INTO cold_chain (actor) VALUES ('first')")
        .expect("block");
    let expected = runtime
        .verify_chain_for_collection("cold_chain")
        .expect("resident verification");
    assert_eq!(expected.checked, 2);
    runtime.db().store().persist().expect("publish chain");
    install_indexed_cold(&runtime, "cold_chain", 128 * 1024);
    assert_eq!(
        runtime.verify_chain_for_collection("cold_chain"),
        Some(expected)
    );
}

#[test]
fn cold_chain_broken_integrity_flag_must_keep_blocking_appends() {
    let (_directory, runtime) = runtime();
    runtime
        .execute_query("CREATE COLLECTION cold_chain KIND blockchain")
        .expect("chain");
    let store = runtime.db().store();
    super::blockchain_kind::persist_integrity_flag(&store, "cold_chain", true);
    runtime.inner.chain_integrity_broken.lock().clear();
    store.persist().expect("publish broken flag");
    install_indexed_cold(&runtime, "red.config", 128 * 1024);
    let error = runtime
        .execute_query("INSERT INTO cold_chain (actor) VALUES ('must-remain-blocked')")
        .expect_err("persisted broken chain must remain locked");
    assert!(
        error.to_string().contains("ChainIntegrityBroken"),
        "{error}"
    );
}

fn install_chain_native_rows(
    runtime: &RedDBRuntime,
    mut transform: impl FnMut(&mut UnifiedEntity),
) {
    let store = runtime.db().store();
    let manager = store.get_collection("cold_chain").expect("chain");
    let data = Arc::new(BTree::new(Arc::clone(store.pager().expect("pager"))));
    manager
        .rows(crate::storage::Versions::All)
        .each(|entity| {
            let mut entity = entity.clone();
            transform(&mut entity);
            data.insert(
                &entity.id.raw().to_be_bytes(),
                &reddb_engine::storage::metadata_codec::serialize_entity_record(
                    &entity,
                    None,
                    store.format_version(),
                ),
            )
            .expect("private native chain");
            true
        })
        .expect("copy physical chain");
    let root = data.root_page_id();
    manager.install_backing(
        Arc::new(PagedCollection::new(data)),
        root,
        store.format_version(),
        128 * 1024,
        manager.count() as u64,
    );
    runtime.inner.chain_tip_cache.lock().clear();
}

#[test]
fn cold_chain_positional_rows_preserve_nullable_payload_hashes() {
    let (_directory, runtime) = runtime();
    runtime
        .execute_query("CREATE COLLECTION cold_chain KIND blockchain")
        .expect("chain");
    runtime
        .execute_query(
            "INSERT INTO cold_chain (actor, note) VALUES ('first', NULL), ('second', 'present')",
        )
        .expect("blocks");
    let expected = runtime
        .try_verify_chain_for_collection("cold_chain")
        .expect("read")
        .expect("verification");
    assert!(expected.ok);
    assert_eq!(expected.checked, 3);
    let tip = runtime
        .try_chain_tip_for_collection("cold_chain")
        .expect("read");
    install_chain_native_rows(&runtime, |entity| {
        let EntityData::Row(row) = &mut entity.data else {
            panic!("chain row");
        };
        let (names, values): (Vec<_>, Vec<_>) = row
            .iter_fields()
            .map(|(key, value)| (key.to_string(), value.clone()))
            .unzip();
        *row = RowData {
            columns: values,
            named: None,
            schema: Some(Arc::new(names)),
        };
    });
    assert_eq!(
        runtime
            .try_chain_tip_for_collection("cold_chain")
            .expect("cold tip read"),
        tip
    );
    assert_eq!(
        runtime
            .try_verify_chain_for_collection("cold_chain")
            .expect("cold verification"),
        Some(expected)
    );
}

#[test]
fn cold_chain_failed_reads_leave_tip_and_integrity_caches_retryable() {
    let (_directory, runtime) = runtime();
    runtime
        .execute_query("CREATE COLLECTION cold_chain KIND blockchain")
        .expect("chain");
    let store = runtime.db().store();
    store.persist().expect("publish chain");
    install_indexed_cold(&runtime, "cold_chain", 1);
    runtime.inner.chain_tip_cache.lock().clear();
    assert!(runtime.try_chain_tip_for_collection("cold_chain").is_err());
    assert!(runtime
        .try_verify_chain_for_collection("cold_chain")
        .is_err());
    assert!(!runtime
        .inner
        .chain_tip_cache
        .lock()
        .contains_key("cold_chain"));
    install_indexed_cold(&runtime, "cold_chain", 128 * 1024);
    assert!(runtime
        .try_chain_tip_for_collection("cold_chain")
        .expect("recovered tip")
        .is_some());
    super::blockchain_kind::try_persist_integrity_flag(&store, "cold_chain", true)
        .expect("broken flag");
    runtime
        .inner
        .chain_integrity_broken
        .lock()
        .insert("cold_chain".into(), true);
    store.persist().expect("publish flag");
    install_indexed_cold(&runtime, "red.config", 1);
    assert!(runtime
        .try_clear_chain_integrity_flag("cold_chain")
        .is_err());
    assert_eq!(
        runtime
            .inner
            .chain_integrity_broken
            .lock()
            .get("cold_chain"),
        Some(&true)
    );
    install_indexed_cold(&runtime, "red.config", 128 * 1024);
    assert_eq!(
        super::blockchain_kind::try_is_integrity_broken_persisted(&store, "cold_chain")
            .expect("recover flag"),
        Some(true)
    );
}

#[test]
fn cold_chain_malformed_blocks_are_errors_instead_of_skipped_rows() {
    for field in ["hash", "prev_hash", "block_height", "timestamp"] {
        let (_directory, runtime) = runtime();
        runtime
            .execute_query("CREATE COLLECTION cold_chain KIND blockchain")
            .expect("chain");
        install_chain_native_rows(&runtime, |entity| {
            let EntityData::Row(row) = &mut entity.data else {
                panic!("chain row");
            };
            let mut fields: std::collections::HashMap<String, Value> = row
                .iter_fields()
                .map(|(key, value)| (key.to_string(), value.clone()))
                .collect();
            fields.remove(field);
            *row = RowData {
                columns: Vec::new(),
                named: Some(Box::new(fields)),
                schema: None,
            };
        });
        assert!(
            runtime
                .try_verify_chain_for_collection("cold_chain")
                .is_err(),
            "missing {field} must not verify as an empty chain"
        );
    }
}

#[test]
fn cold_chain_verification_obeys_work_budget_and_recovers_after_cancellation() {
    let (_directory, runtime) = runtime();
    runtime
        .execute_query("CREATE COLLECTION cold_chain KIND blockchain")
        .expect("chain");
    runtime
        .execute_query("INSERT INTO cold_chain (actor) VALUES ('first')")
        .expect("block");
    runtime.db().store().persist().expect("publish blocks");
    install_indexed_cold(&runtime, "cold_chain", 128 * 1024);
    let scope = super::function_budget::Scope::enter(1, 60_000).expect("bounded work");
    let error = runtime
        .try_verify_chain_for_collection("cold_chain")
        .expect_err("two blocks exceed one unit of work");
    assert!(error.to_string().contains("work_max"), "{error}");
    drop(scope);
    let outcome = runtime
        .try_verify_chain_for_collection("cold_chain")
        .expect("retry after cancellation")
        .expect("chain outcome");
    assert!(outcome.ok);
    assert_eq!(outcome.checked, 2);
}

fn seed_expression_config(runtime: &RedDBRuntime) {
    runtime
        .execute_query("CREATE TABLE expression_probe (id INTEGER)")
        .expect("probe table");
    runtime
        .execute_query("INSERT INTO expression_probe (id) VALUES (1)")
        .expect("probe row");
    runtime
        .execute_query("SET CONFIG fixture.flag = 'ready'")
        .expect("expression config");
}

fn expression_probe_ids(runtime: &RedDBRuntime) -> Vec<Value> {
    // Inspect DML effects while red.config is still unreadable. SQL ORDER BY
    // must read its materialization ceiling, so sort only the test observation.
    let mut ids: Vec<_> = observe(runtime, "SELECT id FROM expression_probe")
        .into_iter()
        .map(|row| row.get("id").cloned().expect("candidate id"))
        .collect();
    ids.sort_by_key(|value| match value {
        Value::Integer(id) => *id,
        other => panic!("expected integer candidate id, got {other:?}"),
    });
    ids
}

#[test]
fn cold_config_expressions_retain_the_published_value() {
    let (_directory, runtime) = runtime();
    seed_expression_config(&runtime);
    let query = "SELECT CONFIG('fixture.flag', 'fallback') AS v FROM expression_probe";
    let expected = observe(&runtime, query);
    assert_eq!(expected.len(), 1);
    assert!(expected[0]
        .get("v")
        .is_some_and(|value| !value.is_null() && value != &Value::text("fallback")));
    runtime.db().store().persist().expect("publish config");
    install_indexed_cold(&runtime, "red.config", 4096);
    runtime.invalidate_result_cache();
    assert_eq!(
        observe(&runtime, query),
        expected,
        "CONFIG expressions must not replace cold values with defaults"
    );
}

#[test]
fn unreadable_config_expressions_return_errors_instead_of_defaults() {
    let (_directory, runtime) = runtime();
    seed_expression_config(&runtime);
    let query = "SELECT CONFIG('fixture.flag', 'fallback') AS v FROM expression_probe";
    runtime.execute_query(query).expect("resident value");
    runtime.db().store().persist().expect("publish config");
    install_indexed_cold(&runtime, "red.config", 1);
    runtime.invalidate_result_cache();
    assert!(
        runtime.db().store().try_get_config("fixture.flag").is_err(),
        "the published config is genuinely unreadable at this allowance"
    );
    assert!(
        runtime.execute_query(query).is_err(),
        "an operating read failure must not become a successful fallback value"
    );
}

#[test]
fn cold_config_expressions_preserve_aliases_nested_calls_and_predicates() {
    let (_directory, runtime) = runtime();
    seed_expression_config(&runtime);
    let queries = [
        "SELECT $config.fixture.flag AS v FROM expression_probe",
        "SELECT CONFIG(fixture.flag, 'fallback') AS v FROM expression_probe",
        "SELECT KV('red.config', 'fixture.flag', 'fallback') AS v FROM expression_probe",
        "SELECT LENGTH(CONFIG('fixture.flag')) AS v FROM expression_probe",
        "SELECT CASE WHEN CONFIG('fixture.flag') = 'ready' THEN 7 ELSE 8 END AS v FROM expression_probe",
        "SELECT id FROM expression_probe WHERE CONFIG('fixture.flag') = 'ready'",
    ];
    let expected: Vec<_> = queries
        .iter()
        .map(|query| observe(&runtime, query))
        .collect();
    assert!(expected.iter().all(|rows| rows.len() == 1));
    runtime
        .db()
        .store()
        .persist()
        .expect("publish expression config");
    install_indexed_cold(&runtime, "red.config", 4096);
    for (query, expected) in queries.into_iter().zip(expected) {
        assert_eq!(observe(&runtime, query), expected, "{query}");
    }
}

#[test]
fn unreadable_config_expressions_propagate_nested_and_predicate_errors_and_retry() {
    let (_directory, runtime) = runtime();
    seed_expression_config(&runtime);
    let queries = [
        "SELECT KV('red.config', 'fixture.flag', 'fallback') AS v FROM expression_probe",
        "SELECT LENGTH(CONFIG('fixture.flag')) AS v FROM expression_probe",
        "SELECT CONFIG('fixture.flag') IS NULL AS v FROM expression_probe",
        "SELECT CASE WHEN CONFIG('fixture.flag') = 'ready' THEN 7 ELSE 8 END AS v FROM expression_probe",
        "SELECT id FROM expression_probe WHERE CONFIG('fixture.flag') = 'ready'",
    ];
    let expected: Vec<_> = queries
        .iter()
        .map(|query| observe(&runtime, query))
        .collect();
    runtime
        .db()
        .store()
        .persist()
        .expect("publish expression config");
    install_indexed_cold(&runtime, "red.config", 1);
    for query in queries {
        runtime.invalidate_result_cache();
        assert!(
            runtime.execute_query(query).is_err(),
            "read failure became successful NULL/default/empty result: {query}"
        );
    }
    install_indexed_cold(&runtime, "red.config", 4096);
    for (query, expected) in queries.into_iter().zip(expected) {
        assert_eq!(
            observe(&runtime, query),
            expected,
            "read errors must not poison later retries: {query}"
        );
    }
}

#[test]
fn denied_config_expressions_do_not_load_an_unreadable_snapshot() {
    let (_directory, runtime) = runtime();
    seed_expression_config(&runtime);
    runtime
        .db()
        .store()
        .persist()
        .expect("publish expression config");
    install_indexed_cold(&runtime, "red.config", 1);
    for query in [
        "SELECT CONFIG('red.config.private') AS v FROM expression_probe",
        "SELECT KV('red.config', 'red.config.private') AS v FROM expression_probe",
    ] {
        let result = observe(&runtime, query);
        assert_eq!(result.len(), 1);
        assert_eq!(result[0].get("v"), Some(&Value::Null));
    }
}

#[test]
fn unreadable_vault_expressions_propagate_errors_and_remain_retryable() {
    let (_directory, runtime) = runtime();
    let store = runtime.db().store();
    let auth = Arc::new(
        crate::auth::AuthStore::with_vault_certificate(
            crate::auth::AuthConfig::default(),
            Arc::clone(store.pager().expect("pager")),
            "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f",
        )
        .expect("test vault"),
    );
    auth.ensure_vault_secret_key();
    runtime.set_auth_store(auth);
    for query in [
        "CREATE VAULT expression_secrets",
        "VAULT PUT expression_secrets.token = 'synthetic-value'",
        "CREATE TABLE expression_probe (id INTEGER)",
        "INSERT INTO expression_probe (id) VALUES (1)",
    ] {
        runtime.execute_query(query).expect(query);
    }
    let queries = [
        "SELECT $secrets.expression_secrets.token AS v FROM expression_probe",
        "SELECT LENGTH($secrets.expression_secrets.token) AS v FROM expression_probe",
        "SELECT id FROM expression_probe WHERE $secrets.expression_secrets.token = 'synthetic-value'",
    ];
    store.persist().expect("publish vault");
    install_indexed_cold(&runtime, "expression_secrets", 1);
    for query in queries {
        runtime.invalidate_result_cache();
        assert!(
            runtime.execute_query(query).is_err(),
            "an unreadable authorized secret must not become NULL: {query}"
        );
    }
    install_indexed_cold(&runtime, "expression_secrets", 8192);
    for query in queries {
        let rows = observe(&runtime, query);
        assert_eq!(rows.len(), 1, "failed reads must remain retryable: {query}");
        if let Some(value) = rows[0].get("v") {
            assert!(matches!(value, Value::Secret(_)), "{query}: {value:?}");
            assert_eq!(value.display_string(), "***");
        } else {
            assert_eq!(rows[0].get("id"), Some(&Value::Integer(1)));
        }
    }
}

#[test]
fn unreadable_config_update_expressions_do_not_publish_fallback_values() {
    for (query, expected) in [
        (
            "UPDATE expression_probe SET id = id + LENGTH(CONFIG('fixture.flag', 'fallback')) ORDER BY id LIMIT 2",
            [6, 7],
        ),
        (
            "UPDATE expression_probe SET id = CASE WHEN id = 1 THEN 11 ELSE LENGTH(CONFIG('fixture.flag', 'fallback')) END ORDER BY id LIMIT 2",
            [5, 11],
        ),
        (
            "UPDATE expression_probe SET id += LENGTH(CONFIG('fixture.flag', 'fallback')) ORDER BY id LIMIT 2",
            [6, 7],
        ),
    ] {
        let (_directory, runtime) = runtime();
        seed_expression_config(&runtime);
        runtime
            .execute_query("INSERT INTO expression_probe (id) VALUES (2)")
            .expect("second update target");
        runtime.db().store().persist().expect("publish config");
        install_indexed_cold(&runtime, "red.config", 1);
        runtime.invalidate_result_cache();
        assert!(runtime.db().store().try_get_config("fixture.flag").is_err());
        assert!(
            runtime.execute_query(query).is_err(),
            "an operating read failure must not publish a fallback UPDATE: {query}"
        );
        assert_eq!(
            expression_probe_ids(&runtime),
            vec![Value::Integer(1), Value::Integer(2)]
        );
        install_indexed_cold(&runtime, "red.config", 4096);
        runtime.execute_query(query).expect("retry config UPDATE");
        assert_eq!(expression_probe_ids(&runtime), expected.map(Value::Integer));
    }
}

fn verify_config_expression_read_failure_and_retry(queries: &[&str]) {
    let (_directory, runtime) = runtime();
    seed_expression_config(&runtime);
    runtime
        .execute_query("INSERT INTO expression_probe (id) VALUES (2), (3), (4), (5)")
        .expect("ordered query inputs");
    let expected: Vec<_> = queries
        .iter()
        .map(|query| observe(&runtime, query))
        .collect();
    runtime.db().store().persist().expect("publish config");
    install_indexed_cold(&runtime, "red.config", 1);
    assert!(runtime.db().store().try_get_config("fixture.flag").is_err());
    for query in queries {
        runtime.invalidate_result_cache();
        assert!(
            runtime.execute_query(query).is_err(),
            "an operating read failure became a successful ordered result: {query}"
        );
    }
    install_indexed_cold(&runtime, "red.config", 4096);
    for (query, expected) in queries.iter().zip(expected) {
        runtime.invalidate_result_cache();
        assert_eq!(observe(&runtime, query), expected, "retry: {query}");
    }
}

#[test]
fn unreadable_config_ordering_expressions_propagate_errors_and_retry() {
    verify_config_expression_read_failure_and_retry(&[
        "SELECT id FROM expression_probe ORDER BY CONFIG('fixture.flag'), id",
        "SELECT id FROM expression_probe ORDER BY LENGTH(CONFIG('fixture.flag', 'fallback')) + id LIMIT 1",
        "SELECT id FROM expression_probe ORDER BY LENGTH(CONFIG('fixture.flag')) + id LIMIT 1 OFFSET 1",
        "SELECT id FROM expression_probe ORDER BY CASE WHEN id > 3 THEN CONFIG('fixture.flag') ELSE '0' END, id",
        "SELECT id, COUNT(*) AS n FROM expression_probe GROUP BY id ORDER BY CONFIG('fixture.flag'), id",
    ]);
}

#[test]
fn unreadable_config_window_expressions_propagate_errors_and_retry() {
    verify_config_expression_read_failure_and_retry(&[
        "SELECT id, ROW_NUMBER() OVER (ORDER BY CONFIG('fixture.flag'), id) AS n FROM expression_probe ORDER BY id",
        "SELECT id, ROW_NUMBER() OVER (PARTITION BY CONFIG('fixture.flag') ORDER BY id) AS n FROM expression_probe ORDER BY id",
        "SELECT id, LAG(id, 1, LENGTH(CONFIG('fixture.flag', 'fallback'))) OVER (ORDER BY id) AS previous FROM expression_probe ORDER BY id",
        "SELECT id, SUM(LENGTH(CONFIG('fixture.flag'))) OVER (ORDER BY id) AS total FROM expression_probe ORDER BY id",
    ]);
}

#[test]
fn unreadable_config_blocks_materialization_even_with_unvisited_expression_branches() {
    let (_directory, runtime) = runtime();
    seed_expression_config(&runtime);
    runtime
        .execute_query("INSERT INTO expression_probe (id) VALUES (2), (3)")
        .expect("lazy expression inputs");
    let queries = [
        "SELECT id FROM expression_probe ORDER BY CASE WHEN id > 0 THEN id ELSE LENGTH(CONFIG('fixture.flag')) END",
        "SELECT id, ROW_NUMBER() OVER (ORDER BY CASE WHEN id > 0 THEN id ELSE LENGTH(CONFIG('fixture.flag')) END) AS n FROM expression_probe ORDER BY id",
        "SELECT id, SUM(CASE WHEN id > 0 THEN id ELSE LENGTH(CONFIG('fixture.flag')) END) OVER (ORDER BY id) AS total FROM expression_probe ORDER BY id",
    ];
    let expected: Vec<_> = queries
        .iter()
        .map(|query| observe(&runtime, query))
        .collect();
    // Only a limit that is set has to be read: the key index alone proves
    // that a setting is missing.
    runtime
        .execute_query("SET CONFIG stream.executor.max_materialized_rows = 1000")
        .expect("set the limit");
    runtime.db().store().persist().expect("publish lazy config");
    install_indexed_cold(&runtime, "red.config", 1);
    assert!(runtime.db().store().try_get_config("fixture.flag").is_err());
    // A streaming expression still skips its unvisited CONFIG branch. Sort
    // and window admission must independently read the configured ceiling.
    let mut lazy_rows = observe(
        &runtime,
        "SELECT CASE WHEN id > 0 THEN id ELSE LENGTH(CONFIG('fixture.flag')) END AS id FROM expression_probe",
    );
    lazy_rows.sort_by_key(|row| match &row["id"] {
        Value::Integer(id) => *id,
        other => panic!("expected integer lazy id, got {other:?}"),
    });
    assert_eq!(
        lazy_rows
            .iter()
            .map(|row| row["id"].clone())
            .collect::<Vec<_>>(),
        expression_probe_ids(&runtime)
    );
    for query in queries {
        runtime.invalidate_result_cache();
        let error = runtime
            .execute_query(query)
            .expect_err("unreadable materialization ceiling must reject admission");
        assert!(
            error.to_string().contains("read memory limit"),
            "{query}: {error}"
        );
    }
    install_indexed_cold(&runtime, "red.config", 4096);
    for (query, expected) in queries.iter().zip(expected) {
        runtime.invalidate_result_cache();
        assert_eq!(
            observe(&runtime, query),
            expected,
            "restored admission: {query}"
        );
    }
}

#[test]
fn unreadable_config_dml_predicates_fail_before_publication_and_retry() {
    use reddb_rql::ast::{CompareOp, FieldRef, Filter};

    for index in [None, Some("HASH"), Some("BTREE")] {
        for (statement, predicate, expected) in [
            (
                "UPDATE expression_probe SET id = id + 10",
                "id = 2 AND CONFIG('fixture.flag') = 'ready'",
                vec![1, 3, 12],
            ),
            (
                "DELETE FROM expression_probe",
                "id = 2 AND CONFIG('fixture.flag') = 'ready'",
                vec![1, 3],
            ),
            (
                "UPDATE expression_probe SET id = id + 10",
                "id >= 1 AND (rid = {first} OR CONFIG('fixture.flag') = 'ready')",
                vec![11, 12, 13],
            ),
            (
                "DELETE FROM expression_probe",
                "id >= 1 AND (rid = {first} OR CONFIG('fixture.flag') = 'ready')",
                vec![],
            ),
        ] {
            let (_directory, runtime) = runtime();
            seed_expression_config(&runtime);
            runtime
                .execute_query("INSERT INTO expression_probe (id) VALUES (2), (3)")
                .expect("DML candidates");
            if let Some(kind) = index {
                runtime
                    .execute_query(&format!(
                        "CREATE INDEX expression_id ON expression_probe (id) USING {kind}"
                    ))
                    .expect("DML candidate index");
            }
            let eligible = Filter::Compare {
                field: FieldRef::TableColumn {
                    table: String::new(),
                    column: "id".into(),
                },
                op: CompareOp::Ge,
                value: Value::Integer(1),
            };
            let candidates = super::dml_target_scan::DmlTargetScan::new(
                &runtime,
                "expression_probe",
                Some(&eligible),
                None,
            )
            .find_target_ids()
            .expect("candidate traversal order");
            assert_eq!(candidates.len(), 3);
            // Unordered SQL does not promise insertion order. Choose the actual
            // first candidate so a later failed read follows an admitted match.
            let predicate = predicate.replace("{first}", &candidates[0].raw().to_string());
            runtime
                .db()
                .store()
                .persist()
                .expect("publish predicate config");
            install_indexed_cold(&runtime, "red.config", 1);
            assert!(runtime.db().store().try_get_config("fixture.flag").is_err());
            let query = format!("{statement} WHERE {predicate}");
            runtime.invalidate_result_cache();
            assert!(
                runtime.execute_query(&query).is_err(),
                "unreadable DML predicate succeeded ({index:?}): {query}"
            );
            assert_eq!(
                expression_probe_ids(&runtime),
                vec![Value::Integer(1), Value::Integer(2), Value::Integer(3)],
                "failed predicate published a mutation: {query}"
            );
            install_indexed_cold(&runtime, "red.config", 4096);
            runtime.execute_query(&query).expect("retry DML predicate");
            assert_eq!(
                expression_probe_ids(&runtime),
                expected.into_iter().map(Value::Integer).collect::<Vec<_>>(),
                "predicate retry: {query}"
            );
        }
    }
}

#[test]
fn dml_identity_candidates_recheck_the_entire_predicate() {
    for statement in [
        "UPDATE expression_probe SET id = 99",
        "DELETE FROM expression_probe",
    ] {
        let (_directory, runtime) = runtime();
        seed_expression_config(&runtime);
        let row = observe(&runtime, "SELECT rid FROM expression_probe");
        let rid = row[0]
            .get("rid")
            .expect("logical identity")
            .display_string();
        let query = format!("{statement} WHERE rid = {rid} AND id = 999");
        let result = runtime
            .execute_query(&query)
            .expect("nonmatching identity predicate");
        assert_eq!(
            result.affected_rows, 0,
            "identity lookup bypassed WHERE: {query}"
        );
        assert_eq!(
            observe(&runtime, "SELECT id FROM expression_probe")[0].get("id"),
            Some(&Value::Integer(1))
        );
        runtime
            .db()
            .store()
            .persist()
            .expect("publish identity config");
        install_indexed_cold(&runtime, "red.config", 1);
        let query = format!("{statement} WHERE rid = {rid} AND CONFIG('fixture.flag') = 'ready'");
        assert!(
            runtime.execute_query(&query).is_err(),
            "identity predicate hid a read failure: {query}"
        );
        assert_eq!(
            observe(&runtime, "SELECT id FROM expression_probe")[0].get("id"),
            Some(&Value::Integer(1))
        );
        install_indexed_cold(&runtime, "red.config", 4096);
        let retried = runtime
            .execute_query(&query)
            .expect("retry identity predicate");
        assert_eq!(retried.affected_rows, 1);
        let remaining = observe(&runtime, "SELECT id FROM expression_probe");
        if statement.starts_with("UPDATE") {
            assert_eq!(remaining[0].get("id"), Some(&Value::Integer(99)));
        } else {
            assert!(remaining.is_empty());
        }
    }
}

#[test]
fn unreadable_config_dml_predicates_preserve_lazy_branches_and_limit() {
    let (_directory, runtime) = runtime();
    seed_expression_config(&runtime);
    runtime
        .execute_query("INSERT INTO expression_probe (id) VALUES (2), (3)")
        .expect("lazy DML candidates");
    runtime
        .db()
        .store()
        .persist()
        .expect("publish lazy DML config");
    install_indexed_cold(&runtime, "red.config", 1);
    for query in [
        "UPDATE expression_probe SET id = 99 WHERE id < 0 AND CONFIG('fixture.flag') = 'ready'",
        "DELETE FROM expression_probe WHERE id < 0 AND CONFIG('fixture.flag') = 'ready'",
    ] {
        assert_eq!(
            runtime
                .execute_query(query)
                .expect("unvisited predicate")
                .affected_rows,
            0
        );
    }
    let candidates =
        super::dml_target_scan::DmlTargetScan::new(&runtime, "expression_probe", None, Some(1))
            .find_target_ids()
            .expect("first unordered candidate");
    let first = runtime
        .db()
        .store()
        .get("expression_probe", candidates[0])
        .expect("candidate row");
    let previous = first
        .data
        .as_row()
        .expect("table row")
        .get_field("id")
        .cloned()
        .expect("candidate value");
    let query = format!("UPDATE expression_probe SET id = 11 WHERE rid = {} OR CONFIG('fixture.flag') = 'ready' LIMIT 1", first.logical_id().raw());
    let updated = runtime
        .execute_query(&query)
        .expect("LIMIT stops before an unreadable later row");
    assert_eq!(updated.affected_rows, 1);
    let ids = expression_probe_ids(&runtime);
    let mut expected: Vec<_> = (1..=3)
        .map(Value::Integer)
        .filter(|value| value != &previous)
        .collect();
    expected.push(Value::Integer(11));
    assert_eq!(ids, expected);
}

fn cold_dml_fixture(index: Option<&str>) -> (tempfile::TempDir, RedDBRuntime) {
    let (directory, runtime) = runtime();
    for sql in [
        "CREATE TABLE cold_dml_probe (id INTEGER, score INTEGER)",
        "INSERT INTO cold_dml_probe (id, score) VALUES (1, 10), (2, 20), (3, 30)",
    ] {
        runtime.execute_query(sql).expect(sql);
    }
    if let Some(kind) = index {
        runtime
            .execute_query(&format!(
                "CREATE INDEX cold_dml_id ON cold_dml_probe (id) USING {kind}"
            ))
            .expect("DML source index");
    }
    (directory, runtime)
}

#[test]
fn cold_dml_delete_event_snapshots_follow_actual_ids_and_keep_admission() {
    let (_directory, runtime) = cold_dml_fixture(None);
    let store = runtime.db().store();
    let manager = store
        .get_collection("cold_dml_probe")
        .expect("event source");
    let target = manager.query_all(|entity| {
        entity.data.as_row().and_then(|row| row.get_field("id")) == Some(&Value::Integer(2))
    })[0]
        .id;
    store.persist().expect("publish event source");
    install_indexed_cold(&runtime, "cold_dml_probe", 4096);
    let ids = [EntityId::new(u64::MAX - 1), target];
    let topology = runtime
        .index_store_ref()
        .collection_topology_lock("cold_dml_probe");
    let deleted = runtime
        .delete_entities_batch("cold_dml_probe", &ids, topology.read(), None, true, false)
        .expect("delete after a missing prefix");
    assert_eq!(deleted.affected, 1);
    assert_eq!(deleted.changes.len(), 1);
    assert_eq!(
        deleted.changes[0].0, target,
        "CDC identity must not be inferred from the input prefix"
    );
    assert_eq!(deleted.pre_images.len(), 1);
    let before = deleted
        .pre_images
        .get(&target.raw())
        .map(crate::runtime::mutation::entity_row_json)
        .expect("actual deleted preimage");
    assert_eq!(
        before.get("id").and_then(crate::json::Value::as_i64),
        Some(2)
    );
    assert_eq!(
        before.get("score").and_then(crate::json::Value::as_i64),
        Some(20)
    );
    {
        let reservations = runtime.inner.memory_reservations.lock();
        assert!(
            reservations.reserved_bytes > reservations.completed_bytes,
            "event snapshots must retain admission after storage publication"
        );
    }
    drop(deleted);
    let reservations = runtime.inner.memory_reservations.lock();
    assert_eq!(reservations.reserved_bytes, reservations.completed_bytes);
}

#[test]
fn cold_dml_deletes_base_rows_and_preserves_transaction_rollback() {
    for index in [None, Some("HASH"), Some("BTREE")] {
        let (_directory, runtime) = cold_dml_fixture(index);
        runtime
            .db()
            .store()
            .persist()
            .expect("publish delete source");
        install_indexed_cold(&runtime, "cold_dml_probe", 4096);
        assert_eq!(
            runtime
                .execute_query("DELETE FROM cold_dml_probe WHERE id = 2")
                .expect("cold delete")
                .affected_rows,
            1,
            "cold delete missed the published row: {index:?}"
        );
        let remaining = || {
            observe(&runtime, "SELECT id FROM cold_dml_probe ORDER BY id")
                .into_iter()
                .map(|row| row.get("id").cloned().expect("id"))
                .collect::<Vec<_>>()
        };
        assert_eq!(remaining(), [Value::Integer(1), Value::Integer(3)]);
        runtime.execute_query("BEGIN").expect("begin delete");
        assert_eq!(
            runtime
                .execute_query("DELETE FROM cold_dml_probe WHERE id = 1")
                .expect("transactional cold delete")
                .affected_rows,
            1
        );
        assert_eq!(remaining(), [Value::Integer(3)]);
        runtime.execute_query("ROLLBACK").expect("rollback delete");
        assert_eq!(remaining(), [Value::Integer(1), Value::Integer(3)]);
        runtime
            .execute_query("BEGIN")
            .expect("begin committed delete");
        assert_eq!(
            runtime
                .execute_query("DELETE FROM cold_dml_probe WHERE id = 3")
                .expect("committed cold delete")
                .affected_rows,
            1
        );
        runtime.execute_query("COMMIT").expect("commit delete");
        assert_eq!(remaining(), [Value::Integer(1)]);
    }
}

#[test]
fn cold_dml_delete_late_point_failure_preserves_preimages_and_writer_horizon() {
    use reddb_engine::storage::collection_read::{CollectionRead, EncodedRecord};
    use std::sync::atomic::{AtomicUsize, Ordering};
    struct FailingPoint {
        source: Arc<dyn CollectionRead + Send + Sync>,
        reads: AtomicUsize,
        fail_at: AtomicUsize,
    }
    impl CollectionRead for FailingPoint {
        fn get_record(
            &self,
            id: EntityId,
            limit: usize,
        ) -> Result<Option<EncodedRecord>, crate::storage::StoreError> {
            let read = self.reads.fetch_add(1, Ordering::SeqCst) + 1;
            if read == self.fail_at.load(Ordering::SeqCst) {
                return Err(crate::storage::StoreError::Io(std::io::Error::other(
                    "injected delete point failure",
                )));
            }
            self.source.get_record(id, limit)
        }
        fn cursor(&self) -> Result<Box<dyn CollectionCursor + '_>, crate::storage::StoreError> {
            self.source.cursor()
        }
        fn owned_cursor(&self) -> Result<Box<dyn CollectionCursor>, crate::storage::StoreError> {
            self.source.owned_cursor()
        }
    }
    for failure_at in 1..=9 {
        let (_directory, runtime) = cold_dml_fixture(None);
        let expected = observe(&runtime, "SELECT id, score FROM cold_dml_probe ORDER BY id");
        let ids =
            super::dml_target_scan::DmlTargetScan::new(&runtime, "cold_dml_probe", None, None)
                .find_target_ids()
                .expect("delete discovery");
        let store = runtime.db().store();
        store.persist().expect("publish delete failure source");
        let pager = Arc::clone(store.pager().expect("pager"));
        let published = PagedCollection::new(Arc::new(BTree::with_root(
            Arc::clone(&pager),
            store.collection_root_page("cold_dml_probe").expect("root"),
        )));
        let data = Arc::new(BTree::new(pager));
        let mut cursor = published.scan().expect("source cursor");
        while let Some(record) = cursor.next_record(usize::MAX).expect("source record") {
            data.insert(&record.id.raw().to_be_bytes(), &record.bytes)
                .expect("private base");
        }
        let root = data.root_page_id();
        let source = Arc::new(FailingPoint {
            source: Arc::new(PagedCollection::new(data)),
            reads: AtomicUsize::new(0),
            fail_at: AtomicUsize::new(failure_at),
        });
        let manager = store
            .get_collection("cold_dml_probe")
            .expect("delete source");
        manager.install_backing(
            source.clone(),
            root,
            store.format_version(),
            4096,
            manager.count() as u64,
        );
        let topology = runtime
            .index_store_ref()
            .collection_topology_lock("cold_dml_probe");
        let error = runtime
            .delete_entities_batch("cold_dml_probe", &ids, topology.read(), None, false, false)
            .err()
            .expect("later delete read must fail");
        assert!(
            error.to_string().contains("injected delete point failure"),
            "{error}"
        );
        assert_eq!(runtime.snapshot_manager().oldest_active_xid(), None);
        assert_eq!(runtime.snapshot_manager().oldest_required_xid(), None);
        source.fail_at.store(0, Ordering::SeqCst);
        assert_eq!(
            observe(&runtime, "SELECT id, score FROM cold_dml_probe ORDER BY id"),
            expected
        );
        assert_eq!(
            runtime
                .delete_entities_batch("cold_dml_probe", &ids, topology.read(), None, false, false)
                .expect("retry delete")
                .affected,
            3
        );
        assert!(observe(&runtime, "SELECT id FROM cold_dml_probe").is_empty());
    }
}

#[test]
fn cold_dml_deferred_delete_abort_preserves_indexes_and_releases_admission() {
    for index in [None, Some("HASH"), Some("BTREE")] {
        let (directory, runtime) = cold_dml_fixture(index);
        // The assertions below inspect the global snapshot horizon. A maintenance
        // reader can legitimately retain a horizon after the tested DELETE aborts.
        runtime
            .background_tasks
            .as_ref()
            .expect("foreground workers")
            .shutdown();
        runtime
            .db()
            .store()
            .persist()
            .expect("publish captured delete");
        install_indexed_cold(&runtime, "cold_dml_probe", 4096);
        // Only the column of the answer. The ways to read a row differ in the
        // internal fields that a record carries along.
        let visible = || -> Vec<_> {
            observe(&runtime, "SELECT id FROM cold_dml_probe WHERE id = 2")
                .into_iter()
                .map(|mut row| row.remove("id"))
                .collect()
        };
        let expected = visible();
        let scope = super::delete_publication::DeletePublicationScope::begin();
        UnifiedStore::begin_deferred_store_wal_capture();
        assert_eq!(
            runtime
                .execute_query("DELETE FROM cold_dml_probe WHERE id = 2")
                .expect("prepare captured delete")
                .affected_rows,
            1
        );
        assert!(runtime.snapshot_manager().oldest_active_xid().is_some());
        {
            let reservations = runtime.inner.memory_reservations.lock();
            assert!(
                reservations.reserved_bytes > reservations.completed_bytes,
                "the rollback owner must stay charged beyond the DML callback"
            );
        }
        assert_eq!(
            visible(),
            expected,
            "unpublished delete must remain visible to a new reader"
        );
        let captured = UnifiedStore::take_deferred_store_wal_capture();
        assert!(!captured.is_empty());
        // Exercise the same scope destruction as an outer WAL append error.
        drop(captured);
        drop(scope);
        assert_eq!(runtime.snapshot_manager().oldest_active_xid(), None);
        assert_eq!(runtime.snapshot_manager().oldest_required_xid(), None);
        runtime.invalidate_result_cache();
        assert_eq!(
            visible(),
            expected,
            "aborted capture must preserve indexed reads"
        );
        {
            let reservations = runtime.inner.memory_reservations.lock();
            assert_eq!(reservations.reserved_bytes, reservations.completed_bytes);
        }
        for cycle in 0..100 {
            runtime
                .db()
                .store()
                .test_fail_deferred_wal_append
                .store(true, std::sync::atomic::Ordering::SeqCst);
            let failed = runtime
                .with_deferred_store_wal_for_dml(true, || {
                    runtime.execute_query("DELETE FROM cold_dml_probe WHERE id = 2")
                })
                .err()
                .expect("captured WAL publication must fail");
            assert!(
                failed
                    .to_string()
                    .contains("injected deferred WAL append failure"),
                "cycle {cycle}: {failed}"
            );
            assert!(!UnifiedStore::deferred_store_wal_capture_active());
            assert_eq!(runtime.snapshot_manager().oldest_active_xid(), None);
            assert_eq!(runtime.snapshot_manager().oldest_required_xid(), None);
            runtime.invalidate_result_cache();
            assert_eq!(
                visible(),
                expected,
                "WAL failure changed indexed preimages at cycle {cycle}"
            );
            let reservations = runtime.inner.memory_reservations.lock();
            assert_eq!(reservations.reserved_bytes, reservations.completed_bytes);
        }
        let deleted = runtime
            .with_deferred_store_wal_for_dml(true, || {
                let result = runtime.execute_query("DELETE FROM cold_dml_probe WHERE id = 2")?;
                assert!(runtime.snapshot_manager().oldest_active_xid().is_some());
                assert_eq!(
                    visible(),
                    expected,
                    "retry stays invisible until its actual WAL append"
                );
                Ok(result)
            })
            .expect("durable captured retry");
        assert_eq!(deleted.affected_rows, 1);
        assert_eq!(runtime.snapshot_manager().oldest_active_xid(), None);
        assert!(visible().is_empty());
        runtime.checkpoint().expect("publish cold delete");
        drop(runtime);
        let options = RedDBOptions::persistent(directory.path().join("models.rdb"))
            .with_memory_budget(128 * 1024 * 1024)
            .with_storage_profile(
                crate::storage::profile::StorageDeployPreset::PrimaryReplicaDev.selection(),
            )
            .expect("reopen profile");
        let reopened = RedDBRuntime::with_options(options).expect("reopen deleted rows");
        assert!(observe(&reopened, "SELECT id FROM cold_dml_probe WHERE id = 2").is_empty());
        let remaining = observe(&reopened, "SELECT id FROM cold_dml_probe ORDER BY id");
        assert_eq!(remaining.len(), 2);
        assert_eq!(remaining[0].get("id"), Some(&Value::Integer(1)));
        assert_eq!(remaining[1].get("id"), Some(&Value::Integer(3)));
    }
}

#[test]
fn cold_dml_deferred_delete_unwind_clears_capture_and_allows_retry() {
    let (_directory, runtime) = cold_dml_fixture(Some("HASH"));
    runtime
        .db()
        .store()
        .persist()
        .expect("publish unwind source");
    install_indexed_cold(&runtime, "cold_dml_probe", 4096);
    let expected = observe(&runtime, "SELECT id FROM cold_dml_probe ORDER BY id");
    let failure = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _: RedDBResult<()> = runtime.with_deferred_store_wal_for_dml(true, || {
            assert_eq!(
                runtime
                    .execute_query("DELETE FROM cold_dml_probe WHERE id = 2")?
                    .affected_rows,
                1
            );
            panic!("injected unwind before captured delete WAL publication");
        });
    }));
    assert!(failure.is_err());
    assert!(!UnifiedStore::deferred_store_wal_capture_active());
    assert_eq!(runtime.snapshot_manager().oldest_active_xid(), None);
    assert_eq!(runtime.snapshot_manager().oldest_required_xid(), None);
    runtime.invalidate_result_cache();
    assert_eq!(
        observe(&runtime, "SELECT id FROM cold_dml_probe ORDER BY id"),
        expected
    );
    let retried = runtime
        .with_deferred_store_wal_for_dml(true, || {
            runtime.execute_query("DELETE FROM cold_dml_probe WHERE id = 2")
        })
        .expect("retry after unwinding capture");
    assert_eq!(retried.affected_rows, 1);
    assert_eq!(
        observe(&runtime, "SELECT id FROM cold_dml_probe ORDER BY id").len(),
        2
    );
}

#[test]
fn cold_dml_candidate_reads_include_base_rows_without_hydration() {
    use reddb_rql::ast::{CompareOp, FieldRef, Filter};
    for index in [None, Some("HASH"), Some("BTREE")] {
        let (_directory, runtime) = cold_dml_fixture(index);
        let first = observe(&runtime, "SELECT rid FROM cold_dml_probe WHERE id = 1")[0]
            .get("rid")
            .cloned()
            .expect("logical identity");
        let filters = [
            None,
            Some(Filter::Compare {
                field: FieldRef::TableColumn {
                    table: String::new(),
                    column: "id".into(),
                },
                op: CompareOp::Eq,
                value: Value::Integer(2),
            }),
            Some(Filter::Compare {
                field: FieldRef::TableColumn {
                    table: String::new(),
                    column: "rid".into(),
                },
                op: CompareOp::Eq,
                value: first,
            }),
        ];
        let targets = |filter: Option<&Filter>| {
            super::dml_target_scan::DmlTargetScan::new(&runtime, "cold_dml_probe", filter, None)
                .find_target_ids()
                .expect("physical DML targets")
                .into_iter()
                .map(|id| id.raw())
                .collect::<std::collections::BTreeSet<_>>()
        };
        let expected: Vec<_> = filters
            .iter()
            .map(|filter| targets(filter.as_ref()))
            .collect();
        assert_eq!(expected[0].len(), 3);
        assert_eq!(expected[1].len(), 1);
        assert_eq!(expected[2].len(), 1);
        runtime.db().store().persist().expect("publish DML source");
        install_indexed_cold(&runtime, "cold_dml_probe", 4096);
        for (filter, expected) in filters.iter().zip(expected) {
            assert_eq!(
                targets(filter.as_ref()),
                expected,
                "cold target scan: {index:?}"
            );
        }
        let manager = runtime
            .db()
            .store()
            .get_collection("cold_dml_probe")
            .expect("source");
        let mut resident = 0;
        manager.for_each_entity(|_| {
            resident += 1;
            true
        });
        assert_eq!(resident, 0, "target reads must not hydrate the base");
    }
}

#[test]
fn unreadable_cold_dml_source_returns_an_error_and_preserves_rows() {
    for index in [None, Some("HASH"), Some("BTREE")] {
        for query in [
            "UPDATE cold_dml_probe SET score = score + 1",
            "UPDATE cold_dml_probe SET score = score + 1 WHERE id = 2",
            "DELETE FROM cold_dml_probe",
            "DELETE FROM cold_dml_probe WHERE id = 2",
        ] {
            let (_directory, runtime) = cold_dml_fixture(index);
            let expected = observe(&runtime, "SELECT id, score FROM cold_dml_probe ORDER BY id");
            runtime
                .db()
                .store()
                .persist()
                .expect("publish unreadable source");
            install_indexed_cold(&runtime, "cold_dml_probe", 1);
            runtime.invalidate_result_cache();
            assert!(
                runtime.execute_query(query).is_err(),
                "unreadable source returned success: {index:?} {query}"
            );
            install_indexed_cold(&runtime, "cold_dml_probe", 4096);
            assert_eq!(
                observe(&runtime, "SELECT id, score FROM cold_dml_probe ORDER BY id"),
                expected
            );
        }
    }
}

#[test]
fn cold_dml_updates_read_base_preimages_and_return_exact_postimages() {
    for index in [None, Some("HASH"), Some("BTREE")] {
        let (_directory, runtime) = cold_dml_fixture(index);
        runtime
            .db()
            .store()
            .persist()
            .expect("publish update source");
        install_indexed_cold(&runtime, "cold_dml_probe", 4096);
        let result = runtime
            .execute_query(
                "UPDATE cold_dml_probe SET score = score + 2 WHERE id = 2 RETURNING id, score",
            )
            .expect("cold UPDATE");
        assert_eq!(
            result.affected_rows, 1,
            "cold preimage was missed: {index:?}"
        );
        assert_eq!(result.result.records[0].get("id"), Some(&Value::Integer(2)));
        assert_eq!(
            result.result.records[0].get("score"),
            Some(&Value::Integer(22))
        );
        let rows = observe(&runtime, "SELECT id, score FROM cold_dml_probe ORDER BY id");
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[0].get("score"), Some(&Value::Integer(10)));
        assert_eq!(rows[1].get("score"), Some(&Value::Integer(22)));
        assert_eq!(rows[2].get("score"), Some(&Value::Integer(30)));
        let ordered = runtime.execute_query("UPDATE cold_dml_probe SET score = score + 3 ORDER BY id DESC LIMIT 1 RETURNING id, score").expect("ordered cold UPDATE");
        assert_eq!(ordered.affected_rows, 1);
        assert_eq!(
            ordered.result.records[0].get("id"),
            Some(&Value::Integer(3))
        );
        assert_eq!(
            ordered.result.records[0].get("score"),
            Some(&Value::Integer(33))
        );
        let repeated = runtime
            .execute_query(
                "UPDATE cold_dml_probe SET score = score + 1 WHERE id = 2 RETURNING score",
            )
            .expect("read the latest dirty version over a cold base");
        assert_eq!(repeated.affected_rows, 1);
        assert_eq!(
            repeated.result.records[0].get("score"),
            Some(&Value::Integer(23))
        );
    }
}

#[test]
fn cold_dml_updates_preserve_transaction_and_savepoint_visibility() {
    let (_directory, runtime) = cold_dml_fixture(None);
    runtime
        .db()
        .store()
        .persist()
        .expect("publish transactional source");
    install_indexed_cold(&runtime, "cold_dml_probe", 4096);
    let score = || {
        observe(&runtime, "SELECT score FROM cold_dml_probe WHERE id = 2")[0]
            .get("score")
            .cloned()
            .expect("visible score")
    };
    runtime.execute_query("BEGIN").expect("begin cold writer");
    assert_eq!(
        runtime
            .execute_query("UPDATE cold_dml_probe SET score = score + 1 WHERE id = 2")
            .expect("parent write")
            .affected_rows,
        1
    );
    assert_eq!(score(), Value::Integer(21));
    runtime
        .execute_query("SAVEPOINT cold_child")
        .expect("savepoint");
    assert_eq!(
        runtime
            .execute_query("UPDATE cold_dml_probe SET score = score + 2 WHERE id = 2")
            .expect("child write")
            .affected_rows,
        1
    );
    assert_eq!(score(), Value::Integer(23));
    runtime
        .execute_query("ROLLBACK TO SAVEPOINT cold_child")
        .expect("rollback child");
    assert_eq!(score(), Value::Integer(21));
    runtime.execute_query("ROLLBACK").expect("rollback parent");
    assert_eq!(score(), Value::Integer(20));
    runtime
        .execute_query("BEGIN")
        .expect("begin constant update");
    assert_eq!(
        runtime
            .execute_query("UPDATE cold_dml_probe SET score = 25 WHERE id = 2")
            .expect("constant cold preimage")
            .affected_rows,
        1
    );
    assert_eq!(score(), Value::Integer(25));
    runtime
        .execute_query("ROLLBACK")
        .expect("rollback constant update");
    assert_eq!(score(), Value::Integer(20));
    assert_eq!(
        runtime
            .execute_query("UPDATE cold_dml_probe SET score = score + 2 WHERE id = 2")
            .expect("retry outside transaction")
            .affected_rows,
        1
    );
    assert_eq!(score(), Value::Integer(22));
}

#[test]
fn cold_dml_late_io_failure_discards_prepared_updates_and_remains_retryable() {
    use reddb_engine::storage::collection_read::{CollectionRead, EncodedRecord};
    use std::sync::atomic::{AtomicUsize, Ordering};

    // The preimage of each target row is a point read of its live version,
    // so the late failure is injected there rather than on a cursor.
    struct FailingCursor {
        source: Arc<dyn CollectionRead + Send + Sync>,
        opened: AtomicUsize,
        fail_at: AtomicUsize,
    }
    impl CollectionRead for FailingCursor {
        fn get_record(
            &self,
            id: EntityId,
            limit: usize,
        ) -> Result<Option<EncodedRecord>, crate::storage::StoreError> {
            let opened = self.opened.fetch_add(1, Ordering::SeqCst) + 1;
            if opened == self.fail_at.load(Ordering::SeqCst) {
                return Err(crate::storage::StoreError::Io(std::io::Error::other(
                    "injected late DML cursor failure",
                )));
            }
            self.source.get_record(id, limit)
        }
        fn cursor(&self) -> Result<Box<dyn CollectionCursor + '_>, crate::storage::StoreError> {
            self.source.cursor()
        }
        fn owned_cursor(&self) -> Result<Box<dyn CollectionCursor>, crate::storage::StoreError> {
            self.source.owned_cursor()
        }
    }
    let (_directory, runtime) = cold_dml_fixture(None);
    // The loop below asserts that no reader stays pinned; keep the ledger's
    // background retention sweep, which takes its own snapshot, out of it.
    runtime
        .execute_query("SET CONFIG control_events.retention = 'off'")
        .expect("disable ledger retention");
    let expected = observe(&runtime, "SELECT id, score FROM cold_dml_probe ORDER BY id");
    let store = runtime.db().store();
    store.persist().expect("publish I/O failure source");
    let pager = Arc::clone(store.pager().expect("pager"));
    let published = PagedCollection::new(Arc::new(BTree::with_root(
        Arc::clone(&pager),
        store
            .collection_root_page("cold_dml_probe")
            .expect("published root"),
    )));
    let data = Arc::new(BTree::new(pager));
    let mut cursor = published.scan().expect("source cursor");
    while let Some(record) = cursor.next_record(usize::MAX).expect("published row") {
        data.insert(&record.id.raw().to_be_bytes(), &record.bytes)
            .expect("immutable private base");
    }
    let root = data.root_page_id();
    let source = Arc::new(FailingCursor {
        source: Arc::new(PagedCollection::new(data)),
        opened: AtomicUsize::new(0),
        fail_at: AtomicUsize::new(3),
    });
    let manager = store
        .get_collection("cold_dml_probe")
        .expect("source collection");
    manager.install_backing(
        source.clone(),
        root,
        store.format_version(),
        4096,
        manager.count() as u64,
    );
    let query = "UPDATE cold_dml_probe SET score = score + 1";
    let snapshots = runtime.snapshot_manager();
    assert_eq!(
        snapshots.oldest_required_xid(),
        None,
        "fixture has no retained reader"
    );
    for cycle in 0..100 {
        runtime.invalidate_result_cache();
        let opened = source.opened.load(Ordering::SeqCst);
        source.fail_at.store(opened + 2, Ordering::SeqCst);
        let error = runtime
            .execute_query(query)
            .err()
            .expect("a later preimage read must fail");
        assert!(
            error
                .to_string()
                .contains("injected late DML cursor failure"),
            "cycle {cycle}: {error}"
        );
        assert_eq!(source.opened.load(Ordering::SeqCst), opened + 2);
        assert_eq!(
            snapshots.oldest_active_xid(),
            None,
            "failed planning retained a writer at cycle {cycle}"
        );
        assert_eq!(
            snapshots.oldest_required_xid(),
            None,
            "failed planning pinned history at cycle {cycle}"
        );
        let mut resident = 0;
        manager.for_each_entity(|_| {
            resident += 1;
            true
        });
        assert_eq!(
            resident, 0,
            "failed planning retained decoded rows at cycle {cycle}"
        );
    }
    source.fail_at.store(0, Ordering::SeqCst);
    assert_eq!(
        observe(&runtime, "SELECT id, score FROM cold_dml_probe ORDER BY id"),
        expected,
        "failed planning published an earlier prepared update"
    );
    assert_eq!(
        runtime
            .execute_query(query)
            .expect("retry after I/O recovery")
            .affected_rows,
        3
    );
    let rows = observe(&runtime, "SELECT score FROM cold_dml_probe ORDER BY id");
    for (row, expected) in rows.iter().zip([11, 21, 31]) {
        assert_eq!(row.get("score"), Some(&Value::Integer(expected)));
    }
}

#[test]
fn cold_dml_delete_row_lock_table_releases_distinct_completed_keys() {
    let table = super::RmwLockTable::new();
    for id in 0..10_000 {
        let key = format!("row:{id}");
        let first = table.lock_for("lock_retention", &key);
        let second = table.lock_for("lock_retention", &key);
        assert!(
            Arc::ptr_eq(&first, &second),
            "overlapping owners share a lock"
        );
        {
            let _guard = first.lock();
        }
        drop(first);
        let third = table.lock_for("lock_retention", &key);
        assert!(
            Arc::ptr_eq(&second, &third),
            "one owner cannot remove another owner's lock"
        );
        drop(second);
        drop(third);
    }
    let retained: usize = table.shards.iter().map(|shard| shard.lock().len()).sum();
    assert_eq!(
        retained, 0,
        "completed row identities must not accumulate forever"
    );
}

#[test]
fn cold_dml_delete_row_lock_cleanup_preserves_mutual_exclusion() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let table = super::RmwLockTable::new();
    let value = AtomicUsize::new(0);
    std::thread::scope(|scope| {
        for _ in 0..4 {
            scope.spawn(|| {
                for _ in 0..500 {
                    let lock = table.lock_for("lock_race", "row:7");
                    let _guard = lock.lock();
                    let previous = value.load(Ordering::Relaxed);
                    std::thread::yield_now();
                    value.store(previous + 1, Ordering::Relaxed);
                }
            });
        }
    });
    assert_eq!(
        value.load(Ordering::Relaxed),
        2000,
        "live owners must never split the same logical lock"
    );
    assert_eq!(
        table
            .shards
            .iter()
            .map(|shard| shard.lock().len())
            .sum::<usize>(),
        0
    );
}

#[test]
fn cold_dml_delete_serializes_same_row_until_captured_wal_commits() {
    use std::sync::mpsc;
    use std::time::Duration;
    const TIMEOUT: Duration = Duration::from_secs(10);
    for index in [None, Some("HASH"), Some("BTREE")] {
        for first_fails in [false, true] {
            let (_directory, runtime) = cold_dml_fixture(index);
            runtime
                .db()
                .store()
                .persist()
                .expect("publish concurrent delete");
            install_indexed_cold(&runtime, "cold_dml_probe", 4096);
            let runtime = Arc::new(runtime);
            let (first_ready_tx, first_ready_rx) = mpsc::channel();
            let (release_first_tx, release_first_rx) = mpsc::channel();
            let first_runtime = Arc::clone(&runtime);
            let first = std::thread::spawn(move || {
                // As a DELETE with events does.
                let locks = first_runtime.locks_before_keys("cold_dml_probe");
                let _locks = locks.lock();
                first_runtime.with_deferred_store_wal_for_dml(true, || {
                    let deleted =
                        first_runtime.execute_query("DELETE FROM cold_dml_probe WHERE id = 2")?;
                    first_ready_tx
                        .send(deleted.affected_rows)
                        .expect("first ready");
                    release_first_rx
                        .recv_timeout(TIMEOUT)
                        .expect("release first WAL");
                    Ok(deleted)
                })
            });
            assert_eq!(
                first_ready_rx
                    .recv_timeout(TIMEOUT)
                    .expect("first prepared"),
                1
            );
            let (second_attempt_tx, second_attempt_rx) = mpsc::channel();
            let (second_ready_tx, second_ready_rx) = mpsc::channel();
            let (release_second_tx, release_second_rx) = mpsc::channel();
            let second_runtime = Arc::clone(&runtime);
            let second = std::thread::spawn(move || {
                let locks = second_runtime.locks_before_keys("cold_dml_probe");
                let _locks = locks.lock();
                second_runtime.with_deferred_store_wal_for_dml(true, || {
                    second_attempt_tx.send(()).expect("second attempt");
                    let deleted =
                        second_runtime.execute_query("DELETE FROM cold_dml_probe WHERE id = 2")?;
                    second_ready_tx
                        .send(deleted.affected_rows)
                        .expect("second ready");
                    release_second_rx
                        .recv_timeout(TIMEOUT)
                        .expect("release second WAL");
                    Ok(deleted)
                })
            });
            second_attempt_rx
                .recv_timeout(TIMEOUT)
                .expect("second writer started");
            let early = second_ready_rx
                .recv_timeout(Duration::from_millis(500))
                .ok();
            // Queue a DDL writer behind the topology readers of both. The
            // first must not wait behind it for its final index maintenance:
            // the second waits for the row of the first.
            let topology = runtime
                .index_store_ref()
                .collection_topology_lock("cold_dml_probe");
            let (ddl_started_tx, ddl_started_rx) = mpsc::channel();
            let (ddl_done_tx, ddl_done_rx) = mpsc::channel();
            let ddl = std::thread::spawn(move || {
                ddl_started_tx.send(()).expect("DDL attempt");
                let guard = topology.try_write_for(Duration::from_secs(2));
                let acquired = guard.is_some();
                drop(guard);
                ddl_done_tx.send(acquired).expect("DDL completion");
            });
            ddl_started_rx.recv_timeout(TIMEOUT).expect("DDL started");
            let early_ddl = ddl_done_rx.recv_timeout(Duration::from_millis(100)).ok();
            if first_fails {
                runtime
                    .db()
                    .store()
                    .test_fail_deferred_wal_append
                    .store(true, std::sync::atomic::Ordering::SeqCst);
            }
            release_first_tx
                .send(())
                .expect("allow first WAL publication");
            let first_result = first.join().expect("first worker");
            let second_prepared = early.unwrap_or_else(|| {
                second_ready_rx
                    .recv_timeout(TIMEOUT)
                    .expect("second proceeds after first completion")
            });
            let visible_after_first =
                observe(&runtime, "SELECT id FROM cold_dml_probe WHERE id = 2");
            release_second_tx.send(()).expect("allow second completion");
            let second_result = second
                .join()
                .expect("second worker")
                .expect("second completion");
            let ddl_acquired = early_ddl.unwrap_or_else(|| {
                ddl_done_rx
                    .recv_timeout(TIMEOUT)
                    .expect("queued DDL completes")
            });
            ddl.join().expect("DDL worker");
            assert!(
                early.is_none(),
                "second writer replaced a tombstone before the first WAL commit: {index:?}"
            );
            assert!(ddl_acquired, "queued DDL caused a topology/row wait cycle");
            let expected_second = if first_fails { 1 } else { 0 };
            if first_fails {
                assert!(first_result
                    .err()
                    .expect("first WAL failure")
                    .to_string()
                    .contains("injected deferred WAL append failure"));
                assert_eq!(
                    visible_after_first.len(),
                    1,
                    "failed predecessor must leave its preimage readable while retry is pending"
                );
            } else {
                assert_eq!(first_result.expect("first durable commit").affected_rows, 1);
                assert!(
                    visible_after_first.is_empty(),
                    "acknowledged deletion reappeared while another writer was pending"
                );
            }
            assert_eq!(
                second_prepared, expected_second,
                "waited delete must recheck the latest committed row"
            );
            assert_eq!(second_result.affected_rows, expected_second);
            assert!(observe(&runtime, "SELECT id FROM cold_dml_probe WHERE id = 2").is_empty());
            assert_eq!(runtime.snapshot_manager().oldest_active_xid(), None);
        }
    }
}

#[test]
fn cold_dml_delete_captured_wal_holds_checkpoint_publication_fence() {
    let (_directory, runtime) = cold_dml_fixture(None);
    runtime
        .db()
        .store()
        .persist()
        .expect("publish fence fixture");
    install_indexed_cold(&runtime, "cold_dml_probe", 4096);
    runtime
        .db()
        .store()
        .test_require_deferred_publication_fence
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let deleted = runtime
        .with_deferred_store_wal_for_dml(true, || {
            runtime.execute_query("DELETE FROM cold_dml_probe WHERE id = 2")
        })
        .expect("captured DELETE must hold checkpoint fence at its actual WAL append");
    assert_eq!(deleted.affected_rows, 1);
}

#[test]
fn cold_dml_delete_events_abort_with_the_source() {
    for paged in [false, true] {
        for bounded in [false, true] {
            let directory = tempfile::tempdir().expect("event fixture directory");
            let options = || {
                let options = RedDBOptions::persistent(directory.path().join("models.rdb"))
                    .with_bounded_disk_residency(false)
                    .with_memory_budget(128 * 1024 * 1024);
                if paged {
                    options
                        .with_storage_profile(
                            crate::storage::profile::StorageDeployPreset::PrimaryReplicaDev
                                .selection(),
                        )
                        .expect("event profile")
                } else {
                    options
                }
            };
            let runtime = RedDBRuntime::with_options(options()).expect("event runtime");
            // This fixture owns the store-global WAL fault injector. Periodic
            // workers must not consume the one-shot failure between arming it
            // and publishing the DELETE under test.
            runtime.background_tasks.as_ref().unwrap().shutdown();
            if bounded {
                runtime
                    .execute_query("CREATE QUEUE delete_events_outbox MAX_SIZE 1")
                    .expect("bounded event outbox");
            }
            runtime.execute_query("CREATE TABLE delete_events_probe (id INT) WITH EVENTS (DELETE) TO delete_events_outbox").expect("event source");
            runtime
                .execute_query("INSERT INTO delete_events_probe (id) VALUES (1), (2), (3)")
                .expect("event source row");
            runtime.checkpoint().expect("publish event fixture");
            if paged {
                install_indexed_cold(&runtime, "delete_events_probe", 4096);
            }
            let original = observe(&runtime, "SELECT id FROM delete_events_probe");
            for cycle in 0..100 {
                runtime
                    .db()
                    .store()
                    .test_fail_deferred_wal_append
                    .store(true, std::sync::atomic::Ordering::SeqCst);
                let error = match runtime.execute_query("DELETE FROM delete_events_probe") {
                    Err(error) => error,
                    Ok(result) => panic!(
                        "real event WAL append must fail: paged={paged} bounded={bounded} cycle={cycle}: {result:?}"
                    ),
                };
                assert!(error
                    .to_string()
                    .contains("injected deferred WAL append failure"));
                runtime.invalidate_result_cache();
                assert_eq!(
                    observe(&runtime, "SELECT id FROM delete_events_probe"),
                    original
                );
                assert_eq!(
                    observe(&runtime, "QUEUE LEN delete_events_outbox")[0].get("len"),
                    Some(&Value::UnsignedInteger(0)),
                    "failed DELETE must not emit a false queued event at cycle {cycle}"
                );
                if bounded {
                    assert_eq!(
                        observe(&runtime, "QUEUE LEN delete_events_outbox_outbox_dlq")[0]
                            .get("len"),
                        Some(&Value::UnsignedInteger(0)),
                        "aborted overflow event must stay invisible at cycle {cycle}"
                    );
                }
                if cycle % 25 == 24 {
                    runtime
                        .checkpoint()
                        .expect("checkpoint failed event attempts");
                }
            }
            assert_eq!(
                runtime
                    .execute_query("DELETE FROM delete_events_probe")
                    .expect("retry real DELETE")
                    .affected_rows,
                3
            );
            assert!(observe(&runtime, "SELECT id FROM delete_events_probe").is_empty());
            let expected_messages = if bounded { 1 } else { 3 };
            assert_eq!(
                observe(&runtime, "QUEUE LEN delete_events_outbox")[0].get("len"),
                Some(&Value::UnsignedInteger(expected_messages))
            );
            if bounded {
                assert_eq!(
                    observe(&runtime, "QUEUE LEN delete_events_outbox_outbox_dlq")[0].get("len"),
                    Some(&Value::UnsignedInteger(2))
                );
            }

            let queue = runtime
                .db()
                .store()
                .get_collection("delete_events_outbox")
                .expect("outbox");
            let positions: std::collections::HashSet<_> = queue
                .query_all(|entity| !runtime.snapshot_manager().is_aborted(entity.xmin))
                .into_iter()
                .filter_map(|entity| match entity.kind {
                    EntityKind::QueueMessage { position, .. } => Some(position),
                    _ => None,
                })
                .collect();
            assert_eq!(
                positions.len(),
                usize::try_from(expected_messages).expect("small event count"),
                "pending events must retain unique queue positions"
            );
            runtime
                .checkpoint()
                .expect("checkpoint committed DELETE and outbox");
            drop(queue);
            drop(runtime);
            let reopened =
                RedDBRuntime::with_options(options()).expect("reopen real event rollback fixture");
            assert!(observe(&reopened, "SELECT id FROM delete_events_probe").is_empty());
            assert_eq!(
                observe(&reopened, "QUEUE LEN delete_events_outbox")[0].get("len"),
                Some(&Value::UnsignedInteger(expected_messages))
            );
            if bounded {
                assert_eq!(
                    observe(&reopened, "QUEUE LEN delete_events_outbox_outbox_dlq")[0].get("len"),
                    Some(&Value::UnsignedInteger(2))
                );
            }
        }
    }
}

#[test]
fn cold_dml_delete_conflicting_explicit_update_preserves_serializability() {
    use crate::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
    for index in [None, Some("HASH"), Some("BTREE")] {
        for update_commits_first in [false, true] {
            let (_directory, runtime) = cold_dml_fixture(index);
            runtime
                .db()
                .store()
                .persist()
                .expect("publish explicit writer fixture");
            install_indexed_cold(&runtime, "cold_dml_probe", 4096);
            let concurrent = runtime.clone();
            let deletion = runtime.with_deferred_store_wal_for_dml(true, || {
                let deleted = runtime.execute_query("DELETE FROM cold_dml_probe WHERE id = 2")?;
                assert_eq!(deleted.affected_rows, 1);
                let updater = std::thread::spawn(move || {
                    set_current_connection_id(873);
                    concurrent.execute_query("BEGIN").expect("concurrent BEGIN");
                    assert_eq!(
                        concurrent
                            .execute_query("UPDATE cold_dml_probe SET score = 99 WHERE id = 2")
                            .expect("concurrent constant UPDATE")
                            .affected_rows,
                        1
                    );
                    if update_commits_first {
                        concurrent
                            .execute_query("COMMIT")
                            .expect("first committed UPDATE");
                    }
                    clear_current_connection_id();
                });
                updater.join().expect("explicit UPDATE worker");
                Ok(deleted)
            });
            if update_commits_first {
                let error = deletion
                    .expect_err("DELETE must reject an UPDATE committed before its WAL append");
                assert!(
                    error.to_string().contains("serialization conflict"),
                    "{error}"
                );
                assert_eq!(
                    observe(&runtime, "SELECT score FROM cold_dml_probe WHERE id = 2")[0]
                        .get("score"),
                    Some(&Value::Integer(99))
                );
            } else {
                // A serialization failure before WAL is also a valid outcome.
                // If DELETE succeeds, no pending writer may resurrect its row.
                let acknowledged = match deletion {
                    Ok(result) => {
                        assert_eq!(result.affected_rows, 1);
                        true
                    }
                    Err(error) => {
                        assert!(
                            error.to_string().contains("serialization conflict"),
                            "{error}"
                        );
                        false
                    }
                };
                let visible_after_ack =
                    observe(&runtime, "SELECT id FROM cold_dml_probe WHERE id = 2");
                set_current_connection_id(873);
                let update_commit = runtime.execute_query("COMMIT");
                clear_current_connection_id();
                if acknowledged {
                    assert!(update_commit
                        .expect_err("later UPDATE must conflict")
                        .to_string()
                        .contains("serialization conflict"));
                    assert!(visible_after_ack.is_empty(), "acknowledged DELETE reappeared while explicit UPDATE was pending: {index:?}");
                    assert!(
                        observe(&runtime, "SELECT id FROM cold_dml_probe WHERE id = 2").is_empty()
                    );
                } else {
                    update_commit.expect("UPDATE survives rejected DELETE");
                    assert_eq!(
                        observe(&runtime, "SELECT score FROM cold_dml_probe WHERE id = 2")[0]
                            .get("score"),
                        Some(&Value::Integer(99))
                    );
                }
            }
            assert_eq!(runtime.snapshot_manager().oldest_active_xid(), None);
        }
    }
}

#[test]
fn cold_dml_delete_callback_error_does_not_publish_a_partial_statement() {
    let (_directory, runtime) = cold_dml_fixture(None);
    runtime
        .db()
        .store()
        .persist()
        .expect("publish callback fixture");
    install_indexed_cold(&runtime, "cold_dml_probe", 4096);
    let original = observe(&runtime, "SELECT id FROM cold_dml_probe ORDER BY id");
    let result: crate::api::RedDBResult<()> = runtime.with_deferred_store_wal_for_dml(true, || {
        let deleted = runtime.execute_query("DELETE FROM cold_dml_probe WHERE id = 2")?;
        assert_eq!(deleted.affected_rows, 1);
        Err(RedDBError::Query(
            "injected DELETE event callback failure".into(),
        ))
    });
    assert!(result
        .expect_err("callback fails")
        .to_string()
        .contains("injected DELETE event callback failure"));
    assert_eq!(
        observe(&runtime, "SELECT id FROM cold_dml_probe ORDER BY id"),
        original,
        "a failed captured statement must restore its preimages"
    );
    assert_eq!(runtime.snapshot_manager().oldest_active_xid(), None);
}

#[test]
fn cold_queue_position_reads_fail_before_enqueue_and_retry_preserves_order() {
    let (_directory, runtime) = runtime();
    runtime
        .execute_query("CREATE QUEUE cold_position_probe")
        .expect("queue");
    for payload in [Value::text("first"), Value::text("x".repeat(32 * 1024))] {
        runtime
            .enqueue_event_payload("cold_position_probe", payload)
            .expect("seed queue");
    }
    let manager = runtime
        .db()
        .store()
        .get_collection("cold_position_probe")
        .expect("queue manager");
    let expected_max = manager
        .query_all(|_| true)
        .into_iter()
        .filter_map(|entity| match entity.kind {
            EntityKind::QueueMessage { position, .. } => Some(position),
            _ => None,
        })
        .max()
        .expect("queue tail");
    runtime
        .db()
        .store()
        .persist()
        .expect("publish queue positions");
    install_indexed_cold(&runtime, "cold_position_probe", 4096);
    // The positions are known from the pushes above: make the next push read them.
    runtime
        .queue_hot_index()
        .invalidate_messages("cold_position_probe");
    assert!(
        runtime
            .enqueue_event_payload("cold_position_probe", Value::text("must not publish"))
            .is_err(),
        "unreadable queue positions must not become a successful empty queue"
    );
    assert_eq!(
        manager.count(),
        2,
        "failed position scan inserted a message"
    );
    // The record envelope and decoded payload both consume the retry allowance.
    install_indexed_cold(&runtime, "cold_position_probe", 128 * 1024);
    let id = runtime
        .enqueue_event_payload("cold_position_probe", Value::text("retry"))
        .expect("retry queue position scan");
    let inserted = manager
        .try_get(id, 4096)
        .expect("read appended position")
        .expect("inserted message");
    assert!(
        matches!(inserted.kind, EntityKind::QueueMessage { position, .. } if position == expected_max + 1)
    );
}

#[test]
fn cold_queue_group_and_wait_cap_survive_checkpoint() {
    let directory = tempfile::tempdir().expect("cold queue fixture");
    let runtime = RedDBRuntime::with_options(
        RedDBOptions::persistent(directory.path().join("queue.rdb"))
            .with_memory_budget(32 * 1024 * 1024)
            .with_bounded_disk_residency(true),
    )
    .expect("runtime");
    runtime
        .execute_query("CREATE QUEUE cold_queue_metadata")
        .expect("queue");
    runtime
        .execute_query("QUEUE GROUP CREATE cold_queue_metadata workers")
        .expect("consumer group");
    runtime
        .execute_query("SET CONFIG queue.max_wait_ms = 1")
        .expect("queue wait cap");
    runtime.checkpoint().expect("publish queue metadata");

    let error = runtime
        .execute_query(
            "QUEUE READ cold_queue_metadata GROUP workers CONSUMER probe COUNT 1 WAIT 5ms",
        )
        .expect_err("persisted wait cap rejects an oversized wait");
    assert!(error.to_string().contains("server cap"), "{error}");
    assert!(error.to_string().contains("= 1ms"), "{error}");

    let read = runtime
        .execute_query(
            "QUEUE READ cold_queue_metadata GROUP workers CONSUMER probe COUNT 1 WAIT 1ms",
        )
        .expect("persisted consumer group remains readable");
    assert!(read.result.records.is_empty());
}

#[test]
fn cold_queue_projection_reads_backing_and_propagates_read_limits() {
    let (_directory, runtime) = runtime();
    runtime
        .execute_query("CREATE QUEUE cold_projection")
        .expect("queue");
    for payload in [Value::text("first"), Value::text("x".repeat(32 * 1024))] {
        runtime
            .enqueue_event_payload("cold_projection", payload)
            .expect("seed");
    }
    runtime.db().store().persist().expect("checkpoint");
    install_indexed_cold(&runtime, "cold_projection", 4096);
    assert!(
        runtime
            .execute_query("SELECT payload FROM QUEUE cold_projection LIMIT 10")
            .is_err(),
        "an unreadable cold message must not become an empty or partial result"
    );
    install_indexed_cold(&runtime, "cold_projection", 128 * 1024);
    let result = runtime
        .execute_query("SELECT payload FROM QUEUE cold_projection LIMIT 10")
        .expect("retry");
    assert_eq!(result.result.records.len(), 2);
    assert_eq!(
        result.result.records[0].get("payload"),
        Some(&Value::text("first"))
    );
    assert_eq!(
        result.result.records[1].get("payload"),
        Some(&Value::text("x".repeat(32 * 1024)))
    );
}
