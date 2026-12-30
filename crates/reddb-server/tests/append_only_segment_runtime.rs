#[path = "support/runtime_ext.rs"]
mod runtime_ext;
use reddb_file::OperationalManifest;
use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;
use runtime_ext::RuntimeTestExt;

#[test]
fn append_only_checkpoints_keep_rows_inside_the_database() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("append_only.rdb");
    {
        let runtime = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).unwrap();
        runtime.exec("CREATE TABLE events (id INT, msg TEXT) APPEND ONLY");
        runtime.exec("INSERT INTO events (id, msg) VALUES (1, 'a'), (2, 'b')");
        runtime.flush().unwrap();
    }
    for expected in [2, 3] {
        let runtime = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).unwrap();
        assert_eq!(
            runtime.exec("SELECT id FROM events").result.records.len(),
            expected
        );
        assert!(runtime.execute_query("DELETE FROM events").is_err());
        assert!(runtime
            .execute_query("UPDATE events SET msg = 'denied'")
            .is_err());
        if expected == 2 {
            runtime.exec("INSERT INTO events (id, msg) VALUES (3, 'c')");
        }
        runtime.flush().unwrap();
        let manifest = OperationalManifest::for_db_path(&path);
        assert!(!manifest.current_manifest_path_for_test().exists());
        assert!(manifest.append_only_segments_for_test().unwrap().is_empty());
    }
}

#[test]
fn append_only_retention_deletes_expired_rows_without_external_segments() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("retention.rdb");
    let runtime = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).unwrap();
    runtime.exec("CREATE TABLE events (id INT, msg TEXT, ts TIMESTAMP) APPEND ONLY");
    runtime.exec("INSERT INTO events (id, msg, ts) VALUES (1, 'expired', 1)");
    runtime.flush().unwrap();
    runtime.exec("ALTER COLLECTION events SET RETENTION 1 d");
    let live_ts = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis();
    runtime.exec(&format!(
        "INSERT INTO events (id, msg, ts) VALUES (2, 'live', {live_ts})"
    ));
    runtime.flush().expect("live row checkpoint");
    let live_ids = |rt: &RedDBRuntime| {
        let mut ids = Vec::new();
        rt.db()
            .store()
            .get_collection("events")
            .unwrap()
            .try_scan_for_each(None, usize::MAX, |entity| {
                ids.push(
                    entity
                        .data
                        .as_row()
                        .unwrap()
                        .get_field("id")
                        .unwrap()
                        .clone(),
                );
                true
            })
            .unwrap();
        ids
    };
    for _ in 0..100 {
        runtime.sweep_retention_tick(1000);
        if live_ids(&runtime) == [Value::Integer(2)] {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    assert_eq!(live_ids(&runtime), [Value::Integer(2)]);
    assert!(runtime.execute_query("DELETE FROM events").is_err());
    let result = runtime.exec("SELECT rows_swept_total, segments_retired_total, expired_row_count_estimate FROM red.retention WHERE name = 'events'");
    let row = &result.result.records[0];
    assert_eq!(
        row.get("rows_swept_total"),
        Some(&Value::UnsignedInteger(1))
    );
    assert_eq!(
        row.get("expired_row_count_estimate"),
        Some(&Value::UnsignedInteger(0))
    );
    assert_eq!(
        row.get("segments_retired_total"),
        Some(&Value::UnsignedInteger(0))
    );
    runtime.flush().unwrap();
    drop(runtime);
    let cold = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).unwrap();
    assert_eq!(live_ids(&cold), [Value::Integer(2)]);
    assert_eq!(
        cold.exec("SELECT id FROM events").result.records[0].get("id"),
        Some(&Value::Integer(2))
    );
    assert!(!OperationalManifest::for_db_path(&path)
        .current_manifest_path_for_test()
        .exists());
}
