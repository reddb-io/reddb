use std::fs;
use std::path::Path;

use reddb_file::EmbeddedRdbArtifact;
use reddb_server::storage::{EntityId, UnifiedStore, UnifiedStoreConfig};
use reddb_server::{RedDBOptions, RedDBRuntime, RuntimeQueryResult};
use reddb_types::Value;

fn temp_dir(label: &str) -> tempfile::TempDir {
    tempfile::Builder::new()
        .prefix(&format!("reddb-test-embedded-rdb-{label}-"))
        .tempdir()
        .expect("temp dir")
}

fn open(path: &Path) -> RedDBRuntime {
    RedDBRuntime::with_options(RedDBOptions::persistent(path)).expect("open runtime")
}

fn exec(rt: &RedDBRuntime, sql: &str) -> RuntimeQueryResult {
    rt.execute_query(sql).expect(sql)
}

fn seed_two_events(path: &Path) {
    let rt = open(path);
    exec(&rt, "CREATE TABLE events (id INT)");
    exec(&rt, "INSERT INTO events (id) VALUES (1),(2)");
    rt.flush().unwrap();
}

fn count_n(rt: &RedDBRuntime, sql: &str) -> Value {
    exec(rt, sql).result.records[0].get("n").unwrap().clone()
}

fn artifact_names(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().to_string())
        .collect();
    names.sort();
    names
}

fn data_artifact_names(dir: &Path) -> Vec<String> {
    let lock = reddb_file::embedded_writer_lock_path(&dir.join("data.rdb"))
        .file_name()
        .unwrap()
        .to_string_lossy()
        .to_string();
    artifact_names(dir)
        .into_iter()
        .filter(|n| *n != lock)
        .collect()
}

#[test]
fn embedded_runtime_persists_table_data_inside_single_rdb_file() {
    let dir = temp_dir("runtime_single_file");
    let path = dir.path().join("data.rdb");
    {
        let rt = open(&path);
        exec(&rt, "CREATE TABLE users (id INT, name TEXT)");
        exec(
            &rt,
            "INSERT INTO users (id, name) VALUES (1, 'ada'), (2, 'linus')",
        );
        rt.flush().unwrap();
    }
    assert_eq!(artifact_names(dir.path()), vec!["data.rdb"]);
    let artifact = EmbeddedRdbArtifact::open(&path).unwrap();
    assert!(artifact.manifest.snapshot_bytes > 0);
    assert!(EmbeddedRdbArtifact::read_snapshot(&artifact)
        .unwrap()
        .is_some());
    {
        let rt = open(&path);
        assert_eq!(exec(&rt, "SELECT * FROM users").result.records.len(), 2);
        rt.flush().unwrap();
    }
    assert_eq!(artifact_names(dir.path()), vec!["data.rdb"]);
}

#[test]
fn embedded_runtime_replays_internal_wal_without_flush_or_drop() {
    if let Ok(path) = std::env::var("REDDB_EMBEDDED_RDB_WAL_CHILD_PATH") {
        let rt = open(Path::new(&path));
        exec(&rt, "CREATE TABLE events (id INT, body TEXT)");
        exec(
            &rt,
            "INSERT INTO events (id, body) VALUES (1, 'boot'), (2, 'commit')",
        );
        std::process::exit(0);
    }
    let dir = temp_dir("internal_wal_replay");
    let path = dir.path().join("data.rdb");
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "embedded_runtime_replays_internal_wal_without_flush_or_drop",
            "--nocapture",
        ])
        .env("REDDB_EMBEDDED_RDB_WAL_CHILD_PATH", &path)
        .env("REDDB_RUNTIME_RESULT_CACHE_ENABLED", "false")
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "stdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(data_artifact_names(dir.path()), vec!["data.rdb"]);
    let artifact = EmbeddedRdbArtifact::open(&path).unwrap();
    assert_eq!(artifact.manifest.snapshot_bytes, 0);
    assert!(artifact.manifest.wal_recovery_boundary > artifact.manifest.wal_region_offset);

    let rt = open(&path);
    assert_eq!(exec(&rt, "SELECT * FROM events").result.records.len(), 2);
    rt.flush().unwrap();
    let checkpointed = EmbeddedRdbArtifact::open(&path).unwrap();
    assert_eq!(checkpointed.manifest.wal_live_bytes, 0);
    assert!(checkpointed.manifest.snapshot_bytes > 0);
    assert_eq!(data_artifact_names(dir.path()), vec!["data.rdb"]);
    drop(rt);
    #[cfg(unix)]
    assert_eq!(artifact_names(dir.path()), vec!["data.rdb"]);
}

#[test]
fn embedded_runtime_checkpoints_expands_and_retries_when_internal_wal_fills() {
    let dir = temp_dir("internal_wal_expand");
    let path = dir.path().join("data.rdb");
    EmbeddedRdbArtifact::create(&path).unwrap();
    let store =
        UnifiedStore::with_config(UnifiedStoreConfig::default().with_embedded_wal_path(&path));
    store.create_collection("blobs").unwrap();
    let mut seed = 0xD00D_F00D_CAFE_BABEu64;
    let body: Vec<u8> = (0..100_000)
        .map(|_| {
            seed ^= seed << 7;
            seed ^= seed >> 9;
            seed ^= seed << 8;
            (seed & 0xFF) as u8
        })
        .collect();
    store
        .insert_auto(
            "blobs",
            reddb_server::storage::UnifiedEntity::table_row(
                EntityId::new(1),
                "blobs",
                1,
                vec![Value::Blob(body)],
            ),
        )
        .unwrap();
    assert_eq!(artifact_names(dir.path()), vec!["data.rdb"]);
    let artifact = EmbeddedRdbArtifact::open(&path).unwrap();
    assert!(artifact.manifest.snapshot_bytes > 0);
    assert!(artifact.manifest.wal_region_bytes > 64 * 1024);
    assert!(artifact.manifest.wal_recovery_boundary > artifact.manifest.wal_region_offset);
    assert!(!EmbeddedRdbArtifact::read_wal_payloads(&artifact)
        .unwrap()
        .is_empty());
}

#[test]
fn a_second_writer_process_cannot_open_an_open_embedded_store() {
    if let Ok(path) = std::env::var("REDDB_EMBEDDED_RDB_SECOND_WRITER_PATH") {
        match RedDBRuntime::with_options(RedDBOptions::persistent(path)) {
            Ok(_) => std::process::exit(0),
            Err(err) => {
                eprintln!("second writer refused: {err}");
                std::process::exit(3);
            }
        }
    }
    let dir = temp_dir("second_writer");
    let path = dir.path().join("data.rdb");
    let run_second = || {
        std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "a_second_writer_process_cannot_open_an_open_embedded_store",
                "--nocapture",
            ])
            .env("REDDB_EMBEDDED_RDB_SECOND_WRITER_PATH", &path)
            .output()
            .unwrap()
    };
    {
        let rt = open(&path);
        exec(&rt, "CREATE TABLE t (id INT)");
        exec(&rt, "INSERT INTO t (id) VALUES (1)");
        let out = run_second();
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.code(), Some(3), "stderr:\n{stderr}");
        assert!(
            stderr.contains("already open for writing"),
            "stderr:\n{stderr}"
        );
        exec(&rt, "INSERT INTO t (id) VALUES (2)");
    }
    #[cfg(unix)]
    assert_eq!(artifact_names(dir.path()), vec!["data.rdb"]);
    let out = run_second();
    assert!(
        out.status.success(),
        "stderr:\n{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(
        exec(&open(&path), "SELECT * FROM t").result.records.len(),
        2
    );
}

#[test]
fn reopening_an_embedded_store_does_not_grow_its_config() {
    let dir = temp_dir("config_reopen");
    let path = dir.path().join("data.rdb");
    let config_rows = |rt: &RedDBRuntime| {
        rt.db()
            .store()
            .get_collection("red.config")
            .map(|m| m.query_all(|_| true).len())
            .unwrap_or(0)
    };
    let baseline = {
        let rt = open(&path);
        exec(&rt, "CREATE TABLE t (id INT)");
        config_rows(&rt)
    };
    for _ in 0..3 {
        assert_eq!(config_rows(&open(&path)), baseline);
    }
}

#[test]
fn clean_embedded_reopen_preserves_the_published_snapshot() {
    let dir = temp_dir("clean_snapshot");
    let path = dir.path().join("data.rdb");
    {
        let rt = open(&path);
        for sql in [
            "CREATE TABLE events (id INT, label TEXT)",
            "CREATE TABLE notes (id INT)",
            "INSERT INTO events (id,label) VALUES (9,'nine'),(1,'one'),(5,'five')",
            "INSERT INTO notes (id) VALUES (3),(2)",
        ] {
            exec(&rt, sql);
        }
        rt.flush().unwrap();
    }
    let published = || {
        let a = EmbeddedRdbArtifact::open_strict_manifest(&path).unwrap();
        (
            a.selected_superblock.generation,
            a.manifest.snapshot_offset,
            a.manifest.snapshot_bytes,
            a.manifest.wal_live_bytes,
            path.metadata().unwrap().len(),
        )
    };
    let initial = published();
    let read_only = || {
        RedDBRuntime::with_options(RedDBOptions::persistent(&path).with_read_only(true)).unwrap()
    };
    for _ in 0..3 {
        let rt = read_only();
        assert_eq!(exec(&rt, "SELECT id FROM events").result.records.len(), 3);
        rt.flush().unwrap();
        drop(rt);
        assert_eq!(published(), initial);
    }
    {
        let rt = open(&path);
        exec(&rt, "UPDATE events SET label='FIVE' WHERE id=5");
        rt.flush().unwrap();
        let written = published();
        assert!(written.0 > initial.0 && written.3 == 0);
        rt.flush().unwrap();
        assert_eq!(published(), written);
        drop(rt);
        assert_eq!(published(), written);
    }
    assert_eq!(
        exec(&read_only(), "SELECT label FROM events WHERE id=5")
            .result
            .records[0]
            .get("label"),
        Some(&Value::text("FIVE"))
    );
}

#[test]
fn first_count_reuses_the_validated_embedded_snapshot() {
    let dir = temp_dir("first_count_snapshot");
    let path = dir.path().join("data.rdb");
    seed_two_events(&path);
    let snapshot = || {
        let a = EmbeddedRdbArtifact::open_strict_manifest(&path).unwrap();
        (
            a.manifest.snapshot_offset,
            a.manifest.snapshot_bytes,
            path.metadata().unwrap().len(),
        )
    };
    let initial = snapshot();
    let q = "SELECT COUNT(*) AS n FROM events WHERE id > 0";
    {
        let rt = open(&path);
        assert_eq!(count_n(&rt, q), Value::Integer(2));
        assert_eq!(snapshot(), initial);
        assert_eq!(count_n(&rt, q), Value::Integer(2));
        exec(&rt, "DELETE FROM events WHERE id = 1");
        assert_eq!(count_n(&rt, q), Value::Integer(1));
    }
    assert_eq!(count_n(&open(&path), q), Value::Integer(1));
}

#[test]
fn interrupted_first_count_preserves_committed_rows() {
    const CHILD_PATH: &str = "REDDB_FIRST_COUNT_CHILD_PATH";
    const CRASH_POINT: &str = "REDDB_FIRST_COUNT_CRASH_POINT";
    let q = "SELECT COUNT(*) AS n FROM events WHERE id > 0";
    if let Some(path) = std::env::var_os(CHILD_PATH) {
        let rt = open(Path::new(&path));
        std::env::set_var(
            "REDDB_EMBEDDED_RDB_CRASH_AT",
            std::env::var(CRASH_POINT).unwrap(),
        );
        exec(&rt, q);
        panic!("first cache activation missed the injected crash");
    }
    let dir = temp_dir("interrupted_first_count");
    let seed = dir.path().join("seed.rdb");
    seed_two_events(&seed);
    for point in [
        "wal_after_frame_write",
        "wal_after_frame_sync",
        "wal_after_superblock_write",
    ] {
        let path = dir.path().join(format!("{point}.rdb"));
        fs::copy(&seed, &path).unwrap();
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "interrupted_first_count_preserves_committed_rows",
            ])
            .env(CHILD_PATH, &path)
            .env(CRASH_POINT, point)
            // The embedded writer caches opt-in on first use, before the child arms a point.
            .env("REDDB_EMBEDDED_RDB_CRASH_AT", "disarmed")
            .status()
            .unwrap();
        assert_eq!(status.code(), Some(173), "{point}");
        let rt = open(&path);
        assert_eq!(count_n(&rt, q), Value::Integer(2), "{point}");
        exec(&rt, "INSERT INTO events (id) VALUES (3)");
        assert_eq!(count_n(&rt, q), Value::Integer(3), "{point}");
    }
}

#[test]
fn collection_count_reads_no_data_after_reopen() {
    use reddb_engine::storage::scan_metrics;
    let dir = temp_dir("count_projection");
    let path = dir.path().join("counts.rdb");
    {
        let rt = open(&path);
        for sql in [
            "CREATE TABLE events (id INT)",
            "BEGIN",
            "INSERT INTO events (id) VALUES (1),(2),(3)",
            "COMMIT",
        ] {
            exec(&rt, sql);
        }
        rt.flush().unwrap();
    }
    let rt = open(&path);
    let generation = || {
        EmbeddedRdbArtifact::open_strict_manifest(&path)
            .unwrap()
            .selected_superblock
            .generation
    };
    let before = generation();
    let hits = rt.result_cache_metrics().0;
    let (result, metrics) = scan_metrics::capture(|| exec(&rt, "SELECT COUNT(*) AS n FROM events"));
    assert_eq!(result.result.records[0].get("n"), Some(&Value::Integer(3)));
    assert_eq!(rt.result_cache_metrics().0, hits);
    assert_eq!(generation(), before);
    assert_eq!(
        (metrics.logical_page_reads, metrics.file_page_reads),
        (0, 0)
    );
    let scan = metrics.count_scan.expect("observed count");
    assert_eq!((scan.resident, scan.decoded, scan.matched), (0, 0, 3));
}

#[test]
fn collection_count_follows_transaction_visibility() {
    use reddb_server::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
    let dir = temp_dir("transaction_count");
    let rt = open(&dir.path().join("counts.rdb"));
    exec(&rt, "SET CONFIG runtime.result_cache.enabled = false");
    exec(&rt, "CREATE TABLE events (id INT)");
    let check = |expected: i64| {
        assert_eq!(
            count_n(&rt, "SELECT COUNT(*) AS n FROM events"),
            Value::Integer(expected)
        );
        assert_eq!(
            exec(&rt, "SELECT id FROM events").result.records.len(),
            expected as usize
        );
    };
    set_current_connection_id(5011);
    check(0);
    exec(&rt, "INSERT INTO events (id) VALUES (1),(2)");
    exec(&rt, "BEGIN");
    exec(&rt, "INSERT INTO events (id) VALUES (3)");
    check(3);
    set_current_connection_id(5012);
    check(2);
    set_current_connection_id(5011);
    exec(&rt, "ROLLBACK");
    check(2);
    exec(&rt, "BEGIN");
    exec(&rt, "DELETE FROM events WHERE id = 1");
    check(1);
    set_current_connection_id(5012);
    check(2);
    set_current_connection_id(5011);
    exec(&rt, "SAVEPOINT keep_delete");
    exec(&rt, "INSERT INTO events (id) VALUES (4)");
    exec(&rt, "ROLLBACK TO SAVEPOINT keep_delete");
    check(1);
    exec(&rt, "COMMIT");
    set_current_connection_id(5012);
    check(1);
    clear_current_connection_id();
}

#[test]
fn collection_count_recovers_at_wal_publication() {
    const CHILD: &str = "REDDB_COUNT_COMMIT_FILE";
    const POINT: &str = "REDDB_COUNT_COMMIT_POINT";
    if let Some(path) = std::env::var_os(CHILD) {
        let rt = open(Path::new(&path));
        let point = std::env::var(POINT).unwrap();
        let txn = matches!(point.as_str(), "before_commit" | "after_commit");
        if txn {
            exec(&rt, "BEGIN");
        } else if point != "acknowledged" {
            std::env::set_var("REDDB_EMBEDDED_RDB_CRASH_AT", &point);
        }
        exec(&rt, "INSERT INTO events (id) VALUES (3),(4)");
        if point == "after_commit" {
            exec(&rt, "COMMIT");
        }
        assert!(txn || point == "acknowledged", "missed fault");
        std::process::exit(174);
    }
    let dir = temp_dir("count_commit");
    let seed = dir.path().join("seed.rdb");
    seed_two_events(&seed);
    for (point, expected) in [
        ("wal_after_frame_sync", 2),
        ("wal_after_superblock_write", 4),
        ("acknowledged", 4),
        ("before_commit", 2),
        ("after_commit", 4),
    ] {
        let path = dir.path().join(format!("{point}.rdb"));
        fs::copy(&seed, &path).unwrap();
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "collection_count_recovers_at_wal_publication"])
            .env(CHILD, &path)
            .env(POINT, point)
            // The embedded writer caches opt-in on first use, before the child arms a point.
            .env("REDDB_EMBEDDED_RDB_CRASH_AT", "disarmed")
            .status()
            .unwrap();
        assert_eq!(
            status.code(),
            Some(if point.starts_with("wal_") { 173 } else { 174 }),
            "{point}"
        );
        let rt = open(&path);
        let rows = exec(&rt, "SELECT id FROM events ORDER BY id");
        assert_eq!(rows.result.records.len(), expected, "{point}");
        for (idx, row) in rows.result.records.iter().enumerate() {
            assert_eq!(
                row.get("id"),
                Some(&Value::Integer(idx as i64 + 1)),
                "{point}"
            );
        }
        assert_eq!(
            count_n(&rt, "SELECT COUNT(*) AS n FROM events"),
            Value::Integer(expected as i64),
            "{point}"
        );
    }
}
