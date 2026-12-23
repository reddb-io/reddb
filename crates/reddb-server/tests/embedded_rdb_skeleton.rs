use std::fs;
use std::path::Path;

use reddb_file::EmbeddedRdbArtifact;
use reddb_server::storage::{EntityId, StorageDeployPreset, UnifiedStore, UnifiedStoreConfig};
use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

/// Auto-cleaning temp dir: the returned [`tempfile::TempDir`] guard removes the
/// directory and the `.rdb` artifact (incl. internal WAL) on drop, including on
/// panic. The caller keeps the binding alive and reads paths via `dir.path()`.
fn temp_dir(label: &str) -> tempfile::TempDir {
    tempfile::Builder::new()
        .prefix(&format!("reddb-test-embedded-rdb-{label}-"))
        .tempdir()
        .expect("temp dir")
}

fn artifact_names(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().to_string())
        .collect();
    names.sort();
    names
}

/// Artifact names without the writer lock file, which exists only while a
/// writer holds the store open or after one exited without closing.
fn data_artifact_names(dir: &Path) -> Vec<String> {
    let lock = reddb_file::embedded_writer_lock_path(&dir.join("data.rdb"));
    let lock = lock.file_name().unwrap().to_string_lossy().to_string();
    artifact_names(dir)
        .into_iter()
        .filter(|name| *name != lock)
        .collect()
}

#[test]
fn embedded_runtime_persists_table_data_inside_single_rdb_file() {
    let dir = temp_dir("runtime_single_file");
    let path = dir.path().join("data.rdb");

    {
        let rt = RedDBRuntime::with_options(
            RedDBOptions::persistent(&path).with_bounded_disk_residency(false),
        )
        .expect("open runtime");
        rt.execute_query("CREATE TABLE users (id INT, name TEXT)")
            .expect("create table");
        rt.execute_query("INSERT INTO users (id, name) VALUES (1, 'ada'), (2, 'linus')")
            .expect("insert rows");
        rt.flush().expect("flush embedded artifact");
    }

    assert_eq!(artifact_names(dir.path()), vec!["data.rdb"]);
    let artifact = EmbeddedRdbArtifact::open(&path).expect("open embedded artifact");
    assert_eq!(artifact.manifest.snapshot_bytes > 0, true);
    assert!(EmbeddedRdbArtifact::read_snapshot(&artifact)
        .expect("read snapshot")
        .is_some());

    {
        let rt =
            RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("reopen runtime");
        let rows = rt
            .execute_query("SELECT * FROM users")
            .expect("select rows");
        assert_eq!(rows.result.records.len(), 2);
        rt.flush().expect("flush reopened artifact");
    }

    assert_eq!(artifact_names(dir.path()), vec!["data.rdb"]);
}

#[test]
fn embedded_runtime_replays_internal_wal_without_flush_or_drop() {
    if let Ok(path) = std::env::var("REDDB_EMBEDDED_RDB_WAL_CHILD_PATH") {
        let rt = RedDBRuntime::with_options(
            RedDBOptions::persistent(path).with_bounded_disk_residency(false),
        )
        .expect("child opens runtime");
        rt.execute_query("CREATE TABLE events (id INT, body TEXT)")
            .expect("child creates table");
        rt.execute_query("INSERT INTO events (id, body) VALUES (1, 'boot'), (2, 'commit')")
            .expect("child inserts rows");
        std::process::exit(0);
    }

    let dir = temp_dir("internal_wal_replay");
    let path = dir.path().join("data.rdb");
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .arg("--exact")
        .arg("embedded_runtime_replays_internal_wal_without_flush_or_drop")
        .arg("--nocapture")
        .env("REDDB_EMBEDDED_RDB_WAL_CHILD_PATH", &path)
        .env("REDDB_RUNTIME_RESULT_CACHE_ENABLED", "false")
        .output()
        .expect("run child test process");
    assert!(
        output.status.success(),
        "child failed\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );

    // The child exited without closing, so its writer lock file may remain;
    // the OS released the lock itself. Everything durable is in `data.rdb`.
    assert_eq!(data_artifact_names(dir.path()), vec!["data.rdb"]);
    let artifact = EmbeddedRdbArtifact::open(&path).expect("open embedded artifact");
    // Fresh stores persist the empty native image to pin the WAL codec.
    // The table and both rows must still come exclusively from replay.
    let empty = reddb_engine::storage::resident_store::ResidentStore::new().snapshot_bytes(
        &Default::default(),
        &Default::default(),
        || {},
    );
    assert_eq!(
        EmbeddedRdbArtifact::read_snapshot(&artifact).unwrap(),
        Some(empty)
    );
    assert!(artifact.manifest.wal_live_bytes > 0);
    assert!(
        artifact.manifest.wal_recovery_boundary > artifact.manifest.wal_region_offset,
        "expected committed frames in internal wal"
    );

    let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("reopen runtime");
    let check_rows = |rt: &RedDBRuntime| {
        let rows = rt
            .execute_query("SELECT id, body FROM events ORDER BY id")
            .expect("select replayed rows");
        assert_eq!(rows.result.records.len(), 2);
        for (row, (id, body)) in rows.result.records.iter().zip([(1, "boot"), (2, "commit")]) {
            assert_eq!(row.get("id"), Some(&Value::Integer(id)));
            assert_eq!(row.get("body"), Some(&Value::text(body)));
        }
    };
    check_rows(&rt);
    rt.flush().expect("checkpoint replayed state");

    let checkpointed = EmbeddedRdbArtifact::open(&path).expect("open checkpointed artifact");
    assert_eq!(checkpointed.manifest.wal_live_bytes, 0);
    assert!(checkpointed.manifest.snapshot_bytes > artifact.manifest.snapshot_bytes);
    assert_eq!(data_artifact_names(dir.path()), vec!["data.rdb"]);
    drop(rt);
    #[cfg(unix)]
    assert_eq!(
        artifact_names(dir.path()),
        vec!["data.rdb"],
        "a clean close after a crash removes the stale writer lock file"
    );
    let reopened = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).unwrap();
    check_rows(&reopened);
}

#[test]
fn embedded_runtime_checkpoints_expands_and_retries_when_internal_wal_fills() {
    let dir = temp_dir("internal_wal_expand");
    let path = dir.path().join("data.rdb");

    EmbeddedRdbArtifact::create(&path).expect("create embedded artifact");
    let store =
        UnifiedStore::with_config(UnifiedStoreConfig::default().with_embedded_wal_path(&path));
    store.create_collection("blobs").expect("create collection");
    let mut seed = 0xD00D_F00D_CAFE_BABEu64;
    let body: Vec<u8> = (0..100_000)
        .map(|_| {
            seed ^= seed << 7;
            seed ^= seed >> 9;
            seed ^= seed << 8;
            (seed & 0xFF) as u8
        })
        .collect();
    let entity = reddb_server::storage::UnifiedEntity::table_row(
        EntityId::new(1),
        "blobs",
        1,
        vec![Value::Blob(body)],
    );
    store
        .insert_auto("blobs", entity)
        .expect("insert large row");

    assert_eq!(artifact_names(dir.path()), vec!["data.rdb"]);
    let artifact = EmbeddedRdbArtifact::open(&path).expect("open embedded artifact");
    assert!(artifact.manifest.snapshot_bytes > 0);
    assert!(artifact.manifest.wal_region_bytes > 64 * 1024);
    assert!(
        artifact.manifest.wal_recovery_boundary > artifact.manifest.wal_region_offset,
        "expected retried frame after checkpoint"
    );

    let frames = EmbeddedRdbArtifact::read_wal_payloads(&artifact).expect("read wal payloads");
    assert!(!frames.is_empty(), "expected retried wal frame");
}

/// Two writer processes on one embedded store each checkpointed their own
/// in-memory image on close, so the last one to close silently discarded the
/// other's acknowledged commits. The second writer must be refused at open.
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
    let run_second_writer = || {
        std::process::Command::new(std::env::current_exe().unwrap())
            .arg("--exact")
            .arg("a_second_writer_process_cannot_open_an_open_embedded_store")
            .arg("--nocapture")
            .env("REDDB_EMBEDDED_RDB_SECOND_WRITER_PATH", &path)
            .output()
            .expect("run second writer process")
    };

    {
        let rt = RedDBRuntime::with_options(
            RedDBOptions::persistent(&path).with_bounded_disk_residency(false),
        )
        .expect("open runtime");
        rt.execute_query("CREATE TABLE t (id INT)")
            .expect("create table");
        rt.execute_query("INSERT INTO t (id) VALUES (1)")
            .expect("insert row");

        let output = run_second_writer();
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(output.status.code(), Some(3), "stderr:\n{stderr}");
        assert!(
            stderr.contains("already open for writing"),
            "stderr:\n{stderr}"
        );

        rt.execute_query("INSERT INTO t (id) VALUES (2)")
            .expect("first writer keeps writing");
    }

    #[cfg(unix)]
    assert_eq!(artifact_names(dir.path()), vec!["data.rdb"]);
    let output = run_second_writer();
    assert!(
        output.status.success(),
        "a closed store opens again\nstderr:\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("reopen runtime");
    let rows = rt.execute_query("SELECT * FROM t").expect("select rows");
    assert_eq!(rows.result.records.len(), 2);
}

/// Boot re-seeds `system.*` and other config keys. `red.config` used to
/// append a row per write, so every open added ~22 rows (~2 KB) to the
/// snapshot even when nothing else changed.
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
        let rt = RedDBRuntime::with_options(
            RedDBOptions::persistent(&path).with_bounded_disk_residency(false),
        )
        .expect("open runtime");
        rt.execute_query("CREATE TABLE t (id INT)")
            .expect("create table");
        config_rows(&rt)
    };
    for _ in 0..3 {
        let rt =
            RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("reopen runtime");
        assert_eq!(config_rows(&rt), baseline);
    }
}

#[test]
fn clean_embedded_reopen_preserves_the_published_snapshot() {
    let directory = temp_dir("clean_snapshot");
    let path = directory.path().join("data.rdb");
    let open = || {
        RedDBRuntime::with_options(
            RedDBOptions::persistent(&path).with_bounded_disk_residency(false),
        )
        .unwrap()
    };
    {
        let rt = open();
        for sql in [
            "CREATE TABLE events (id INT, label TEXT)",
            "CREATE TABLE notes (id INT)",
            "INSERT INTO events (id,label) VALUES (9,'nine'),(1,'one'),(5,'five')",
            "INSERT INTO notes (id) VALUES (3),(2)",
        ] {
            rt.execute_query(sql).unwrap();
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
        assert_eq!(
            rt.execute_query("SELECT id FROM events")
                .unwrap()
                .result
                .records
                .len(),
            3
        );
        rt.flush().unwrap();
        drop(rt);
        assert_eq!(published(), initial);
    }
    {
        let rt = open();
        rt.execute_query("UPDATE events SET label='FIVE' WHERE id=5")
            .unwrap();
        rt.flush().unwrap();
        let written = published();
        assert!(written.0 > initial.0);
        assert_eq!(written.3, 0);
        rt.flush().unwrap();
        assert_eq!(published(), written);
        drop(rt);
        assert_eq!(published(), written);
    }
    let rt = read_only();
    let result = rt
        .execute_query("SELECT label FROM events WHERE id=5")
        .unwrap();
    assert_eq!(
        result.result.records[0].get("label"),
        Some(&Value::text("FIVE"))
    );
}

#[test]
fn first_count_reuses_the_validated_embedded_snapshot() {
    let directory = temp_dir("first_count_snapshot");
    let path = directory.path().join("data.rdb");
    let open = || {
        RedDBRuntime::with_options(
            RedDBOptions::persistent(&path).with_bounded_disk_residency(false),
        )
        .unwrap()
    };
    {
        let rt = open();
        rt.execute_query("CREATE TABLE events (id INT)").unwrap();
        rt.execute_query("INSERT INTO events (id) VALUES (1),(2)")
            .unwrap();
        rt.flush().unwrap();
    }
    let snapshot = || {
        let a = EmbeddedRdbArtifact::open_strict_manifest(&path).unwrap();
        (
            a.manifest.snapshot_offset,
            a.manifest.snapshot_bytes,
            path.metadata().unwrap().len(),
        )
    };
    let initial = snapshot();
    let query = "SELECT COUNT(*) AS n FROM events WHERE id > 0";
    let count = |rt: &RedDBRuntime| {
        rt.execute_query(query).unwrap().result.records[0]
            .get("n")
            .unwrap()
            .clone()
    };
    {
        let rt = open();
        assert_eq!(count(&rt), Value::Integer(2));
        assert_eq!(snapshot(), initial);
        assert_eq!(count(&rt), Value::Integer(2));
        rt.execute_query("DELETE FROM events WHERE id = 1").unwrap();
        assert_eq!(count(&rt), Value::Integer(1));
    }
    assert_eq!(count(&open()), Value::Integer(1));
}

#[test]
fn interrupted_first_count_preserves_committed_rows() {
    const CHILD_PATH: &str = "REDDB_FIRST_COUNT_CHILD_PATH";
    const CRASH_POINT: &str = "REDDB_FIRST_COUNT_CRASH_POINT";
    let query = "SELECT COUNT(*) AS n FROM events WHERE id > 0";
    if let Some(path) = std::env::var_os(CHILD_PATH) {
        std::env::set_var("REDDB_EMBEDDED_RDB_CRASH_AT", "disarmed");
        let rt = RedDBRuntime::with_options(RedDBOptions::persistent(path)).unwrap();
        std::env::set_var(
            "REDDB_EMBEDDED_RDB_CRASH_AT",
            std::env::var(CRASH_POINT).unwrap(),
        );
        rt.execute_query(query).unwrap();
        panic!("first cache activation missed the injected crash");
    }

    let dir = temp_dir("interrupted_first_count");
    let seed = dir.path().join("seed.rdb");
    {
        let rt = RedDBRuntime::with_options(
            RedDBOptions::persistent(&seed).with_bounded_disk_residency(false),
        )
        .unwrap();
        rt.execute_query("CREATE TABLE events (id INT)").unwrap();
        rt.execute_query("INSERT INTO events (id) VALUES (1),(2)")
            .unwrap();
        rt.flush().unwrap();
    }
    for point in ["wal_after_frame_write", "wal_after_frame_sync"] {
        let path = dir.path().join(format!("{point}.rdb"));
        fs::copy(&seed, &path).unwrap();
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "interrupted_first_count_preserves_committed_rows",
            ])
            .env(CHILD_PATH, &path)
            .env(CRASH_POINT, point)
            .status()
            .unwrap();
        assert_eq!(status.code(), Some(173), "{point}");
        let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).unwrap();
        let count = || {
            rt.execute_query(query).unwrap().result.records[0]
                .get("n")
                .unwrap()
                .clone()
        };
        assert_eq!(count(), Value::Integer(2), "{point}");
        rt.execute_query("INSERT INTO events (id) VALUES (3)")
            .unwrap();
        assert_eq!(count(), Value::Integer(3), "{point}");
    }
}

#[test]
fn collection_count_reads_no_data_after_reopen() {
    use reddb_engine::storage::scan_metrics;
    let dir = temp_dir("count_projection");
    let path = dir.path().join("counts.rdb");
    let open = || {
        RedDBRuntime::with_options(
            RedDBOptions::persistent(&path).with_bounded_disk_residency(false),
        )
        .unwrap()
    };
    {
        let rt = open();
        rt.execute_query("CREATE TABLE events (id INT)").unwrap();
        rt.execute_query("BEGIN").unwrap();
        rt.execute_query("INSERT INTO events (id) VALUES (1),(2),(3)")
            .unwrap();
        rt.execute_query("COMMIT").unwrap();
        rt.flush().unwrap();
    }
    let rt = open();
    let publication = || {
        let open = EmbeddedRdbArtifact::open_strict_manifest(&path).unwrap();
        (
            open.selected_superblock.generation,
            open.manifest.wal_live_bytes,
        )
    };
    let before = publication();
    let hits = rt.result_cache_metrics().0;
    let (result, metrics) = scan_metrics::capture(|| {
        rt.execute_query("SELECT COUNT(*) AS n FROM events")
            .unwrap()
    });
    assert_eq!(result.result.records[0].get("n"), Some(&Value::Integer(3)));
    assert_eq!(rt.result_cache_metrics().0, hits);
    assert_eq!(
        publication(),
        before,
        "the count must not publish a cache WAL frame"
    );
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
    let path = dir.path().join("counts.rdb");
    let rt = RedDBRuntime::with_options(
        RedDBOptions::persistent(&path).with_bounded_disk_residency(false),
    )
    .unwrap();
    rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
        .unwrap();
    rt.execute_query("CREATE TABLE events (id INT)").unwrap();
    let check = |expected| {
        let actual = rt
            .execute_query("SELECT COUNT(*) AS n FROM events")
            .unwrap();
        assert_eq!(
            actual.result.records[0].get("n"),
            Some(&Value::Integer(expected))
        );
        assert_eq!(
            rt.execute_query("SELECT id FROM events")
                .unwrap()
                .result
                .records
                .len(),
            expected as usize
        );
    };
    set_current_connection_id(5011);
    check(0);
    rt.execute_query("INSERT INTO events (id) VALUES (1),(2)")
        .unwrap();
    rt.execute_query("BEGIN").unwrap();
    rt.execute_query("INSERT INTO events (id) VALUES (3)")
        .unwrap();
    check(3);
    set_current_connection_id(5012);
    check(2);
    set_current_connection_id(5011);
    rt.execute_query("ROLLBACK").unwrap();
    check(2);
    rt.execute_query("BEGIN").unwrap();
    rt.execute_query("DELETE FROM events WHERE id = 1").unwrap();
    check(1);
    set_current_connection_id(5012);
    check(2);
    set_current_connection_id(5011);
    rt.execute_query("SAVEPOINT keep_delete").unwrap();
    rt.execute_query("INSERT INTO events (id) VALUES (4)")
        .unwrap();
    rt.execute_query("ROLLBACK TO SAVEPOINT keep_delete")
        .unwrap();
    check(1);
    rt.execute_query("COMMIT").unwrap();
    set_current_connection_id(5012);
    check(1);
    clear_current_connection_id();
}

#[test]
fn collection_count_recovers_at_wal_publication() {
    const CHILD: &str = "REDDB_COUNT_COMMIT_FILE";
    const POINT: &str = "REDDB_COUNT_COMMIT_POINT";
    if let Some(path) = std::env::var_os(CHILD) {
        std::env::set_var("REDDB_EMBEDDED_RDB_CRASH_AT", "disarmed");
        let rt = RedDBRuntime::with_options(RedDBOptions::persistent(path)).unwrap();
        let point = std::env::var(POINT).unwrap();
        let transaction = matches!(point.as_str(), "before_commit" | "after_commit");
        if transaction {
            rt.execute_query("BEGIN").unwrap();
        } else if point != "acknowledged" {
            std::env::set_var("REDDB_EMBEDDED_RDB_CRASH_AT", &point);
        }
        rt.execute_query("INSERT INTO events (id) VALUES (3),(4)")
            .unwrap();
        if point == "after_commit" {
            rt.execute_query("COMMIT").unwrap();
        }
        assert!(transaction || point == "acknowledged", "missed fault");
        std::process::exit(174);
    }
    let dir = temp_dir("count_commit");
    let seed = dir.path().join("seed.rdb");
    {
        let rt = RedDBRuntime::with_options(
            RedDBOptions::persistent(&seed).with_bounded_disk_residency(false),
        )
        .unwrap();
        rt.execute_query("CREATE TABLE events (id INT)").unwrap();
        rt.execute_query("INSERT INTO events (id) VALUES (1),(2)")
            .unwrap();
        rt.flush().unwrap();
    }
    for point in [
        "wal_after_frame_write",
        "wal_after_frame_sync",
        "acknowledged",
        "before_commit",
        "after_commit",
    ] {
        let path = dir.path().join(format!("{point}.rdb"));
        fs::copy(&seed, &path).unwrap();
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "collection_count_recovers_at_wal_publication"])
            .env(CHILD, &path)
            .env(POINT, point)
            .status()
            .unwrap();
        assert_eq!(
            status.code(),
            Some(if point.starts_with("wal_") { 173 } else { 174 }),
            "{point}"
        );
        let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).unwrap();
        let actual = rt
            .execute_query("SELECT COUNT(*) AS n FROM events")
            .unwrap();
        let rows = rt
            .execute_query("SELECT id FROM events ORDER BY id")
            .unwrap();
        // A complete V3 frame can survive a process exit before sync. Once
        // synced, both rows are durable even if the caller saw no response.
        let expected = match point {
            "before_commit" => 2,
            "wal_after_frame_write" if rows.result.records.len() == 2 => 2,
            _ => 4,
        };
        assert_eq!(rows.result.records.len(), expected, "{point}");
        for (index, row) in rows.result.records.iter().enumerate() {
            assert_eq!(
                row.get("id"),
                Some(&Value::Integer(index as i64 + 1)),
                "{point}"
            );
        }
        assert_eq!(
            actual.result.records[0].get("n"),
            Some(&Value::Integer(expected as i64)),
            "{point}"
        );
    }
}

fn embedded_options(path: &Path) -> RedDBOptions {
    RedDBOptions::persistent(path).with_bounded_disk_residency(false)
}

fn replicated_options(path: &Path) -> RedDBOptions {
    RedDBOptions::persistent(path)
        .with_storage_profile(StorageDeployPreset::PrimaryReplicaDev.selection())
        .expect("replicated profile")
}

/// Text that does not compress below a few pages.
fn note_body(id: i64) -> String {
    let mut seed = (id as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15);
    (0..14_000)
        .map(|_| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            char::from(b'a' + (seed % 26) as u8)
        })
        .collect()
}

fn insert_note(rt: &RedDBRuntime, id: i64) {
    let body = note_body(id);
    rt.execute_query(&format!(
        "INSERT INTO notes (id, body) VALUES ({id}, '{body}')"
    ))
    .expect("insert note");
}

fn assert_notes(rt: &RedDBRuntime, ids: &[i64], context: &str) {
    let rows = rt
        .execute_query("SELECT id, body FROM notes ORDER BY id")
        .expect("select notes");
    assert_eq!(rows.result.records.len(), ids.len(), "{context}");
    for (row, &id) in rows.result.records.iter().zip(ids) {
        assert_eq!(row.get("id"), Some(&Value::Integer(id)), "{context}");
        assert_eq!(
            row.get("body"),
            Some(&Value::text(note_body(id))),
            "{context}"
        );
    }
}

/// The file after each of three commits, all of them still in the WAL.
fn images_after_three_commits() -> [Vec<u8>; 3] {
    let dir = temp_dir("commit_images");
    let path = dir.path().join("data.rdb");
    let rt = RedDBRuntime::with_options(embedded_options(&path)).expect("open runtime");
    rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
        .expect("disable result cache");
    rt.execute_query("CREATE TABLE notes (id INT, body TEXT)")
        .expect("create table");
    rt.checkpoint().expect("checkpoint");
    let root = || {
        EmbeddedRdbArtifact::open(&path)
            .expect("open embedded artifact")
            .selected_superblock
    };
    let start = root();
    let images = [1, 2, 3].map(|id| {
        insert_note(&rt, id);
        fs::read(&path).expect("read image")
    });
    assert_eq!(root(), start, "a checkpoint would empty the WAL");
    images
}

#[test]
fn a_commit_interrupted_by_a_power_loss_does_not_lock_the_file() {
    const PAGE: usize = 4096;
    let [_, before, after] = images_after_three_commits();
    assert_eq!(before.len(), after.len());
    let pages: Vec<usize> = (0..after.len())
        .step_by(PAGE)
        .filter(|&at| {
            let page = at..(at + PAGE).min(after.len());
            before[page.clone()] != after[page]
        })
        .collect();
    assert!(pages.len() >= 3, "{pages:?}");

    // `reddb-file` covers every set of pages. Here: none, all, each page
    // alone and each page missing.
    let all = (1_u32 << pages.len()) - 1;
    let mut cases = vec![0, all];
    for bit in 0..pages.len() {
        cases.extend([1 << bit, all & !(1 << bit)]);
    }
    for written in cases {
        let mut image = before.clone();
        for (bit, &at) in pages.iter().enumerate() {
            if written & (1 << bit) != 0 {
                let page = at..(at + PAGE).min(after.len());
                image[page.clone()].copy_from_slice(&after[page]);
            }
        }
        let context = format!("pages written {written:b} of {all:b}");
        let mut confirmed = vec![1, 2];
        if image == after {
            confirmed.push(3);
        }

        let dir = temp_dir("interrupted_commit");
        let converted = dir.path().join("converted.rdb");
        fs::write(&converted, &image).expect("write image");
        let rt = RedDBRuntime::with_options(replicated_options(&converted))
            .unwrap_or_else(|error| panic!("convert, {context}: {error}"));
        assert_notes(&rt, &confirmed, &context);
        drop(rt);

        let path = dir.path().join("data.rdb");
        fs::write(&path, &image).expect("write image");
        let rt = RedDBRuntime::with_options(embedded_options(&path))
            .unwrap_or_else(|error| panic!("open, {context}: {error}"));
        assert_notes(&rt, &confirmed, &context);
        insert_note(&rt, 4);
        confirmed.push(4);
        // What a crash right after this commit would leave behind.
        let crashed = dir.path().join("crashed.rdb");
        fs::copy(&path, &crashed).expect("copy live file");
        drop(rt);
        for file in [&crashed, &path] {
            let rt = RedDBRuntime::with_options(embedded_options(file))
                .unwrap_or_else(|error| panic!("reopen, {context}: {error}"));
            assert_notes(&rt, &confirmed, &context);
        }
    }
}

#[test]
fn damage_before_a_complete_commit_is_refused_and_the_file_is_kept() {
    let [first, second, mut damaged] = images_after_three_commits();
    let inside_second_commit = (0..second.len())
        .rev()
        .find(|&at| first[at] != second[at])
        .expect("second commit");
    damaged[inside_second_commit] ^= 0xFF;

    type Options = fn(&Path) -> RedDBOptions;
    let read_only: Options = |path| embedded_options(path).with_read_only(true);
    let profiles: [(&str, Options); 3] = [
        ("embedded", embedded_options),
        ("embedded, read-only", read_only),
        ("replicated", replicated_options),
    ];
    for (name, options) in profiles {
        let dir = temp_dir("damaged_wal");
        let path = dir.path().join("data.rdb");
        fs::write(&path, &damaged).expect("write image");
        let error = RedDBRuntime::with_options(options(&path))
            .err()
            .unwrap_or_else(|| panic!("{name}: opened without the third commit"))
            .to_string();
        assert!(error.contains("red salvage --source"), "{name}: {error}");
        assert!(
            fs::read(&path).expect("read back") == damaged,
            "{name}: the damaged file was changed"
        );
    }
}
