//! A successor restores (and lists the archived WAL) before it holds the
//! writer lease. If the previous writer then flushes more WAL and releases
//! the lease — a graceful sleep that skips or fails its final generation —
//! the successor must not claim the stream past those segments.

use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use reddb_server::runtime::lease_loop::{
    prepare_lease_loop_if_required, start_prepared_lease_loop, LeaseBootPlan,
};
use reddb_server::storage::backend::{LocalBackend, RemoteBackend};
use reddb_server::storage::profile::StorageDeployPreset;
use reddb_server::{RedDBOptions, RedDBRuntime};

fn boot(dir: &Path, remote_key: &str) -> (RedDBRuntime, Option<LeaseBootPlan>) {
    let mut options = RedDBOptions::persistent(dir.join("data.rdb"))
        .with_storage_profile(StorageDeployPreset::Serverless.selection())
        .expect("serverless preset")
        .with_remote_backend(Arc::new(LocalBackend), remote_key)
        .with_atomic_remote_backend(Arc::new(LocalBackend));
    let plan = prepare_lease_loop_if_required(&mut options).expect("restore before the lease");
    let runtime = RedDBRuntime::with_options(options).expect("open restored store");
    (runtime, plan)
}

fn rows(runtime: &RedDBRuntime) -> usize {
    runtime
        .execute_query("SELECT id FROM takeover_rows")
        .expect("read rows")
        .result
        .len()
}

fn wait_archived(runtime: &RedDBRuntime, remote_key: &str) {
    // Capture happens off the commit path. Empty queues and equal LSNs
    // can still describe the state before any of the five inserts.
    const MARKER: &str = "after_takeover_inserts_42fb9b6e";
    runtime
        .execute_query(&format!(
            "INSERT INTO archive_fence (tag) VALUES ('{MARKER}')"
        ))
        .expect("mark the end of the first batch");
    let prefix = reddb_file::serverless_wal_prefix(remote_key);
    let archive = runtime
        .serverless_wal_archive()
        .expect("generation mode")
        .clone();
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let status = archive.status();
        if status.lag_bytes == 0
            && status.last_archived_lsn >= status.captured_lsn
            && LocalBackend
                .list(&prefix)
                .expect("list WAL")
                .iter()
                .any(|key| {
                    key.ends_with(".seg")
                        && std::fs::read(key)
                            .expect("read archived segment")
                            .windows(MARKER.len())
                            .any(|part| part == MARKER.as_bytes())
                })
        {
            return;
        }
        assert!(Instant::now() < deadline, "archive never caught up");
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// The marks of a log belong to that file. The archive has the records alone,
/// so a restored log gets marks of its own.
fn assert_archived_without_marks(folder: &Path, remote_key: &str) {
    let log = reddb_file::layout::unified_wal_path(&folder.join("data.rdb"));
    let bytes = std::fs::read(&log).expect("log");
    let header = bytes[..reddb_file::WAL_FILE_HEADER_BYTES].try_into();
    let header = reddb_file::decode_wal_file_header(&header.expect("header")).expect("header");
    assert!(header.marked, "the writer marks its log");
    let segments = LocalBackend.list(&reddb_file::serverless_wal_prefix(remote_key));
    let segments = segments.expect("list WAL").into_iter();
    let mut records = 0;
    for key in segments.filter(|key| key.ends_with(".seg")) {
        let segment = std::fs::read(&key).expect("segment");
        let segment = reddb_file::decode_serverless_wal_segment(&segment).expect("segment");
        for frame in segment.frames {
            let version = segment.header.wal_format_version;
            let (_, frame) =
                reddb_file::decode_main_wal_record_frame(&mut frame.as_slice(), version, 1)
                    .expect("record")
                    .expect("record");
            assert!(!reddb_file::is_wal_wave_mark(&frame), "a mark in {key}");
            records += 1;
        }
    }
    assert!(records > 5, "{records} records");
}

#[test]
fn successor_refuses_to_claim_over_wal_flushed_after_its_restore() {
    // LocalBackend uses filesystem paths as object keys. A key is
    // appended to the lease prefix and cannot contain a Windows drive.
    let root = tempfile::tempdir_in(".").expect("root");
    // This binary holds only this test, so process-wide env is safe.
    unsafe {
        std::env::set_var("RED_LEASE_REQUIRED", "true");
        std::env::set_var("RED_SERVERLESS_WAL_ARCHIVE", "true");
        std::env::set_var("RED_WAL_ARCHIVE_INTERVAL_MS", "200");
        std::env::set_var("RED_LEASE_TTL_SECS", "30");
        std::env::set_var(
            "RED_LEASE_PREFIX",
            format!("{}/leases/", root.path().display()),
        );
    }
    let remote_key = Path::new(root.path().file_name().expect("temporary directory"))
        .join("remote")
        .join("main.rdb");
    let remote_key = remote_key.to_string_lossy().to_string();

    let (a, plan) = boot(&root.path().join("a"), &remote_key);
    start_prepared_lease_loop(&a, plan).expect("first writer claims");
    a.execute_query("CREATE TABLE takeover_rows (id INT)")
        .expect("create");
    a.execute_query("CREATE TABLE archive_fence (tag TEXT)")
        .expect("create archive fence");
    for id in 1..=5 {
        a.execute_query(&format!("INSERT INTO takeover_rows (id) VALUES ({id})"))
            .expect("insert");
    }
    wait_archived(&a, &remote_key);
    assert_archived_without_marks(&root.path().join("a"), &remote_key);

    // The successor restores while A still holds the lease.
    let (b, plan_b) = boot(&root.path().join("b"), &remote_key);
    assert_eq!(rows(&b), 5);

    // A keeps writing, then sleeps: its WAL is flushed and verified, and the
    // lease is released.
    for id in 6..=10 {
        a.execute_query(&format!("INSERT INTO takeover_rows (id) VALUES ({id})"))
            .expect("insert");
    }
    a.graceful_shutdown(false).expect("graceful sleep");
    drop(a);

    let err = start_prepared_lease_loop(&b, plan_b).expect_err("stale restore must not claim");
    assert!(
        err.to_string().contains("previous writer archived WAL"),
        "{err}"
    );
    drop(b);

    let (c, plan_c) = boot(&root.path().join("c"), &remote_key);
    start_prepared_lease_loop(&c, plan_c).expect("a fresh restore claims");
    assert_eq!(rows(&c), 10, "nothing A flushed before releasing is lost");
    c.graceful_shutdown(false).expect("close");
}
