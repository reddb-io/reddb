//! B-612: one limit for both copies of the replication log. A replica that
//! needs more loses its place; nobody else does.
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use reddb_server::auth::{AuthConfig, AuthStore};
use reddb_server::replication::primary::LogReaderKind;
use reddb_server::replication::ReplicationConfig;
use reddb_server::runtime::replication_log_limit::ReplicationLogUsage;
use reddb_server::storage::backend::LocalBackend;
use reddb_server::{GrpcServerOptions, RedDBGrpcServer, RedDBOptions, RedDBRuntime};
use tokio::runtime::Runtime;

fn primary_options(directory: &Path) -> RedDBOptions {
    RedDBOptions::persistent(directory.join("primary.rdb"))
        .with_replication(ReplicationConfig::primary())
}

fn open_primary(directory: &Path) -> RedDBRuntime {
    let primary = RedDBRuntime::with_options(primary_options(directory)).expect("primary");
    primary
        .execute_query("CREATE TABLE IF NOT EXISTS items (id INTEGER, note TEXT)")
        .expect("create table");
    primary
}

/// One record of the log for each row.
fn insert(primary: &RedDBRuntime, ids: std::ops::Range<u64>) {
    for first in ids.clone().step_by(1_000) {
        let rows: Vec<_> = (first..(first + 1_000).min(ids.end))
            .map(|id| format!("({id}, 'row {id}')"))
            .collect();
        primary
            .execute_query(&format!(
                "INSERT INTO items (id, note) VALUES {}",
                rows.join(",")
            ))
            .expect("insert rows");
    }
}

fn usage(primary: &RedDBRuntime) -> ReplicationLogUsage {
    primary
        .replication_log_usage()
        .expect("measure the log")
        .expect("a log")
}

fn limit(primary: &RedDBRuntime, max_bytes: u64) {
    primary
        .execute_query(&format!(
            "SET CONFIG storage.replication_log.max_bytes = {max_bytes}"
        ))
        .expect("set the limit");
    assert_eq!(usage(primary).max_bytes, max_bytes);
    primary.limit_replication_log().expect("limit the log");
}

fn oldest(primary: &RedDBRuntime) -> u64 {
    let replication = primary.primary_replication().expect("primary");
    let log = replication.logical_wal_spool.as_ref().expect("log file");
    log.oldest_lsn().expect("oldest record").expect("records")
}

/// Every record after `since` is in the log file, in order.
fn assert_kept(primary: &RedDBRuntime, since: u64) {
    let replication = primary.primary_replication().expect("primary");
    let log = replication.logical_wal_spool.as_ref().expect("log file");
    let head = log.current_lsn();
    let kept = log.read_since(since, usize::MAX).expect("read the log");
    assert!(kept
        .iter()
        .map(|(lsn, _)| *lsn)
        .take_while(|lsn| *lsn <= head)
        .eq(since + 1..=head));
}

fn has_place(primary: &RedDBRuntime, replica: &str) -> bool {
    let replication = primary.primary_replication().expect("primary");
    let slots = replication.slot_snapshots();
    let slot = slots.iter().find(|slot| slot.replica_id == replica);
    slot.expect("a known replica").invalidation_reason.is_none()
}

#[test]
fn without_a_replica_the_log_keeps_its_last_part() {
    let directory = tempfile::tempdir().expect("folder");
    let primary = open_primary(directory.path());
    let first = oldest(&primary);
    insert(&primary, 0..20_000);
    let before = usage(&primary);
    assert_eq!(before.max_bytes, 4 * 1024 * 1024 * 1024);
    assert_eq!((before.needed_bytes, before.held_by), (0, None));

    // Other replicas may come after a failover, so a small log stays.
    primary.limit_replication_log().expect("limit the log");
    assert_eq!(oldest(&primary), first);

    limit(&primary, before.bytes / 4);
    assert!(usage(&primary).bytes <= before.bytes / 4);
    assert_kept(&primary, primary.primary_logical_head_lsn() - 1_024);

    insert(&primary, 20_000..21_000);
    assert_kept(&primary, primary.primary_logical_head_lsn() - 2_024);
}

#[test]
fn only_the_replica_beyond_the_limit_loses_its_place() {
    let directory = tempfile::tempdir().expect("folder");
    let primary = open_primary(directory.path());
    let base = primary.primary_logical_head_lsn();
    let log = primary.primary_replication().expect("primary");
    for replica in ["late", "near", "newest"] {
        log.ensure_replica_registered(replica, base);
    }
    insert(&primary, 0..20_000);
    log.ack_replica_lsn("near", base + 12_000, base + 12_000);
    log.ack_replica_lsn("newest", base + 20_000, base + 20_000);

    let before = usage(&primary);
    let held_by = before.held_by.expect("a reader");
    assert_eq!(
        (held_by.kind, held_by.name.as_str(), held_by.since_lsn),
        (LogReaderKind::Replica, "late", base)
    );
    primary.limit_replication_log().expect("limit the log");
    assert!(has_place(&primary, "late"), "far below the limit");

    limit(&primary, before.bytes / 5 * 3);
    assert!(!has_place(&primary, "late"));
    assert!(has_place(&primary, "near") && has_place(&primary, "newest"));
    assert_kept(&primary, base + 12_000);
    assert_eq!(oldest(&primary), base + 12_001);
    let after = usage(&primary);
    assert!(after.bytes < before.bytes && !after.near_limit());
    assert_eq!(after.held_by.expect("a reader").name, "near");

    // Known, but without a place: it must not resume with missing rows.
    let reason = log.slot_rebootstrap_reason("late", base, Some(oldest(&primary)));
    assert!(reason.is_some());
}

#[test]
fn a_backup_keeps_the_log_and_no_replica_loses_its_place_for_nothing() {
    let directory = tempfile::tempdir().expect("folder");
    let remote = directory.path().join("remote");
    let folder = |name: &str| format!("{}/", remote.join(name).display());
    let options = primary_options(directory.path())
        .with_remote_backend(
            Arc::new(LocalBackend),
            remote.join("head.rdb").to_string_lossy(),
        )
        .with_metadata("red.config.backup.snapshot_prefix", folder("snapshots"))
        .with_metadata("red.config.wal.archive.prefix", folder("wal"))
        .with_metadata(
            "red.config.backup.head_key",
            remote.join("HEAD.json").to_string_lossy(),
        );
    let primary = RedDBRuntime::with_options(options).expect("primary");
    primary
        .execute_query("CREATE TABLE items (id INTEGER, note TEXT)")
        .expect("create table");
    assert!(primary.trigger_backup().expect("first backup").uploaded);
    let (_, archived) = primary.wal_archive_progress();
    assert!(archived > 0);
    let log = primary.primary_replication().expect("primary");
    let base = primary.primary_logical_head_lsn();
    log.ensure_replica_registered("late", base);
    insert(&primary, 0..20_000);
    log.ack_replica_lsn("late", base + 1_000, base + 1_000);

    let max_bytes = usage(&primary).bytes / 4;
    limit(&primary, max_bytes);
    assert!(has_place(&primary, "late"));
    assert_kept(&primary, archived);
    let held = usage(&primary);
    assert!(held.near_limit());
    assert_eq!(held.held_by.expect("a reader").kind, LogReaderKind::Backup);

    assert!(primary.trigger_backup().expect("second backup").uploaded);
    primary.limit_replication_log().expect("limit the log");
    assert!(!has_place(&primary, "late"));
    assert!(usage(&primary).bytes < max_bytes * 3);
}

fn wait_for(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(90);
    while !done() {
        assert!(Instant::now() < deadline, "timed out: {what}");
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// The connections end with the returned threads.
fn serve(primary: &RedDBRuntime) -> (String, Runtime) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
    let address = listener.local_addr().expect("address").to_string();
    let server = RedDBGrpcServer::with_options(
        primary.clone(),
        GrpcServerOptions {
            bind_addr: address.clone(),
            tls: None,
        },
        Arc::new(AuthStore::new(AuthConfig::default())),
    );
    let threads = Runtime::new().expect("threads");
    threads.spawn(async move {
        let _ = server.serve_on(listener).await;
    });
    (address, threads)
}

fn open_replica(directory: &Path, address: &str) -> RedDBRuntime {
    let mut replication = ReplicationConfig::replica(format!("http://{address}"));
    replication.poll_interval_ms = 20;
    let options =
        RedDBOptions::persistent(directory.join("replica.rdb")).with_replication(replication);
    RedDBRuntime::with_options(options).expect("replica")
}

/// The replica has each of the rows once.
fn assert_has_rows(replica: &RedDBRuntime, rows: u64) {
    let count = || {
        let result = replica.execute_query("SELECT id FROM items");
        result.map_or(0, |result| result.result.records.len() as u64)
    };
    wait_for("the replica has every row", || count() >= rows);
    let ids = replica
        .execute_query("SELECT id FROM items ORDER BY id")
        .expect("read the replica");
    let ids = ids.result.records.iter().map(|row| match row.get("id") {
        Some(reddb_types::Value::Integer(id)) => *id as u64,
        other => panic!("not a number: {other:?}"),
    });
    assert!(ids.eq(0..rows), "a row is missing or there twice");
}

#[test]
fn a_stopped_replica_keeps_its_place_over_a_restart_of_the_primary() {
    let directory = tempfile::tempdir().expect("folder");
    let primary = open_primary(directory.path());
    insert(&primary, 0..100);
    let (address, server) = serve(&primary);
    let replica = open_replica(directory.path(), &address);
    assert_has_rows(&replica, 100);
    let log = primary.primary_replication().expect("primary");
    wait_for("the replica confirms", || {
        let head = primary.primary_logical_head_lsn();
        let slots = log.slot_snapshots();
        slots.iter().any(|slot| slot.restart_lsn >= head)
    });
    drop(replica);
    server.shutdown_timeout(Duration::from_secs(30));
    drop((log, primary));

    let primary = open_primary(directory.path());
    let log = primary.primary_replication().expect("primary");
    assert_eq!(log.replica_count(), 0, "nobody is connected");
    let head = primary.primary_logical_head_lsn();
    log.ensure_replica_registered("other", head);
    insert(&primary, 100..6_100);
    let head = primary.primary_logical_head_lsn();
    primary
        .ack_primary_replica_lsn_and_prune("other", head, head, 0, 0)
        .expect("confirm");
    primary.limit_replication_log().expect("limit the log");

    let (address, server) = serve(&primary);
    let replica = open_replica(directory.path(), &address);
    assert_has_rows(&replica, 6_100);
    assert_eq!(log.full_resync_count(), 0, "it was built again");
    drop(replica);
    server.shutdown_timeout(Duration::from_secs(30));
}

#[test]
fn a_new_replica_holds_the_log_from_its_snapshot_on() {
    let directory = tempfile::tempdir().expect("folder");
    let primary = open_primary(directory.path());
    insert(&primary, 0..50_000);
    let log = primary.primary_replication().expect("primary");
    log.ensure_replica_registered("other", primary.primary_logical_head_lsn());
    let (address, server) = serve(&primary);

    // Another replica confirms everything at once, so each record goes as soon
    // as the new replica doesn't need it.
    let stop = Arc::new(AtomicBool::new(false));
    let writer = std::thread::spawn({
        let (primary, stop) = (primary.clone(), Arc::clone(&stop));
        move || {
            let mut rows = 50_000;
            while !stop.load(Ordering::Acquire) {
                insert(&primary, rows..rows + 1_000);
                rows += 1_000;
                let head = primary.primary_logical_head_lsn();
                primary
                    .ack_primary_replica_lsn_and_prune("other", head, head, 0, 0)
                    .expect("confirm");
            }
            rows
        }
    });
    let replica = open_replica(directory.path(), &address);
    wait_for("the new replica follows", || {
        let slots = log.slot_snapshots();
        let mut new = slots.iter().filter(|slot| slot.replica_id != "other");
        new.any(|slot| slot.restart_lsn > 60_000)
    });
    stop.store(true, Ordering::Release);
    let rows = writer.join().expect("writer");
    assert_has_rows(&replica, rows);
    let slots = log.slot_snapshots();
    assert!(slots.iter().all(|slot| slot.invalidation_reason.is_none()));
    drop(replica);
    server.shutdown_timeout(Duration::from_secs(30));
}
