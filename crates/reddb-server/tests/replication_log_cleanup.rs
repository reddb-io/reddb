//! B-611: a primary shortens its replication log while its replicas follow,
//! and never removes a record that one of them still needs.
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use reddb_server::auth::{AuthConfig, AuthStore};
use reddb_server::replication::ReplicationConfig;
use reddb_server::storage::backend::{BackendError, LocalBackend, RemoteBackend};
use reddb_server::{GrpcServerOptions, RedDBGrpcServer, RedDBOptions, RedDBRuntime};

const CHILD_ENV: &str = "REDDB_LOG_CLEANUP_CHILD";
const CRASH_ENV: &str = "REDDB_PRIMARY_REPLICA_CRASH_AT";

fn open_primary(directory: &Path) -> RedDBRuntime {
    let options = RedDBOptions::persistent(directory.join("primary.rdb"))
        .with_replication(ReplicationConfig::primary());
    RedDBRuntime::with_options(options).expect("primary")
}

fn insert_thousand(primary: &RedDBRuntime, first: u64) {
    let rows: Vec<_> = (first..first + 1_000)
        .map(|id| format!("({id}, 'row {id}')"))
        .collect();
    primary
        .execute_query(&format!(
            "INSERT INTO items (id, note) VALUES {}",
            rows.join(",")
        ))
        .expect("insert rows");
}

fn oldest(primary: &RedDBRuntime) -> u64 {
    let replication = primary.primary_replication().expect("primary");
    let log = replication.logical_wal_spool.as_ref().expect("log file");
    log.oldest_lsn().expect("oldest record").expect("records")
}

/// Every record after `since` is in the log file, in order.
fn assert_kept(primary: &RedDBRuntime, since: u64, head: u64) {
    let replication = primary.primary_replication().expect("primary");
    let log = replication.logical_wal_spool.as_ref().expect("log file");
    let kept: Vec<_> = log
        .read_since(since, usize::MAX)
        .expect("read the log file")
        .into_iter()
        .map(|(lsn, _)| lsn)
        .take_while(|lsn| *lsn <= head)
        .collect();
    assert_eq!(kept, (since + 1..=head).collect::<Vec<_>>());
}

fn wait_for(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(60);
    while !done() {
        assert!(Instant::now() < deadline, "timed out: {what}");
        std::thread::sleep(Duration::from_millis(50));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_log_gets_shorter_while_a_replica_follows() {
    let directory = tempfile::tempdir().expect("folder");
    let primary = open_primary(directory.path());
    primary
        .execute_query("CREATE TABLE items (id INTEGER, note TEXT)")
        .expect("create table");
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
    let server = tokio::spawn(async move {
        let _ = server.serve_on(listener).await;
    });

    let folder = directory.path().to_owned();
    tokio::task::spawn_blocking(move || {
        let mut replication = ReplicationConfig::replica(format!("http://{address}"));
        replication.poll_interval_ms = 20;
        let replica = RedDBRuntime::with_options(
            RedDBOptions::persistent(folder.join("replica.rdb")).with_replication(replication),
        )
        .expect("replica");
        let log = primary.primary_replication().expect("primary");
        // A second replica that is away: it has everything up to here.
        let away_since = primary.primary_logical_head_lsn();
        log.ensure_replica_registered("away", away_since);

        let has_all = || {
            let head = primary.primary_logical_head_lsn();
            let slots = log.slot_snapshots();
            let mut following = slots.iter().filter(|slot| slot.replica_id != "away");
            following.any(|slot| slot.restart_lsn >= head)
        };
        for first in 0..5 {
            insert_thousand(&primary, first * 1_000);
        }
        wait_for("the replica follows", has_all);
        assert_kept(&primary, away_since, primary.primary_logical_head_lsn());

        // The other replica is back and has caught up. Only the confirmations
        // of the connected replica can start the cleanup from here on.
        let head = primary.primary_logical_head_lsn();
        log.ack_replica_lsn("away", head, head);
        let mut id = 5_000;
        wait_for("the log gets shorter", || {
            primary
                .execute_query(&format!(
                    "INSERT INTO items (id, note) VALUES ({id}, 'more')"
                ))
                .expect("insert one row");
            id += 1;
            oldest(&primary) > away_since + 2_048
        });

        wait_for("the replica has every row", has_all);
        assert_kept(&primary, head, primary.primary_logical_head_lsn());
        let rows = replica
            .execute_query("SELECT id FROM items")
            .expect("read the replica");
        assert_eq!(rows.result.records.len() as u64, id);
    })
    .await
    .expect("test body");
    server.abort();
}

/// Runs until the crash point inside the cleanup. `late` still needs
/// everything after `base + 4_000`.
/// Both copies of the log, by the files alone.
fn log_bytes(directory: &Path, in_log: bool) -> u64 {
    let entries = std::fs::read_dir(directory).expect("read the folder");
    let bytes = entries.flatten().map(|entry| {
        let name = entry.file_name().to_string_lossy().into_owned();
        let in_log = in_log || name.contains(".logical.wal") || name.ends_with(".redwal");
        match entry.metadata() {
            Ok(file) if file.is_dir() => log_bytes(&entry.path(), in_log),
            Ok(file) if in_log => file.len(),
            _ => 0,
        }
    });
    bytes.sum()
}

#[test]
fn without_a_replica_the_log_stays_below_its_limit() {
    let directory = tempfile::tempdir().expect("folder");
    let primary = open_primary(directory.path());
    primary
        .execute_query("CREATE TABLE items (id INTEGER, note TEXT)")
        .expect("create table");
    for first in (0..40_000).step_by(1_000) {
        insert_thousand(&primary, first);
    }
    let before = log_bytes(directory.path(), false);
    let limit = before / 2;
    primary
        .execute_query(&format!(
            "SET CONFIG storage.replication_log.max_bytes = {limit}"
        ))
        .expect("set the limit");
    wait_for("the log gets shorter", || {
        log_bytes(directory.path(), false) <= limit
    });
    let head = primary.primary_logical_head_lsn();
    assert_kept(&primary, head - 1_024, head);
}

#[test]
fn child_that_stops_inside_the_cleanup() {
    let Some(directory) = std::env::var_os(CHILD_ENV) else {
        return;
    };
    let directory = Path::new(&directory);
    let primary = open_primary(directory);
    primary
        .execute_query("CREATE TABLE items (id INTEGER, note TEXT)")
        .expect("create table");
    let base = primary.primary_logical_head_lsn();
    let log = primary.primary_replication().expect("primary");
    log.ensure_replica_registered("fast", base);
    log.ensure_replica_registered("late", base);
    for first in 0..5 {
        insert_thousand(&primary, first * 1_000);
    }
    let head = primary.primary_logical_head_lsn();
    assert_eq!(head, base + 5_000);
    std::fs::write(directory.join("base"), base.to_string()).expect("note the position");
    log.ack_replica_lsn("late", base + 4_000, base + 4_000);
    let _ = primary.ack_primary_replica_lsn_and_prune("fast", head, head, 0, 0);
}

#[test]
fn a_kill_during_the_cleanup_keeps_what_a_replica_needs() {
    for (point, shortened) in [
        ("logical_wal_rewrite_before_rename", false),
        ("logical_wal_rewrite_after_rename", true),
    ] {
        let directory = tempfile::tempdir().expect("folder");
        let status = std::process::Command::new(std::env::current_exe().expect("test program"))
            .args(["--exact", "child_that_stops_inside_the_cleanup"])
            .env(CHILD_ENV, directory.path())
            .env(CRASH_ENV, point)
            .status()
            .expect("run the child");
        assert_eq!(status.code(), Some(173), "{point}: not stopped there");
        let base: u64 = std::fs::read_to_string(directory.path().join("base"))
            .expect("position")
            .parse()
            .expect("number");
        let (needed, head) = (base + 4_000, base + 5_000);

        let primary = open_primary(directory.path());
        assert_eq!(oldest(&primary) > base + 2_048, shortened, "{point}");
        let replication = primary.primary_replication().expect("primary");
        let log = replication.logical_wal_spool.as_ref().expect("log file");
        let resumes = || {
            let first = log.oldest_lsn().expect("oldest record");
            replication.slot_rebootstrap_reason("late", needed, first)
        };
        assert_eq!(resumes(), None, "{point}");
        assert_kept(&primary, needed, head);

        // The next cleanup works, and new records follow the kept ones.
        insert_thousand(&primary, 5_000);
        replication.ack_replica_lsn("late", needed + 500, needed + 500);
        let head = primary.primary_logical_head_lsn();
        primary
            .ack_primary_replica_lsn_and_prune("fast", head, head, 0, 0)
            .expect("confirm");
        assert!(oldest(&primary) > base + 2_048, "{point}");
        assert_eq!(resumes(), None, "{point}");
        assert_kept(&primary, needed, head);
    }
}

/// Runs `during_upload` once, while the snapshot of a backup is uploaded.
#[derive(Default)]
struct BusyBackend {
    during_upload: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

impl RemoteBackend for BusyBackend {
    fn name(&self) -> &str {
        "busy"
    }

    fn download(&self, remote_key: &str, local_path: &Path) -> Result<bool, BackendError> {
        LocalBackend.download(remote_key, local_path)
    }

    fn upload(&self, local_path: &Path, remote_key: &str) -> Result<(), BackendError> {
        if reddb_file::is_archived_snapshot_key(remote_key) {
            if let Some(during_upload) = self.during_upload.lock().expect("lock").take() {
                during_upload();
            }
        }
        LocalBackend.upload(local_path, remote_key)
    }

    fn exists(&self, remote_key: &str) -> Result<bool, BackendError> {
        LocalBackend.exists(remote_key)
    }

    fn delete(&self, remote_key: &str) -> Result<(), BackendError> {
        LocalBackend.delete(remote_key)
    }

    fn list(&self, prefix: &str) -> Result<Vec<String>, BackendError> {
        LocalBackend.list(prefix)
    }
}

/// Writes 4,000 rows, and the only replica confirms all of them.
fn write_and_confirm(primary: &RedDBRuntime, first: u64) {
    for thousand in 0..4 {
        insert_thousand(primary, first + thousand * 1_000);
    }
    let head = primary.primary_logical_head_lsn();
    primary
        .ack_primary_replica_lsn_and_prune("fast", head, head, 0, 0)
        .expect("confirm");
}

/// An online backup continues where the last one ended and fails when records
/// in between are gone.
#[test]
fn a_cleanup_keeps_what_the_next_backup_needs() {
    let directory = tempfile::tempdir().expect("folder");
    let remote = directory.path().join("remote");
    let backend = Arc::new(BusyBackend::default());
    let options = RedDBOptions::persistent(directory.path().join("primary.rdb"))
        .with_replication(ReplicationConfig::primary())
        .with_remote_backend(backend.clone(), remote.join("head.rdb").to_string_lossy())
        .with_metadata(
            "red.config.backup.snapshot_prefix",
            format!("{}/", remote.join("snapshots").display()),
        )
        .with_metadata(
            "red.config.wal.archive.prefix",
            format!("{}/", remote.join("wal").display()),
        )
        .with_metadata(
            "red.config.backup.head_key",
            remote.join("HEAD.json").to_string_lossy(),
        );
    let primary = RedDBRuntime::with_options(options).expect("primary");
    primary
        .execute_query("CREATE TABLE items (id INTEGER, note TEXT)")
        .expect("create table");
    let log = primary.primary_replication().expect("primary");
    log.ensure_replica_registered("fast", primary.primary_logical_head_lsn());
    insert_thousand(&primary, 0);

    let writer = primary.clone();
    *backend.during_upload.lock().expect("lock") =
        Some(Box::new(move || write_and_confirm(&writer, 1_000)));
    let backup = || primary.trigger_backup().expect("backup");
    assert!(backup().uploaded);
    let (head, archived) = primary.wal_archive_progress();
    assert!(archived > 0 && archived + 4_000 <= head);
    assert_kept(&primary, archived, head);

    write_and_confirm(&primary, 5_000);
    assert_kept(&primary, archived, primary.primary_logical_head_lsn());
    assert!(backup().uploaded, "the backup after the cleanup");

    write_and_confirm(&primary, 9_000);
    assert!(oldest(&primary) > archived + 4_000);
}
