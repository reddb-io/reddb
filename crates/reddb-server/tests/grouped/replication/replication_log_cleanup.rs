use crate::runtime_ext;
use runtime_ext::RuntimeTestExt;
use std::io::Write;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use reddb_server::auth::{AuthConfig, AuthStore};
use reddb_server::replication::ReplicationConfig;
use reddb_server::storage::backend::{BackendError, LocalBackend, RemoteBackend};
use reddb_server::{GrpcServerOptions, RedDBGrpcServer, RedDBOptions, RedDBRuntime};

const CHILD_ENV: &str = "REDDB_LOG_CLEANUP_CHILD";
const CRASH_ENV: &str = "REDDB_PRIMARY_REPLICA_CRASH_AT";
const ADDRESS_ENV: &str = "REDDB_LOG_CLEANUP_ADDRESS";

fn open_primary(directory: &Path) -> RedDBRuntime {
    let options = RedDBOptions::persistent(directory.join("primary.rdb"))
        .with_replication(ReplicationConfig::primary());
    let primary = RedDBRuntime::with_options(options).expect("");
    clean_up_small_logs(&primary);
    primary
}

fn clean_up_small_logs(primary: &RedDBRuntime) {
    let replication = primary.primary_replication().expect("");
    replication.set_cleanup_min_bytes_for_test(0);
}

fn serve(primary: &RedDBRuntime, listener: std::net::TcpListener) -> tokio::task::JoinHandle<()> {
    let address = listener.local_addr().expect("").to_string();
    let server = RedDBGrpcServer::with_options(
        primary.clone(),
        GrpcServerOptions {
            bind_addr: address,
            tls: None,
        },
        Arc::new(AuthStore::new(AuthConfig::default())),
    );
    tokio::spawn(async move {
        let _ = server.serve_on(listener).await;
    })
}

fn open_replica(directory: &Path, address: &str) -> RedDBRuntime {
    let mut replication = ReplicationConfig::replica(format!("http://{address}"));
    replication.poll_interval_ms = 20;
    RedDBRuntime::with_options(
        RedDBOptions::persistent(directory.join("replica.rdb")).with_replication(replication),
    )
    .expect("")
}

fn rows_below(server: &RedDBRuntime, end: u64) -> u64 {
    server
        .execute_query(&format!("SELECT id FROM items WHERE id < {end}"))
        .map_or(0, |answer| answer.result.records.len() as u64)
}

fn insert_thousand(primary: &RedDBRuntime, first: u64) {
    let rows: Vec<_> = (first..first + 1_000)
        .map(|id| format!("({id}, 'row {id}')"))
        .collect();
    primary.exec(&format!(
        "INSERT INTO items (id, note) VALUES {}",
        rows.join(",")
    ));
}

fn oldest(primary: &RedDBRuntime) -> u64 {
    let replication = primary.primary_replication().expect("");
    let log = replication.logical_wal_spool.as_ref().expect("");
    log.oldest_lsn().expect("").expect("")
}

fn assert_kept(primary: &RedDBRuntime, since: u64, head: u64) {
    let replication = primary.primary_replication().expect("");
    replication.sync_durable_projections().expect("");
    let log = replication.logical_wal_spool.as_ref().expect("");
    let kept: Vec<_> = log
        .read_since(since, usize::MAX)
        .expect("")
        .into_iter()
        .map(|(lsn, _)| lsn)
        .take_while(|lsn| *lsn <= head)
        .collect();
    let differs = (since + 1..=head)
        .zip(kept.iter().map(Some).chain(std::iter::repeat(None)))
        .find(|(expected, lsn)| Some(expected) != *lsn);
    assert!(differs.is_none() && kept.len() as u64 == head - since);
}

fn wait_for(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(60);
    while !done() {
        assert!(Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(50));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_log_gets_shorter_while_a_replica_follows() {
    let directory = tempfile::tempdir().expect("");
    let primary = open_primary(directory.path());
    primary.exec("CREATE TABLE items (id INTEGER, note TEXT)");
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("");
    let address = listener.local_addr().expect("").to_string();
    let server = serve(&primary, listener);
    let folder = directory.path().to_owned();
    tokio::task::spawn_blocking(move || {
        let replica = open_replica(&folder, &address);
        let log = primary.primary_replication().expect("");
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
        let head = primary.primary_logical_head_lsn();
        log.ack_replica_lsn("away", head, head);
        let mut id = 5_000;
        wait_for("the log gets shorter", || {
            primary.exec(&format!(
                "INSERT INTO items (id, note) VALUES ({id}, 'more')"
            ));
            id += 1;
            oldest(&primary) > away_since + 2_048
        });
        wait_for("the replica has every row", has_all);
        assert_kept(&primary, head, primary.primary_logical_head_lsn());
        let rows = replica.exec("SELECT id FROM items");
        assert_eq!(rows.result.records.len() as u64, id);
    })
    .await
    .expect("");
    server.abort();
}

#[test]
fn child_that_stops_inside_the_cleanup() {
    let Some(directory) = std::env::var_os(CHILD_ENV) else {
        return;
    };
    let directory = Path::new(&directory);
    let primary = open_primary(directory);
    primary.exec("CREATE TABLE items (id INTEGER, note TEXT)");
    let base = primary.primary_logical_head_lsn();
    let log = primary.primary_replication().expect("");
    log.ensure_replica_registered("fast", base);
    log.ensure_replica_registered("late", base);
    for first in 0..10 {
        insert_thousand(&primary, first * 1_000);
    }
    let head = primary.primary_logical_head_lsn();
    assert_eq!(head, base + 10_000);
    std::fs::write(directory.join("base"), base.to_string()).expect("");
    let tokio = tokio::runtime::Runtime::new().expect("");
    if let Ok(address) = std::env::var(ADDRESS_ENV) {
        let _context = tokio.enter();
        serve(&primary, std::net::TcpListener::bind(address).expect(""));
        wait_for("the replica has every row", || {
            let slots = log.slot_snapshots();
            slots.iter().any(|slot| {
                !["fast", "late"].contains(&slot.replica_id.as_str()) && slot.restart_lsn >= head
            })
        });
        std::fs::write(directory.join("followed"), "").expect("");
        wait_for("the replica is stopped", || directory.join("go").exists());
    }
    log.ack_replica_lsn("late", base + 9_000, base + 9_000);
    let mut inserted = std::fs::File::create(directory.join("inserted")).expect("");
    let (started, first_row) = std::sync::mpsc::channel();
    let writer = primary.clone();
    std::thread::spawn(move || {
        for id in 10_000..13_000 {
            writer.exec(&format!(
                "INSERT INTO items (id, note) VALUES ({id}, 'beside')"
            ));
            inserted.write_all(b".").expect("");
            let _ = started.send(());
        }
    });
    first_row.recv().expect("");
    let _ = primary.ack_primary_replica_lsn_and_prune("fast", head, head, 0, 0);
}

#[test]
fn a_kill_during_the_cleanup_keeps_what_a_replica_needs() {
    for (point, shortened) in [
        ("logical_wal_rewrite_before_rename", false),
        ("logical_wal_rewrite_after_rename", true),
    ] {
        let directory = tempfile::tempdir().expect("");
        let status = std::process::Command::new(std::env::current_exe().expect(""))
            .args([
                "--exact",
                "replication_log_cleanup::child_that_stops_inside_the_cleanup",
            ])
            .env(CHILD_ENV, directory.path())
            .env(CRASH_ENV, point)
            .status()
            .expect("");
        assert_eq!(status.code(), Some(173));
        let base: u64 = std::fs::read_to_string(directory.path().join("base"))
            .expect("")
            .parse()
            .expect("");
        let inserted = std::fs::metadata(directory.path().join("inserted"))
            .expect("")
            .len();
        let needed = base + 9_000;
        let primary = open_primary(directory.path());
        let head = primary.primary_logical_head_lsn();
        assert!(head >= base + 10_000 + inserted);
        assert_eq!(oldest(&primary) > base + 2_048, shortened);
        let replication = primary.primary_replication().expect("");
        let log = replication.logical_wal_spool.as_ref().expect("");
        let resumes = || {
            let first = log.oldest_lsn().expect("");
            replication.slot_rebootstrap_reason("late", needed, first)
        };
        assert_eq!(resumes(), None);
        assert_kept(&primary, needed, head);
        insert_thousand(&primary, 20_000);
        replication.ack_replica_lsn("late", needed + 500, needed + 500);
        let head = primary.primary_logical_head_lsn();
        primary
            .ack_primary_replica_lsn_and_prune("fast", head, head, 0, 0)
            .expect("");
        assert!(oldest(&primary) > base + 2_048);
        assert_eq!(resumes(), None);
        assert_kept(&primary, needed, head);
    }
}

#[test]
fn a_replica_gets_every_confirmed_row_after_a_kill_during_the_cleanup() {
    for point in [
        "logical_wal_rewrite_before_rename",
        "logical_wal_rewrite_after_rename",
    ] {
        let directory = tempfile::tempdir().expect("");
        let folder = directory.path();
        let address = {
            let free = std::net::TcpListener::bind("127.0.0.1:0").expect("");
            free.local_addr().expect("").to_string()
        };
        let mut child = std::process::Command::new(std::env::current_exe().expect(""))
            .args([
                "--exact",
                "replication_log_cleanup::child_that_stops_inside_the_cleanup",
            ])
            .env(CHILD_ENV, folder)
            .env(CRASH_ENV, point)
            .env(ADDRESS_ENV, &address)
            .spawn()
            .expect("");
        wait_for("the child listens", || {
            std::net::TcpStream::connect(&address).is_ok()
        });
        let replica = open_replica(folder, &address);
        wait_for("the replica follows", || folder.join("followed").exists());
        wait_for("the replica has the first rows", || {
            rows_below(&replica, 10_000) == 10_000
        });
        replica.graceful_shutdown(false).expect("");
        drop(replica);
        std::fs::write(folder.join("go"), "").expect("");
        let status = child.wait().expect("");
        assert_eq!(status.code(), Some(173));
        let beside = std::fs::metadata(folder.join("inserted")).expect("");
        let confirmed = 10_000 + beside.len();
        assert!(confirmed > 10_000);
        let primary = open_primary(folder);
        assert_eq!(rows_below(&primary, confirmed), confirmed);
        let tokio = tokio::runtime::Runtime::new().expect("");
        let _context = tokio.enter();
        let server = serve(&primary, std::net::TcpListener::bind(&address).expect(""));
        let replica = open_replica(folder, &address);
        wait_for("the replica has every confirmed row", || {
            rows_below(&replica, confirmed) == confirmed
        });
        assert_eq!(primary.replication_full_resync_count(), 0);
        insert_thousand(&primary, 20_000);
        let all = rows_below(&primary, u64::from(u32::MAX));
        wait_for("the replica has the new rows", || {
            rows_below(&replica, u64::from(u32::MAX)) == all
        });
        server.abort();
    }
}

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
            if let Some(during_upload) = self.during_upload.lock().expect("").take() {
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

fn write_and_confirm(primary: &RedDBRuntime, first: u64) {
    for thousand in 0..4 {
        insert_thousand(primary, first + thousand * 1_000);
    }
    let head = primary.primary_logical_head_lsn();
    primary
        .ack_primary_replica_lsn_and_prune("fast", head, head, 0, 0)
        .expect("");
}

#[test]
fn a_cleanup_keeps_what_the_next_backup_needs() {
    let directory = tempfile::tempdir().expect("");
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
    let primary = RedDBRuntime::with_options(options).expect("");
    clean_up_small_logs(&primary);
    primary.exec("CREATE TABLE items (id INTEGER, note TEXT)");
    let log = primary.primary_replication().expect("");
    log.ensure_replica_registered("fast", primary.primary_logical_head_lsn());
    insert_thousand(&primary, 0);
    let writer = primary.clone();
    *backend.during_upload.lock().expect("") =
        Some(Box::new(move || write_and_confirm(&writer, 1_000)));
    let backup = || primary.trigger_backup().expect("");
    assert!(backup().uploaded);
    let (head, archived) = primary.wal_archive_progress();
    assert!(archived > 0 && archived + 4_000 <= head);
    assert_kept(&primary, archived, head);
    write_and_confirm(&primary, 5_000);
    assert_kept(&primary, archived, primary.primary_logical_head_lsn());
    assert!(backup().uploaded);
    write_and_confirm(&primary, 9_000);
    assert!(oldest(&primary) > archived + 4_000);
}
