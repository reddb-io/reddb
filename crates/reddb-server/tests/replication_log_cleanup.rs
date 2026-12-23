//! B-611: a primary shortens its replication log while its replicas follow,
//! and never removes a record that one of them still needs.
use std::path::Path;
use std::time::{Duration, Instant};

use reddb_server::auth::{AuthConfig, AuthStore};
use reddb_server::replication::ReplicationConfig;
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
        std::sync::Arc::new(AuthStore::new(AuthConfig::default())),
    );
    let server = tokio::spawn(async move { server.serve_on(listener).await });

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
