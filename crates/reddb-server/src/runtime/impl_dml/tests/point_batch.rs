use super::{pause_insert_batch, INSERT_PAUSE};
use crate::api::DurabilityMode;
use crate::replication::cdc::ChangeRecord;
use crate::replication::logical::{ApplyMode, LogicalChangeApplier};
use crate::replication::ReplicationConfig;
use crate::runtime::mvcc::set_current_connection_id;
use crate::storage::profile::StorageDeployPreset;
use crate::{RedDBOptions, RedDBRuntime};
use std::path::Path;
use std::sync::mpsc;
use std::time::Duration;

const CREATE: &str = "CREATE TIMESERIES k_points";
const BATCH: &str = "INSERT INTO k_points (metric, value, timestamp) VALUES
    ('a', 1.5, 1798259355313954770), ('b', 1.5, 1798259355313959622),
    ('c', 1.5, 1798259355313959623)";

fn primary(root: &Path) -> RedDBRuntime {
    let options = RedDBOptions::persistent(root.join("data.rdb"))
        .with_storage_profile(StorageDeployPreset::PrimaryReplicaDev.selection())
        .unwrap()
        .with_durability_mode(DurabilityMode::WalDurableGrouped)
        .with_replication(ReplicationConfig::primary());
    RedDBRuntime::with_options(options).unwrap()
}

fn seed(root: &Path) -> RedDBRuntime {
    let rt = primary(root);
    rt.execute_query(CREATE).unwrap();
    rt.checkpoint().unwrap();
    let cursor = rt.primary_replication().unwrap().current_logical_lsn();
    std::fs::write(root.join("cursor"), cursor.to_string()).unwrap();
    let result = rt.execute_query(
        "INSERT INTO k_points (metric, value, timestamp) VALUES ('prior', 1.5, 1798259355313954000)"
    ).unwrap();
    assert_eq!(result.affected_rows, 1);
    rt
}

fn metrics(rt: &RedDBRuntime) -> String {
    let rows = rt.execute_query("SELECT metric FROM k_points").unwrap();
    let mut names = rows
        .result
        .records
        .iter()
        .map(|row| row.get("metric").unwrap().plain_text())
        .collect::<Vec<_>>();
    names.sort();
    names.join(",")
}

fn shutdown(rt: &RedDBRuntime) {
    let report = rt.graceful_shutdown(false).unwrap();
    assert!(report.flushed_wal && report.final_checkpoint);
}

fn check_recovery(root: &Path, visible: String, expected: &str) {
    let reopened = primary(root);
    let recovered = metrics(&reopened);
    let replica = RedDBRuntime::in_memory().unwrap();
    replica.execute_query(CREATE).unwrap();
    let sender = reopened.primary_replication().unwrap();
    sender.sync_durable_projections().unwrap();
    let cursor = std::fs::read_to_string(root.join("cursor"))
        .unwrap()
        .parse()
        .unwrap();
    let spool = sender.logical_wal_spool.as_ref().unwrap();
    let entries = spool.read_since(cursor, 100).unwrap();
    for (_, bytes) in &entries {
        let change = ChangeRecord::decode(bytes).unwrap();
        LogicalChangeApplier::apply_record(&replica.db(), &change, ApplyMode::Replica).unwrap();
    }
    let applied = metrics(&replica);
    eprintln!(
        "visible={visible} reopened={recovered} logical_records={} replayed={applied}",
        entries.len()
    );
    assert_eq!([visible, recovered, applied], [expected; 3]);
}

#[test]
fn b1245_acknowledged_batch_survives_shutdown_and_replay() {
    let dir = tempfile::tempdir().unwrap();
    let rt = seed(dir.path());
    assert_eq!(rt.execute_query(BATCH).unwrap().affected_rows, 3);
    let visible = metrics(&rt);
    shutdown(&rt);
    drop(rt);
    check_recovery(dir.path(), visible, "a,b,c,prior");
}

#[test]
fn b1245_bad_third_point_leaves_no_prefix() {
    let dir = tempfile::tempdir().unwrap();
    let rt = seed(dir.path());
    pause_insert_batch(2, || {});
    let error = rt
        .execute_query(&BATCH.replace("'c', 1.5", "'c', 'bad'"))
        .unwrap_err();
    assert!(error.to_string().contains("metric 'c'"), "{error}");
    INSERT_PAUSE.with(|slot| assert!(slot.take().is_none(), "did not reach point two"));
    let visible = metrics(&rt);
    shutdown(&rt);
    drop(rt);
    check_recovery(dir.path(), visible, "prior");
}

#[test]
fn b1245_shutdown_between_points_leaves_no_prefix() {
    const CHILD: &str = "REDDB_TEST_POINT_SHUTDOWN";
    if let Some(root) = std::env::var_os(CHILD) {
        let root = Path::new(&root);
        let rt = seed(root);
        let start = rt.primary_replication().unwrap().current_logical_lsn();
        let writer = rt.clone();
        let (paused, ready) = mpsc::channel();
        let (_hold, stopped) = mpsc::channel::<()>();
        std::thread::spawn(move || {
            set_current_connection_id(124_501);
            pause_insert_batch(2, move || {
                paused.send(()).unwrap();
                // An unexpected lock wait during shutdown must fail this child.
                let _ = stopped.recv_timeout(Duration::from_secs(60));
                std::process::exit(76);
            });
            writer.execute_query(BATCH).unwrap();
        });
        ready.recv_timeout(Duration::from_secs(30)).unwrap();
        set_current_connection_id(124_502);
        std::fs::write(root.join("visible"), metrics(&rt)).unwrap();
        assert_eq!(
            rt.primary_replication().unwrap().current_logical_lsn(),
            start
        );
        shutdown(&rt);
        // Exit after the server's final checkpoint, without unwinding the writer.
        std::process::exit(73);
    }
    let dir = tempfile::tempdir().unwrap();
    let child = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "runtime::impl_dml::tests::point_batch::b1245_shutdown_between_points_leaves_no_prefix",
            "--test-threads=1",
            "--nocapture",
        ])
        .env(CHILD, dir.path())
        .output()
        .unwrap();
    assert_eq!(
        child.status.code(),
        Some(73),
        "{}",
        String::from_utf8_lossy(&child.stderr)
    );
    let visible = std::fs::read_to_string(dir.path().join("visible")).unwrap();
    check_recovery(dir.path(), visible, "prior");
}

#[test]
fn b1245_failed_batch_keeps_the_series_limit() {
    let dir = tempfile::tempdir().unwrap();
    let rt = primary(dir.path());
    rt.execute_query(CREATE).unwrap();
    rt.execute_query("SET CONFIG storage.time_series.max_series_per_collection = 2")
        .unwrap();
    let two = r#"INSERT INTO k_points (metric, value, tags, timestamp) VALUES
        ('load', 1, {"host":"a"}, 1000), ('load', 2, {"host":"b"}, 2000)"#;
    let bad = format!(r#"{two}, ('load', 'bad', {{"host":"c"}}, 3000)"#);
    assert!(rt
        .execute_query(&bad)
        .unwrap_err()
        .to_string()
        .contains("must be a number"));
    assert_eq!(metrics(&rt), "");
    let third = r#"INSERT INTO k_points (metric, value, tags, timestamp)
        VALUES ('load', 3, {"host":"c"}, 3000)"#;
    let check_limit = |rt: &RedDBRuntime| {
        let error = rt.execute_query(third).unwrap_err();
        assert!(error.to_string().contains("ceiling of 2"), "{error}");
    };
    check_limit(&rt);
    shutdown(&rt);
    drop(rt);
    let rt = primary(dir.path());
    // Isolate the shared series registry from the saved configuration bug (B-1235).
    rt.execute_query("SET CONFIG storage.time_series.collections.k_points.max_series = 2")
        .unwrap();
    assert_eq!(metrics(&rt), "");
    check_limit(&rt);
    assert_eq!(rt.execute_query(two).unwrap().affected_rows, 2);
    assert_eq!(metrics(&rt), "load,load");
}
