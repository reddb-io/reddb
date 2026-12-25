//! The points of one `INSERT` are stored as a whole or not at all, also when
//! the server is killed (B-1009).

use crate::replication::cdc::ChangeRecord;
use crate::runtime::MutationTestPhase;
use crate::{RedDBOptions, RedDBRuntime};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

fn primary(directory: &tempfile::TempDir) -> RedDBRuntime {
    // The files of a server, not the single one of an embedded database.
    let options = RedDBOptions::persistent(directory.path().join("primary.rdb"))
        .with_storage_profile(crate::StorageDeployPreset::PrimaryReplicaDev.selection())
        .expect("profile")
        .with_replication(crate::replication::ReplicationConfig::primary());
    RedDBRuntime::with_options(options).expect("primary")
}

fn run(runtime: &RedDBRuntime, sql: &str) -> usize {
    let result = runtime.execute_query(sql);
    let result = result.unwrap_or_else(|error| panic!("{sql}: {error}"));
    result.result.records.len()
}

fn copy_files(from: &std::path::Path, to: &std::path::Path) {
    std::fs::create_dir_all(to).expect("folder");
    for entry in std::fs::read_dir(from).expect("files") {
        let entry = entry.expect("file");
        let target = to.join(entry.file_name());
        if entry.file_type().expect("type").is_dir() {
            copy_files(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).expect("copy");
        }
    }
}

const THREE_POINTS: &str = "INSERT INTO t (metric, value, tags, timestamp) VALUES \
    ('a', 1.5, '{\"host\":\"x\"}', 1000), ('b', 1.5, '{\"host\":\"y\"}', 2000), \
    ('c', 1.5, '{\"host\":\"z\"}', 3000)";

/// A checkpoint as soon as something of a statement is stored, and then a kill.
#[test]
fn a_kill_never_leaves_a_part_of_a_statement_with_points() {
    for replicated in [true, false] {
        let open = |directory: &tempfile::TempDir| {
            if replicated {
                return primary(directory);
            }
            let options = RedDBOptions::persistent(directory.path().join("primary.rdb"));
            RedDBRuntime::with_options(options).expect("server")
        };
        let directory = tempfile::tempdir().expect("directory");
        let killed = Arc::new(tempfile::tempdir().expect("directory"));
        let runtime = open(&directory);
        run(&runtime, "CREATE TIMESERIES t");
        let points = Arc::new(AtomicUsize::new(0));
        let hook = {
            let (runtime, points, killed) = (runtime.clone(), points.clone(), killed.clone());
            let from = directory.path().to_path_buf();
            move |table: &str, phase| {
                if table != "t"
                    || phase != MutationTestPhase::PointsStored
                    || points.fetch_add(1, Ordering::AcqRel) != 0
                {
                    return;
                }
                let other = runtime.clone();
                std::thread::spawn(move || {
                    other.checkpoint().expect("checkpoint");
                    assert_eq!(run(&other, "SELECT metric FROM t"), 3);
                })
                .join()
                .expect("another connection");
                copy_files(&from, killed.path());
            }
        };
        let indexes = runtime.index_store_ref();
        indexes.set_mutation_test_hook(Some(Arc::new(hook)));
        run(&runtime, THREE_POINTS);
        runtime.index_store_ref().set_mutation_test_hook(None);
        assert_eq!(points.load(Ordering::Acquire), 1);
        assert_eq!(run(&runtime, "SELECT metric FROM t"), 3);
        let restarted = open(&killed);
        assert_eq!(run(&restarted, "SELECT metric FROM t"), 3, "{replicated}");
        drop(runtime);
        assert_eq!(run(&open(&directory), "SELECT metric FROM t"), 3);
    }
}

/// How many changes of `t` this primary has for its replicas after `from`.
fn sent_since(runtime: &RedDBRuntime, from: u64) -> usize {
    let primary = runtime.primary_replication().expect("primary");
    primary.sync_durable_projections().expect("sent");
    let spool = primary.logical_wal_spool.as_ref().expect("records");
    let sent = spool.read_since(from, 10_000).expect("records");
    let sent = sent
        .iter()
        .map(|(_, bytes)| ChangeRecord::decode(bytes).expect("record"));
    sent.filter(|record| record.collection == "t").count()
}

/// The files of the log below `folder`.
fn log_files(folder: &std::path::Path, found: &mut Vec<std::path::PathBuf>) {
    for entry in std::fs::read_dir(folder).expect("files") {
        let path = entry.expect("file").path();
        let name = path.file_name().expect("name").to_string_lossy();
        if path.is_dir() {
            log_files(&path, found);
        } else if name.contains("rdb-uwal") {
            found.push(path);
        }
    }
}

/// A kill while the statement is being written to the log (B-1085): wherever
/// the log ends, all of its points are there or none, for the replicas too.
#[test]
fn a_log_that_ends_inside_a_statement_has_none_of_its_points() {
    let directory = tempfile::tempdir().expect("directory");
    let before = tempfile::tempdir().expect("directory");
    let after = tempfile::tempdir().expect("directory");
    let runtime = primary(&directory);
    run(&runtime, "CREATE TIMESERIES t");
    // From here on the series are known.
    run(&runtime, THREE_POINTS);
    assert!(sent_since(&runtime, 0) >= 3);
    let from = runtime
        .primary_replication()
        .expect("primary")
        .current_logical_lsn();
    copy_files(directory.path(), before.path());
    run(&runtime, THREE_POINTS);
    copy_files(directory.path(), after.path());

    let mut logs = Vec::new();
    log_files(after.path(), &mut logs);
    let (mut without, mut with) = (0, 0);
    for log in logs {
        let name = log.strip_prefix(after.path()).expect("below the folder");
        let new = std::fs::read(&log).expect("log");
        let old = std::fs::read(before.path().join(name)).unwrap_or_default();
        let differs = |at: &usize| old.get(*at) != Some(&new[*at]);
        let Some(first) = (0..new.len()).find(differs) else {
            continue;
        };
        let end = (first..new.len()).rfind(differs).expect("a last one") + 1;
        let mut cuts: Vec<_> = (0..24).map(|n| first + (end - first) * n / 24).collect();
        // Without the checksum at its end. A write with only a part of it can
        // also be damage, and the server does not start with it.
        cuts.extend([end - 4, end]);
        for cut in cuts {
            let killed = tempfile::tempdir().expect("directory");
            copy_files(before.path(), killed.path());
            let mut bytes = new[..cut].to_vec();
            bytes.extend(old.iter().skip(cut));
            std::fs::write(killed.path().join(name), bytes).expect("cut log");
            let restarted = primary(&killed);
            let points = run(&restarted, "SELECT metric FROM t");
            let case = format!("{} of {first}..{end}", cut);
            assert!(points == 3 || points == 6, "{case}: {points}");
            assert_eq!(sent_since(&restarted, from), points - 3, "{case}");
            if points == 3 {
                without += 1;
            } else {
                with += 1;
            }
        }
    }
    assert!(without > 0 && with > 0, "{without} without, {with} with");
}

/// The first point of a refused statement goes too, but its series stays: a
/// later point uses it, and has its tags after a kill.
#[test]
fn a_refused_statement_leaves_no_points() {
    let directory = tempfile::tempdir().expect("directory");
    let killed = tempfile::tempdir().expect("directory");
    let runtime = primary(&directory);
    run(&runtime, "CREATE TIMESERIES t");
    let from = runtime
        .primary_replication()
        .expect("primary")
        .current_logical_lsn();
    let refused = "INSERT INTO t (metric, value, tags, timestamp) VALUES \
        ('a', 1.5, '{\"host\":\"x\"}', 1000), (NULL, 1.5, '{\"host\":\"y\"}', 2000)";
    runtime.execute_query(refused).expect_err("no metric");
    assert_eq!(run(&runtime, "SELECT metric FROM t"), 0);
    let primary_side = runtime.primary_replication().expect("primary");
    primary_side.sync_durable_projections().expect("sent");
    let spool = primary_side.logical_wal_spool.as_ref().expect("records");
    let sent = spool.read_since(from, 10_000).expect("records");
    let sent = sent
        .iter()
        .map(|(_, bytes)| ChangeRecord::decode(bytes).expect("record"))
        .filter(|record| record.collection == "t")
        .count();
    assert_eq!(sent, 0);
    drop(primary_side);
    let point = "INSERT INTO t (metric, value, tags, timestamp) VALUES \
        ('a', 2.5, '{\"host\":\"x\"}', 3000)";
    run(&runtime, point);
    copy_files(directory.path(), killed.path());
    let restarted = primary(&killed);
    let tagged = "SELECT metric FROM t WHERE tags.host = 'x'";
    assert_eq!(run(&runtime, tagged), 1);
    assert_eq!(run(&restarted, tagged), 1);
    assert_eq!(run(&restarted, "SELECT metric FROM t"), 1);
}

/// A series that was new in a transaction stays known after a `ROLLBACK`, so
/// a point that uses it later has its tags after a kill, and no other series
/// gets its number.
#[test]
fn a_series_outlives_the_transaction_that_added_it() {
    let point = |host: &str, time: u32| {
        format!(
            "INSERT INTO t (metric, value, tags, timestamp) VALUES \
             ('a', 1.5, '{{\"host\":\"{host}\"}}', {time})"
        )
    };
    let refused = "INSERT INTO t (metric, value, tags, timestamp) VALUES \
        ('a', 1.5, '{\"host\":\"x\"}', 1000), (NULL, 1.5, '{\"host\":\"y\"}', 2000)";
    let x = point("x", 1000);
    let cases: [&[&str]; 4] = [
        &["BEGIN", &x, "ROLLBACK"],
        &[
            "BEGIN",
            "SAVEPOINT s",
            &x,
            "ROLLBACK TO SAVEPOINT s",
            "COMMIT",
        ],
        &[
            "BEGIN",
            "SAVEPOINT s",
            &x,
            "ROLLBACK TO SAVEPOINT s",
            "ROLLBACK",
        ],
        &["BEGIN", refused, "ROLLBACK"],
    ];
    for case in cases {
        let directory = tempfile::tempdir().expect("directory");
        let killed = tempfile::tempdir().expect("directory");
        let runtime = primary(&directory);
        run(&runtime, "CREATE TIMESERIES t");
        for sql in case {
            let answer = runtime.execute_query(sql);
            assert_eq!(answer.is_err(), *sql == refused, "{case:?}: {sql}");
        }
        run(&runtime, &point("x", 3000));
        copy_files(directory.path(), killed.path());
        let restarted = primary(&killed);
        run(&restarted, &point("z", 4000));
        for host in ["x", "z"] {
            let sql = format!("SELECT metric FROM t WHERE tags.host = '{host}'");
            assert_eq!(run(&restarted, &sql), 1, "{case:?}: {host}");
        }
    }
}

/// Another connection may use a series before the transaction that added it
/// ends. Its points keep their tags after a kill.
#[test]
fn a_series_is_saved_before_another_connection_uses_it() {
    use crate::runtime::mvcc::set_current_connection_id;
    let directory = tempfile::tempdir().expect("directory");
    let killed = tempfile::tempdir().expect("directory");
    let runtime = primary(&directory);
    run(&runtime, "CREATE TIMESERIES t");
    let point = "INSERT INTO t (metric, value, tags, timestamp) VALUES         ('a', 1.5, '{\"host\":\"x\"}', 1000)";
    set_current_connection_id(9101);
    run(&runtime, "BEGIN");
    run(&runtime, point);
    set_current_connection_id(9102);
    run(&runtime, point);
    copy_files(directory.path(), killed.path());
    set_current_connection_id(9101);
    run(&runtime, "ROLLBACK");
    let restarted = primary(&killed);
    let tagged = "SELECT metric FROM t WHERE tags.host = 'x'";
    assert_eq!(run(&restarted, tagged), 1);
}
