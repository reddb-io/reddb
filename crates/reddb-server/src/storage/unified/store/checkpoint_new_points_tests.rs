//! A checkpoint writes only the new points of a time series, packed as a copy
//! of the whole collection packs them (B-1080).

use super::*;
use crate::runtime::mvcc::set_current_connection_id;
use crate::{RedDBOptions, RedDBRuntime};
use std::collections::BTreeMap;

const HOSTS: [&str; 4] = ["a", "b", "c", "d"];
/// Points of a short metric are smaller loose than packed.
const METRIC: &str = "container_memory_working_set_bytes_over_the_last_five_minutes";

fn open(path: &std::path::Path) -> RedDBRuntime {
    let mut runtime = RedDBRuntime::with_options(
        RedDBOptions::persistent(path)
            .with_memory_budget(64 * 1024 * 1024)
            .with_bounded_disk_residency(true),
    )
    .expect("server");
    runtime.stop_background_tasks_for_test();
    runtime
}

fn run(runtime: &RedDBRuntime, sql: &str) -> Vec<crate::storage::query::unified::UnifiedRecord> {
    let result = runtime.execute_query(sql);
    let result = result.unwrap_or_else(|error| panic!("{}: {error}", &sql[..sql.len().min(160)]));
    result.result.records
}

/// The points a client was told are stored: value -> (host, timestamp). No two
/// have the same value.
#[derive(Default)]
struct Points {
    known: BTreeMap<u64, (&'static str, u64)>,
    next: u64,
}

impl Points {
    /// `count` points per host, one host after the other, from `time` on.
    fn statement(&mut self, count: u64, time: u64) -> String {
        let mut values = Vec::new();
        for host in HOSTS {
            for at in 0..count {
                self.next += 1;
                self.known.insert(self.next, (host, time + at));
                values.push(format!(
                    "('{METRIC}', {}, '{{\"host\":\"{host}\"}}', {})",
                    self.next,
                    time + at
                ));
            }
        }
        format!(
            "INSERT INTO t (metric, value, tags, timestamp) VALUES {}",
            values.join(",")
        )
    }

    fn check(&self, runtime: &RedDBRuntime, when: &str) {
        let mut found = BTreeMap::new();
        for host in HOSTS {
            let sql = format!("SELECT value, timestamp FROM t WHERE tags.host = '{host}'");
            for record in run(runtime, &sql) {
                let number = |name: &str| {
                    let text = record.get(name).expect(name).display_string();
                    text.parse::<f64>().expect("a number") as u64
                };
                let twice = found.insert(number("value"), (host, number("timestamp")));
                assert!(twice.is_none(), "{when}: a point is there twice");
            }
        }
        let missing: Vec<_> = self
            .known
            .iter()
            .filter(|(value, point)| found.get(*value) != Some(*point))
            .take(5)
            .collect();
        assert!(missing.is_empty(), "{when}: missing or wrong {missing:?}");
        assert_eq!(found.len(), self.known.len(), "{when}: points too many");
        let count = run(runtime, "SELECT COUNT(*) AS n FROM t");
        let count = count[0].get("n").expect("n").display_string();
        assert_eq!(count, self.known.len().to_string(), "{when}: COUNT(*)");
    }
}

/// How often this checkpoint copied the whole table.
fn copies_of_a_checkpoint(runtime: &RedDBRuntime) -> Vec<String> {
    super::super::take_republished_collections();
    runtime.checkpoint().expect("checkpoint");
    let mut copied = super::super::take_republished_collections();
    copied.retain(|entry| entry.starts_with("t:"));
    copied
}

/// (packed, all) records in the saved table.
fn saved(runtime: &RedDBRuntime) -> (usize, usize) {
    let store = runtime.db().store();
    let tree = Arc::clone(store.btree_indices.read().get("t").expect("saved table"));
    let mut cursor = tree.cursor_first().expect("cursor");
    let (mut packed, mut all) = (0, 0);
    while let Some((_, record)) = cursor.next().expect("record") {
        let plain = saved_record(Some(record.clone())).expect("a readable record");
        packed += usize::from(plain != Some(record));
        all += 1;
    }
    (packed, all)
}

/// The files of the server as a kill at this moment leaves them.
fn killed(directory: &tempfile::TempDir) -> tempfile::TempDir {
    let copy = tempfile::tempdir().expect("directory");
    for entry in std::fs::read_dir(directory.path()).expect("files") {
        let entry = entry.expect("file");
        if entry.file_type().expect("type").is_file() {
            std::fs::copy(entry.path(), copy.path().join(entry.file_name())).expect("copy");
        }
    }
    copy
}

#[test]
fn a_checkpoint_writes_only_the_new_points() {
    let directory = tempfile::tempdir().expect("directory");
    let runtime = open(&directory.path().join("points.rdb"));
    set_current_connection_id(1);
    run(&runtime, "CREATE TIMESERIES t");
    let mut points = Points::default();
    let mut time = 1_000_000;
    for _ in 0..20 {
        run(&runtime, &points.statement(40, time));
        time += 40;
    }
    runtime.checkpoint().expect("first copy");
    points.check(&runtime, "first copy");
    let (packed, all) = saved(&runtime);
    assert_eq!(all, points.known.len());
    assert!(packed * 10 > all * 9, "first copy packed {packed} of {all}");

    for round in 0..4u64 {
        // New points, one that comes late, and one more at a known time.
        for _ in 0..3 {
            run(&runtime, &points.statement(40, time));
            time += 40;
        }
        run(&runtime, &points.statement(1, 500_000 + round));
        run(&runtime, &points.statement(1, 1_000_000));
        // One transaction is rolled back, another one stays open meanwhile.
        run(&runtime, "BEGIN");
        run(
            &runtime,
            "INSERT INTO t (metric, value, tags, timestamp) VALUES \
             ('load', 900000001, '{\"host\":\"a\"}', 7), ('load', 900000002, '{\"host\":\"a\"}', 8)",
        );
        run(&runtime, "ROLLBACK");
        set_current_connection_id(2);
        run(&runtime, "BEGIN");
        let open_points = points.statement(8, time);
        let (kept, next) = (points.known.clone(), points.next);
        run(&runtime, &open_points);
        time += 8;
        set_current_connection_id(1);

        let copied = copies_of_a_checkpoint(&runtime);
        assert_eq!(copied, Vec::<String>::new(), "round {round}");
        // What is still open is not there after a kill.
        points.known.retain(|value, _| *value <= next - 32);
        points.check(&runtime, "beside an open transaction");
        let copy = killed(&directory);
        points.check(&open(&copy.path().join("points.rdb")), "after a kill");
        points.known = kept;

        set_current_connection_id(2);
        run(&runtime, "COMMIT");
        set_current_connection_id(1);
        points.check(&runtime, "after the commit");
        let copied = copies_of_a_checkpoint(&runtime);
        assert_eq!(copied, Vec::<String>::new(), "round {round}, committed");
        points.check(&runtime, "after the second checkpoint");
    }

    let (packed, all) = saved(&runtime);
    assert_eq!(all, points.known.len());
    assert!(packed * 10 > all * 9, "{packed} of {all} are packed");
    // A checkpoint without a change writes no point again, which would be loose.
    assert_eq!(copies_of_a_checkpoint(&runtime), Vec::<String>::new());
    assert_eq!(saved(&runtime), (packed, all));

    // A point goes, its neighbours in the block stay.
    let gone = [3, 1_100, 3_500];
    for value in gone {
        run(&runtime, &format!("DELETE FROM t WHERE value = {value}"));
        points.known.remove(&value).expect("a known point");
    }
    points.check(&runtime, "after a delete");
    let copied = copies_of_a_checkpoint(&runtime);
    assert_eq!(copied, Vec::<String>::new(), "deletes");
    points.check(&runtime, "after the checkpoint of the deletes");
    let copy = killed(&directory);
    points.check(&open(&copy.path().join("points.rdb")), "deletes and a kill");

    drop(runtime);
    let runtime = open(&directory.path().join("points.rdb"));
    points.check(&runtime, "after a restart");
    run(&runtime, &points.statement(40, time));
    let copied = copies_of_a_checkpoint(&runtime);
    assert_eq!(copied, Vec::<String>::new(), "after a restart");
    points.check(&runtime, "after a restart and a checkpoint");
}

/// The first block of the file comes with a small checkpoint: the file must say
/// that it has blocks before the first one is in it.
#[test]
fn the_first_block_of_a_file_survives_a_kill() {
    let directory = tempfile::tempdir().expect("directory");
    let runtime = open(&directory.path().join("first.rdb"));
    set_current_connection_id(1);
    run(&runtime, "CREATE TIMESERIES t");
    let mut points = Points::default();
    // Neighbours of different series are never packed.
    for time in 0..600 {
        run(&runtime, &points.statement(1, time));
    }
    runtime.checkpoint().expect("first copy");
    assert_eq!(saved(&runtime), (0, 2_400));

    // Killed after the packing and before the first page with a block.
    let block = reddb_file::file_format::FILE_CAPABILITY_SEALED_SERIES;
    let needs = |runtime: &RedDBRuntime| {
        let pager = runtime.db().store().pager().cloned().expect("pager");
        pager.required_capabilities() & block
    };
    assert_eq!(needs(&runtime), 0);
    {
        let store = runtime.db().store();
        let tree = Arc::clone(store.btree_indices.read().get("t").expect("saved table"));
        let (_, record) = tree.cursor_first().unwrap().next().unwrap().expect("point");
        let mut records: Vec<_> = (0..8u64)
            .map(|id| ((u64::MAX - 8 + id).to_be_bytes().to_vec(), record.clone()))
            .collect();
        store.pack_new_points(&tree, &mut records).expect("packed");
        assert!(records.iter().all(|(_, packed)| *packed != record));
    }
    let copy = killed(&directory);
    let restarted = open(&copy.path().join("first.rdb"));
    assert_eq!(needs(&restarted), block);
    points.check(&restarted, "killed before the first block");
    drop(restarted);

    run(&runtime, &points.statement(40, 1_000));
    assert_eq!(copies_of_a_checkpoint(&runtime), Vec::<String>::new());
    assert_eq!(saved(&runtime), (160, 2_560));
    let copy = killed(&directory);
    let restarted = open(&copy.path().join("first.rdb"));
    points.check(&restarted, "after a kill");
    points.check(&runtime, "after the checkpoint");
}

/// Each small checkpoint ends with a short block. They must not add up.
#[test]
fn many_small_checkpoints_pack_as_well_as_one_copy() {
    let directory = tempfile::tempdir().expect("directory");
    let runtime = open(&directory.path().join("small.rdb"));
    set_current_connection_id(1);
    run(&runtime, "CREATE TIMESERIES t");
    let mut points = Points::default();
    let mut time = 1_000;
    for _ in 0..20 {
        run(&runtime, &points.statement(40, time));
        time += 40;
    }
    runtime.checkpoint().expect("first copy");
    let (packed_before, before) = saved(&runtime);
    // 20 to 100 points at once, for four series.
    for round in 0..120 {
        let count = 5 + round % 21;
        run(&runtime, &points.statement(count, time));
        time += count;
        let copied = copies_of_a_checkpoint(&runtime);
        assert_eq!(copied, Vec::<String>::new(), "round {round}");
    }
    points.check(&runtime, "after small checkpoints");
    let (packed, all) = saved(&runtime);
    let (packed, all) = (packed - packed_before, all - before);
    assert!(packed * 10 > all * 9, "{packed} of {all} are packed");
    drop(runtime);
    points.check(
        &open(&directory.path().join("small.rdb")),
        "after a restart",
    );
}
