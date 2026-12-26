use super::*;
use crate::RedDBOptions;

const HOUR: i64 = 3_600_000;
const SUMS: &str = "red_metrics_rollup_sre_1h";

fn hour(ago: i64) -> i64 {
    (unix_time_ms() as i64 / HOUR - ago) * HOUR
}

fn open(dir: &tempfile::TempDir) -> RedDBRuntime {
    open_at(dir.path())
}

fn open_at(dir: &std::path::Path) -> RedDBRuntime {
    let options = RedDBOptions::persistent(dir.join("metrics.rdb"))
        .with_bounded_disk_residency(true)
        .with_auto_checkpoint(0);
    RedDBRuntime::with_options(options).expect("open")
}

fn create(runtime: &RedDBRuntime, aggregation: &str) {
    runtime
        .execute_query(&format!(
            "CREATE METRICS sre RETENTION 3 h DOWNSAMPLE 1h:raw:{aggregation}"
        ))
        .expect("create");
}

fn write(runtime: &RedDBRuntime, host: &str, points: &[(i64, f64)]) {
    let labels = [("__name__", "requests"), ("host", host)].map(|(name, value)| PromLabel {
        name: name.into(),
        value: value.into(),
    });
    let samples = points
        .iter()
        .map(|&(timestamp, value)| PromSample { timestamp, value });
    let request = PromWriteRequest {
        timeseries: vec![PromTimeSeries {
            labels: labels.into(),
            samples: samples.collect(),
            histograms: Vec::new(),
        }],
    };
    let body = snap::raw::Encoder::new()
        .compress_vec(&request.encode_to_vec())
        .expect("compress");
    let batch = reddb_grpc_proto::supervisor::ClusterMetricsWrite {
        tenant: "default".into(),
        namespace: "default".into(),
        snappy_write_request: body,
    };
    runtime
        .insert_cluster_metrics("sre", batch)
        .expect("ingest");
}

fn rows(runtime: &RedDBRuntime, name: &str) -> Vec<UnifiedEntity> {
    let mut found = Vec::new();
    runtime
        .db()
        .store()
        .get_collection(name)
        .expect(name)
        .try_scan_for_each(None, usize::MAX, |entity| {
            found.push(entity.clone());
            true
        })
        .expect("scan");
    found
}

fn values(runtime: &RedDBRuntime, name: &str) -> Vec<(i64, String, f64)> {
    let mut points: Vec<_> = rows(runtime, name)
        .into_iter()
        .map(|entity| {
            let EntityData::TimeSeries(point) = entity.data else {
                panic!("expected a sample")
            };
            (
                (point.timestamp_ns / 1_000_000) as i64,
                point.tags["host"].clone(),
                point.value,
            )
        })
        .collect();
    points.sort_by(|a, b| a.partial_cmp(b).expect("finite"));
    points
}

#[test]
fn rollup_reader_includes_both_bounds_across_saved_and_new_points() {
    let dir = tempfile::tempdir().unwrap();
    let rt = open(&dir);
    create(&rt, "sum");
    let start = hour(1);
    write(&rt, "a", &[(start, 1.0), (start + 1, 2.0)]);
    rt.checkpoint().unwrap();
    write(&rt, "a", &[(start + 2, 4.0), (start + 3, 8.0)]);
    let manager = rt.db().store().get_collection("sre").unwrap();
    assert!(manager.has_backing());
    let ns = |offset: i64| (start + offset) as u64 * 1_000_000;
    let read = |lo, hi| {
        let mut points = Vec::new();
        crate::runtime::metrics_sums::visit(&manager, lo, hi, |_, point| {
            points.push((point.timestamp_ns, point.value));
        })
        .unwrap();
        points.sort_by_key(|point| point.0);
        points
    };
    assert_eq!(read(ns(1), ns(2)), [(ns(1), 2.0), (ns(2), 4.0)]);
    assert_eq!(read(ns(1), ns(1)), [(ns(1), 2.0)]);
    assert!(read(ns(1) + 1, ns(2) - 1).is_empty());
}

#[test]
fn three_writes_across_checkpoints_replace_only_the_touched_series() {
    let start = hour(1);
    for (op, answer) in [
        ("sum", 28.0),
        ("avg", 7.0),
        ("count", 4.0),
        ("min", 1.0),
        ("max", 16.0),
    ] {
        let dir = tempfile::tempdir().expect("dir");
        let rt = open(&dir);
        create(&rt, op);
        write(&rt, "b", &[(start, 9.0)]);
        write(&rt, "a", &[(start, 1.0), (start + 1, 3.0)]);
        rt.checkpoint().expect("save");
        for name in ["sre", SUMS] {
            assert!(rt
                .db()
                .store()
                .get_collection(name)
                .expect(name)
                .has_backing());
        }
        write(&rt, "a", &[(start + 2, 8.0)]);
        rt.checkpoint().expect("save again");
        drop(rt);
        let rt = open(&dir);
        write(&rt, "a", &[(start + 3, 16.0)]);
        let other = if op == "count" { 1.0 } else { 9.0 };
        assert_eq!(
            values(&rt, SUMS),
            [(start, "a".into(), answer), (start, "b".into(), other)],
            "{op}"
        );
    }
}

#[test]
fn expired_raw_points_leave_a_single_final_sum_even_after_a_late_write() {
    let old = hour(6);
    let recent = hour(1);
    for (save, restart) in [(false, false), (true, false), (true, true)] {
        let dir = tempfile::tempdir().expect("dir");
        let mut rt = open(&dir);
        create(&rt, "sum");
        write(&rt, "a", &[(old, 1.0), (old + 1, 2.0), (recent, 4.0)]);
        if save {
            rt.checkpoint().expect("save");
        }
        if restart {
            drop(rt);
            rt = open(&dir);
        }
        rt.apply_retention_policy().expect("expire saved points");
        assert_eq!(values(&rt, "sre"), [(recent, "a".into(), 4.0)]);
        write(&rt, "a", &[(recent + 1, 16.0)]);
        let expected = [(old, "a".into(), 3.0), (recent, "a".into(), 20.0)];
        assert_eq!(values(&rt, SUMS), expected);
        rt.checkpoint().expect("save sums");
        drop(rt);
        let rt = open(&dir);
        write(&rt, "a", &[(old + 2, 42.0)]);
        assert_eq!(values(&rt, SUMS), expected);
        rt.apply_retention_policy().expect("expire late point");
        rt.apply_retention_policy().expect("repeat sweep");
        assert_eq!(values(&rt, SUMS), expected);
        assert_eq!(
            values(&rt, "sre"),
            [(recent, "a".into(), 4.0), (recent + 1, "a".into(), 16.0)]
        );
    }
}

#[test]
fn interrupted_rollup_replacement_reopens_with_one_total_per_period_and_tag() {
    const CHILD: &str = "REDDB_TEST_EXIT_AFTER_ROLLUP_WRITE";
    if let Some(dir) = std::env::var_os(CHILD) {
        let rt = open_at(std::path::Path::new(&dir));
        let start: i64 = std::env::var("REDDB_TEST_ROLLUP_START")
            .unwrap()
            .parse()
            .unwrap();
        write(&rt, "a", &[(start + 2, 7.0), (start + HOUR + 1, 17.0)]);
        panic!("expected exit at the first durable replacement");
    }

    let dir = tempfile::tempdir().expect("dir");
    let start = hour(1);
    let recent = start + HOUR;
    let old = start - 4 * HOUR;
    let rt = open(&dir);
    create(&rt, "sum");
    write(&rt, "b", &[(start, 13.0)]);
    write(
        &rt,
        "a",
        &[(old, 11.0), (start, 2.0), (start + 1, 3.0), (recent, 5.0)],
    );
    rt.apply_retention_policy().expect("expire the old period");
    let first = rows(&rt, "sre")
        .into_iter()
        .find(|row| matches!(&row.data, EntityData::TimeSeries(point) if point.value == 2.0))
        .expect("first sample");
    let contract = rt.db().collection_contract("sre").expect("contract");
    let tiers = rt
        .changed_metrics(&contract, std::slice::from_ref(&first), true)
        .expect("touch");
    rt.refresh_metrics("sre", tiers, (start + 1) as u64 * 1_000_000)
        .expect("retire first");
    rt.db()
        .store()
        .delete("sre", first.id)
        .expect("expire first");
    rt.checkpoint().expect("save");
    drop(rt);

    run_child(
        "interrupted_rollup_replacement_reopens_with_one_total_per_period_and_tag",
        CHILD,
        &dir,
        start,
        86,
    );

    let rt = open(&dir);
    let expected = [
        (old, "a".into(), 11.0),
        (start, "a".into(), 12.0),
        (start, "b".into(), 13.0),
        (recent, "a".into(), 22.0),
    ];
    assert_eq!(values(&rt, SUMS), expected);
    assert_eq!(
        values(&rt, "sre"),
        [
            (start, "b".into(), 13.0),
            (start + 1, "a".into(), 3.0),
            (start + 2, "a".into(), 7.0),
            (recent, "a".into(), 5.0),
            (recent + 1, "a".into(), 17.0),
        ]
    );
    let points: Vec<_> = rows(&rt, "sre").into_iter().filter(|row| {
        matches!(&row.data, EntityData::TimeSeries(point) if point.value == 7.0 || point.value == 17.0)
    }).collect();
    assert_eq!(points.len(), 2);
    let contract = rt.db().collection_contract("sre").expect("contract");
    for _ in 0..2 {
        let tiers = rt.changed_metrics(&contract, &points, true).expect("retry");
        rt.refresh_metrics("sre", tiers, 0).expect("replay");
        assert_eq!(values(&rt, SUMS), expected);
    }
    rt.checkpoint().expect("save after replay");
    drop(rt);
    assert_eq!(values(&open(&dir), SUMS), expected);
}

const WAIT: std::time::Duration = std::time::Duration::from_secs(10);

thread_local! {
    static WAITING: std::cell::RefCell<Option<std::sync::mpsc::Sender<()>>> = const { std::cell::RefCell::new(None) };
}

pub(super) fn reader_waiting() {
    if let Some(entered) = WAITING.take() {
        entered.send(()).expect("signal reader");
    }
}

fn open_without_sweeps(path: &std::path::Path) -> RedDBRuntime {
    let options = RedDBOptions::persistent(path.join("metrics.rdb"))
        .with_bounded_disk_residency(true)
        .with_background_work(false)
        .with_auto_checkpoint(0);
    RedDBRuntime::with_options(options).expect("open before retention")
}

fn replay_fixture(dir: &tempfile::TempDir, start: i64) -> (RedDBRuntime, EntityId) {
    let rt = open_without_sweeps(dir.path());
    create(&rt, "sum");
    assert!(!rt.vcs_has_versioned_collections().expect("versioning"));
    write(&rt, "a", &[(start + 1, 1.0), (start + 2, 2.0)]);
    rt.checkpoint().expect("save");
    let previous = rows(&rt, SUMS)[0].id;
    let mut extra = rows(&rt, "sre").pop().expect("raw");
    extra.id = EntityId::new(0);
    let EntityData::TimeSeries(point) = &mut extra.data else {
        panic!("expected sample")
    };
    point.timestamp_ns = (start + 3) as u64 * 1_000_000;
    point.value = 7.0;
    rt.insert_metrics_samples("sre", vec![extra])
        .expect("committed raw sample");
    rt.checkpoint().expect("save raw sample before replay");
    assert_eq!(values(&rt, SUMS), [(start, "a".into(), 3.0)]);
    (rt, previous)
}

fn replay_saved_points(rt: &RedDBRuntime) -> RedDBResult<()> {
    let store = rt.db().store();
    let lock = store
        .get_collection("sre")
        .expect("raw")
        .row_constraint_lock();
    let _held = lock.lock();
    let contract = rt.db().collection_contract("sre").expect("contract");
    let tiers = rt.changed_metrics(&contract, &rows(rt, "sre"), true)?;
    rt.refresh_metrics("sre", tiers, 0)
}

fn selected_sum(server: &RedDBServer, start: i64) -> f64 {
    let rt = &server.runtime;
    let at = start as u64 * 1_000_000;
    let range = PromQueryRange {
        start_ns: at,
        end_ns: at,
        step_ns: HOUR as u64 * 1_000_000,
    };
    let scope = MetricsRequestScope {
        tenant: "default".into(),
        namespace: "default".into(),
        allowed_collections: None,
    };
    let contract = rt.db().collection_contract("sre").expect("contract");
    assert_eq!(contract.metrics_raw_retention_ms, Some(3 * HOUR as u64));
    let sources = metrics_range_sources(&rt.db().store(), &contract, range);
    let active: Vec<_> = sources
        .iter()
        .filter(|s| s.contains(at))
        .map(|s| s.collection.as_str())
        .collect();
    assert_eq!(active, [SUMS]);
    let matrix = server
        .prometheus_range_matrix(parse_prom_selector("requests").unwrap(), range, &scope)
        .expect("query_range");
    assert_eq!(matrix.len(), 1);
    assert_eq!(matrix[0].labels["host"], "a");
    assert_eq!(matrix[0].values.len(), 1);
    assert_eq!(matrix[0].values[0].timestamp_ns, at);
    matrix[0].values[0].value
}

#[test]
fn readers_see_only_published_rollups_during_replacement_and_rollback() {
    use std::sync::{mpsc, Arc};
    for after_delete in [false, true] {
        for reject in [false, true] {
            let dir = tempfile::tempdir().expect("dir");
            let start = hour(6);
            let (rt, previous) = replay_fixture(&dir, start);
            let server = RedDBServer::new(rt.clone());
            assert_eq!(selected_sum(&server, start), 3.0);
            let store = rt.db().store();
            let (staged, pause) = mpsc::channel();
            let (resume, wait) = mpsc::channel();
            let wait = parking_lot::Mutex::new(wait);
            *store.test_row_replacement.lock() = Some(Arc::new(move |name, deleted| {
                if name == SUMS && deleted == after_delete {
                    staged.send(()).unwrap();
                    wait.lock().recv_timeout(WAIT).expect("release writer");
                }
            }));
            store
                .test_fail_deferred_wal_append
                .store(reject, std::sync::atomic::Ordering::Release);
            let writer = rt.clone();
            let writer = std::thread::spawn(move || replay_saved_points(&writer));
            pause.recv_timeout(WAIT).expect("writer staged");
            let staged = rows(&rt, SUMS);
            assert_eq!(staged.len(), if after_delete { 1 } else { 2 });
            assert_eq!(staged.iter().any(|row| row.id == previous), !after_delete);
            let replacement = staged
                .iter()
                .find(|row| row.id != previous)
                .expect("staged total");
            assert!(
                matches!(&replacement.data, EntityData::TimeSeries(point) if point.value == 10.0)
            );
            let next = replacement.id;
            let (entered, started) = mpsc::channel();
            let (answer, finished) = mpsc::channel();
            let reader = std::thread::spawn(move || {
                let rt = &server.runtime;
                let store = rt.db().store();
                let lock = store.get_collection("sre").unwrap().row_constraint_lock();
                WAITING.set(Some(entered));
                let total = selected_sum(&server, start);
                let _held = lock.lock();
                answer.send((total, rows(rt, SUMS))).unwrap();
            });
            started
                .recv_timeout(WAIT)
                .expect("query reached pending rollup");
            assert!(matches!(
                finished.try_recv(),
                Err(mpsc::TryRecvError::Empty)
            ));
            resume.send(()).expect("release");
            let (total, published) = finished.recv_timeout(WAIT).expect("reader finished");
            reader.join().unwrap();
            let result = writer.join().unwrap();
            if reject {
                assert!(result
                    .unwrap_err()
                    .to_string()
                    .contains("injected row publication failure"));
            } else {
                result.expect("published");
            }
            assert_eq!(total, if reject { 3.0 } else { 10.0 });
            assert_eq!(published.len(), 1);
            assert_eq!(published[0].id, if reject { previous } else { next });
            assert!(
                matches!(&published[0].data, EntityData::TimeSeries(point) if point.value == total)
            );
            assert_eq!(rows(&rt, "sre").len(), 3);
        }
    }
}

#[test]
fn exit_before_rollup_commit_keeps_the_previous_id_and_all_committed_samples() {
    const CHILD: &str = "REDDB_TEST_EXIT_BEFORE_ROLLUP_COMMIT";
    if let Some(path) = std::env::var_os(CHILD) {
        let rt = open_without_sweeps(std::path::Path::new(&path));
        *rt.db().store().test_row_replacement.lock() =
            Some(std::sync::Arc::new(|name, deleted| {
                if name == SUMS && deleted {
                    std::process::exit(87);
                }
            }));
        replay_saved_points(&rt).expect("replay");
        panic!("expected exit before WAL append");
    }

    let start = hour(6);
    let dir = tempfile::tempdir().unwrap();
    let (rt, previous) = replay_fixture(&dir, start);
    drop(rt);
    run_child(
        "exit_before_rollup_commit_keeps_the_previous_id_and_all_committed_samples",
        CHILD,
        &dir,
        start,
        87,
    );
    let rt = open_without_sweeps(dir.path());
    let first = rows(&rt, SUMS);
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].id, previous);
    assert!(matches!(&first[0].data, EntityData::TimeSeries(p) if p.value == 3.0));
    assert_eq!(
        values(&rt, "sre"),
        [
            (start + 1, "a".into(), 1.0),
            (start + 2, "a".into(), 2.0),
            (start + 3, "a".into(), 7.0),
        ]
    );
    let server = RedDBServer::new(rt.clone());
    assert_eq!(selected_sum(&server, start), 3.0);
    replay_saved_points(&rt).expect("retry");
    assert_eq!(selected_sum(&server, start), 10.0);
    assert_eq!(values(&rt, SUMS), [(start, "a".into(), 10.0)]);
}

fn run_child(test: &str, env: &str, dir: &tempfile::TempDir, start: i64, code: i32) {
    let (_, module) = module_path!().split_once("::").expect("test module");
    let mut child = std::process::Command::new(std::env::current_exe().unwrap())
        .arg("--exact")
        .arg(format!("{module}::{test}"))
        .args(["--nocapture", "--test-threads=1"])
        .env(env, dir.path())
        .env("REDDB_TEST_ROLLUP_START", start.to_string())
        .spawn()
        .expect("run child");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(45);
    loop {
        if let Some(status) = child.try_wait().expect("child status") {
            assert_eq!(status.code(), Some(code));
            return;
        }
        if std::time::Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("child timed out at {test}");
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
}

#[test]
fn rejected_rollup_batch_keeps_the_saved_rows_until_a_retry() {
    let dir = tempfile::tempdir().expect("dir");
    let rt = open(&dir);
    let start = hour(1);
    create(&rt, "sum");
    write(&rt, "a", &[(start, 3.0)]);
    rt.checkpoint().expect("save");
    let previous = rows(&rt, SUMS)[0].id;
    let mut sample = rows(&rt, "sre").pop().expect("raw");
    sample.id = EntityId::new(0);
    let EntityData::TimeSeries(point) = &mut sample.data else {
        panic!("expected a sample")
    };
    point.timestamp_ns += 1_000_000;
    point.value = 7.0;
    rt.insert_metrics_samples("sre", vec![sample])
        .expect("raw write");
    let contract = rt.db().collection_contract("sre").expect("contract");
    let raw = rows(&rt, "sre");
    let tiers = rt.changed_metrics(&contract, &raw, true).expect("touch");
    rt.db()
        .store()
        .test_fail_deferred_wal_append
        .store(true, std::sync::atomic::Ordering::Release);
    let error = rt
        .refresh_metrics("sre", tiers, 0)
        .expect_err("WAL failure");
    assert!(error
        .to_string()
        .contains("injected row publication failure"));
    assert_eq!(values(&rt, SUMS), [(start, "a".into(), 3.0)]);
    assert_eq!(rows(&rt, SUMS)[0].id, previous);
    let tiers = rt.changed_metrics(&contract, &raw, true).expect("retry");
    rt.refresh_metrics("sre", tiers, 0).expect("publish");
    assert_eq!(values(&rt, SUMS), [(start, "a".into(), 10.0)]);
}

#[test]
fn next_write_repairs_duplicate_legacy_sums_from_raw_points() {
    let dir = tempfile::tempdir().expect("dir");
    let rt = open(&dir);
    let start = hour(1);
    create(&rt, "sum");
    write(&rt, "a", &[(start, 3.0), (start + 1, 16.0)]);
    let mut row = rows(&rt, SUMS).pop().expect("sum");
    let store = rt.db().store();
    store.delete(SUMS, row.id).expect("remove");
    row.id = EntityId::new(0);
    for value in [3.0, 16.0] {
        let EntityData::TimeSeries(point) = &mut row.data else {
            panic!("expected sum")
        };
        point.fields.clear();
        point.value = value;
        store.insert_auto(SUMS, row.clone()).expect("legacy sum");
        if value == 3.0 {
            rt.checkpoint().expect("save first sum");
        }
    }
    assert_eq!(rows(&rt, SUMS).len(), 2);
    write(&rt, "a", &[(start + 2, 8.0)]);
    assert_eq!(values(&rt, SUMS), [(start, "a".into(), 27.0)]);
}

#[test]
fn one_series_can_continue_a_partial_average_after_retention() {
    let dir = tempfile::tempdir().expect("dir");
    let rt = open(&dir);
    create(&rt, "avg");
    let start = hour(1);
    write(&rt, "a", &[(start, 1.0), (start + 1, 5.0)]);
    write(&rt, "a", &[(start + 2, 12.0)]);
    assert_eq!(values(&rt, SUMS), [(start, "a".into(), 6.0)]);
    let contract = rt.db().collection_contract("sre").expect("contract");
    let points = rows(&rt, "sre");
    let first = points
        .iter()
        .find(|row| matches!(&row.data, EntityData::TimeSeries(point) if point.value == 1.0))
        .expect("first");
    for _ in 0..2 {
        let tiers = rt
            .changed_metrics(&contract, std::slice::from_ref(first), true)
            .expect("touched");
        rt.refresh_metrics("sre", tiers, (start + 1) as u64 * 1_000_000)
            .expect("retain");
    }
    rt.db().store().delete("sre", first.id).expect("expire");
    rt.checkpoint().expect("save");
    drop(rt);
    let rt = open(&dir);
    write(&rt, "a", &[(start + 3, 22.0)]);
    assert_eq!(values(&rt, SUMS), [(start, "a".into(), 10.0)]);
}

#[test]
fn a_legacy_sum_with_no_remaining_points_stays_final() {
    let dir = tempfile::tempdir().expect("dir");
    let rt = open(&dir);
    let start = hour(6);
    create(&rt, "sum");
    write(&rt, "a", &[(start, 3.0)]);
    let id = rows(&rt, "sre")[0].id;
    rt.db().store().delete("sre", id).expect("old sweep");
    rt.checkpoint().expect("save");
    drop(rt);
    let rt = open(&dir);
    write(&rt, "a", &[(start + 1, 8.0)]);
    rt.apply_retention_policy().expect("sweep");
    assert_eq!(values(&rt, SUMS), [(start, "a".into(), 3.0)]);
}

#[test]
fn new_writes_and_receipt_replay_do_not_double_count() {
    let rt = RedDBRuntime::in_memory().expect("runtime");
    create(&rt, "sum");
    let start = hour(1);
    let contract = rt.db().collection_contract("sre").expect("contract");
    for i in 1..=4 {
        write(&rt, "a", &[(start + i, i as f64)]);
        let expected = (i * (i + 1) / 2) as f64;
        assert_eq!(values(&rt, SUMS), [(start, "a".into(), expected)]);
        let points = rows(&rt, "sre");
        let tiers = rt.changed_metrics(&contract, &points, true).expect("retry");
        rt.refresh_metrics("sre", tiers, 0).expect("already stored");
        assert_eq!(values(&rt, SUMS), [(start, "a".into(), expected)]);
    }
}

#[test]
#[ignore = "run explicitly on one host for before/after measurements"]
fn metrics_write_cost() {
    for count in [10_000_i64, 100_000] {
        let dir = tempfile::tempdir().expect("dir");
        let rt = open(&dir);
        create(&rt, "sum");
        let start = hour(1);
        let samples: Vec<_> = (0..count).map(|i| (start + i, 1.0)).collect();
        write(&rt, "a", &samples);
        let mut seq = 0;
        for saved in [false, true] {
            if saved {
                rt.checkpoint().expect("save");
            }
            let mut us = Vec::new();
            for _ in 0..9 {
                seq += 1;
                let before = std::time::Instant::now();
                write(&rt, "a", &[(start + count + seq, 1.0)]);
                us.push(before.elapsed().as_micros());
            }
            let first_us = us[0];
            us.sort_unstable();
            let sums = values(&rt, SUMS);
            eprintln!(
                "COST count={count} saved={saved} first_us={first_us} median_us={} samples={us:?} sums={:?}",
                us[4],
                sums
            );
            assert_eq!(sums, [(start, "a".into(), (count + seq) as f64)]);
        }
    }
}
