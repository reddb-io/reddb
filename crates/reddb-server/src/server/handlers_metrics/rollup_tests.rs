use super::*;
use crate::RedDBOptions;

const HOUR: i64 = 3_600_000;
const SUMS: &str = "red_metrics_rollup_sre_1h";

fn hour(ago: i64) -> i64 {
    (unix_time_ms() as i64 / HOUR - ago) * HOUR
}

fn open(dir: &tempfile::TempDir) -> RedDBRuntime {
    let options = RedDBOptions::persistent(dir.path().join("metrics.rdb"))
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
fn receipt_replay_preserves_a_legacy_sum_after_a_late_raw_write() {
    let dir = tempfile::tempdir().expect("dir");
    let rt = open(&dir);
    let start = hour(6);
    create(&rt, "sum");
    write(&rt, "a", &[(start, 3.0)]);
    let mut late = rows(&rt, "sre").pop().expect("original sample");
    rt.db().store().delete("sre", late.id).expect("old sweep");
    late.id = EntityId::new(0);
    let EntityData::TimeSeries(point) = &mut late.data else {
        panic!("expected a sample")
    };
    point.timestamp_ns += 1_000_000;
    point.value = 8.0;
    rt.insert_metrics_samples("sre", vec![late.clone()])
        .expect("insert before rollup refresh");
    rt.checkpoint().expect("save before refresh");
    drop(rt);

    let rt = open(&dir);
    let contract = rt.db().collection_contract("sre").expect("contract");
    let expected = [(start, "a".into(), 3.0)];
    assert_eq!(values(&rt, "sre"), [(start + 1, "a".into(), 8.0)]);
    assert_eq!(values(&rt, SUMS), expected);
    for _ in 0..2 {
        let tiers = rt
            .changed_metrics(&contract, std::slice::from_ref(&late), true)
            .expect("retry");
        rt.refresh_metrics("sre", tiers, 0).expect("refresh");
        assert_eq!(values(&rt, SUMS), expected);
    }
    rt.apply_retention_policy().expect("expire late point");
    assert!(values(&rt, "sre").is_empty());
    assert_eq!(values(&rt, SUMS), expected);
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
