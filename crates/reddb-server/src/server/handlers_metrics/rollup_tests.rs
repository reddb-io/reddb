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
    let contract = rt.db().collection_contract("sre").expect("contract");
    rt.insert_metrics_samples(&contract, vec![late.clone()])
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
fn retention_before_retry_distinguishes_a_closed_hour_from_an_unswept_hour() {
    for (closed, answer) in [(false, 11.0), (true, 3.0)] {
        let dir = tempfile::tempdir().expect("dir");
        let rt = open(&dir);
        let start = hour(6);
        create(&rt, "sum");
        write(&rt, "a", &[(start, 3.0)]);
        let mut late = rows(&rt, "sre").pop().expect("original sample");
        if closed {
            rt.db().store().delete("sre", late.id).expect("old sweep");
        }
        rt.checkpoint().expect("save original hour");
        drop(rt);

        let rt = open(&dir);
        late.id = EntityId::new(0);
        let EntityData::TimeSeries(point) = &mut late.data else {
            panic!("expected a sample")
        };
        point.timestamp_ns += 1_000_000;
        point.value = 8.0;
        let contract = rt.db().collection_contract("sre").expect("contract");
        let batch = std::slice::from_ref(&late);
        rt.insert_metrics_samples(&contract, vec![late.clone()])
            .expect("commit before refresh");
        rt.checkpoint().expect("save before refresh");
        drop(rt);

        let rt = open(&dir);
        rt.apply_retention_policy().expect("sweep before replay");
        assert!(values(&rt, "sre").is_empty());
        let expected = [(start, "a".into(), answer)];
        assert_eq!(values(&rt, SUMS), expected, "closed={closed}");
        let tiers = rt.changed_metrics(&contract, batch, true).expect("retry");
        rt.refresh_metrics("sre", tiers, 0).expect("refresh");
        rt.apply_retention_policy().expect("sweep again");
        assert_eq!(values(&rt, SUMS), expected);
    }
}

#[test]
fn replay_of_an_unswept_hour_does_not_close_it() {
    let dir = tempfile::tempdir().expect("dir");
    let rt = open(&dir);
    let start = hour(6);
    create(&rt, "sum");
    write(&rt, "a", &[(start, 3.0)]);
    rt.checkpoint().expect("save");
    drop(rt);
    let rt = open(&dir);
    let contract = rt.db().collection_contract("sre").expect("contract");
    let batch = rows(&rt, "sre");
    let tiers = rt.changed_metrics(&contract, &batch, true).expect("retry");
    rt.refresh_metrics("sre", tiers, 0).expect("replay");
    write(&rt, "a", &[(start + 1, 8.0)]);
    assert_eq!(values(&rt, SUMS), [(start, "a".into(), 11.0)]);
    rt.apply_retention_policy().expect("sweep");
    assert_eq!(values(&rt, SUMS), [(start, "a".into(), 11.0)]);
}

#[test]
fn an_empty_metrics_reset_is_durable_and_never_reuses_a_generation() {
    let dir = tempfile::tempdir().expect("dir");
    let rt = open(&dir);
    rt.execute_query("CREATE METRICS sre")
        .expect("create without tiers");
    for expected in [1, 2] {
        rt.execute_query("TRUNCATE METRICS sre")
            .expect("empty reset");
        assert_eq!(
            crate::runtime::metrics_sums::generation(&rt.db().store(), "sre").unwrap(),
            expected,
        );
    }
    rt.checkpoint().expect("checkpoint");
    drop(rt);
    let rt = open(&dir);
    assert_eq!(
        crate::runtime::metrics_sums::generation(&rt.db().store(), "sre").unwrap(),
        2,
    );
}

#[test]
fn truncate_metrics_invalidates_the_prometheus_remote_write_receipt() {
    let dir = tempfile::tempdir().expect("dir");
    let rt = RedDBRuntime::with_options(
        RedDBOptions::persistent(dir.path().join("metrics.rdb"))
            .with_replication(crate::replication::ReplicationConfig::primary()),
    )
    .expect("primary");
    rt.execute_query("CREATE METRICS sre").expect("create");
    let server = RedDBServer::new(rt.clone());
    let request = PromWriteRequest {
        timeseries: vec![PromTimeSeries {
            labels: vec![PromLabel {
                name: "__name__".into(),
                value: "requests".into(),
            }],
            samples: vec![PromSample {
                timestamp: hour(1),
                value: 3.0,
            }],
            histograms: Vec::new(),
        }],
    };
    let body = snap::raw::Encoder::new()
        .compress_vec(&request.encode_to_vec())
        .expect("compress");
    let send = || {
        let response = server.route(HttpRequest {
            method: "POST".into(),
            path: "/api/v1/write".into(),
            query: BTreeMap::from([("collection".into(), "sre".into())]),
            headers: BTreeMap::from([
                ("content-encoding".into(), "snappy".into()),
                ("content-type".into(), "application/x-protobuf".into()),
                ("x-prometheus-remote-write-version".into(), "0.1.0".into()),
            ]),
            body: body.clone(),
        });
        assert_eq!(
            response.status,
            204,
            "{}",
            String::from_utf8_lossy(&response.body)
        );
        assert_eq!(rows(&rt, "sre").len(), 1);
        rt.primary_logical_head_lsn()
    };

    let created = rt.primary_logical_head_lsn();
    let original = send();
    assert!(original > created);
    assert_eq!(send(), original);

    rt.execute_query("TRUNCATE METRICS sre").expect("truncate");
    assert!(rows(&rt, "sre").is_empty());
    let truncated = rt.primary_logical_head_lsn();
    let rewritten = send();
    assert!(rewritten > truncated);
    assert_eq!(send(), rewritten);
}

#[test]
fn recreating_or_truncating_metrics_does_not_inherit_an_old_series() {
    for ddl in [
        "DROP METRICS sre",
        "DROP COLLECTION sre",
        "TRUNCATE METRICS sre",
    ] {
        let dir = tempfile::tempdir().expect("dir");
        let rt = open(&dir);
        let start = hour(6);
        create(&rt, "sum");
        write(&rt, "a", &[(start, 3.0)]);
        rt.apply_retention_policy().expect("expire original");
        rt.checkpoint().expect("save old sums");
        rt.execute_query(ddl).expect("remove old data");
        if ddl.starts_with("DROP") {
            create(&rt, "sum");
        }
        rt.checkpoint().expect("save new collection");
        drop(rt);
        let rt = open(&dir);
        write(&rt, "b", &[(start, 8.0)]);
        rt.checkpoint().expect("save new series");
        drop(rt);
        let rt = open(&dir);
        let store = rt.db().store();
        let contract = rt.db().collection_contract("sre").expect("contract");
        let range = PromQueryRange {
            start_ns: 0,
            end_ns: u64::MAX,
            step_ns: HOUR as u64 * 1_000_000,
        };
        let sources = metrics_range_sources(&store, &contract, range).expect("range sources");
        assert_ne!(sources[0].collection, "sre", "expected a rollup");
        assert_eq!(
            values(&rt, &sources[0].collection),
            [(start, "b".into(), 8.0)],
            "{ddl}"
        );
        assert_eq!(
            values(&rt, SUMS),
            [(start, "a".into(), 3.0)],
            "old tier stays intact"
        );
    }
}

#[test]
fn legacy_average_without_a_weight_is_preserved_before_destructive_expiry() {
    let dir = tempfile::tempdir().expect("dir");
    let rt = open(&dir);
    create(&rt, "avg");
    let start = hour(6);
    write(&rt, "a", &[(start, 3.0), (start + 1, 8.0)]);
    let store = rt.db().store();
    let first = rows(&rt, "sre")
        .into_iter()
        .find(|row| matches!(&row.data, EntityData::TimeSeries(p) if p.value == 3.0))
        .expect("expired sample");
    store.delete("sre", first.id).expect("legacy sweep");
    let mut sum = rows(&rt, SUMS).pop().expect("summary");
    store.delete(SUMS, sum.id).expect("remove new summary");
    let EntityData::TimeSeries(point) = &mut sum.data else {
        panic!("expected summary")
    };
    point.fields.clear();
    point.value = 3.0;
    sum.id = EntityId::new(0);
    store.insert_auto(SUMS, sum).expect("legacy average");
    drop(store);
    write(&rt, "b", &[(start, 4.0)]);
    rt.checkpoint().expect("save old format");
    drop(rt);
    let rt = open(&dir);
    let err = rt.apply_retention_policy().expect_err("unknown weight");
    assert!(err.to_string().contains("legacy rollup"), "{err}");
    assert_eq!(
        values(&rt, SUMS),
        [(start, "a".into(), 3.0), (start, "b".into(), 4.0)]
    );
    assert_eq!(values(&rt, "sre"), [(start + 1, "a".into(), 8.0)]);
}

#[test]
fn cold_discovery_migrates_unexpired_legacy_summaries_even_when_unchanged() {
    let dir = tempfile::tempdir().expect("dir");
    let rt = open(&dir);
    create(&rt, "sum");
    let start = hour(1);
    write(&rt, "a", &[(start, 3.0)]);
    let store = rt.db().store();
    let mut row = rows(&rt, SUMS).pop().expect("summary");
    store.delete(SUMS, row.id).expect("remove tracked summary");
    row.id = EntityId::new(0);
    let EntityData::TimeSeries(point) = &mut row.data else {
        panic!("expected summary")
    };
    point.fields.clear();
    store.insert_auto(SUMS, row).expect("unmarked summary");
    drop(store);
    rt.checkpoint().expect("save");
    drop(rt);
    let rt = open(&dir);
    write(&rt, "b", &[(start, 4.0)]);
    let contract = rt.db().collection_contract("sre").expect("contract");
    let points = rows(&rt, "sre");
    let tiers = rt
        .changed_metrics(&contract, &points, true)
        .expect("prepare sweep");
    rt.refresh_metrics("sre", tiers, (start + HOUR) as u64 * 1_000_000)
        .expect("retire migrated sum");
    write(&rt, "a", &[(start + 1, 8.0)]);
    assert_eq!(
        values(&rt, SUMS),
        [(start, "a".into(), 3.0), (start, "b".into(), 4.0)]
    );
}

#[test]
fn a_write_rebuilds_other_series_if_the_derived_collection_was_reset() {
    for ddl in ["DROP COLLECTION", "TRUNCATE COLLECTION"] {
        let dir = tempfile::tempdir().expect("dir");
        let rt = open(&dir);
        rt.execute_query("CREATE METRICS sre DOWNSAMPLE 1h:raw:sum")
            .expect("create");
        let start = hour(1);
        write(&rt, "a", &[(start, 3.0)]);
        rt.checkpoint().expect("save");
        rt.execute_query(&format!("{ddl} {SUMS}"))
            .expect("reset tier");
        write(&rt, "b", &[(start, 4.0)]);
        assert_eq!(
            values(&rt, SUMS),
            [(start, "a".into(), 3.0), (start, "b".into(), 4.0)],
            "{ddl}"
        );
    }
}

#[test]
fn rejected_metrics_truncate_preserves_raw_points_and_rollup_generation_after_reopen() {
    let dir = tempfile::tempdir().expect("dir");
    let options = RedDBOptions::persistent(dir.path().join("metrics.rdb"))
        .with_storage_profile(
            crate::storage::profile::StorageDeployPreset::PrimaryReplicaDev.selection(),
        )
        .expect("primary profile")
        .with_replication(crate::replication::ReplicationConfig::primary())
        .with_auto_checkpoint(0);
    assert_rejected_reset(options, true);
}

#[test]
fn rejected_metrics_truncate_restores_checkpointed_rows_in_bounded_storage() {
    let dir = tempfile::tempdir().expect("dir");
    let options = RedDBOptions::persistent(dir.path().join("metrics.rdb"))
        .with_bounded_disk_residency(true)
        .with_auto_checkpoint(0);
    assert_rejected_reset(options, false);
}

fn assert_rejected_reset(options: RedDBOptions, primary: bool) {
    let rt = RedDBRuntime::with_options(options.clone()).expect("open");
    assert_eq!(rt.primary_replication().is_some(), primary);
    create(&rt, "sum");
    let start = hour(1);
    write(&rt, "a", &[(start, 3.0), (start + 1, 8.0)]);
    rt.checkpoint().expect("save original points");
    let assert_original = |runtime: &RedDBRuntime| {
        assert_eq!(
            values(runtime, "sre"),
            [(start, "a".into(), 3.0), (start + 1, "a".into(), 8.0)]
        );
        let target =
            metrics_rollup_collection(&runtime.db().store(), "sre", "1h").expect("active rollup");
        assert_eq!(target, SUMS);
        assert_eq!(values(runtime, &target), [(start, "a".into(), 11.0)]);
    };
    assert_original(&rt);
    let head = rt.primary_logical_head_lsn();
    rt.db()
        .store()
        .test_fail_deferred_wal_append
        .store(true, std::sync::atomic::Ordering::Release);
    let error = rt
        .execute_query("TRUNCATE METRICS sre")
        .expect_err("injected publication failure");
    assert_original(&rt);
    assert_eq!(rt.primary_logical_head_lsn(), head);
    assert!(
        error
            .to_string()
            .contains("injected row publication failure"),
        "{error}"
    );
    drop(rt);
    let reopened = RedDBRuntime::with_options(options).expect("reopen");
    assert_original(&reopened);
}

#[test]
fn a_write_after_restart_repairs_an_interrupted_unrelated_series_without_ttl() {
    let dir = tempfile::tempdir().expect("dir");
    let rt = open(&dir);
    rt.execute_query("CREATE METRICS sre DOWNSAMPLE 1h:raw:sum")
        .expect("create");
    let start = hour(1);
    write(&rt, "a", &[(start, 3.0)]);
    let mut raw = rows(&rt, "sre").pop().expect("sample");
    raw.id = EntityId::new(0);
    let EntityData::TimeSeries(point) = &mut raw.data else {
        panic!("expected a sample")
    };
    point.timestamp_ns += 1_000_000;
    point.value = 8.0;
    let contract = rt.db().collection_contract("sre").expect("contract");
    rt.insert_metrics_samples(&contract, vec![raw])
        .expect("commit before refresh");
    rt.checkpoint().expect("save");
    drop(rt);
    let rt = open(&dir);
    write(&rt, "b", &[(start, 4.0)]);
    assert_eq!(
        values(&rt, SUMS),
        [(start, "a".into(), 11.0), (start, "b".into(), 4.0)]
    );
}

#[test]
fn v11_sweep_keeps_retired_points_across_reopen_without_upgrading_the_file() {
    let dir = tempfile::tempdir().expect("dir");
    let path = dir.path().join("metrics.rdb");
    {
        let store = crate::storage::unified::UnifiedStore::open(&path).expect("create V11");
        store.persist().expect("persist V11");
        assert_eq!(store.format_version(), reddb_file::STORE_VERSION_V11);
    }
    let start = hour(6);
    let rt = open(&dir);
    assert_eq!(
        rt.db().store().format_version(),
        reddb_file::STORE_VERSION_V11
    );
    create(&rt, "avg");
    write(&rt, "a", &[(start, 1.0), (start + 1, 5.0)]);
    rt.apply_retention_policy().expect("expire V11 samples");
    rt.checkpoint().expect("save V11");
    drop(rt);
    let rt = open(&dir);
    assert_eq!(
        rt.db().store().format_version(),
        reddb_file::STORE_VERSION_V11
    );
    write(&rt, "a", &[(start + 2, 100.0)]);
    rt.apply_retention_policy().expect("expire late sample");
    assert!(values(&rt, "sre").is_empty());
    assert_eq!(values(&rt, SUMS), [(start, "a".into(), 3.0)]);
}

#[test]
fn a_refused_late_write_does_not_replace_the_final_summary() {
    let dir = tempfile::tempdir().expect("dir");
    let rt = open(&dir);
    create(&rt, "sum");
    let start = hour(6);
    write(&rt, "a", &[(start, 3.0)]);
    let mut late = rows(&rt, "sre").pop().expect("raw");
    rt.db().store().delete("sre", late.id).expect("old sweep");
    let original_id = rows(&rt, SUMS)[0].id;
    let contract = rt.db().collection_contract("sre").expect("contract");
    late.id = EntityId::new(0);
    rt.write_gate().set_read_only(true);
    assert!(rt.insert_metrics_samples(&contract, vec![late]).is_err());
    rt.write_gate().set_read_only(false);
    assert!(values(&rt, "sre").is_empty());
    assert_eq!(values(&rt, SUMS), [(start, "a".into(), 3.0)]);
    assert_eq!(rows(&rt, SUMS)[0].id, original_id);
}

#[test]
fn v11_average_metadata_still_counts_after_a_codec_upgrade() {
    use crate::storage::{Metadata, MetadataValue};

    let dir = tempfile::tempdir().expect("dir");
    let rt = open(&dir);
    create(&rt, "avg");
    let start = hour(1);
    write(&rt, "a", &[(start + 2, 12.0)]);
    let store = rt.db().store();
    assert!(store.format_version() >= reddb_file::STORE_VERSION_V12);
    let mut summary = rows(&rt, SUMS).pop().expect("summary");
    store.delete(SUMS, summary.id).expect("replace summary");
    summary.id = EntityId::new(0);
    let EntityData::TimeSeries(point) = &mut summary.data else {
        panic!("expected summary")
    };
    point.fields.clear();
    point.value = 6.0;
    let mut meta = Metadata::new();
    meta.set(
        "retired_before",
        MetadataValue::Timestamp((start + 2) as u64 * 1_000_000),
    );
    meta.set("retired_count", MetadataValue::Int(2));
    meta.set("retired_value", MetadataValue::Float(6.0));
    store
        .insert_auto_with_metadata(SUMS, summary, Some(meta))
        .expect("V11 representation");
    drop(store);
    rt.checkpoint().expect("save");
    drop(rt);
    let rt = open(&dir);
    write(&rt, "a", &[(start + 3, 22.0)]);
    assert_eq!(values(&rt, SUMS), [(start, "a".into(), 10.0)]);
}

#[test]
fn invalid_tiers_are_rejected_before_creating_storage() {
    let rt = RedDBRuntime::in_memory().expect("runtime");
    for spec in ["0s:raw:avg", "1h:raw:sum, 1h:raw:avg"] {
        let sql = format!("CREATE METRICS sre RETENTION 3 h DOWNSAMPLE {spec}");
        assert!(rt.execute_query(&sql).is_err(), "{spec}");
        assert!(rt.db().store().get_collection("sre").is_none(), "{spec}");
        assert!(rt.db().collection_contract("sre").is_none(), "{spec}");
    }
    create(&rt, "sum");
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
