use std::path::Path;
use std::process::{Command, ExitStatus};

use reddb::{RedDBOptions, RedDBRuntime, StorageDeployPreset};
use serde_json::Value as JsonValue;

use crate::support::prometheus::{
    post_remote_write, query_range, sample, series, Sample, WriteRequest,
};
use crate::support::{exec_ok as exec, in_memory_runtime};

const SENSOR_START_MS: i64 = 1_704_067_200_000;
const SEALED_WRITER_PATH: &str = "REDDB_SEALED_METRICS_TEST_WRITER_PATH";
const SEALED_CATALOG_KEY: &str = "timeseries.sealed.sensors";

fn ingest_fixture(rt: &RedDBRuntime) {
    exec(rt, "CREATE METRICS sre RETENTION 30 d");
    let req = WriteRequest {
        timeseries: vec![
            series(
                &[("__name__", "http_requests_total"), ("job", "api"), ("instance", "i1"), ("service", "checkout"), ("method", "GET")],
                &[(10.0, 1_704_067_200_000), (11.0, 1_704_067_205_000), (12.0, 1_704_067_210_000), (20.0, 1_704_067_220_000)],
            ),
            series(
                &[("__name__", "http_requests_total"), ("job", "api"), ("instance", "i2"), ("service", "billing"), ("method", "POST")],
                &[(5.0, 1_704_067_200_000), (7.0, 1_704_067_210_000)],
            ),
        ],
    };
    let (status, body) = post_remote_write(rt.clone(), "sre", &req);
    assert_eq!(status, 204, "remote_write fixture should ingest: {body}");
}

fn matrix_results(resp: &JsonValue) -> &[JsonValue] {
    assert_eq!(resp["status"], "success");
    assert_eq!(resp["data"]["resultType"], "matrix");
    resp["data"]["result"].as_array().expect("result array")
}

fn result_for_service<'a>(results: &'a [JsonValue], service: &str) -> &'a JsonValue {
    results
        .iter()
        .find(|r| r["metric"]["service"] == service)
        .unwrap_or_else(|| panic!("missing service={service} in {results:?}"))
}

fn sensor_options(path: &Path) -> RedDBOptions {
    RedDBOptions::persistent(path)
        .with_auto_checkpoint(0)
        .with_storage_profile(StorageDeployPreset::PrimaryReplicaDev.selection())
        .expect("paged storage profile")
}

fn write_sensors(rt: &RedDBRuntime, room: &str, samples: Vec<Sample>) {
    let req = WriteRequest {
        timeseries: vec![crate::support::prometheus::TimeSeries {
            labels: vec![
                crate::support::prometheus::label("__name__", "temperature_c"),
                crate::support::prometheus::label("room", room),
            ],
            samples,
        }],
    };
    let (status, body) = post_remote_write(rt.clone(), "sensors", &req);
    assert_eq!(status, 204, "{body}");
}

fn seed_sensors(rt: &RedDBRuntime) {
    exec(rt, "CREATE METRICS sensors");
    write_sensors(
        rt,
        "lab",
        vec![
            sample(20.0, SENSOR_START_MS),
            sample(f64::from_bits(0x7ff0_0000_0000_0002), SENSOR_START_MS + 2_000),
            sample(23.0, SENSOR_START_MS + 3_000),
        ],
    );
    write_sensors(rt, "hall", vec![sample(19.0, SENSOR_START_MS), sample(18.5, SENSOR_START_MS + 1_000)]);
}

fn write_late_sample(rt: &RedDBRuntime) {
    write_sensors(rt, "lab", vec![sample(21.5, SENSOR_START_MS + 1_000)]);
}

fn lab_query(rt: &RedDBRuntime) -> JsonValue {
    let (status, resp) = query_range(rt, r#"temperature_c{room="lab"}"#, "1704067200", "1704067203", "1s");
    assert_eq!(status, 200, "{resp}");
    matrix_results(&resp)[0]["values"].clone()
}

fn lab_expected(middle: &str) -> JsonValue {
    serde_json::json!([[1704067200, "20"], [1704067201, middle], [1704067203, "23"]])
}

fn archive_locations(rt: &RedDBRuntime) -> Vec<JsonValue> {
    let reddb_types::Value::Text(desc) = rt
        .db()
        .store()
        .try_get_storage_metadata(SEALED_CATALOG_KEY)
        .expect("archive catalog read")
        .expect("archive catalog exists")
    else {
        panic!("expected archive catalog document")
    };
    serde_json::from_str(&desc).expect("archive catalog JSON")
}

fn run_self_test(test_name: &str, envs: &[(&str, &std::ffi::OsStr)]) -> ExitStatus {
    let mut cmd = Command::new(std::env::current_exe().expect("test executable"));
    cmd.args(["--exact", &format!("e2e_metrics_prometheus_query_range::{test_name}")]);
    for (k, v) in envs {
        cmd.env(k, v);
    }
    cmd.status().expect("run child test process")
}

fn spawn_sealed_writer(path: &Path) -> ExitStatus {
    run_self_test(
        "prometheus_range_reads_sealed_series_before_and_after_reopening",
        &[(SEALED_WRITER_PATH, path.as_os_str())],
    )
}

#[test]
fn prometheus_sealed_time_window_keeps_counter_lookback() {
    let dir = tempfile::tempdir().expect("tempdir");
    let options = RedDBOptions::persistent(dir.path().join("sensors.rdb"))
        .with_bounded_disk_residency(true)
        .with_memory_budget(64 << 20)
        .with_auto_checkpoint(0);
    let rt = RedDBRuntime::with_options(options).expect("open");
    exec(&rt, "CREATE METRICS sensors");
    write_sensors(
        &rt,
        "lab",
        (-5..5).map(|o| sample((15 + o) as f64, SENSOR_START_MS + o * 1_000)).collect(),
    );
    let (start, end) = ((SENSOR_START_MS / 1_000 + 1).to_string(), (SENSOR_START_MS / 1_000 + 3).to_string());
    let queries = ["temperature_c{room=\"lab\"}", "increase(temperature_c{room=\"lab\"}[4s])"];
    let before = queries.map(|q| {
        let (st, res) = query_range(&rt, q, &start, &end, "1");
        assert_eq!(st, 200);
        assert_eq!(matrix_results(&res)[0]["values"].as_array().expect("vals").len(), 3);
        res
    });
    assert_eq!(matrix_results(&before[1])[0]["values"][0][1], "4");

    rt.compact_timeseries_history("sensors").expect("seal samples");
    let store = rt.db().store();
    assert!(store.get_collection("sensors").expect("sensor manager").has_backing());
    let caps = store.pager().expect("pager").header().expect("header").required_capabilities;
    assert_ne!(caps & reddb_file::file_format::FILE_CAPABILITY_SEALED_TIME_BOUNDS, 0);
    for (q, prev) in queries.into_iter().zip(before) {
        let (st, after) = query_range(&rt, q, &start, &end, "1");
        assert_eq!(st, 200);
        assert_eq!(after, prev, "{q}");
    }
}

#[test]
fn prometheus_range_reads_sealed_series_before_and_after_reopening() {
    let (before, with_tail) = (lab_expected("20"), lab_expected("21.5"));
    if let Some(path) = std::env::var_os(SEALED_WRITER_PATH) {
        let rt = RedDBRuntime::with_options(sensor_options(Path::new(&path))).expect("open");
        seed_sensors(&rt);
        assert_eq!(lab_query(&rt), before);
        assert_eq!(rt.seal_timeseries_blocks("sensors").expect("seal two series"), 2);
        assert_eq!(lab_query(&rt), before);
        rt.checkpoint().expect("checkpoint");
        write_late_sample(&rt);
        assert_eq!(lab_query(&rt), with_tail);
        return;
    }

    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("metrics.rdb");
    assert!(spawn_sealed_writer(&path).success());
    let reopened = RedDBRuntime::with_options(sensor_options(&path)).expect("reopen");
    let original = archive_locations(&reopened);
    assert_eq!(original.len(), 1);
    assert_eq!(lab_query(&reopened), with_tail);
    assert_eq!(archive_locations(&reopened), original);
    assert_eq!(reopened.seal_timeseries_blocks("sensors").expect("seal late"), 1);
    let extended = archive_locations(&reopened);
    assert_eq!(extended.len(), 2);
    assert_eq!(extended[0], original[0]);
    assert_eq!(lab_query(&reopened), with_tail);

    let store = reopened.db().store();
    let mut deleted = None;
    store
        .get_collection("sensors")
        .expect("sensors")
        .try_for_each_entity(usize::MAX, |e| {
            if let reddb::storage::EntityData::TimeSeries(pt) = &e.data {
                if pt.timestamp_ns == (SENSOR_START_MS as u64) * 1_000_000
                    && pt.tags.get("room").is_some_and(|r| r == "lab")
                {
                    deleted = Some(e.id);
                    return false;
                }
            }
            true
        })
        .expect("scan sensors");
    store.delete("sensors", deleted.expect("original sample")).expect("delete");
    assert_eq!(lab_query(&reopened), serde_json::json!([[1704067201, "21.5"], [1704067203, "23"]]));
}

#[test]
#[cfg(debug_assertions)]
fn prometheus_sealed_batches_survive_interrupted_publication() {
    const CRASH_WRITER_PATH: &str = "REDDB_SEALED_METRICS_TEST_CRASH_WRITER_PATH";
    let with_tail = lab_expected("21.5");
    if let Some(path) = std::env::var_os(CRASH_WRITER_PATH) {
        let rt = RedDBRuntime::with_options(sensor_options(Path::new(&path))).expect("open");
        assert_eq!(archive_locations(&rt).len(), 1);
        assert_eq!(lab_query(&rt), with_tail);
        rt.seal_timeseries_blocks("sensors").expect("seal late");
        panic!("writer should exit at requested seal boundary");
    }

    let dir = tempfile::tempdir().expect("tempdir");
    for (point, expected_batches) in [("after_pages_before_publish", 1), ("after_publish", 2)] {
        let path = dir.path().join(format!("{point}.rdb"));
        assert!(spawn_sealed_writer(&path).success());
        let crashed = run_self_test(
            "prometheus_sealed_batches_survive_interrupted_publication",
            &[(CRASH_WRITER_PATH, path.as_os_str()), ("REDDB_SEALED_TIMESERIES_CRASH_AT", std::ffi::OsStr::new(point))],
        );
        assert_eq!(crashed.code(), Some(173), "crash point: {point}");

        let reopened = RedDBRuntime::with_options(sensor_options(&path)).expect("reopen");
        assert_eq!(archive_locations(&reopened).len(), expected_batches, "{point}");
        assert_eq!(lab_query(&reopened), with_tail, "{point}");
        assert_eq!(reopened.seal_timeseries_blocks("sensors").expect("retry seal"), 2 - expected_batches, "{point}");
        assert_eq!(archive_locations(&reopened).len(), 2, "{point}");
        assert_eq!(lab_query(&reopened), with_tail, "{point}");
    }
}

#[test]
fn prometheus_replica_restores_rows_and_replays_tail_without_primary_block_addresses() {
    use reddb::replication::cdc::ChangeRecord;
    use reddb::replication::logical::{ApplyMode, LogicalChangeApplier};
    use reddb::replication::primary::LogicalWalSpool;
    use reddb::replication::ReplicationConfig;

    let dir = tempfile::tempdir().expect("tempdir");
    let (primary_path, replica_path) = (dir.path().join("primary.rdb"), dir.path().join("replica.rdb"));
    let primary = RedDBRuntime::with_options(sensor_options(&primary_path).with_replication(ReplicationConfig::primary())).expect("open primary");
    seed_sensors(&primary);
    assert_eq!(primary.seal_timeseries_blocks("sensors").expect("seal"), 2);
    assert_eq!(archive_locations(&primary).len(), 1);
    let manifest = primary.create_primary_replica_basebackup(64 * 1024).expect("basebackup").expect("manifest");
    let plan = primary.primary_replica_file_plan().expect("plan");
    let cp_lsn = primary.materialize_primary_replica_basebackup_snapshot(&manifest, plan.basebackup_dir(), &replica_path).expect("materialize");
    assert_eq!(cp_lsn, manifest.checkpoint_lsn);

    let replica = RedDBRuntime::with_options(RedDBOptions::persistent(&replica_path)).expect("open replica");
    assert!(replica.db().store().try_get_storage_metadata(SEALED_CATALOG_KEY).expect("meta").is_none());
    assert_eq!(lab_query(&replica), lab_expected("20"));

    write_late_sample(&primary);
    let records = LogicalWalSpool::open(&primary_path).expect("wal").read_since(cp_lsn, 8).expect("read");
    assert_eq!(records.len(), 1);
    assert!(records[0].0 > cp_lsn);
    let change = ChangeRecord::decode(&records[0].1).expect("decode");
    LogicalChangeApplier::new(cp_lsn).apply(&replica.db(), &change, ApplyMode::Replica).expect("replay");
    assert_eq!(lab_query(&replica), lab_expected("21.5"));
}

#[test]
fn prometheus_native_history_reclaims_rows_and_survives_reopen_and_replica() {
    use reddb::replication::cdc::ChangeRecord;
    use reddb::replication::logical::{ApplyMode, LogicalChangeApplier};
    use reddb::replication::primary::LogicalWalSpool;
    use reddb::replication::ReplicationConfig;
    use reddb::storage::engine::{BTree, PageType};
    use reddb_file::btree_value_layout::SEALED_SERIES_MAGIC;

    const WRITER_PATH: &str = "REDDB_NATIVE_METRICS_TEST_WRITER_PATH";
    let primary_options = |path: &Path| sensor_options(path).with_replication(ReplicationConfig::primary());
    let published_root = |rt: &RedDBRuntime| {
        let store = rt.db().store();
        let catalog = store.pager().expect("pager").read_manifest_page().expect("catalog");
        let data = catalog.content();
        let header = reddb_file::decode_native_paged_metadata_header(data).expect("header").expect("paged");
        let mut pos = reddb_file::METADATA_HEADER_BYTES;
        (0..header.collection_count)
            .map(|_| reddb_file::decode_native_paged_collection_root(data, &mut pos).expect("root"))
            .find(|e| e.collection == "sensors")
            .expect("sensors root")
            .root_page
    };
    let assert_packed = |rt: &RedDBRuntime| {
        let store = rt.db().store();
        let pager = store.pager().expect("pager");
        let root = published_root(rt);
        let mut cursor = BTree::with_root(pager.clone(), root).cursor_first().expect("cursor");
        let mut count = 0;
        while let Some((_, record)) = cursor.next().expect("record") {
            let frame = reddb_file::decode_native_entity_record_frame(&record).expect("frame").expect("framed");
            assert!(frame.reference_names.starts_with(SEALED_SERIES_MAGIC));
            assert_eq!(frame.entity.len(), 1);
            count += 1;
        }
        assert_eq!(count, 5);
        assert_ne!(pager.header().expect("hdr").required_capabilities & reddb_file::file_format::FILE_CAPABILITY_SEALED_SERIES, 0);
        let page = pager.read_page(root).expect("leaf");
        let blocks = page.as_bytes().windows(SEALED_SERIES_MAGIC.len()).filter(|b| *b == SEALED_SERIES_MAGIC).count();
        assert_eq!(blocks, 1);
    };

    if let Some(path) = std::env::var_os(WRITER_PATH) {
        let primary = RedDBRuntime::with_options(primary_options(Path::new(&path))).expect("open writer");
        exec(&primary, "CREATE METRICS sensors");
        write_sensors(&primary, "lab", vec![sample(20.0, SENSOR_START_MS)]);
        primary.checkpoint().expect("checkpoint");
        let store = primary.db().store();
        let row_root = published_root(&primary);
        let pager = store.pager().expect("pager");
        assert_eq!(pager.read_page(row_root).expect("page").page_type().expect("kind"), PageType::BTreeLeaf);
        pager.validate_owned_pages(&[row_root]).expect("allocated");
        write_sensors(
            &primary,
            "lab",
            vec![
                sample(f64::from_bits(0x7ff0_0000_0000_0002), SENSOR_START_MS + 2_000),
                sample(23.0, SENSOR_START_MS + 3_000),
                sample(24.0, SENSOR_START_MS + 4_000),
                sample(25.0, SENSOR_START_MS + 5_000),
            ],
        );
        assert_eq!(lab_query(&primary), lab_expected("20"));
        assert_eq!(primary.seal_timeseries_blocks("sensors").expect("legacy seal"), 1);
        primary.compact_timeseries_history("sensors").expect("compact");
        assert_ne!(published_root(&primary), row_root);
        assert_packed(&primary);
        assert_eq!(lab_query(&primary), lab_expected("20"));
        primary.checkpoint().expect("release retired root");
        if pager.validate_owned_pages(&[row_root]).is_ok() {
            let kind = pager.read_page(row_root).expect("reused").page_type().expect("kind");
            assert!(matches!(kind, PageType::NativeMeta | PageType::FreelistTrunk), "got {kind:?}");
        }
        assert!(!matches!(store.try_get_storage_metadata(SEALED_CATALOG_KEY).expect("meta"), Some(reddb_types::Value::Text(_))));
        return;
    }

    let dir = tempfile::tempdir().expect("tempdir");
    let (primary_path, replica_path) = (dir.path().join("primary.rdb"), dir.path().join("replica.rdb"));
    assert!(run_self_test("prometheus_native_history_reclaims_rows_and_survives_reopen_and_replica", &[(WRITER_PATH, primary_path.as_os_str())]).success());

    let primary = RedDBRuntime::with_options(primary_options(&primary_path)).expect("reopen primary");
    assert_packed(&primary);
    assert_eq!(lab_query(&primary), lab_expected("20"));
    let manifest = primary.create_primary_replica_basebackup(64 * 1024).expect("backup").expect("manifest");
    let plan = primary.primary_replica_file_plan().expect("plan");
    let cp_lsn = primary.materialize_primary_replica_basebackup_snapshot(&manifest, plan.basebackup_dir(), &replica_path).expect("restore");
    let replica = RedDBRuntime::with_options(
        RedDBOptions::persistent(&replica_path).with_replication(ReplicationConfig::replica("http://127.0.0.1:55055")),
    )
    .expect("open replica");
    assert_eq!(lab_query(&replica), lab_expected("20"));

    write_late_sample(&primary);
    let records = LogicalWalSpool::open(&primary_path).expect("wal").read_since(cp_lsn, 8).expect("read");
    assert_eq!(records.len(), 1);
    let change = ChangeRecord::decode(&records[0].1).expect("decode");
    LogicalChangeApplier::new(cp_lsn).apply(&replica.db(), &change, ApplyMode::Replica).expect("replay");
    assert_eq!(lab_query(&primary), lab_expected("21.5"));
    assert_eq!(lab_query(&replica), lab_expected("21.5"));
}

#[test]
fn prometheus_retention_retires_affected_sealed_batches() {
    const WRITER_PATH: &str = "REDDB_SEALED_RETENTION_TEST_WRITER_PATH";
    const CLOCK: &str = "REDDB_SEALED_RETENTION_TEST_CLOCK";
    const QUERY: &str = r#"temperature_c{room="lab"}"#;
    let now: i64 = std::env::var(CLOCK)
        .map(|s| s.parse().expect("clock"))
        .unwrap_or_else(|_| std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).expect("epoch").as_secs() as i64);
    let (expired, recent) = (now - 7_200, now - 60);
    let expired_s = expired.to_string();
    let assert_retained = |rt: &RedDBRuntime| {
        let (st, resp) = query_range(rt, QUERY, &expired_s, &expired_s, "1s");
        assert_eq!(st, 200, "{resp}");
        assert!(matrix_results(&resp).is_empty(), "{resp}");
        let (st, resp) = query_range(rt, QUERY, &recent.to_string(), &(recent + 1).to_string(), "1s");
        assert_eq!(st, 200, "{resp}");
        assert_eq!(matrix_results(&resp)[0]["values"], serde_json::json!([[recent, "21"], [recent + 1, "22"]]));
    };

    if let Some(path) = std::env::var_os(WRITER_PATH) {
        let rt = RedDBRuntime::with_options(sensor_options(Path::new(&path))).expect("open");
        exec(&rt, "CREATE METRICS sensors RETENTION 1 h");
        write_sensors(&rt, "lab", vec![sample(20.0, expired * 1_000), sample(21.0, recent * 1_000)]);
        assert!(rt.seal_timeseries_blocks("sensors").expect("seal mixed") > 0);
        write_sensors(&rt, "lab", vec![sample(22.0, (recent + 1) * 1_000)]);
        assert_eq!(rt.seal_timeseries_blocks("sensors").expect("seal recent"), 1);
        let batches = archive_locations(&rt);
        assert_eq!(batches.len(), 2);
        let mixed_pages: Vec<u32> = serde_json::from_value(batches[0]["pages"].clone()).expect("pages");
        let store = rt.db().store();
        let pager = store.pager().expect("pager");
        pager.validate_owned_pages(&mixed_pages).expect("owned");

        let (st, resp) = query_range(&rt, QUERY, &expired_s, &expired_s, "1s");
        assert_eq!(st, 200, "{resp}");
        assert_eq!(matrix_results(&resp)[0]["values"], serde_json::json!([[expired, "20"]]));

        rt.apply_retention_policy().expect("retention");
        assert_retained(&rt);
        assert_eq!(archive_locations(&rt), batches[1..]);
        let (pending, _) = pager.deferred_reclamation_pages().expect("pending");
        assert!(mixed_pages.iter().all(|p| pending.contains(p)));
        rt.apply_retention_policy().expect("repeat retention");
        assert_eq!(archive_locations(&rt), batches[1..]);
        rt.checkpoint().expect("cp1");
        rt.checkpoint().expect("cp2");
        for page in mixed_pages {
            assert!(pager.validate_owned_pages(&[page]).is_err(), "page {page} still allocated");
        }
        return;
    }

    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("retention.rdb");
    let now_str = now.to_string();
    assert!(run_self_test(
        "prometheus_retention_retires_affected_sealed_batches",
        &[(WRITER_PATH, path.as_os_str()), (CLOCK, std::ffi::OsStr::new(&now_str))],
    )
    .success());
    let reopened = RedDBRuntime::with_options(sensor_options(&path)).expect("reopen");
    assert_retained(&reopened);
    assert_eq!(archive_locations(&reopened).len(), 1);
}

#[test]
fn prometheus_query_range_returns_step_aligned_matrix_for_grafana_panel_fixture() {
    let rt = in_memory_runtime();
    ingest_fixture(&rt);
    let (st, resp) = query_range(&rt, "http_requests_total", "1704067200", "1704067220", "10s");
    assert_eq!(st, 200, "resp={resp}");
    let results = matrix_results(&resp);
    assert_eq!(results.len(), 2);
    let checkout = result_for_service(results, "checkout");
    assert_eq!(checkout["metric"]["__name__"], "http_requests_total");
    assert_eq!(checkout["values"], serde_json::json!([[1704067200, "10"], [1704067210, "12"], [1704067220, "20"]]));
    assert_eq!(result_for_service(results, "billing")["values"], serde_json::json!([[1704067200, "5"], [1704067210, "7"], [1704067220, "7"]]));
}

#[test]
fn prometheus_query_range_filters_labels_and_rejects_bad_ranges() {
    let rt = in_memory_runtime();
    ingest_fixture(&rt);

    let (st, resp) = query_range(&rt, r#"http_requests_total{service="checkout",method!="POST"}"#, "1704067200", "1704067220", "10");
    assert_eq!(st, 200, "resp={resp}");
    let results = matrix_results(&resp);
    assert_eq!(results.len(), 1);
    assert_eq!(results[0]["metric"]["service"], "checkout");

    let (st, resp) = query_range(&rt, "http_requests_total", "1704067220", "1704067200", "10");
    assert_eq!(st, 400, "resp={resp}");
    assert_eq!(resp["status"], "error");
    assert_eq!(resp["errorType"], "bad_data");
    assert!(resp["error"].as_str().is_some_and(|e| e.contains("end must be greater")));

    let (st, resp) = query_range(&rt, "histogram_quantile(0.99, http_requests_total)", "1704067200", "1704067220", "10");
    assert_eq!(st, 200, "resp={resp}");
    assert!(matrix_results(&resp).is_empty());
}
