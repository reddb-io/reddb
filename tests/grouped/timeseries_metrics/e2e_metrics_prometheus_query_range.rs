#[path = "../../support/mod.rs"]
mod support;

use std::path::Path;
use std::process::{Command, ExitStatus};

use reddb::{RedDBOptions, RedDBRuntime, StorageDeployPreset};
use serde_json::Value as JsonValue;
use support::prometheus::{
    encode_query_value, get, label, post_remote_write, sample, TimeSeries, WriteRequest,
};

fn exec(rt: &RedDBRuntime, sql: &str) {
    rt.execute_query(sql)
        .unwrap_or_else(|err| panic!("query failed: {sql}\n{err:?}"));
}

fn ingest_fixture(rt: &RedDBRuntime) {
    exec(rt, "CREATE METRICS sre RETENTION 30 d");
    let request = WriteRequest {
        timeseries: vec![
            TimeSeries {
                labels: vec![
                    label("__name__", "http_requests_total"),
                    label("job", "api"),
                    label("instance", "i1"),
                    label("service", "checkout"),
                    label("method", "GET"),
                ],
                samples: vec![
                    sample(10.0, 1_704_067_200_000),
                    sample(11.0, 1_704_067_205_000),
                    sample(12.0, 1_704_067_210_000),
                    sample(20.0, 1_704_067_220_000),
                ],
            },
            TimeSeries {
                labels: vec![
                    label("__name__", "http_requests_total"),
                    label("job", "api"),
                    label("instance", "i2"),
                    label("service", "billing"),
                    label("method", "POST"),
                ],
                samples: vec![
                    sample(5.0, 1_704_067_200_000),
                    sample(7.0, 1_704_067_210_000),
                ],
            },
        ],
    };
    let (status, body) = post_remote_write(rt.clone(), "sre", &request);
    assert_eq!(status, 204, "remote_write fixture should ingest: {body}");
}

fn query_range(
    rt: &RedDBRuntime,
    promql: &str,
    start: &str,
    end: &str,
    step: &str,
) -> (u16, JsonValue) {
    let path = format!(
        "/api/v1/query_range?query={}&start={}&end={}&step={}",
        encode_query_value(promql),
        encode_query_value(start),
        encode_query_value(end),
        encode_query_value(step)
    );
    let (status, body) = get(rt.clone(), &path);
    let json = serde_json::from_str(&body).unwrap_or_else(|err| {
        panic!("Prometheus range response should be JSON, status={status}, err={err}, body={body}")
    });
    (status, json)
}

fn matrix_results(response: &JsonValue) -> &[JsonValue] {
    assert_eq!(response["status"], "success");
    assert_eq!(response["data"]["resultType"], "matrix");
    response["data"]["result"]
        .as_array()
        .expect("result should be an array")
}

fn result_for_service<'a>(results: &'a [JsonValue], service: &str) -> &'a JsonValue {
    results
        .iter()
        .find(|result| result["metric"]["service"] == service)
        .unwrap_or_else(|| panic!("missing service={service} in {results:?}"))
}

const SENSOR_START_MS: i64 = 1_704_067_200_000;
const SEALED_WRITER_PATH: &str = "REDDB_SEALED_METRICS_TEST_WRITER_PATH";
const SEALED_CATALOG_KEY: &str = "timeseries.sealed.sensors";

fn sensor_options(path: &Path) -> RedDBOptions {
    RedDBOptions::persistent(path)
        .with_auto_checkpoint(0)
        .with_storage_profile(StorageDeployPreset::PrimaryReplicaDev.selection())
        .expect("paged storage profile")
}

#[test]
fn metrics_scrape_space_and_roundtrip() {
    crate::timeseries_remaining_shared::with_metrics_budget("0", check_scrape_space_and_roundtrip);
}

fn check_scrape_space_and_roundtrip() {
    use std::collections::HashMap;
    use std::time::Instant;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("telemetry.rdb");
    let rt = RedDBRuntime::with_options(sensor_options(&path)).unwrap();
    exec(&rt, "CREATE METRICS telemetry");
    rt.checkpoint().unwrap();
    let empty = path.metadata().unwrap().len();
    let tenant = "stgtelemetry112233445566778899aabbcc";
    let headers = [("X-RedDB-Tenant", tenant), ("X-RedDB-Namespace", "prod")];
    let mut expected = HashMap::new();
    let mut writes = Vec::new();
    for minute in 0..64 {
        let timestamp = SENSOR_START_MS + minute * 60_000;
        let mut request = WriteRequest::default();
        for kind in ["read", "insert", "update", "delete"] {
            for bucket in 1..=12 {
                let metric = "reddb_query_duration_seconds_bucket";
                let le = (bucket as f64 / 10.0).to_string();
                let value = (minute * 12 + bucket) as f64;
                let labels = vec![
                    label("__name__", metric),
                    label("database_id", "orders-0017"),
                    label("environment", "stg"),
                    label("instance", "db-orders-0017-0"),
                    label("kind", kind),
                    label("le", &le),
                    label("organization_id", "org-test-probe-a2bf3436"),
                    label("park", "red-sa-east-oci-01"),
                ];
                let key = (timestamp as u64 * 1_000_000, kind.to_owned(), le);
                expected.insert(key, value.to_bits());
                request.timeseries.push(TimeSeries {
                    labels,
                    samples: vec![sample(value, timestamp)],
                });
            }
        }
        let start = Instant::now();
        let (status, body) = support::prometheus::post_remote_write_with_headers(
            rt.clone(),
            "telemetry",
            &request,
            &headers,
        );
        writes.push(start.elapsed());
        assert_eq!(status, 204, "{body}");
    }
    let count = expected.len() as u64;
    let start = Instant::now();
    rt.checkpoint().unwrap();
    let checkpoint = start.elapsed();
    let bytes = path.metadata().unwrap().len() - empty;
    writes.sort_unstable();
    let samples_per_sec = count as f64 / writes.iter().sum::<std::time::Duration>().as_secs_f64();
    let p95 = writes[(writes.len() * 95).div_ceil(100) - 1];
    eprintln!(
        "metrics_scrape samples={count} bytes/sample={:.2} samples/s={samples_per_sec:.0} \
         p95={p95:?} checkpoint={checkpoint:?}",
        bytes as f64 / count as f64,
    );
    drop(rt);

    let reopened = RedDBRuntime::with_options(sensor_options(&path)).unwrap();
    let store = reopened.db().store();
    let collection = store.get_collection("telemetry").unwrap();
    collection
        .try_for_each_entity(usize::MAX, |entity| {
            let reddb::storage::EntityData::TimeSeries(point) = &entity.data else {
                panic!("expected a scalar sample");
            };
            assert_eq!(point.metric, "reddb_query_duration_seconds_bucket");
            assert_eq!(point.tags["__tenant_id"], tenant);
            assert_eq!(point.tags["__namespace"], "prod");
            assert_eq!(point.tags["__reddb_kind"], "counter");
            assert_eq!(point.tags["database_id"], "orders-0017");
            assert_eq!(point.tags["instance"], "db-orders-0017-0");
            assert_eq!(point.tags["organization_id"], "org-test-probe-a2bf3436");
            assert_eq!(point.tags["environment"], "stg");
            assert_eq!(point.tags["park"], "red-sa-east-oci-01");
            let key = (
                point.timestamp_ns,
                point.tags["kind"].clone(),
                point.tags["le"].clone(),
            );
            assert_eq!(expected.remove(&key), Some(point.value.to_bits()));
            true
        })
        .unwrap();
    assert!(expected.is_empty());
    // Include page allocation slack. The ungrouped fixture uses 448 bytes/sample.
    assert!(
        bytes > 0 && bytes <= count * 192,
        "{bytes} bytes for {count} samples"
    );
    // Only a calibrated runner can enforce an absolute wall-clock floor.
    if let Some(minimum) = std::env::var_os("REDDB_METRICS_SCRAPE_MIN_SPS") {
        let minimum: u64 = minimum
            .to_str()
            .unwrap()
            .parse()
            .expect("integer samples/s");
        assert!(
            minimum > 0 && samples_per_sec >= minimum as f64,
            "wrote {samples_per_sec:.0} samples/s, minimum {minimum}"
        );
    }
}

fn write_sensors(runtime: &RedDBRuntime, room: &str, samples: Vec<support::prometheus::Sample>) {
    let request = WriteRequest {
        timeseries: vec![TimeSeries {
            labels: vec![label("__name__", "temperature_c"), label("room", room)],
            samples,
        }],
    };
    let (status, body) = post_remote_write(runtime.clone(), "sensors", &request);
    assert_eq!(status, 204, "{body}");
}

#[test]
fn prometheus_sealed_time_window_keeps_counter_lookback() {
    let dir = tempfile::tempdir().expect("temporary metrics database");
    let options = RedDBOptions::persistent(dir.path().join("sensors.rdb"))
        .with_bounded_disk_residency(true)
        .with_memory_budget(64 << 20)
        .with_auto_checkpoint(0);
    let rt = RedDBRuntime::with_options(options).expect("open");
    exec(&rt, "CREATE METRICS sensors");
    write_sensors(
        &rt,
        "lab",
        (-5..5)
            .map(|offset| sample((15 + offset) as f64, SENSOR_START_MS + offset * 1_000))
            .collect(),
    );
    let start = (SENSOR_START_MS / 1_000 + 1).to_string();
    let end = (SENSOR_START_MS / 1_000 + 3).to_string();
    let queries = [
        "temperature_c{room=\"lab\"}",
        "increase(temperature_c{room=\"lab\"}[4s])",
    ];
    let before = queries.map(|query| {
        let (status, result) = query_range(&rt, query, &start, &end, "1");
        assert_eq!(status, 200);
        assert_eq!(
            matrix_results(&result)[0]["values"]
                .as_array()
                .unwrap()
                .len(),
            3
        );
        result
    });

    assert_eq!(matrix_results(&before[1])[0]["values"][0][1], "4");
    rt.compact_timeseries_history("sensors")
        .expect("seal samples");
    let store = rt.db().store();
    assert!(store
        .get_collection("sensors")
        .expect("sensor manager")
        .has_backing());
    let capabilities = store
        .pager()
        .expect("pager")
        .header()
        .expect("header")
        .required_capabilities;
    assert_ne!(
        capabilities & reddb_file::file_format::FILE_CAPABILITY_SEALED_TIME_BOUNDS,
        0
    );
    for (query, before) in queries.into_iter().zip(before) {
        let (status, after) = query_range(&rt, query, &start, &end, "1");
        assert_eq!(status, 200);
        assert_eq!(after, before, "{query}");
    }
}

fn seed_sensors(rt: &RedDBRuntime) {
    exec(rt, "CREATE METRICS sensors");
    write_sensors(
        rt,
        "lab",
        vec![
            sample(20.0, SENSOR_START_MS),
            sample(
                f64::from_bits(0x7ff0_0000_0000_0002),
                SENSOR_START_MS + 2_000,
            ),
            sample(23.0, SENSOR_START_MS + 3_000),
        ],
    );
    write_sensors(
        rt,
        "hall",
        vec![
            sample(19.0, SENSOR_START_MS),
            sample(18.5, SENSOR_START_MS + 1_000),
        ],
    );
}

fn write_late_sample(rt: &RedDBRuntime) {
    write_sensors(rt, "lab", vec![sample(21.5, SENSOR_START_MS + 1_000)]);
    // A worker writes the replication log a moment after the answer.
    if let Some(primary) = rt.primary_replication() {
        primary
            .sync_durable_projections()
            .expect("the record reaches the file");
    }
}

fn lab_query(runtime: &RedDBRuntime) -> JsonValue {
    let (status, response) = query_range(
        runtime,
        r#"temperature_c{room="lab"}"#,
        "1704067200",
        "1704067203",
        "1s",
    );
    assert_eq!(status, 200, "{response}");
    matrix_results(&response)[0]["values"].clone()
}

fn lab_expected(middle: &str) -> JsonValue {
    serde_json::json!([[1704067200, "20"], [1704067201, middle], [1704067203, "23"]])
}

fn archive_locations(runtime: &RedDBRuntime) -> Vec<JsonValue> {
    let reddb_types::Value::Text(descriptor) = runtime
        .db()
        .store()
        .try_get_storage_metadata(SEALED_CATALOG_KEY)
        .expect("archive catalog read")
        .expect("archive catalog exists")
    else {
        panic!("expected an archive catalog document")
    };
    serde_json::from_str(&descriptor).expect("archive catalog document")
}

fn spawn_sealed_writer(path: &Path) -> ExitStatus {
    Command::new(std::env::current_exe().expect("test executable"))
        .args(["--exact", "e2e_metrics_prometheus_query_range::prometheus_range_reads_sealed_series_before_and_after_reopening"])
        .env(SEALED_WRITER_PATH, path)
        .status()
        .expect("run writer process")
}

#[test]
fn prometheus_range_reads_sealed_series_before_and_after_reopening() {
    let before = lab_expected("20");
    let with_tail = lab_expected("21.5");
    if let Some(path) = std::env::var_os(SEALED_WRITER_PATH) {
        let rt = RedDBRuntime::with_options(sensor_options(Path::new(&path)))
            .expect("open metrics database");
        seed_sensors(&rt);
        assert_eq!(lab_query(&rt), before);
        assert_eq!(
            rt.seal_timeseries_blocks("sensors")
                .expect("seal two series"),
            2
        );
        assert_eq!(lab_query(&rt), before);
        rt.checkpoint().expect("checkpoint sealed metrics");
        write_late_sample(&rt);
        assert_eq!(lab_query(&rt), with_tail);
        return;
    }

    let dir = tempfile::tempdir().expect("temporary metrics directory");
    let path = dir.path().join("metrics.rdb");
    // Exit the writer process so the reader opens the exact same paged file
    // with no inherited locks, caches or runtime references.
    let writer = spawn_sealed_writer(&path);
    assert!(writer.success(), "writer process failed: {writer}");
    let reopened =
        RedDBRuntime::with_options(sensor_options(&path)).expect("reopen metrics checkpoint");
    let original = archive_locations(&reopened);
    assert_eq!(original.len(), 1);
    assert_eq!(lab_query(&reopened), with_tail);
    assert_eq!(archive_locations(&reopened), original);
    assert_eq!(
        reopened
            .seal_timeseries_blocks("sensors")
            .expect("seal the late sample"),
        1
    );
    let extended = archive_locations(&reopened);
    assert_eq!(extended.len(), 2);
    assert_eq!(
        extended[0], original[0],
        "the first seal keeps its original pages"
    );
    assert_eq!(lab_query(&reopened), with_tail);

    let store = reopened.db().store();
    let manager = store.get_collection("sensors").expect("sensor collection");
    let mut deleted = None;
    manager
        .try_for_each_entity(usize::MAX, |entity| {
            if let reddb::storage::EntityData::TimeSeries(point) = &entity.data {
                if point.timestamp_ns == (SENSOR_START_MS as u64) * 1_000_000
                    && point.tags.get("room").is_some_and(|room| room == "lab")
                {
                    deleted = Some(entity.id);
                    return false;
                }
            }
            true
        })
        .expect("find the sealed sample in the row store");
    store
        .delete("sensors", deleted.expect("original sample"))
        .expect("remove a covered row");
    assert_eq!(
        lab_query(&reopened),
        serde_json::json!([[1704067201, "21.5"], [1704067203, "23"]])
    );
}

#[test]
#[cfg(debug_assertions)]
fn prometheus_sealed_batches_survive_interrupted_publication() {
    const CRASH_WRITER_PATH: &str = "REDDB_SEALED_METRICS_TEST_CRASH_WRITER_PATH";
    let with_tail = lab_expected("21.5");
    if let Some(path) = std::env::var_os(CRASH_WRITER_PATH) {
        let rt = RedDBRuntime::with_options(sensor_options(Path::new(&path)))
            .expect("open metrics database before crash");
        assert_eq!(archive_locations(&rt).len(), 1);
        assert_eq!(lab_query(&rt), with_tail);
        rt.seal_timeseries_blocks("sensors")
            .expect("seal the late sample");
        panic!("writer should exit at the requested seal boundary");
    }

    let dir = tempfile::tempdir().expect("temporary metrics directory");
    for (point, expected_batches) in [("after_pages_before_publish", 1), ("after_publish", 2)] {
        let path = dir.path().join(format!("{point}.rdb"));
        let writer = spawn_sealed_writer(&path);
        assert!(writer.success(), "writer process failed: {writer}");
        let crashed = Command::new(std::env::current_exe().expect("test executable"))
            .args([
                "--exact",
                "e2e_metrics_prometheus_query_range::prometheus_sealed_batches_survive_interrupted_publication",
            ])
            .env(CRASH_WRITER_PATH, &path)
            .env("REDDB_SEALED_TIMESERIES_CRASH_AT", point)
            .status()
            .expect("run crash writer process");
        assert_eq!(crashed.code(), Some(173), "crash point: {point}");

        let reopened =
            RedDBRuntime::with_options(sensor_options(&path)).expect("reopen after seal crash");
        assert_eq!(
            archive_locations(&reopened).len(),
            expected_batches,
            "{point}"
        );
        assert_eq!(lab_query(&reopened), with_tail, "{point}");
        assert_eq!(
            reopened
                .seal_timeseries_blocks("sensors")
                .expect("retry seal"),
            2 - expected_batches,
            "{point}"
        );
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

    let dir = tempfile::tempdir().expect("temporary replication directory");
    let primary_path = dir.path().join("primary.rdb");
    let replica_path = dir.path().join("replica.rdb");
    let primary = RedDBRuntime::with_options(
        sensor_options(&primary_path).with_replication(ReplicationConfig::primary()),
    )
    .expect("open primary");
    seed_sensors(&primary);
    assert_eq!(
        primary
            .seal_timeseries_blocks("sensors")
            .expect("seal primary"),
        2
    );
    assert_eq!(archive_locations(&primary).len(), 1);
    let manifest = primary
        .create_primary_replica_basebackup(64 * 1024)
        .expect("write logical base backup")
        .expect("primary backup manifest");
    let plan = primary
        .primary_replica_file_plan()
        .expect("primary file plan");
    let checkpoint_lsn = primary
        .materialize_primary_replica_basebackup_snapshot(
            &manifest,
            plan.basebackup_dir(),
            &replica_path,
        )
        .expect("materialize replica snapshot");
    assert_eq!(checkpoint_lsn, manifest.checkpoint_lsn);

    let replica = RedDBRuntime::with_options(RedDBOptions::persistent(&replica_path))
        .expect("open replica snapshot");
    let descriptor = replica
        .db()
        .store()
        .try_get_storage_metadata(SEALED_CATALOG_KEY)
        .expect("read replica storage metadata");
    assert!(descriptor.is_none(), "snapshot has primary page addresses");
    assert_eq!(lab_query(&replica), lab_expected("20"));

    write_late_sample(&primary);
    let spool = LogicalWalSpool::open(&primary_path).expect("primary logical WAL");
    let records = spool.read_since(checkpoint_lsn, 8).expect("read late WAL");
    assert_eq!(records.len(), 1);
    let (lsn, bytes) = &records[0];
    assert!(*lsn > checkpoint_lsn);
    let change = ChangeRecord::decode(bytes).expect("decode write record");
    let applier = LogicalChangeApplier::new(checkpoint_lsn);
    applier
        .apply(&replica.db(), &change, ApplyMode::Replica)
        .expect("replay late sample");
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
    let primary_options =
        |path: &Path| sensor_options(path).with_replication(ReplicationConfig::primary());
    let published_root = |rt: &RedDBRuntime| {
        let store = rt.db().store();
        let catalog = store
            .pager()
            .expect("pager")
            .read_manifest_page()
            .expect("catalog");
        let data = catalog.content();
        let header = reddb_file::decode_native_paged_metadata_header(data)
            .expect("decode catalog header")
            .expect("paged catalog");
        let mut position = reddb_file::METADATA_HEADER_BYTES;
        (0..header.collection_count)
            .map(|_| {
                reddb_file::decode_native_paged_collection_root(data, &mut position)
                    .expect("decode collection root")
            })
            .find(|entry| entry.collection == "sensors")
            .expect("published metrics tree")
            .root_page
    };
    let assert_packed = |rt: &RedDBRuntime| {
        let store = rt.db().store();
        let pager = store.pager().expect("pager");
        let root = published_root(rt);
        let tree = BTree::with_root(pager.clone(), root);
        let mut cursor = tree.cursor_first().expect("scan published metrics");
        let mut count = 0;
        while let Some((_, record)) = cursor.next().expect("physical metrics record") {
            let frame = reddb_file::decode_native_entity_record_frame(&record)
                .expect("read packed frame")
                .expect("framed record");
            assert!(frame.reference_names.starts_with(SEALED_SERIES_MAGIC));
            assert_eq!(frame.entity.len(), 1, "leaf value contains only a selector");
            count += 1;
        }
        assert_eq!(count, 5);
        assert_ne!(
            pager.header().expect("paged header").required_capabilities
                & reddb_file::file_format::FILE_CAPABILITY_SEALED_SERIES,
            0
        );
        let page = pager.read_page(root).expect("metrics leaf");
        let stored_blocks = page
            .as_bytes()
            .windows(SEALED_SERIES_MAGIC.len())
            .filter(|bytes| *bytes == SEALED_SERIES_MAGIC)
            .count();
        assert_eq!(stored_blocks, 1, "five selectors share one block on disk");
    };

    if let Some(path) = std::env::var_os(WRITER_PATH) {
        let primary = RedDBRuntime::with_options(primary_options(Path::new(&path)))
            .expect("open metrics writer");
        exec(&primary, "CREATE METRICS sensors");
        write_sensors(&primary, "lab", vec![sample(20.0, SENSOR_START_MS)]);
        primary.checkpoint().expect("publish the original row");
        let store = primary.db().store();
        let row_root = published_root(&primary);
        let pager = store.pager().expect("pager");
        assert_eq!(
            pager
                .read_page(row_root)
                .expect("original page")
                .page_type()
                .expect("page type"),
            PageType::BTreeLeaf
        );
        pager
            .validate_owned_pages(&[row_root])
            .expect("old root starts allocated");
        write_sensors(
            &primary,
            "lab",
            vec![
                sample(
                    f64::from_bits(0x7ff0_0000_0000_0002),
                    SENSOR_START_MS + 2_000,
                ),
                sample(23.0, SENSOR_START_MS + 3_000),
                sample(24.0, SENSOR_START_MS + 4_000),
                sample(25.0, SENSOR_START_MS + 5_000),
            ],
        );
        assert_eq!(lab_query(&primary), lab_expected("20"));
        assert_eq!(
            primary
                .seal_timeseries_blocks("sensors")
                .expect("legacy projection"),
            1
        );
        primary
            .compact_timeseries_history("sensors")
            .expect("publish native history");
        assert_ne!(published_root(&primary), row_root);
        assert_packed(&primary);
        assert_eq!(lab_query(&primary), lab_expected("20"));
        primary.checkpoint().expect("release retired row root");
        if pager.validate_owned_pages(&[row_root]).is_ok() {
            // Checkpoint metadata can consume the page again after retirement.
            let reclaimed = pager.read_page(row_root).expect("reused page");
            let kind = reclaimed.page_type().expect("reused page type");
            assert!(
                matches!(kind, PageType::NativeMeta | PageType::FreelistTrunk),
                "old row root {row_root} must be free or reused, got {kind:?}"
            );
        }
        assert!(!matches!(
            store
                .try_get_storage_metadata(SEALED_CATALOG_KEY)
                .expect("projection metadata"),
            Some(reddb_types::Value::Text(_))
        ));
        return;
    }

    let dir = tempfile::tempdir().expect("temporary replication directory");
    let primary_path = dir.path().join("primary.rdb");
    let replica_path = dir.path().join("replica.rdb");
    let writer = Command::new(std::env::current_exe().expect("test executable"))
        .args([
            "--exact",
            "e2e_metrics_prometheus_query_range::prometheus_native_history_reclaims_rows_and_survives_reopen_and_replica",
        ])
        .env(WRITER_PATH, &primary_path)
        .status()
        .expect("run native-history writer");
    assert!(writer.success(), "native-history writer failed: {writer}");

    let primary = RedDBRuntime::with_options(primary_options(&primary_path))
        .expect("reopen native metrics primary");
    assert_packed(&primary);
    assert_eq!(lab_query(&primary), lab_expected("20"));
    let manifest = primary
        .create_primary_replica_basebackup(64 * 1024)
        .expect("write primary backup")
        .expect("backup manifest");
    let plan = primary
        .primary_replica_file_plan()
        .expect("primary file plan");
    let checkpoint_lsn = primary
        .materialize_primary_replica_basebackup_snapshot(
            &manifest,
            plan.basebackup_dir(),
            &replica_path,
        )
        .expect("restore logical backup");
    let replica = RedDBRuntime::with_options(
        RedDBOptions::persistent(&replica_path)
            .with_replication(ReplicationConfig::replica("http://127.0.0.1:55055")),
    )
    .expect("open replica snapshot");
    assert_eq!(lab_query(&replica), lab_expected("20"));

    write_late_sample(&primary);
    let spool = LogicalWalSpool::open(&primary_path).expect("primary logical WAL");
    let records = spool.read_since(checkpoint_lsn, 8).expect("read late WAL");
    assert_eq!(records.len(), 1);
    let change = ChangeRecord::decode(&records[0].1).expect("decode late sample");
    LogicalChangeApplier::new(checkpoint_lsn)
        .apply(&replica.db(), &change, ApplyMode::Replica)
        .expect("replay late sample");
    assert_eq!(lab_query(&primary), lab_expected("21.5"));
    assert_eq!(lab_query(&replica), lab_expected("21.5"));
}

#[test]
fn prometheus_retention_retires_affected_sealed_batches() {
    use reddb::storage::engine::PageType;

    const WRITER_PATH: &str = "REDDB_SEALED_RETENTION_TEST_WRITER_PATH";
    const CLOCK: &str = "REDDB_SEALED_RETENTION_TEST_CLOCK";
    const QUERY: &str = r#"temperature_c{room="lab"}"#;
    let now = if let Ok(clock) = std::env::var(CLOCK) {
        clock.parse().expect("fixture clock in seconds")
    } else {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("system time after Unix epoch")
            .as_secs() as i64
    };
    let expired = now - 7_200;
    let recent = now - 60;
    let expired_seconds = expired.to_string();
    let assert_retained = |rt: &RedDBRuntime| {
        let (status, response) = query_range(rt, QUERY, &expired_seconds, &expired_seconds, "1s");
        assert_eq!(status, 200, "{response}");
        assert!(matrix_results(&response).is_empty(), "{response}");

        let start = recent.to_string();
        let end = (recent + 1).to_string();
        let (status, response) = query_range(rt, QUERY, &start, &end, "1s");
        assert_eq!(status, 200, "{response}");
        assert_eq!(
            matrix_results(&response)[0]["values"],
            serde_json::json!([[recent, "21"], [recent + 1, "22"]])
        );
    };

    if let Some(path) = std::env::var_os(WRITER_PATH) {
        let rt = RedDBRuntime::with_options(sensor_options(Path::new(&path)))
            .expect("open metrics writer");
        exec(&rt, "CREATE METRICS sensors RETENTION 1 h");
        write_sensors(
            &rt,
            "lab",
            vec![sample(20.0, expired * 1_000), sample(21.0, recent * 1_000)],
        );
        assert!(
            rt.seal_timeseries_blocks("sensors")
                .expect("seal mixed batch")
                > 0
        );
        write_sensors(&rt, "lab", vec![sample(22.0, (recent + 1) * 1_000)]);
        assert_eq!(
            rt.seal_timeseries_blocks("sensors")
                .expect("seal recent batch"),
            1
        );
        let batches = archive_locations(&rt);
        assert_eq!(batches.len(), 2);
        let mixed_pages: Vec<u32> =
            serde_json::from_value(batches[0]["pages"].clone()).expect("mixed batch pages");
        let store = rt.db().store();
        let pager = store.pager().expect("metrics pager");
        pager
            .validate_owned_pages(&mixed_pages)
            .expect("mixed batch owns its pages");
        for &id in &mixed_pages {
            let page = pager.read_page(id).expect("sealed page");
            assert_eq!(page.page_type().unwrap(), PageType::ColumnBlock);
        }

        let (status, response) = query_range(&rt, QUERY, &expired_seconds, &expired_seconds, "1s");
        assert_eq!(status, 200, "{response}");
        assert_eq!(
            matrix_results(&response)[0]["values"],
            serde_json::json!([[expired, "20"]])
        );

        rt.apply_retention_policy()
            .expect("apply raw metrics retention");
        assert_retained(&rt);
        assert_eq!(archive_locations(&rt), batches[1..]);
        let (pending, _) = pager
            .deferred_reclamation_pages()
            .expect("pending retirements");
        assert!(mixed_pages.iter().all(|page| pending.contains(page)));
        rt.apply_retention_policy()
            .expect("repeat metrics retention");
        assert_eq!(archive_locations(&rt), batches[1..]);
        rt.checkpoint().expect("checkpoint retention outcome");
        rt.checkpoint().expect("release published retirements");
        let (pending, published) = pager.deferred_reclamation_pages().unwrap();
        for id in mixed_pages {
            if pending.contains(&id) || published.contains(&id) {
                // Released by the first checkpoint, used by a tree, and
                // replaced by the second: it waits again, as another page.
                let page = pager.read_page(id).expect("page awaiting retirement");
                assert_ne!(
                    page.page_type().unwrap(),
                    PageType::ColumnBlock,
                    "sealed page {id} is still awaiting retirement"
                );
                continue;
            }
            if pager.validate_owned_pages(&[id]).is_ok() {
                // The checkpoint can immediately reuse a released page for a tree.
                let page = pager.read_page(id).expect("reused page");
                let kind = page.page_type().unwrap();
                assert!(
                    matches!(
                        kind,
                        PageType::BTreeLeaf | PageType::NativeMeta | PageType::FreelistTrunk
                    ),
                    "sealed page {id} must be free or reused, got {kind:?}"
                );
            }
        }
        return;
    }

    let dir = tempfile::tempdir().expect("temporary metrics directory");
    let path = dir.path().join("retention.rdb");
    let writer = Command::new(std::env::current_exe().expect("test executable"))
        .args([
            "--exact",
            "e2e_metrics_prometheus_query_range::prometheus_retention_retires_affected_sealed_batches",
        ])
        .env(WRITER_PATH, &path)
        .env(CLOCK, now.to_string())
        .status()
        .expect("run retention writer process");
    assert!(
        writer.success(),
        "retention writer process failed: {writer}"
    );
    let reopened =
        RedDBRuntime::with_options(sensor_options(&path)).expect("reopen after retention");
    assert_retained(&reopened);
    assert_eq!(archive_locations(&reopened).len(), 1);
}

#[test]
fn prometheus_query_range_returns_step_aligned_matrix_for_grafana_panel_fixture() {
    let rt = RedDBRuntime::in_memory().expect("runtime");
    ingest_fixture(&rt);

    let (status, response) = query_range(
        &rt,
        "http_requests_total",
        "1704067200",
        "1704067220",
        "10s",
    );
    assert_eq!(status, 200, "response={response}");
    let results = matrix_results(&response);
    assert_eq!(results.len(), 2, "Grafana panel should see both series");

    let checkout = result_for_service(results, "checkout");
    assert_eq!(checkout["metric"]["__name__"], "http_requests_total");
    assert_eq!(
        checkout["values"],
        serde_json::json!([[1704067200, "10"], [1704067210, "12"], [1704067220, "20"]])
    );

    let billing = result_for_service(results, "billing");
    assert_eq!(
        billing["values"],
        serde_json::json!([[1704067200, "5"], [1704067210, "7"], [1704067220, "7"]])
    );
}

#[test]
fn prometheus_query_range_filters_labels_and_rejects_bad_ranges() {
    let rt = RedDBRuntime::in_memory().expect("runtime");
    ingest_fixture(&rt);

    let (status, response) = query_range(
        &rt,
        r#"http_requests_total{service="checkout",method!="POST"}"#,
        "1704067200",
        "1704067220",
        "10",
    );
    assert_eq!(status, 200, "response={response}");
    let results = matrix_results(&response);
    assert_eq!(results.len(), 1);
    assert_eq!(results[0]["metric"]["service"], "checkout");

    let (status, response) =
        query_range(&rt, "http_requests_total", "1704067220", "1704067200", "10");
    assert_eq!(status, 400, "response={response}");
    assert_eq!(response["status"], "error");
    assert_eq!(response["errorType"], "bad_data");
    assert!(
        response["error"]
            .as_str()
            .is_some_and(|error| error.contains("end must be greater")),
        "clear invalid range error expected: {response}"
    );

    let (status, response) = query_range(
        &rt,
        "histogram_quantile(0.99, http_requests_total)",
        "1704067200",
        "1704067220",
        "10",
    );
    assert_eq!(status, 200, "response={response}");
    let results = matrix_results(&response);
    assert!(results.is_empty(), "non-bucket input has no quantiles");
}
