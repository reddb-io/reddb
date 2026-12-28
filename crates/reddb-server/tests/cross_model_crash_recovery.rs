use reddb_server::api::DurabilityMode;
use reddb_server::json::Value as Json;
use reddb_server::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
use reddb_server::{RedDBOptions, RedDBRuntime, StorageDeployPreset};
use reddb_types::Value;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

const TEST: &str = "acknowledged_cross_model_writes_survive_one_process_death";
const CANCELLATION_TEST: &str = "reservation_delete_and_event_survive_process_death";
const CHILD_PATH: &str = "REDDB_CROSS_MODEL_CRASH_PATH";

fn options(path: &Path) -> RedDBOptions {
    RedDBOptions::persistent(path)
        .with_memory_budget(64 * 1024 * 1024)
        .with_storage_profile(StorageDeployPreset::Serverless.selection())
        .expect("paged profile")
}

fn execute(runtime: &RedDBRuntime, sql: &str) -> reddb_server::runtime::RuntimeQueryResult {
    runtime
        .execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
}

fn seed(path: &Path) {
    let runtime = RedDBRuntime::with_options(options(path)).expect("seed runtime");
    for sql in [
        "SET CONFIG runtime.mvcc.autovacuum.enabled = false",
        "CREATE TABLE apocalypse_rows (id INT, org_id TEXT, value INT)",
        "CREATE UNIQUE INDEX apocalypse_id ON apocalypse_rows (id) USING HASH",
        "CREATE INDEX apocalypse_org ON apocalypse_rows (org_id) USING BTREE",
        "INSERT INTO apocalypse_rows (id,org_id,value) VALUES (1,'org-a',10)",
        "CREATE DOCUMENT apocalypse_docs",
        "CREATE KV apocalypse_kv",
        "CREATE GRAPH apocalypse_graph",
        "CREATE TIMESERIES apocalypse_metrics RETENTION 7 d",
        "CREATE COLLECTION apocalypse_vectors KIND vector.turbo DIM 2 METRIC cosine",
        "CREATE HLL apocalypse_visitors",
        "CREATE SKETCH apocalypse_frequency",
        "CREATE FILTER apocalypse_seen",
    ] {
        execute(&runtime, sql);
    }
    runtime.checkpoint().expect("baseline checkpoint");
    runtime.graceful_shutdown(false).expect("baseline shutdown");
}

fn child(path: &Path) {
    let runtime = RedDBRuntime::with_options(options(path)).expect("writer runtime");
    for sql in [
        "UPDATE apocalypse_rows SET org_id = 'org-b', value = 20 WHERE id = 1",
        r#"INSERT INTO apocalypse_docs DOCUMENT VALUES ({"name":"survivor","generation":2})"#,
        "INSERT INTO apocalypse_kv KV (key, value) VALUES ('generation', 2)",
        "INSERT INTO apocalypse_metrics (metric, value, tags, timestamp) VALUES ('cpu.usage', 42.0, '{\"host\":\"srv-a\"}', 100)",
        "INSERT INTO apocalypse_vectors VECTOR (embedding, content) VALUES ([1,0], 'survivor-vector')",
        "HLL ADD apocalypse_visitors 'alice' 'bob' 'carol'",
        "SKETCH ADD apocalypse_frequency 'red' 3",
        "FILTER ADD apocalypse_seen 'alice'",
    ] {
        execute(&runtime, sql);
    }
    let alice = execute(
        &runtime,
        "INSERT INTO apocalypse_graph NODE (label, node_type, generation) VALUES ('alice','User',2) RETURNING *",
    );
    let bob = execute(
        &runtime,
        "INSERT INTO apocalypse_graph NODE (label, node_type, generation) VALUES ('bob','User',2) RETURNING *",
    );
    let rid = |result: &reddb_server::runtime::RuntimeQueryResult| match result.result.records[0]
        .get("rid")
    {
        Some(Value::UnsignedInteger(value)) => *value,
        value => panic!("graph rid: {value:?}"),
    };
    execute(
        &runtime,
        &format!(
            "INSERT INTO apocalypse_graph EDGE (label, from, to, generation) VALUES ('knows',{},{},2)",
            rid(&alice),
            rid(&bob)
        ),
    );
    wait_for_kill(path);
}

fn wait_for_kill(path: &Path) -> ! {
    std::fs::write(path.with_extension("ready"), b"all writes acknowledged")
        .expect("publish child readiness");
    std::thread::sleep(Duration::from_secs(60));
    panic!("writer was not stopped by its parent");
}

fn spawn_child(path: &Path, test: &str) -> Child {
    Command::new(std::env::current_exe().expect("test executable"))
        .args(["--exact", test, "--nocapture"])
        .env(CHILD_PATH, path)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("writer child")
}

fn kill_after_ack(path: &Path, test: &str) {
    let ready = path.with_extension("ready");
    let mut process = spawn_child(path, test);
    let deadline = Instant::now() + Duration::from_secs(30);
    while !ready.exists() {
        if let Some(status) = process.try_wait().expect("writer status") {
            let output = process.wait_with_output().expect("writer output");
            panic!(
                "{test} writer exited before acknowledgment ({status}): {}",
                String::from_utf8_lossy(&output.stderr)
            );
        }
        if Instant::now() >= deadline {
            process.kill().expect("stop stuck writer");
            let output = process.wait_with_output().expect("writer output");
            panic!(
                "writer did not acknowledge within 30 seconds: {}",
                String::from_utf8_lossy(&output.stderr)
            );
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    process.kill().expect("kill acknowledged writer");
    assert!(
        !process.wait().expect("reap writer").success(),
        "writer must die without shutdown"
    );
}

fn only_value(runtime: &RedDBRuntime, sql: &str, field: &str) -> Value {
    let result = execute(runtime, sql);
    assert_eq!(result.result.records.len(), 1, "{sql}");
    result.result.records[0]
        .get(field)
        .unwrap_or_else(|| panic!("{sql}: missing {field}"))
        .clone()
}

fn verify(runtime: &RedDBRuntime) {
    assert_eq!(
        only_value(
            runtime,
            "SELECT value FROM apocalypse_rows WHERE id = 1",
            "value"
        ),
        Value::Integer(20)
    );
    assert_eq!(
        only_value(
            runtime,
            "SELECT value FROM apocalypse_rows WHERE org_id = 'org-b'",
            "value"
        ),
        Value::Integer(20)
    );
    assert!(execute(
        runtime,
        "SELECT id FROM apocalypse_rows WHERE org_id = 'org-a'"
    )
    .result
    .records
    .is_empty());
    assert_eq!(
        only_value(
            runtime,
            "SELECT generation FROM apocalypse_docs WHERE name = 'survivor'",
            "generation"
        ),
        Value::Integer(2)
    );
    assert_eq!(
        only_value(
            runtime,
            "SELECT value FROM apocalypse_kv WHERE key = 'generation'",
            "value"
        ),
        Value::Integer(2)
    );
    assert_eq!(
        execute(
            runtime,
            "SELECT label FROM apocalypse_graph WHERE generation = 2 ORDER BY label"
        )
        .result
        .records
        .len(),
        3,
        "two nodes and their edge must recover together"
    );
    assert_eq!(
        only_value(
            runtime,
            "SELECT value FROM apocalypse_metrics WHERE metric = 'cpu.usage'",
            "value"
        ),
        Value::Float(42.0)
    );
    let vector = execute(
        runtime,
        "VECTOR SEARCH apocalypse_vectors SIMILAR TO [1,0] MODE APPROXIMATE LIMIT 1",
    );
    assert_eq!(
        vector.result.records[0].get("content"),
        Some(&Value::text("survivor-vector"))
    );
    assert_eq!(
        only_value(runtime, "HLL COUNT apocalypse_visitors", "count").display_string(),
        "3"
    );
    assert_eq!(
        only_value(
            runtime,
            "SKETCH COUNT apocalypse_frequency 'red'",
            "estimate"
        )
        .display_string(),
        "3"
    );
    assert_eq!(
        only_value(runtime, "FILTER CHECK apocalypse_seen 'alice'", "exists"),
        Value::Boolean(true)
    );
}

#[test]
fn acknowledged_cross_model_writes_survive_one_process_death() {
    if let Some(path) = std::env::var_os(CHILD_PATH) {
        child(Path::new(&path));
    }

    let directory = tempfile::tempdir().expect("isolated cross-model database");
    let path: PathBuf = directory.path().join("cross-model.rdb");
    seed(&path);
    kill_after_ack(&path, TEST);

    let snapshot = reddb_file::support_dir_for(&path).join("snapshots/apocalypse_vectors.tv");
    std::fs::create_dir_all(snapshot.parent().expect("snapshot parent"))
        .expect("legacy snapshot directory");
    std::fs::write(&snapshot, b"corrupt legacy vector.turbo snapshot")
        .expect("corrupt derived snapshot");
    let corrupt_snapshot = std::fs::read(&snapshot).expect("snapshot evidence");

    for reopen in 0..3 {
        let runtime = RedDBRuntime::with_options(options(&path))
            .unwrap_or_else(|error| panic!("reopen {reopen}: {error}"));
        verify(&runtime);
        runtime.checkpoint().expect("recovered checkpoint");
        assert_eq!(
            std::fs::read(&snapshot).expect("derived snapshot evidence"),
            corrupt_snapshot,
            "authoritative recovery must not rewrite the corrupt derived artifact"
        );
    }
}

type Gauge = (&'static str, &'static str, u64, f64);

const TAIL: [Gauge; 6] = [
    ("cpu", "a", 1030, 11.125),
    ("cpu", "c", 1027, 21.25),
    ("cpu", "a", 1, 12.25),
    ("mem", "c", 1031, 22.25),
    ("cpu", "b", 1026, 33.25),
    ("cpu", "c", 1029, 23.25),
];

fn timestamp(second: u64) -> u64 {
    1_796_601_600_000_000_000 + second * 1_000_000_000
}

fn insert_gauges(runtime: &RedDBRuntime, points: &[Gauge]) {
    let rows = points
        .iter()
        .map(|&(metric, host, second, value)| {
            format!(
                r#"('{metric}',{value},{{"host":"{host}"}},{})"#,
                timestamp(second)
            )
        })
        .collect::<Vec<_>>()
        .join(",");
    let sql = format!("INSERT INTO gauges (metric,value,tags,timestamp) VALUES {rows}");
    assert_eq!(execute(runtime, &sql).affected_rows as usize, points.len());
}

#[test]
fn timeseries_batch_survives_a_kill_after_compaction() {
    let open = |path: &Path| {
        let db =
            RedDBRuntime::with_options(options(path).with_auto_checkpoint(0)).expect("open gauges");
        execute(&db, "SET CONFIG runtime.result_cache.enabled = false");
        db
    };
    let latest = |host: &str| {
        format!("SELECT timestamp,value,tags FROM gauges WHERE tags.host='{host}' ORDER BY timestamp DESC LIMIT 1")
    };
    if let Some(path) = std::env::var_os(CHILD_PATH) {
        let path = Path::new(&path);
        let db = open(path);
        assert_eq!(
            only_value(&db, &latest("a"), "value"),
            Value::Float(-98765.125)
        );
        assert!(execute(&db, &latest("c")).result.records.is_empty());
        insert_gauges(&db, &TAIL);
        wait_for_kill(path);
    }

    let directory = tempfile::tempdir().expect("isolated gauge database");
    let path = directory.path().join("gauges.rdb");
    let seed: Vec<Gauge> = (0..1024_u64)
        .map(|i| {
            let host = if i % 2 == 0 { "a" } else { "b" };
            (
                "cpu",
                host,
                i,
                [0.1, 9001.25, -98765.125, -0.2][i as usize % 4],
            )
        })
        .collect();
    {
        let db = open(&path);
        execute(&db, "CREATE TIMESERIES gauges");
        for batch in seed.chunks(128) {
            insert_gauges(&db, batch);
        }
        assert_eq!(
            only_value(&db, &latest("a"), "value"),
            Value::Float(-98765.125)
        );
        assert!(db.seal_timeseries_blocks("gauges").expect("seal gauges") > 0);
        db.compact_timeseries_history("gauges")
            .expect("compact gauge history");
        db.graceful_shutdown(false).expect("baseline shutdown");
    }
    kill_after_ack(&path, "timeseries_batch_survives_a_kill_after_compaction");

    for reopen in 0..2 {
        let db = open(&path);
        assert_eq!(
            execute(&db, "SELECT timestamp FROM gauges")
                .result
                .records
                .len(),
            seed.len() + TAIL.len(),
            "reopen {reopen}"
        );
        for host in ["a", "b", "c"] {
            let mut expected: Vec<_> = seed
                .iter()
                .chain(&TAIL)
                .copied()
                .filter(|point| point.1 == host)
                .collect();
            expected.sort_by_key(|point| point.2);
            let sql = format!("SELECT metric,timestamp,value FROM gauges WHERE tags.host='{host}' ORDER BY timestamp");
            let rows = execute(&db, &sql).result.records;
            assert_eq!(rows.len(), expected.len(), "{host} reopen {reopen}");
            for (row, &(metric, _, second, value)) in rows.iter().zip(&expected) {
                assert_eq!(row.get("metric"), Some(&Value::text(metric)));
                assert_eq!(
                    row.get("timestamp"),
                    Some(&Value::UnsignedInteger(timestamp(second)))
                );
                assert_eq!(row.get("value"), Some(&Value::Float(value)));
            }
            assert_eq!(
                only_value(&db, &latest(host), "value"),
                Value::Float(expected.last().unwrap().3)
            );
        }
        db.checkpoint().expect("publish recovered gauges");
    }
}

fn check_reservations(runtime: &RedDBRuntime, reader: u64, cancelled: bool) -> Option<Vec<u8>> {
    set_current_connection_id(reader);
    let rows = execute(runtime, "SELECT id, route FROM reservations ORDER BY id")
        .result
        .records;
    let events = execute(runtime, "QUEUE PEEK cancellations 10")
        .result
        .records;
    clear_current_connection_id();

    let initial = [(42, "GIG-LHR"), (43, "LIS-FCO")];
    let visible = if cancelled {
        &initial[1..]
    } else {
        &initial[..]
    };
    assert_eq!(rows.len(), visible.len(), "reader {reader}");
    for (row, &(id, route)) in rows.iter().zip(visible) {
        assert_eq!(row.get("id"), Some(&Value::Integer(id)));
        assert_eq!(row.get("route"), Some(&Value::text(route)));
    }
    if !cancelled {
        assert!(
            events.is_empty(),
            "uncommitted cancellation visible to {reader}"
        );
        return None;
    }

    assert_eq!(events.len(), 1, "reader {reader}");
    let Some(Value::Json(bytes)) = events[0].get("payload") else {
        panic!("missing cancellation payload");
    };
    let event: Json = reddb_server::json::from_slice(bytes).expect("cancellation");
    assert_eq!(event.get("op").and_then(Json::as_str), Some("delete"));
    assert_eq!(
        event.get("collection").and_then(Json::as_str),
        Some("reservations")
    );
    let before = event.get("before").expect("deleted reservation");
    assert_eq!(before.get("id").and_then(Json::as_u64), Some(42));
    assert_eq!(before.get("route").and_then(Json::as_str), Some("GIG-LHR"));
    assert_eq!(event.get("after"), Some(&Json::Null));
    assert!(event
        .get("event_id")
        .and_then(Json::as_str)
        .is_some_and(|id| !id.is_empty()));
    Some(bytes.to_vec())
}

fn cancel_in_child(path: &Path) -> ! {
    let runtime = RedDBRuntime::with_options(options(path)).expect("reservation writer");
    execute(&runtime, "SET CONFIG durability.mode = 'strict'");
    assert_eq!(
        runtime.db().store().effective_durability_mode(),
        DurabilityMode::Strict
    );
    execute(&runtime, "CREATE QUEUE cancellations");
    execute(
        &runtime,
        "CREATE TABLE reservations (id INT, route TEXT) WITH EVENTS TO cancellations",
    );
    execute(
        &runtime,
        "INSERT INTO reservations (id, route) VALUES \
         (42, 'GIG-LHR'), (43, 'LIS-FCO') SUPPRESS EVENTS",
    );
    runtime.checkpoint().expect("reservation baseline");

    for (id, end, reader) in [(43, "ROLLBACK", 2), (42, "COMMIT", 4)] {
        set_current_connection_id(1);
        execute(&runtime, "BEGIN");
        let delete = execute(
            &runtime,
            &format!("DELETE FROM reservations WHERE id = {id}"),
        );
        assert_eq!(delete.affected_rows, 1);
        assert!(check_reservations(&runtime, reader, false).is_none());
        set_current_connection_id(1);
        execute(&runtime, end);
        clear_current_connection_id();
        if end == "ROLLBACK" {
            assert!(check_reservations(&runtime, 3, false).is_none());
        }
    }
    let event = check_reservations(&runtime, 5, true).expect("committed event");
    std::fs::write(path.with_extension("event"), event).expect("save acknowledged payload");
    wait_for_kill(path);
}

#[test]
fn reservation_delete_and_event_survive_process_death() {
    if let Some(path) = std::env::var_os(CHILD_PATH) {
        cancel_in_child(Path::new(&path));
    }

    let directory = tempfile::tempdir().expect("isolated reservation database");
    let path = directory.path().join("reservations.rdb");
    kill_after_ack(&path, CANCELLATION_TEST);
    let event = std::fs::read(path.with_extension("event")).expect("acknowledged payload");
    for reader in [6, 7] {
        let runtime = RedDBRuntime::with_options(options(&path)).expect("reopen reservations");
        let recovered = check_reservations(&runtime, reader, true).expect("recovered event");
        assert_eq!(recovered, event, "cancellation payload changed on recovery");
        runtime.checkpoint().expect("checkpoint reservations");
    }
}
