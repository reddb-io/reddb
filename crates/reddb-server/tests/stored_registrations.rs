//! Aggregates of `CA_REGISTER` and models of `MODEL_REGISTER` after a restart.

use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

fn scalar(runtime: &RedDBRuntime, call: &str) -> Value {
    let sql = format!("SELECT {call} AS v");
    let result = runtime.execute_query(&sql).expect(&sql).result;
    result.records[0].get("v").cloned().unwrap_or(Value::Null)
}

fn names(runtime: &RedDBRuntime, call: &str) -> Vec<String> {
    let Value::Array(items) = scalar(runtime, call) else {
        panic!("{call} is not a list");
    };
    let name = |item: &Value| item.as_text().expect("a name").to_string();
    let mut names: Vec<String> = items.iter().map(name).collect();
    names.sort();
    names
}

/// A model that gives `class` when the first feature is the larger one.
fn model(class: usize) -> String {
    let rows = ["[5.0,-5.0]", "[-5.0,5.0]"];
    format!(
        "MODEL_REGISTER('side', 'logreg', '{{\"lr\":0.1,\"l2\":0.0,\"epochs\":1,\"shuffle_seed\":1,\
         \"num_features\":2,\"num_classes\":2,\"samples_seen\":1,\"weights\":[{},{}],\
         \"biases\":[0.0,0.0]}}')",
        rows[class],
        rows[1 - class]
    )
}

#[test]
fn registrations_are_there_after_a_restart() {
    for checkpoint in [false, true] {
        let dir = tempfile::tempdir().expect("folder");
        let open = || {
            let options = RedDBOptions::persistent(dir.path().join("data.rdb"));
            RedDBRuntime::with_options(options).expect("runtime")
        };
        let stop = |runtime: RedDBRuntime| {
            if checkpoint {
                runtime.checkpoint().expect("checkpoint");
            }
            drop(runtime);
        };
        let register = |runtime: &RedDBRuntime, name: &str, kind: &str| {
            let call = format!("CA_REGISTER('{name}', 'cpu', '5m', 'v', '{kind}', 'load')");
            assert_eq!(scalar(runtime, &call), Value::Boolean(true));
        };
        let class = "ML_CLASSIFY('side', [3.0, 0.1])";

        let runtime = open();
        for sql in [
            "CREATE TABLE cpu (id INT, ts BIGINT, load FLOAT)",
            "INSERT INTO cpu (id, ts, load) VALUES (1, 5000000000, 10.0), (2, 65000000000, 20.0)",
        ] {
            runtime.execute_query(sql).expect(sql);
        }
        register(&runtime, "one", "avg");
        register(&runtime, "gone", "sum");
        register(&runtime, "changed", "min");
        register(&runtime, "changed", "max");
        scalar(&runtime, "CA_DROP('gone')");
        scalar(&runtime, &model(0));
        assert_eq!(scalar(&runtime, &model(1)), Value::Integer(2));
        assert_eq!(scalar(&runtime, class), Value::Integer(1));
        stop(runtime);

        // Twice, because the second start reads what the first one kept.
        for start in 1..=2 {
            let runtime = open();
            let case = format!("checkpoint {checkpoint}, start {start}");
            assert_eq!(names(&runtime, "CA_LIST()"), ["changed", "one"], "{case}");
            assert_eq!(names(&runtime, "LIST_MODELS()"), ["side"], "{case}");
            assert_eq!(scalar(&runtime, class), Value::Integer(1), "{case}");
            // The results are not stored, so a refresh has to come first.
            for (name, value) in [("one", 15.0), ("changed", 20.0)] {
                let query = format!("CA_QUERY('{name}', 0, 'v')");
                assert_eq!(scalar(&runtime, &query), Value::Null, "{case}");
                let refresh = format!("CA_REFRESH('{name}', 600000000000)");
                assert_eq!(scalar(&runtime, &refresh), Value::Integer(2), "{case}");
                assert_eq!(scalar(&runtime, &query), Value::Float(value), "{case}");
            }
            stop(runtime);
        }

        let runtime = open();
        assert_eq!(scalar(&runtime, &model(0)), Value::Integer(3));
        scalar(&runtime, "CA_DROP('one')");
        stop(runtime);
        let runtime = open();
        assert_eq!(names(&runtime, "CA_LIST()"), ["changed"]);
        assert_eq!(scalar(&runtime, class), Value::Integer(0));
        scalar(&runtime, "MODEL_DROP('side')");
        stop(runtime);
        let runtime = open();
        assert_eq!(names(&runtime, "LIST_MODELS()"), Vec::<String>::new());
        assert_eq!(scalar(&runtime, class), Value::Null);
    }
}

#[test]
fn ca_lookback_never_publishes_a_rolled_back_sample() {
    use reddb_server::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};

    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    set_current_connection_id(41);
    for sql in [
        "CREATE TABLE readings (id INT PRIMARY KEY, ts BIGINT, val FLOAT)",
        "INSERT INTO readings (id, ts, val) VALUES (1, 1000000000, 10.0)",
    ] {
        rt.execute_query(sql).expect(sql);
    }
    assert_eq!(
        scalar(
            &rt,
            "CA_REGISTER('total', 'readings', '1m', 's', 'sum', 'val')"
        ),
        Value::Boolean(true)
    );
    let refresh = "CA_REFRESH('total', 60000000000, '1m')";
    assert_eq!(scalar(&rt, refresh), Value::Integer(1));
    let before = scalar(&rt, "CA_STATE('total')");
    let bucket = "CA_QUERY('total', 0, 's')";
    assert_eq!(scalar(&rt, bucket), Value::Float(10.0));

    rt.execute_query("BEGIN").expect("begin");
    rt.execute_query("INSERT INTO readings (id, ts, val) VALUES (2, 2000000000, 90.0)")
        .expect("late sample");
    let readings = rt
        .execute_query("SELECT id FROM readings")
        .expect("own writes");
    assert_eq!(readings.result.records.len(), 2);
    assert_eq!(scalar(&rt, refresh), Value::Null);
    assert_eq!(scalar(&rt, "CA_REFRESH('total', '1m')"), Value::Null);
    set_current_connection_id(42);
    assert_eq!(scalar(&rt, bucket), Value::Float(10.0));
    assert_eq!(scalar(&rt, "CA_STATE('total')"), before);
    set_current_connection_id(41);
    rt.execute_query("ROLLBACK").expect("rollback");
    clear_current_connection_id();
    assert_eq!(scalar(&rt, bucket), Value::Float(10.0));
    assert_eq!(scalar(&rt, "CA_STATE('total')"), before);
    assert_eq!(scalar(&rt, refresh), Value::Integer(1));
    assert_eq!(scalar(&rt, bucket), Value::Float(10.0));
}

#[test]
fn ca_lookback_requires_room_for_one_complete_bucket() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    for sql in [
        "CREATE TABLE readings (ts BIGINT, val FLOAT)",
        "INSERT INTO readings (ts, val) VALUES (1000000000, 7.0)",
    ] {
        rt.execute_query(sql).expect(sql);
    }
    let register = |limit: &str| {
        let call =
            format!("CA_REGISTER('total', 'readings', '1m', 's', 'sum', 'val', '0s', '{limit}')");
        assert_eq!(scalar(&rt, &call), Value::Boolean(true));
    };
    register("59s");
    let before = scalar(&rt, "CA_STATE('total')");
    let refresh = "CA_REFRESH('total', 60000000000, '1m')";
    for call in [
        refresh,
        "CA_REFRESH('total', '1m')",
        "CA_REFRESH('total', 0, '1m')",
    ] {
        assert_eq!(scalar(&rt, call), Value::Null, "{call}");
        assert_eq!(scalar(&rt, "CA_STATE('total')"), before);
        assert_eq!(scalar(&rt, "CA_QUERY('total', 0, 's')"), Value::Null);
    }
    assert_eq!(
        scalar(&rt, "CA_REFRESH('total', 60000000000)"),
        Value::Integer(1)
    );
    assert_eq!(
        scalar(&rt, "CA_REFRESH('total', 0, 60000000000)"),
        Value::Integer(1)
    );
    assert_eq!(scalar(&rt, "CA_QUERY('total', 0, 's')"), Value::Float(7.0));
    register("60s");
    assert_eq!(scalar(&rt, refresh), Value::Integer(1));
    assert_eq!(scalar(&rt, "CA_QUERY('total', 0, 's')"), Value::Float(7.0));
}

#[test]
fn ca_refresh_lookback_rebuilds_recent_buckets_after_reopen() {
    const MINUTE: u64 = 60_000_000_000;
    const START: u64 = 1_600_000_020_000_000_000;
    let dir = tempfile::tempdir().expect("folder");
    let open = || {
        let options = RedDBOptions::persistent(dir.path().join("ticks.rdb"))
            .with_bounded_disk_residency(true);
        RedDBRuntime::with_options(options).expect("runtime")
    };
    let insert = |rt: &RedDBRuntime, ts: u64, value: u64| {
        let sql = format!(
            "INSERT INTO ticks (metric, value, timestamp) VALUES ('cpu_{value}', {value}.0, {ts})"
        );
        rt.execute_query(&sql).expect(&sql);
    };
    let rt = open();
    rt.execute_query("CREATE TIMESERIES ticks").expect("ticks");
    insert(&rt, START, 1);
    insert(&rt, START + MINUTE, 10);
    assert_eq!(
        scalar(
            &rt,
            "CA_REGISTER('total', 'ticks', '1m', 's', 'sum', 'value', '5s', '150s')"
        ),
        Value::Boolean(true)
    );
    rt.checkpoint().expect("checkpoint");
    drop(rt);

    let rt = open();
    let query = |ts| scalar(&rt, &format!("CA_QUERY('total', {ts}, 's')"));
    assert_eq!(query(START), Value::Null);
    for call in ["CA_REFRESH('total', '0s')", "CA_REFRESH('total', -1, '2m')"] {
        assert_eq!(scalar(&rt, call), Value::Null);
    }
    assert_eq!(scalar(&rt, "CA_REFRESH('total', '2m')"), Value::Integer(2));
    assert_eq!(query(START + MINUTE), Value::Float(10.0));

    let end = START + 3 * MINUTE;
    let now = end + MINUTE;
    insert(&rt, START + 1, 99);
    insert(&rt, START + MINUTE + 1, 2);
    insert(&rt, START + 2 * MINUTE, 20);
    insert(&rt, end, 50);
    let refresh = format!("CA_REFRESH('total', {now}, '2m')");
    for _ in 0..2 {
        assert_eq!(scalar(&rt, &refresh), Value::Integer(3));
        assert_eq!(query(START), Value::Float(1.0));
        assert_eq!(query(START + MINUTE), Value::Float(12.0));
        assert_eq!(query(START + 2 * MINUTE), Value::Float(20.0));
        assert_eq!(query(end), Value::Null);
        assert_eq!(
            scalar(&rt, "CA_STATE('total')"),
            Value::text(format!(
                r#"{{"last_refreshed_bucket_ns":{end},"bucket_count":3}}"#
            ))
        );
    }
    insert(&rt, START + MINUTE + 1, 4);
    assert_eq!(
        scalar(&rt, &format!("CA_REFRESH('total', {now})")),
        Value::Integer(0)
    );
    assert_eq!(
        scalar(&rt, &format!("CA_REFRESH('total', {now}, '1s')")),
        Value::Integer(1)
    );
    assert_eq!(query(START + MINUTE), Value::Float(12.0));
    assert_eq!(scalar(&rt, &refresh), Value::Integer(4));
    assert_eq!(query(START + MINUTE), Value::Float(16.0));
}

/// The list holds what the user passed to the functions, so it is not a setting
/// that `SHOW CONFIG` prints.
#[test]
fn registrations_are_no_settings() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    scalar(&runtime, &model(0));
    let settings = runtime.execute_query("SHOW CONFIG").expect("settings");
    let settings = format!("{:?}", settings.result.records);
    assert!(!settings.contains("num_features"), "{settings}");
}
