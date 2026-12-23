//! `ALTER COLLECTION ... SET RETENTION` gives the points of a time series that
//! are inserted afterwards a lifetime, as `CREATE TIMESERIES ... RETENTION`
//! does.
use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;
use std::time::{Duration, Instant};

/// Longer than the lifetime in these tests plus one run of the cleanup.
const PAST_THE_LIFETIME: Duration = Duration::from_millis(2_500);

fn run(runtime: &RedDBRuntime, sql: &str) {
    if let Err(error) = runtime.execute_query(sql) {
        panic!("{sql}: {error}");
    }
}

fn insert(runtime: &RedDBRuntime, value: i32) {
    run(
        runtime,
        &format!("INSERT INTO cpu (metric, value) VALUES ('load', {value}.0)"),
    );
}

fn points(runtime: &RedDBRuntime) -> usize {
    runtime
        .execute_query("SELECT value FROM cpu")
        .expect("read the points")
        .result
        .records
        .len()
}

fn wait_for_points(runtime: &RedDBRuntime, expected: usize) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while points(runtime) != expected && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(50));
    }
    assert_eq!(points(runtime), expected);
}

#[test]
fn a_new_retention_counts_for_later_points_only() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    run(&runtime, "CREATE TIMESERIES cpu");
    insert(&runtime, 1);
    run(&runtime, "ALTER COLLECTION cpu SET RETENTION 1 s");
    insert(&runtime, 2);
    insert(&runtime, 3);

    wait_for_points(&runtime, 1);
    std::thread::sleep(PAST_THE_LIFETIME);
    assert_eq!(points(&runtime), 1, "the earlier point stays");
}

#[test]
fn a_new_retention_is_kept_over_a_restart() {
    let directory = tempfile::tempdir().expect("directory");
    let path = directory.path().join("data.rdb");
    {
        let runtime =
            RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("first start");
        run(&runtime, "CREATE TIMESERIES cpu");
        insert(&runtime, 1);
        run(&runtime, "ALTER COLLECTION cpu SET RETENTION 1 s");
        runtime.checkpoint().expect("checkpoint");
    }
    let runtime =
        RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("second start");
    insert(&runtime, 2);

    wait_for_points(&runtime, 1);
}

#[test]
fn unset_retention_keeps_later_points() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    run(&runtime, "CREATE TIMESERIES cpu RETENTION 1 s");
    insert(&runtime, 1);
    run(&runtime, "ALTER COLLECTION cpu UNSET RETENTION");
    insert(&runtime, 2);

    wait_for_points(&runtime, 1);
    std::thread::sleep(PAST_THE_LIFETIME);
    assert_eq!(points(&runtime), 1, "the later point stays");
}

fn message(runtime: &RedDBRuntime, sql: &str) -> String {
    let answer = runtime.execute_query(sql).expect(sql).result;
    match answer.records[0].get("message") {
        Some(Value::Text(message)) => message.to_string(),
        other => panic!("{sql}: {other:?}"),
    }
}

#[test]
fn a_negative_period_is_refused() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    run(&runtime, "CREATE TIMESERIES cpu");
    for sql in [
        "ALTER COLLECTION cpu SET RETENTION -1 d",
        "CREATE TIMESERIES other RETENTION -90 d",
        "CREATE METRICS samples RETENTION -1 d",
        "CREATE HYPERTABLE log TIME_COLUMN ts CHUNK_INTERVAL '1h' RETENTION -1 d",
    ] {
        let error = runtime.execute_query(sql).expect_err(sql).to_string();
        assert!(error.contains("must not be negative"), "{sql}: {error}");
    }
    insert(&runtime, 1);
    std::thread::sleep(PAST_THE_LIFETIME);
    assert_eq!(points(&runtime), 1);
}

/// Setup scripts with `RETENTION 0` go on working, and nothing is deleted.
#[test]
fn a_period_of_zero_keeps_everything() {
    let directory = tempfile::tempdir().expect("directory");
    let path = directory.path().join("data.rdb");
    let rows = |runtime: &RedDBRuntime| {
        ["cpu", "changed", "log", "events"].map(|table| {
            let sql = format!("SELECT * FROM {table}");
            runtime
                .execute_query(&sql)
                .expect(&sql)
                .result
                .records
                .len()
        })
    };
    let write = |runtime: &RedDBRuntime| {
        for sql in [
            "INSERT INTO cpu (metric, value) VALUES ('load', 1.0)",
            "INSERT INTO changed (metric, value) VALUES ('load', 1.0)",
            "INSERT INTO log (ts, note) VALUES (1000000000000000000, 'a')",
            "INSERT INTO events (id) VALUES (1)",
        ] {
            run(runtime, sql);
        }
    };
    {
        let runtime =
            RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("first start");
        run(&runtime, "CREATE TIMESERIES changed RETENTION 300 d");
        run(
            &runtime,
            "CREATE TABLE events (id INT) WITH timestamps = true",
        );
        for sql in [
            "CREATE TIMESERIES cpu RETENTION 0 d",
            "CREATE METRICS samples RETENTION 0 d",
            "CREATE HYPERTABLE log TIME_COLUMN ts CHUNK_INTERVAL '1h' RETENTION 0 d",
            "ALTER COLLECTION changed SET RETENTION 0 s",
            "ALTER COLLECTION events SET RETENTION 0 d",
        ] {
            let message = message(&runtime, sql);
            assert!(message.contains("no retention"), "{sql}: {message}");
        }
        for name in ["cpu", "samples", "log", "changed", "events"] {
            assert_eq!(status_of(&runtime, name), (None, None), "{name}");
        }
        write(&runtime);
        std::thread::sleep(PAST_THE_LIFETIME);
        assert_eq!(rows(&runtime), [1; 4]);
        runtime.checkpoint().expect("checkpoint");
    }
    let runtime =
        RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("second start");
    write(&runtime);
    std::thread::sleep(PAST_THE_LIFETIME);
    assert_eq!(rows(&runtime), [2; 4]);
}

/// Earlier versions stored the 0. Such a database opens, and new rows stay.
#[test]
fn a_stored_period_of_zero_keeps_everything() {
    let directory = tempfile::tempdir().expect("directory");
    let path = directory.path().join("data.rdb");
    {
        let runtime =
            RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("first start");
        for sql in [
            "CREATE TIMESERIES cpu",
            "CREATE TABLE events (id INT) WITH timestamps = true",
            "CREATE METRICS samples",
        ] {
            run(&runtime, sql);
        }
        for name in ["cpu", "events", "samples"] {
            let mut contract = runtime.db().collection_contract(name).expect(name);
            match name {
                "events" => contract.retention_duration_ms = Some(0),
                "samples" => {
                    contract.default_ttl_ms = Some(0);
                    contract.metrics_raw_retention_ms = Some(0);
                }
                _ => contract.default_ttl_ms = Some(0),
            }
            runtime.db().save_collection_contract(contract).expect(name);
        }
        runtime.checkpoint().expect("checkpoint");
    }
    // A copy of the folder is a backup; opening it is the restore.
    let restored = tempfile::tempdir().expect("directory for the copy");
    copy_folder(directory.path(), restored.path());
    for folder in [directory.path(), restored.path()] {
        let options = RedDBOptions::persistent(folder.join("data.rdb"));
        let runtime = RedDBRuntime::with_options(options).expect("open with a stored 0");
        for name in ["cpu", "events", "samples"] {
            assert_eq!(status_of(&runtime, name), (None, None), "{name}");
        }
        insert(&runtime, 1);
        run(&runtime, "INSERT INTO events (id) VALUES (1)");
        std::thread::sleep(PAST_THE_LIFETIME);
        assert_eq!(points(&runtime), 1);
        let events = runtime.execute_query("SELECT id FROM events");
        assert_eq!(events.expect("read the events").result.records.len(), 1);
    }
}

fn copy_folder(from: &std::path::Path, to: &std::path::Path) {
    std::fs::create_dir_all(to).expect("folder");
    for entry in std::fs::read_dir(from).expect("read the folder") {
        let entry = entry.expect("entry");
        let target = to.join(entry.file_name());
        if entry.path().is_dir() {
            copy_folder(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).expect("copy a file");
        }
    }
}

fn status_of(runtime: &RedDBRuntime, name: &str) -> (Option<Value>, Option<Value>) {
    let sql = format!(
        "SELECT retention_duration, retention_status FROM red.retention WHERE name = '{name}'"
    );
    let answer = runtime.execute_query(&sql).expect(&sql).result;
    let row = answer.records.first().expect("a row for the collection");
    let cell = |column: &str| {
        row.get(column)
            .cloned()
            .filter(|value| *value != Value::Null)
    };
    (cell("retention_duration"), cell("retention_status"))
}

#[test]
fn the_answer_and_the_status_say_what_is_deleted() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    let day = |days: u64, status: &str| {
        (
            Some(Value::UnsignedInteger(days * 86_400_000)),
            Some(Value::text(status)),
        )
    };
    run(&runtime, "CREATE TIMESERIES cpu");
    assert_eq!(status_of(&runtime, "cpu"), (None, None));
    run(
        &runtime,
        "INSERT INTO cpu (metric, value, timestamp) VALUES ('load', 1.0, 1000000000000000000)",
    );
    insert(&runtime, 2);

    let message = message(&runtime, "ALTER COLLECTION cpu SET RETENTION 7 d");
    assert!(message.contains("inserted from now on"), "{message}");
    assert_eq!(status_of(&runtime, "cpu"), day(7, "active"));

    // The statements in the answer work as written.
    let (_, statements) = message.split_once("run: ").expect("statements");
    for sql in statements.split_terminator(';') {
        run(&runtime, sql.trim());
    }
    assert_eq!(points(&runtime), 1, "{message}");

    run(&runtime, "ALTER COLLECTION cpu UNSET RETENTION");
    assert_eq!(status_of(&runtime, "cpu"), (None, None));

    for sql in [
        "CREATE HYPERTABLE log TIME_COLUMN ts CHUNK_INTERVAL '1h' TTL '3d'",
        "CREATE HYPERTABLE visits TIME_COLUMN ts CHUNK_INTERVAL '1h' RETENTION 9 d",
        "CREATE METRICS samples RETENTION 30 d",
        "CREATE COLLECTION news KIND stream",
        "ALTER COLLECTION news SET RETENTION 2 d",
    ] {
        run(&runtime, sql);
    }
    assert_eq!(status_of(&runtime, "log"), day(3, "active"));
    assert_eq!(status_of(&runtime, "visits"), day(9, "active"));
    assert_eq!(status_of(&runtime, "samples"), day(30, "stored"));
    assert_eq!(status_of(&runtime, "news"), day(2, "active"));
}

/// Earlier versions stored the setting without using it. An upgrade alone must
/// not begin to delete.
#[test]
fn a_retention_from_an_earlier_version_deletes_nothing() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    run(&runtime, "CREATE TIMESERIES cpu");
    let mut contract = runtime
        .db()
        .collection_contract("cpu")
        .expect("definition of cpu");
    contract.retention_duration_ms = Some(1_000);
    runtime
        .db()
        .save_collection_contract(contract)
        .expect("store the setting as an earlier version did");
    insert(&runtime, 1);

    std::thread::sleep(PAST_THE_LIFETIME);
    assert_eq!(points(&runtime), 1);
    assert_eq!(
        status_of(&runtime, "cpu"),
        (
            Some(Value::UnsignedInteger(1_000)),
            Some(Value::text("stored"))
        )
    );
}
