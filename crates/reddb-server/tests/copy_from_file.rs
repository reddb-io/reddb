//! `COPY <table> FROM '<file>'` stores what `INSERT` stores, and refuses what
//! `INSERT` refuses.
use reddb_server::{RedDBOptions, RedDBRuntime, StorageDeployPreset};
use reddb_types::Value;
use std::path::Path;
use std::process::{Child, Command};
use std::time::{Duration, Instant};

const CHILD_PATH: &str = "REDDB_TEST_COPY_FROM_FILE";
/// Rows that `COPY` commits together.
const BATCH: usize = 2_000;

fn run(runtime: &RedDBRuntime, sql: &str) {
    runtime
        .execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
}

fn select(runtime: &RedDBRuntime, sql: &str) -> Vec<Vec<Option<Value>>> {
    let result = runtime
        .execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
        .result;
    result
        .records
        .iter()
        .map(|record| {
            result
                .columns
                .iter()
                .map(|column| record.get(column).cloned())
                .collect()
        })
        .collect()
}

fn count(runtime: &RedDBRuntime, table: &str) -> usize {
    select(runtime, &format!("SELECT id FROM {table}")).len()
}

fn copy(runtime: &RedDBRuntime, table: &str, header: bool, csv: &str) -> Result<String, String> {
    let directory = tempfile::tempdir().expect("directory");
    let path = directory.path().join("rows.csv");
    std::fs::write(&path, csv).expect("file");
    runtime
        .execute_query(&format!(
            "COPY {table} FROM '{}' WITH (FORMAT csv, HEADER {header})",
            path.display()
        ))
        .map(|result| format!("{:?}", result.result.records[0].get("message")))
        .map_err(|error| error.to_string())
}

/// Runs both ways on an own database each and compares whether the rows were
/// taken, what the queries answer, and how many changes readers of the change
/// stream and replicas see.
fn same_as_insert(name: &str, setup: &[&str], columns: &str, rows: &[&[&str]], selects: &[&str]) {
    let outcome = |with_copy: bool| {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        for sql in setup {
            run(&runtime, sql);
        }
        let start = runtime.cdc_current_lsn();
        let taken = if with_copy {
            let quoted = |value: &&str| match *value {
                "" => String::new(),
                value => format!("\"{}\"", value.replace('"', "\"\"")),
            };
            let lines: Vec<String> = rows
                .iter()
                .map(|row| row.iter().map(quoted).collect::<Vec<_>>().join(","))
                .collect();
            copy(
                &runtime,
                "t",
                true,
                &format!("{columns}\n{}\n", lines.join("\n")),
            )
            .is_ok()
        } else {
            let quoted = |value: &&str| match *value {
                "" => "NULL".to_string(),
                value => format!("'{}'", value.replace('\'', "''")),
            };
            let lines: Vec<String> = rows
                .iter()
                .map(|row| format!("({})", row.iter().map(quoted).collect::<Vec<_>>().join(",")))
                .collect();
            runtime
                .execute_query(&format!(
                    "INSERT INTO t ({columns}) VALUES {}",
                    lines.join(",")
                ))
                .is_ok()
        };
        let changes = runtime.cdc_poll(start, 1_000).len();
        let answers: Vec<_> = selects.iter().map(|sql| select(&runtime, sql)).collect();
        (taken, changes, answers)
    };
    let inserted = outcome(false);
    // The case shows something: rows were stored, or INSERT refused them.
    assert_ne!(inserted.0, inserted.2.iter().all(Vec::is_empty), "{name}");
    assert_eq!(outcome(true), inserted, "{name}");
}

#[test]
fn values_get_the_type_and_the_letters_of_the_column() {
    same_as_insert(
        "letters",
        &["CREATE TABLE t (id INT, v TEXT)"],
        "id,v",
        &[&["1", "é ü 日本 🦀"], &["2", "a, \"b\"\nc"], &["3", ""]],
        &["SELECT id, v FROM t ORDER BY id"],
    );
    same_as_insert(
        "text that looks like something else",
        &["CREATE TABLE t (id INT, zip TEXT)"],
        "id,zip",
        &[&["1", "00123"], &["2", "true"], &["3", "1e3"]],
        &[
            "SELECT id, zip FROM t ORDER BY id",
            "SELECT id FROM t WHERE zip = '00123'",
        ],
    );
    same_as_insert(
        "types",
        &["CREATE TABLE t (id BIGINT, b BOOLEAN, f FLOAT, u UUID, m DECIMAL(10,2), d DATE, ts TIMESTAMP)"],
        "id,b,f,u,m,d,ts",
        &[&[
            "5",
            "true",
            "3",
            "6f9619ff-8b86-4d01-b42d-00cf4fc964ff",
            "12.50",
            "2026-01-31",
            "2026-01-31T10:00:00Z",
        ]],
        &[
            "SELECT id, b, f, u, m, d, ts FROM t",
            "SELECT id FROM t WHERE m > 12 AND d = '2026-01-31'",
        ],
    );
    same_as_insert(
        "columns in another order, and one that the table doesn't declare",
        &["CREATE TABLE t (id INT, v TEXT)"],
        "extra,v,id",
        &[&["x", "a", "1"], &["y", "b", "2"]],
        &["SELECT id, v, extra FROM t ORDER BY id"],
    );
}

#[test]
fn an_index_finds_the_rows() {
    for index in [
        "CREATE INDEX by_n ON t (n) USING BTREE",
        "CREATE INDEX by_n ON t (n) USING HASH",
    ] {
        same_as_insert(
            index,
            &[
                "CREATE TABLE t (id INT, n INT)",
                index,
                "INSERT INTO t (id, n) VALUES (90, 90)",
            ],
            "id,n",
            &[&["1", "10"], &["2", "20"]],
            &[
                "SELECT id FROM t WHERE n = 20",
                "SELECT n FROM t WHERE id = 2",
            ],
        );
    }
}

#[test]
fn what_insert_refuses_is_refused() {
    for (table, rows) in [
        ("id INT, n INT UNIQUE", [["1", "10"], ["2", "10"]]),
        ("id INT PRIMARY KEY, n INT", [["1", "10"], ["1", "20"]]),
        ("id INT, n INT NOT NULL", [["1", "10"], ["2", ""]]),
        ("id INT, n INT CHECK (n > 0)", [["1", "10"], ["2", "-1"]]),
        ("id INT, n INT", [["1", "10"], ["2", "abc"]]),
    ] {
        same_as_insert(
            table,
            &[&format!("CREATE TABLE t ({table})")],
            "id,n",
            &[&rows[0], &rows[1]],
            &["SELECT id FROM t"],
        );
    }
}

#[test]
fn missing_columns_events_tenants_versions_and_time_blocks_work() {
    same_as_insert(
        "default, identity and generated column",
        &["CREATE TABLE t (id INT GENERATED ALWAYS AS IDENTITY, v TEXT, n INT DEFAULT 7, twice INT GENERATED ALWAYS AS (n * 2) STORED)"],
        "v",
        &[&["a"], &["b"]],
        &["SELECT id, v, n, twice FROM t ORDER BY id"],
    );
    same_as_insert(
        "events",
        &["CREATE TABLE t (id INT, v TEXT) WITH EVENTS TO heard"],
        "id,v",
        &[&["1", "a"], &["2", "b"]],
        &["SELECT id FROM t ORDER BY id", "QUEUE LEN heard"],
    );
    same_as_insert(
        "tenancy",
        &[
            "CREATE TABLE t (id INT, org TEXT, v TEXT) TENANT BY (org)",
            "SET TENANT 'acme'",
        ],
        "id,v",
        &[&["1", "a"]],
        &["SELECT id, org, v FROM t"],
    );
    same_as_insert(
        "tenancy without a tenant",
        &["CREATE TABLE t (id INT, org TEXT) TENANT BY (org)"],
        "id",
        &[&["1"]],
        &["SELECT id FROM t"],
    );
    same_as_insert(
        "versions",
        &[
            "CREATE TABLE t (id INT PRIMARY KEY, v TEXT)",
            "ALTER TABLE t SET VERSIONED = true",
        ],
        "id,v",
        &[&["1", "a"], &["2", "b"]],
        &["SELECT id, v FROM t ORDER BY id"],
    );
    same_as_insert(
        "a table without declared columns",
        &["INSERT INTO t (id) VALUES (90)"],
        "id,v",
        &[&["1", "a"]],
        &["SELECT v FROM t WHERE v = 'a'"],
    );
}

#[test]
fn without_a_header_the_values_go_to_the_columns_in_their_order() {
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    run(&runtime, "CREATE TABLE t (id INT, v TEXT)");
    copy(&runtime, "t", false, "1,007\n2,b").expect("copy");
    assert_eq!(
        select(&runtime, "SELECT id, v FROM t ORDER BY id"),
        [
            [Some(Value::Integer(1)), Some(Value::text("007"))],
            [Some(Value::Integer(2)), Some(Value::text("b"))]
        ]
    );
}

#[test]
fn json_and_a_byte_order_mark_are_read() {
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    run(&runtime, "CREATE TABLE t (id INT, j JSON)");
    copy(
        &runtime,
        "t",
        true,
        "\u{feff}id,j\n1,\"{\"\"a\"\": \"\"é\"\"}\"\n",
    )
    .expect("copy");
    assert_eq!(
        select(&runtime, "SELECT id, j.a FROM t"),
        [[Some(Value::Integer(1)), Some(Value::text("é"))]]
    );
    let error = copy(&runtime, "t", true, "id,j\n2,{a\n").expect_err("broken JSON");
    assert!(error.contains("invalid JSON"), "{error}");
}

fn numbered(rows: usize) -> String {
    let lines: String = (0..rows).map(|id| format!("{id},{id}\n")).collect();
    format!("id,n\n{lines}")
}

#[test]
fn a_file_that_cannot_be_read_stores_nothing() {
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    run(&runtime, "CREATE TABLE t (id INT, n INT)");
    let good = numbered(BATCH + 10);
    for (end, reason) in [
        ("7,\"open\n", "unterminated quoted field"),
        ("7\n", "row 2011 has 1 values, expected 2"),
        ("7,8,9\n", "row 2011 has 3 values, expected 2"),
    ] {
        let error = copy(&runtime, "t", true, &format!("{good}{end}")).expect_err(reason);
        assert!(error.contains(reason), "{error}");
        assert_eq!(count(&runtime, "t"), 0);
    }
    let error = copy(&runtime, "missing", true, &good).expect_err("no table");
    assert!(error.contains("missing"), "{error}");
}

#[test]
fn a_refused_batch_keeps_the_ones_before_and_the_error_counts_them() {
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    run(&runtime, "CREATE TABLE t (id INT, n INT UNIQUE)");
    let twice = format!("{}9999,1\n", numbered(BATCH + 10));
    let error = copy(&runtime, "t", true, &twice).expect_err("duplicate");
    assert!(error.contains("unique"), "{error}");
    assert!(error.contains("first 2000 rows"), "{error}");
    assert_eq!(count(&runtime, "t"), BATCH);
}

#[test]
fn a_transaction_undoes_it() {
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    run(&runtime, "CREATE TABLE t (id INT, n INT UNIQUE)");
    run(&runtime, "BEGIN");
    copy(&runtime, "t", true, &numbered(BATCH + 10)).expect("copy");
    assert_eq!(count(&runtime, "t"), BATCH + 10);
    run(&runtime, "ROLLBACK");
    assert_eq!(count(&runtime, "t"), 0);

    run(&runtime, "BEGIN");
    let twice = format!("{}9999,1\n", numbered(BATCH + 10));
    copy(&runtime, "t", true, &twice).expect_err("duplicate");
    run(&runtime, "ROLLBACK");
    assert_eq!(count(&runtime, "t"), 0);

    run(&runtime, "BEGIN");
    copy(&runtime, "t", true, &numbered(10)).expect("copy");
    run(&runtime, "COMMIT");
    assert_eq!(count(&runtime, "t"), 10);
}

struct Killed(Child);

impl Drop for Killed {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
fn a_kill_leaves_whole_batches() {
    let open = |path: &Path| {
        RedDBRuntime::with_options(
            RedDBOptions::persistent(path)
                .with_storage_profile(StorageDeployPreset::Serverless.selection())
                .expect("paged profile"),
        )
        .expect("open")
    };
    if let Some(path) = std::env::var_os(CHILD_PATH) {
        let path = Path::new(&path);
        let runtime = open(path);
        run(&runtime, "CREATE TABLE t (id INT, n INT)");
        let watched = runtime.clone();
        let ready = path.with_extension("ready");
        std::thread::spawn(move || {
            while count(&watched, "t") < 2 * BATCH {
                std::thread::sleep(Duration::from_millis(1));
            }
            std::fs::write(ready, "").expect("ready");
        });
        copy(&runtime, "t", true, &numbered(400_000)).expect("copy");
        std::thread::sleep(Duration::from_secs(600));
        return;
    }
    let directory = tempfile::tempdir().expect("directory");
    let path = directory.path().join("data.rdb");
    let mut child = Killed(
        Command::new(std::env::current_exe().expect("test executable"))
            .args(["--exact", "a_kill_leaves_whole_batches", "--nocapture"])
            .env(CHILD_PATH, &path)
            .spawn()
            .expect("spawn"),
    );
    let deadline = Instant::now() + Duration::from_secs(100);
    while !path.with_extension("ready").exists() {
        assert!(
            child.0.try_wait().expect("child status").is_none(),
            "the child stopped early"
        );
        assert!(Instant::now() < deadline, "the child timed out");
        std::thread::sleep(Duration::from_millis(1));
    }
    drop(child);
    let stored = count(&open(&path), "t");
    assert!(stored >= 2 * BATCH, "{stored} rows");
    assert_eq!(stored % BATCH, 0, "{stored} rows");
}
