//! A statement that is refused inside a transaction leaves nothing behind,
//! and the transaction goes on.
use reddb_server::replication::ReplicationConfig;
use reddb_server::runtime::mvcc::set_current_connection_id;
use reddb_server::{RedDBOptions, RedDBRuntime};

/// More than one block of an `UPDATE` (10,240 rows).
const ROWS: i64 = 20_000;
const LAST: i64 = ROWS - 1;
const SERVERS: [&str; 3] = ["default", "rows in memory", "primary"];

fn on(runtime: &RedDBRuntime, client: u64, sql: &str) -> Result<u64, String> {
    set_current_connection_id(client);
    runtime
        .execute_query(sql)
        .map(|answer| answer.affected_rows)
        .map_err(|error| error.to_string().chars().take(160).collect())
}

/// The first value of the answer, or the error.
fn number(runtime: &RedDBRuntime, client: u64, sql: &str) -> String {
    set_current_connection_id(client);
    match runtime.execute_query(sql) {
        Ok(answer) => answer
            .result
            .records
            .first()
            .and_then(|row| row.get("n"))
            .map_or("none".into(), |n| n.to_string()),
        Err(error) => error.to_string(),
    }
}

fn open(directory: &tempfile::TempDir, server: &str) -> RedDBRuntime {
    let options = RedDBOptions::persistent(directory.path().join("data.rdb"));
    let options = match server {
        "rows in memory" => options.with_bounded_disk_residency(false),
        "primary" => options.with_replication(ReplicationConfig::primary()),
        _ => options,
    };
    let runtime = RedDBRuntime::with_options(options).expect("runtime");
    let ok = |sql: &str| on(&runtime, 1, sql).unwrap_or_else(|error| panic!("{sql}: {error}"));
    ok("CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER, one INTEGER UNIQUE)");
    ok("CREATE INDEX t_v ON t (v)");
    ok("CREATE TABLE more (id INTEGER PRIMARY KEY, v INTEGER, one INTEGER)");
    ok("CREATE TABLE child (id INTEGER PRIMARY KEY, t_id INTEGER, FOREIGN KEY (t_id) REFERENCES t (id))");
    ok("CREATE DOCUMENT d");
    for first in (0..ROWS).step_by(500) {
        let all = |row: &dyn Fn(i64) -> String| {
            (first..first + 500).map(row).collect::<Vec<_>>().join(", ")
        };
        ok(&format!(
            "INSERT INTO t (id, v, one) VALUES {}",
            all(&|id| format!("({id}, 0, {id})"))
        ));
        // The last one has the value of a row of `t`.
        ok(&format!(
            "INSERT INTO more (id, v, one) VALUES {}",
            all(&|id| format!(
                "({}, 1, {})",
                id + 50_000,
                if id == LAST { 7 } else { id + 50_000 }
            ))
        ));
    }
    ok(&format!("INSERT INTO child (id, t_id) VALUES (1, {LAST})"));
    runtime.checkpoint().expect("checkpoint");
    runtime
}

/// `(rows, rows with v = 1 by the index, the same without it, sum of one)`
fn state(runtime: &RedDBRuntime, client: u64) -> [String; 4] {
    [
        "SELECT COUNT(*) AS n FROM t",
        "SELECT COUNT(*) AS n FROM t WHERE v = 1",
        "SELECT COUNT(*) AS n FROM t WHERE v + 0 = 1",
        "SELECT SUM(one) AS n FROM t",
    ]
    .map(|sql| number(runtime, client, sql))
}

#[test]
fn a_refused_statement_leaves_nothing_in_its_transaction() {
    let values = |rows: i64, last_id: i64| {
        (0..rows)
            .map(|n| {
                let id = if n == rows - 1 { last_id } else { 60_000 + n };
                format!("({id}, 1, {})", 60_000 + n)
            })
            .collect::<Vec<_>>()
            .join(", ")
    };
    let statements = [
        (
            "UPDATE, two equal values",
            format!("UPDATE t SET v = v + 1, one = CASE WHEN id = {LAST} THEN 100000 ELSE one + 100000 END"),
        ),
        (
            "UPDATE, no number",
            format!("UPDATE t SET v = CASE WHEN id = {LAST} THEN 1 / (id - {LAST}) ELSE v + 1 END"),
        ),
        (
            "INSERT of 2,000 rows, the last key exists",
            format!("INSERT INTO t (id, v, one) VALUES {}", values(2_000, 5)),
        ),
        (
            "INSERT … SELECT, the last value exists",
            "INSERT INTO t (id, v, one) SELECT id, v, one FROM more ORDER BY id".to_string(),
        ),
        (
            "upsert of 2,000 rows, the last value exists",
            format!(
                "INSERT INTO t (id, v, one) VALUES {}, (90000, 1, 7) ON CONFLICT (id) DO UPDATE SET v = 1",
                values(2_000, 5)
            ),
        ),
        ("DELETE, the last row is needed", "DELETE FROM t".to_string()),
    ];
    let mut wrong = 0;
    for server in SERVERS {
        for (name, sql) in &statements {
            for checkpoint in [false, true] {
                let directory = tempfile::tempdir().expect("directory");
                let runtime = open(&directory, server);
                let ok = |client: u64, sql: &str| {
                    on(&runtime, client, sql).unwrap_or_else(|error| panic!("{sql}: {error}"))
                };
                ok(2, "BEGIN");
                ok(2, "UPDATE t SET one = 300000 WHERE id = 3");
                let before = state(&runtime, 2);
                let refused = on(&runtime, 2, sql);
                let inside = state(&runtime, 2);
                if checkpoint {
                    runtime.checkpoint().expect("checkpoint");
                }
                // The transaction goes on, also with the same rows.
                let next = on(&runtime, 2, "UPDATE t SET one = 400000 WHERE id = 4");
                let end = on(&runtime, 2, "COMMIT");
                let after = state(&runtime, 3);
                let own = [3, 4].map(|id| {
                    number(
                        &runtime,
                        3,
                        &format!("SELECT one AS n FROM t WHERE id = {id}"),
                    )
                });
                // Nobody holds a row or a value of the refused statement.
                let later = on(&runtime, 3, "UPDATE t SET v = v + 1 WHERE id >= 10");
                let free = on(
                    &runtime,
                    3,
                    "INSERT INTO t (id, v, one) VALUES (60001, 0, 60001)",
                );
                let good = refused.is_err()
                    && inside == before
                    && next == Ok(1)
                    && end.is_ok()
                    && after[..3] == before[..3]
                    && own == ["300000", "400000"]
                    && later == Ok(ROWS as u64 - 10)
                    && free == Ok(1);
                if !good {
                    wrong += 1;
                }
                println!(
                    "RESULT REFUSED {server}|{name}|checkpoint {checkpoint}|{refused:?}|before {before:?}, inside {inside:?}|next {next:?}, COMMIT {end:?}|after {after:?}, own {own:?}|others {later:?}, {free:?}|{}",
                    if good { "right" } else { "WRONG" }
                );
            }
        }
    }
    assert_eq!(wrong, 0);
}
