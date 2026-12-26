//! One UPDATE gives no two of its rows the same unique key (B-1125).

use super::*;
use crate::RedDBOptions;

fn run(runtime: &RedDBRuntime, sql: &str) -> RuntimeQueryResult {
    let result = runtime.execute_query(sql);
    result.unwrap_or_else(|error| panic!("{sql}: {error}"))
}

/// A table `t` with the rows 1, 2 and 3. Its columns `a` and `v` have the
/// number of the row, unless `v` is generated.
fn table(columns: &str, more: &[&str]) -> RedDBRuntime {
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    run(&runtime, &format!("CREATE TABLE t ({columns})"));
    for sql in more {
        run(&runtime, sql);
    }
    let names = if columns.contains("GENERATED") {
        "id, a"
    } else {
        "id, a, v"
    };
    for id in 1..=3 {
        let values = vec![id.to_string(); names.split(',').count()].join(", ");
        let insert = format!("INSERT INTO t ({names}) VALUES ({values})");
        run(&runtime, &insert);
    }
    runtime
}

fn rows(runtime: &RedDBRuntime) -> Vec<String> {
    let found = run(runtime, "SELECT id, a, v FROM t ORDER BY id").result;
    let row = |record: &UnifiedRecord| {
        ["id", "a", "v"].map(|name| record.get(name).map_or("-".into(), |v| v.to_string()))
    };
    found.records.iter().map(|r| row(r).join(" ")).collect()
}

const COLUMN: &str = "id INT PRIMARY KEY, a INT, v INT UNIQUE";
const GENERATED: &str = "id INT, a INT, v INT GENERATED ALWAYS AS (a * 2) STORED";

#[test]
fn one_update_gives_no_two_rows_the_same_unique_key() {
    let pair = "id INT, a INT, v INT, UNIQUE (a, v)";
    let generated_unique = format!("{GENERATED} UNIQUE");
    let generated_key = format!("{GENERATED} PRIMARY KEY");
    let index = "CREATE UNIQUE INDEX t_v ON t (v)";
    let cases: &[(&str, &[&str], &str)] = &[
        (COLUMN, &[], "UPDATE t SET v = 9"),
        (COLUMN, &[], "UPDATE t SET v = 9 WHERE id < 3"),
        (COLUMN, &[], "UPDATE t SET v = 9 WHERE id < 3 RETURNING id"),
        (COLUMN, &[], "UPDATE t SET v = 9 ORDER BY id LIMIT 2"),
        (COLUMN, &[], "UPDATE t SET v = 10 + id / 2"),
        (COLUMN, &[], "UPDATE t SET id = 9"),
        ("id INT, a INT, v TEXT UNIQUE", &[], "UPDATE t SET v = 'x'"),
        (pair, &[], "UPDATE t SET a = 9, v = 9"),
        (pair, &[], "UPDATE t SET a = 9, v = 9 WHERE id < 3"),
        (&generated_unique, &[], "UPDATE t SET a = 9"),
        (&generated_key, &[], "UPDATE t SET a = 9"),
        (GENERATED, &[index], "UPDATE t SET a = 9"),
        // Against a row that the statement does not change.
        (GENERATED, &[index], "UPDATE t SET a = 2 WHERE id = 1"),
        ("id INT, a INT, v INT", &[index], "UPDATE t SET v = 9"),
        (
            COLUMN,
            &["ALTER TABLE t SET VERSIONED = true"],
            "UPDATE t SET v = 9",
        ),
        (
            COLUMN,
            &[
                "CREATE TABLE s (id INT, n INT)",
                "INSERT INTO s (id, n) VALUES (1, 9), (2, 9)",
            ],
            "UPDATE t SET v = s.n FROM s WHERE t.id = s.id",
        ),
    ];
    let mut wrong = Vec::new();
    for (columns, more, update) in cases {
        for in_transaction in [false, true] {
            let runtime = table(columns, more);
            let before = rows(&runtime);
            if in_transaction {
                run(&runtime, "BEGIN");
            }
            let answer = runtime.execute_query(update).map(|done| done.affected_rows);
            if in_transaction {
                run(&runtime, "ROLLBACK");
            }
            let after = rows(&runtime);
            let refused = matches!(&answer, Err(error) if error.to_string().contains("violate"));
            if !refused || after != before {
                wrong.push(format!(
                    "{columns} {more:?} {update}, transaction {in_transaction}: \
                     {answer:?}, {before:?} -> {after:?}"
                ));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn a_right_update_of_a_unique_column_is_not_refused() {
    let pair = "id INT, a INT, v INT, UNIQUE (a, v)";
    let cases = [
        (COLUMN, "UPDATE t SET v = NULL"),
        (COLUMN, "UPDATE t SET v = v"),
        (COLUMN, "UPDATE t SET v = v + 10"),
        (COLUMN, "UPDATE t SET a = 9"),
        // Only one of the two columns becomes the same.
        (pair, "UPDATE t SET v = 9"),
        (pair, "UPDATE t SET a = 9, v = NULL"),
    ];
    for (columns, update) in cases {
        let runtime = table(columns, &[]);
        assert_eq!(run(&runtime, update).affected_rows, 3, "{update}");
    }
}

/// A row may be refused because another one has its new value until the end of
/// the statement. Two rows never have the same value, and nothing is half done.
#[test]
fn rows_that_exchange_their_keys_keep_them_different() {
    for update in ["UPDATE t SET v = 4 - v", "UPDATE t SET v = v + 1"] {
        let runtime = table(COLUMN, &[]);
        let before = rows(&runtime);
        if runtime.execute_query(update).is_err() {
            assert_eq!(rows(&runtime), before, "{update}");
        }
        let different = run(&runtime, "SELECT COUNT(DISTINCT v) AS n FROM t").result;
        let different = different.records[0].get("n").map(|n| n.to_string());
        assert_eq!(different.as_deref(), Some("3"), "{update}");
    }
}

/// `INSERT … ON CONFLICT DO UPDATE` changes its rows one after the other.
#[test]
fn an_upsert_of_several_rows_keeps_a_unique_column() {
    let runtime = table(COLUMN, &[]);
    let before = rows(&runtime);
    let upsert = "INSERT INTO t (id, a, v) VALUES (1, 1, 5), (2, 2, 6) \
                  ON CONFLICT (id) DO UPDATE SET v = 9";
    assert!(runtime.execute_query(upsert).is_err());
    assert_eq!(rows(&runtime), before);
}

/// The rows of a large UPDATE are stored in blocks. The first block must not
/// be stored when a later one has a double value.
#[test]
fn a_refused_large_update_changes_no_row() {
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    run(&runtime, "CREATE TABLE t (id INT, v INT UNIQUE)");
    let count = 20_000;
    let ids: Vec<i32> = (0..count).collect();
    for ids in ids.chunks(2_000) {
        let values: Vec<_> = ids.iter().map(|id| format!("({id}, {id})")).collect();
        let values = values.join(", ");
        run(&runtime, &format!("INSERT INTO t (id, v) VALUES {values}"));
    }
    let moved = || {
        let found = run(&runtime, "SELECT COUNT(*) AS n FROM t WHERE v >= 100000").result;
        found.records[0].get("n").map(|n| n.to_string())
    };
    let last = count - 1;
    for same_as in [0, last - 1] {
        let update = format!(
            "UPDATE t SET v = CASE WHEN id = {last} THEN {} ELSE v + 100000 END",
            same_as + 100_000
        );
        let error = runtime.execute_query(&update).map(|_| ());
        let error = error.expect_err(&update).to_string();
        assert!(error.contains("uniq_v"), "{error}");
        assert_eq!(moved().as_deref(), Some("0"), "{update}");
    }
    run(&runtime, "UPDATE t SET v = v + 100000");
    assert_eq!(moved(), Some(count.to_string()));
}

/// An older version could store the same value twice.
#[test]
fn rows_with_the_same_key_can_be_read_changed_and_repaired() {
    let directory = tempfile::tempdir().expect("directory");
    let open = || {
        let options = RedDBOptions::persistent(directory.path().join("data.rdb"));
        RedDBRuntime::with_options(options).expect("runtime")
    };
    let runtime = open();
    run(&runtime, &format!("CREATE TABLE t ({COLUMN})"));
    run(&runtime, "INSERT INTO t (id, a, v) VALUES (1, 1, 1)");
    // Below the rules: a second row with the same `v`.
    let store = runtime.db().store();
    let manager = store.get_collection("t").expect("t");
    let first = manager.query_all(|_| true).remove(0);
    let mut second = first.clone();
    second.id = store.next_entity_id();
    second.set_logical_id(second.id);
    if let crate::storage::EntityKind::TableRow { row_id, .. } = &mut second.kind {
        *row_id = second.id.raw();
    }
    let crate::storage::EntityData::Row(row) = &mut second.data else {
        panic!("no row")
    };
    let names = row.schema.clone().expect("names");
    let id = names.iter().position(|name| name == "id").expect("id");
    row.columns[id] = Value::Integer(2);
    store.insert_auto("t", second).expect("second row");
    assert_eq!(rows(&runtime), ["1 1 1", "2 1 1"]);
    runtime.checkpoint().expect("saved");
    drop((manager, store, runtime));

    let runtime = open();
    assert_eq!(rows(&runtime), ["1 1 1", "2 1 1"]);
    assert_eq!(run(&runtime, "UPDATE t SET a = 7").affected_rows, 2);
    let same = "UPDATE t SET a = 8, v = v";
    assert_eq!(run(&runtime, same).affected_rows, 2);
    assert!(runtime.execute_query("UPDATE t SET v = 9").is_err());
    assert_eq!(rows(&runtime), ["1 8 1", "2 8 1"]);
    run(&runtime, "UPDATE t SET v = id + 10");
    assert_eq!(rows(&runtime), ["1 8 11", "2 8 12"]);
}
