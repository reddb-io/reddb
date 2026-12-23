//! `ALTER TABLE ... RENAME COLUMN` renames the column in the stored rows too.

use reddb_server::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

fn memory() -> RedDBRuntime {
    RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime")
}

fn run(runtime: &RedDBRuntime, statements: &[&str]) {
    for sql in statements {
        runtime.execute_query(sql).expect(sql);
    }
}

/// The values of `columns`, `-` for one that is missing or `NULL`.
fn read(runtime: &RedDBRuntime, sql: &str, columns: &[&str]) -> Vec<String> {
    let records = runtime.execute_query(sql).expect(sql).result.records;
    let mut rows: Vec<String> = records
        .iter()
        .map(|record| {
            let values = columns.iter().map(|column| match record.get(column) {
                None | Some(Value::Null) => "-".to_string(),
                Some(Value::Text(text)) => text.to_string(),
                Some(value) => value.display_string(),
            });
            values.collect::<Vec<_>>().join(" ")
        })
        .collect();
    rows.sort();
    rows
}

fn refused(runtime: &RedDBRuntime, sql: &str, why: &str) {
    let error = runtime.execute_query(sql).expect_err(sql).to_string();
    assert!(error.contains(why), "{sql}: {error}");
}

#[test]
fn the_rows_keep_their_values_under_the_new_name() {
    let dir = tempfile::tempdir().expect("folder");
    let options = || RedDBOptions::persistent(dir.path().join("data.rdb"));
    let check = |runtime: &RedDBRuntime, when: &str| {
        for (sql, columns, expected) in [
            (
                "SELECT id, b FROM t",
                &["id", "b"][..],
                &["1 one", "2 two", "3 -"][..],
            ),
            ("SELECT id FROM t WHERE b = 'two'", &["id"], &["2"]),
            ("SELECT id FROM t WHERE b IS NULL", &["id"], &["3"]),
            ("SELECT COUNT(b) AS n FROM t", &["n"], &["2"]),
            ("SELECT * FROM t WHERE id = 1", &["a", "b"], &["- one"]),
        ] {
            assert_eq!(read(runtime, sql, columns), expected, "{when}: {sql}");
        }
    };
    let runtime = RedDBRuntime::with_options(options()).expect("runtime");
    run(
        &runtime,
        &[
            "CREATE TABLE t (id INT, a TEXT)",
            "INSERT INTO t (id, a) VALUES (1, 'one'), (2, 'two')",
            "INSERT INTO t (id) VALUES (3)",
            "ALTER TABLE t RENAME COLUMN a TO b",
        ],
    );
    check(&runtime, "at once");
    runtime.checkpoint().expect("checkpoint");
    drop(runtime);
    let runtime = RedDBRuntime::with_options(options()).expect("runtime");
    check(&runtime, "after a restart");
    run(
        &runtime,
        &[
            "INSERT INTO t (id, b) VALUES (4, 'four')",
            "UPDATE t SET b = 'new' WHERE b = 'one'",
            "DELETE FROM t WHERE b = 'two'",
        ],
    );
    assert_eq!(
        read(&runtime, "SELECT id, b FROM t", &["id", "b"]),
        ["1 new", "3 -", "4 four"]
    );
}

#[test]
fn several_renames_apply_in_their_order() {
    let runtime = memory();
    run(
        &runtime,
        &[
            "CREATE TABLE t (a INT, b INT)",
            "INSERT INTO t (a, b) VALUES (1, 2)",
            "ALTER TABLE t RENAME COLUMN a TO c, RENAME COLUMN b TO a, RENAME COLUMN c TO b",
        ],
    );
    assert_eq!(read(&runtime, "SELECT a, b FROM t", &["a", "b"]), ["2 1"]);
}

#[test]
fn the_rules_of_the_column_follow_it() {
    let runtime = memory();
    run(
        &runtime,
        &[
            "CREATE TABLE t (id INT, code TEXT UNIQUE NOT NULL)",
            "INSERT INTO t (id, code) VALUES (1, 'x')",
            "ALTER TABLE t RENAME COLUMN code TO label",
        ],
    );
    for sql in [
        "INSERT INTO t (id, label) VALUES (2, 'x')",
        "INSERT INTO t (id) VALUES (2)",
    ] {
        runtime.execute_query(sql).expect_err(sql);
    }
    run(&runtime, &["INSERT INTO t (id, label) VALUES (2, 'y')"]);
}

#[test]
fn a_rename_needs_a_column_and_a_free_name() {
    let runtime = memory();
    run(
        &runtime,
        &[
            "CREATE TABLE t (id INT, a TEXT, b TEXT, gone TEXT)",
            "CREATE TABLE empty (id INT, a TEXT)",
        ],
    );
    refused(
        &runtime,
        "ALTER TABLE empty RENAME COLUMN x TO y",
        "not found",
    );
    refused(
        &runtime,
        "ALTER TABLE empty RENAME COLUMN a TO id",
        "already exists",
    );
    refused(
        &runtime,
        "ALTER TABLE empty RENAME COLUMN a TO rid",
        "reserved",
    );
    run(
        &runtime,
        &[
            "INSERT INTO t (id, a, b, gone) VALUES (1, 'a', 'b', 'old')",
            "ALTER TABLE t DROP COLUMN gone",
        ],
    );
    refused(&runtime, "ALTER TABLE t RENAME COLUMN x TO y", "not found");
    refused(
        &runtime,
        "ALTER TABLE t RENAME COLUMN a TO b",
        "already exists",
    );
    refused(
        &runtime,
        "ALTER TABLE t RENAME COLUMN a TO gone",
        "still hold values",
    );
    refused(
        &runtime,
        "ALTER TABLE t RENAME COLUMN a TO c, ADD COLUMN d INT",
        "statement of its own",
    );
    assert_eq!(
        read(&runtime, "SELECT id, a, b FROM t", &["id", "a", "b"]),
        ["1 a b"]
    );
    // The way out that the error names.
    run(
        &runtime,
        &[
            "ALTER TABLE t ADD COLUMN gone TEXT",
            "UPDATE t SET gone = NULL",
            "ALTER TABLE t DROP COLUMN gone",
            "ALTER TABLE t RENAME COLUMN a TO gone",
        ],
    );
    assert_eq!(read(&runtime, "SELECT gone FROM t", &["gone"]), ["a"]);
}

#[test]
fn a_repeated_rename_changes_nothing() {
    let runtime = memory();
    run(
        &runtime,
        &[
            "CREATE TABLE t (id INT, a TEXT)",
            "INSERT INTO t (id, a) VALUES (1, 'x')",
        ],
    );
    let sql = "ALTER TABLE t RENAME COLUMN a TO b";
    for expected in ["renamed to 'b'", "already has its new name"] {
        let answer = runtime.execute_query(sql).expect(sql);
        let answer = format!("{:?}", answer.result.records);
        assert!(answer.contains(expected), "{answer}");
        assert_eq!(read(&runtime, "SELECT b FROM t", &["b"]), ["x"]);
    }
}

#[test]
fn a_column_that_something_else_uses_keeps_its_name() {
    let runtime = memory();
    run(
        &runtime,
        &[
            "CREATE TABLE indexed (id INT, a TEXT)",
            "INSERT INTO indexed (id, a) VALUES (1, 'x')",
            "CREATE INDEX by_a ON indexed (a)",
            "CREATE TABLE guarded (id INT, a TEXT, free TEXT)",
            "INSERT INTO guarded (id, a, free) VALUES (1, 'x', 'y')",
            "CREATE POLICY p ON guarded USING (a = 'x')",
            "CREATE TABLE kept (id INT, a TEXT) APPEND ONLY",
            "INSERT INTO kept (id, a) VALUES (1, 'x')",
            "CREATE TABLE history (id INT, a TEXT)",
            "ALTER TABLE history SET VERSIONED = true",
            "INSERT INTO history (id, a) VALUES (1, 'x')",
        ],
    );
    refused(
        &runtime,
        "ALTER TABLE indexed RENAME COLUMN a TO b",
        "index 'by_a'",
    );
    refused(
        &runtime,
        "ALTER TABLE guarded RENAME COLUMN a TO b",
        "row policy 'p'",
    );
    refused(
        &runtime,
        "ALTER TABLE kept RENAME COLUMN a TO b",
        "append-only",
    );
    refused(
        &runtime,
        "ALTER TABLE history RENAME COLUMN a TO b",
        "versioned",
    );
    run(
        &runtime,
        &[
            "ALTER TABLE guarded RENAME COLUMN free TO other",
            "DROP INDEX by_a ON indexed",
            "ALTER TABLE indexed RENAME COLUMN a TO b",
        ],
    );
    assert_eq!(read(&runtime, "SELECT b FROM indexed", &["b"]), ["x"]);
}

/// Without a value in the column only the declaration changes, in every table.
#[test]
fn a_column_without_values_is_renamed_everywhere() {
    let runtime = memory();
    let filled = "INSERT INTO {t} (id) VALUES (1)";
    for (n, (extra, before)) in [
        ("", ""),
        (" APPEND ONLY", ""),
        ("", "ALTER TABLE {t} SET VERSIONED = true"),
        ("", "CREATE INDEX ix_{t} ON {t} (a)"),
        (" WITH CONTEXT INDEX ON (id)", ""),
    ]
    .into_iter()
    .enumerate()
    {
        for fill in [false, true] {
            let table = format!("t{n}{fill}");
            let sql = |sql: &str| sql.replace("{t}", &table);
            run(
                &runtime,
                &[&format!("CREATE TABLE {table} (id INT, a TEXT){extra}")],
            );
            if !before.is_empty() {
                run(&runtime, &[&sql(before)]);
            }
            if fill {
                run(&runtime, &[&sql(filled)]);
            }
            let answer = runtime
                .execute_query(&sql(
                    "ALTER TABLE {t} RENAME COLUMN a TO b, ADD COLUMN c INT",
                ))
                .expect(before);
            let answer = format!("{:?}", answer.result.records);
            assert_eq!(
                answer.contains(&sql("the index 'ix_{t}' still names 'a'")),
                before.contains("INDEX"),
                "{answer}"
            );
            run(
                &runtime,
                &[&sql("INSERT INTO {t} (id, b, c) VALUES (2, 'new', 3)")],
            );
            let mut expected = vec!["2 new 3"];
            if fill {
                expected.insert(0, "1 - -");
            }
            assert_eq!(
                read(
                    &runtime,
                    &sql("SELECT id, b, c FROM {t}"),
                    &["id", "b", "c"]
                ),
                expected,
                "{extra} {before} {fill}"
            );
        }
    }
}

#[test]
fn a_unique_index_keeps_its_column_in_an_empty_table_too() {
    let runtime = memory();
    run(
        &runtime,
        &[
            "CREATE TABLE t (id INT, a TEXT)",
            "CREATE UNIQUE INDEX one_a ON t (a)",
        ],
    );
    refused(
        &runtime,
        "ALTER TABLE t RENAME COLUMN a TO b",
        "unique index 'one_a'",
    );
}

#[test]
fn the_answer_names_the_views_to_create_again() {
    let runtime = memory();
    run(
        &runtime,
        &[
            "CREATE TABLE t (id INT, a TEXT)",
            "CREATE TABLE other (id INT, a TEXT)",
            "INSERT INTO t (id, a) VALUES (1, 'x')",
            "CREATE VIEW named AS SELECT id, a FROM t",
            "CREATE VIEW counted AS SELECT id FROM t",
            "CREATE VIEW elsewhere AS SELECT id, a FROM other",
        ],
    );
    let sql = "ALTER TABLE t RENAME COLUMN a TO b";
    let answer = runtime.execute_query(sql).expect(sql);
    let answer = format!("{:?}", answer.result.records);
    assert!(
        answer.contains("the view 'named' still names 'a'"),
        "{answer}"
    );
    assert!(!answer.contains("counted"), "{answer}");
    assert!(!answer.contains("elsewhere"), "{answer}");
}

#[test]
fn an_open_change_of_the_rows_stops_the_rename() {
    let runtime = memory();
    run(
        &runtime,
        &[
            "CREATE TABLE t (id INT, a TEXT)",
            "INSERT INTO t (id, a) VALUES (1, 'x')",
        ],
    );
    set_current_connection_id(71);
    run(
        &runtime,
        &["BEGIN", "INSERT INTO t (id, a) VALUES (2, 'y')"],
    );
    set_current_connection_id(72);
    let sql = "ALTER TABLE t RENAME COLUMN a TO b";
    runtime.execute_query(sql).expect_err(sql);
    set_current_connection_id(71);
    run(&runtime, &["COMMIT"]);
    clear_current_connection_id();
    run(&runtime, &[sql]);
    assert_eq!(read(&runtime, "SELECT b FROM t", &["b"]), ["x", "y"]);
}
