//! `INSERT … ON CONFLICT DO UPDATE … RETURNING` answers with the same columns
//! whether the row was new or was there before.

use reddb_server::storage::query::unified::UnifiedResult;
use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

fn runtime(setup: &[&str]) -> RedDBRuntime {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    for sql in setup {
        run(&runtime, sql);
    }
    runtime
}

fn run(runtime: &RedDBRuntime, sql: &str) -> UnifiedResult {
    runtime
        .execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
        .result
}

fn sorted_columns(result: &UnifiedResult) -> Vec<String> {
    let mut columns = result.columns.clone();
    columns.sort();
    columns
}

/// Runs `write` for a new row and again for the same row. Both answers have
/// one row with a value under every name in `columns`, and `changed` holds
/// what the second write stored.
fn assert_same_columns(
    runtime: &RedDBRuntime,
    write: impl Fn(i64) -> String,
    columns: &[&str],
    changed: &str,
) {
    let new = run(runtime, &write(1));
    let before = run(runtime, &write(2));
    for (result, stored) in [(&new, 1), (&before, 2)] {
        assert_eq!(result.records.len(), 1, "{result:?}");
        for column in columns {
            assert!(
                result.columns.iter().any(|name| name == column),
                "{column}: {:?}",
                result.columns
            );
            assert!(
                result.records[0].get(column).is_some(),
                "{column}: {result:?}"
            );
        }
        assert_eq!(
            result.records[0].get(changed),
            Some(&Value::Integer(stored)),
            "{result:?}"
        );
    }
    assert_eq!(sorted_columns(&new), sorted_columns(&before));
    assert_eq!(new.records[0].get("rid"), before.records[0].get("rid"));
}

#[test]
fn a_table_returns_every_column() {
    let runtime = runtime(&["CREATE TABLE stock (id INTEGER PRIMARY KEY, name TEXT, n INTEGER)"]);
    assert_same_columns(
        &runtime,
        |n| {
            format!(
                "INSERT INTO stock (id, name, n) VALUES (1, 'a', {n}) \
                 ON CONFLICT (id) DO UPDATE SET n = EXCLUDED.n RETURNING *"
            )
        },
        &["rid", "id", "name", "n"],
        "n",
    );
}

#[test]
fn a_document_returns_every_field() {
    let runtime = runtime(&[
        "CREATE DOCUMENT notes",
        "CREATE UNIQUE INDEX notes_id ON notes (id)",
    ]);
    assert_same_columns(
        &runtime,
        |n| {
            format!(
                r#"INSERT INTO notes DOCUMENT VALUES ({{"id":1,"name":"a","n":{n}}})
                   ON CONFLICT (id) DO UPDATE SET n = EXCLUDED.n RETURNING *"#
            )
        },
        &["rid", "id", "name", "n", "body"],
        "n",
    );
}

#[test]
fn named_columns_stay_as_they_were_asked() {
    let runtime = runtime(&["CREATE TABLE stock (id INTEGER PRIMARY KEY, name TEXT, n INTEGER)"]);
    for n in [1, 2] {
        let result = run(
            &runtime,
            &format!(
                "INSERT INTO stock (id, name, n) VALUES (1, 'a', {n}) \
                 ON CONFLICT (id) DO UPDATE SET n = EXCLUDED.n RETURNING n, id"
            ),
        );
        assert_eq!(result.columns, ["n", "id"]);
        assert_eq!(result.records[0].get("n"), Some(&Value::Integer(n)));
    }
}

#[test]
fn a_row_that_is_left_alone_is_not_returned() {
    let runtime = runtime(&[
        "CREATE TABLE stock (id INTEGER PRIMARY KEY, name TEXT)",
        "INSERT INTO stock (id, name) VALUES (1, 'a')",
    ]);
    let result = run(
        &runtime,
        "INSERT INTO stock (id, name) VALUES (1, 'b'), (2, 'c') \
         ON CONFLICT (id) DO NOTHING RETURNING *",
    );
    assert_eq!(result.records.len(), 1, "{result:?}");
    assert_eq!(result.records[0].get("id"), Some(&Value::Integer(2)));
    assert!(result.columns.iter().any(|name| name == "name"));
}
