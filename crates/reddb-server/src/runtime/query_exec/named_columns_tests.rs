use crate::RedDBRuntime;
use reddb_types::Value;
use std::collections::BTreeMap;

type Fields = BTreeMap<String, Value>;

fn rows(runtime: &RedDBRuntime, sql: &str) -> Vec<Fields> {
    let found = runtime
        .execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    let fields = |(name, value): (&std::sync::Arc<str>, &Value)| (name.to_string(), value.clone());
    found
        .result
        .records
        .iter()
        .map(|record| record.iter_fields().map(fields).collect())
        .collect()
}

/// The rows of one answer share the work of dropping the columns that nobody
/// asked for. Each has the fields that it has in an answer of its own.
#[test]
fn a_row_has_the_same_fields_alone_and_among_others() {
    let runtime = RedDBRuntime::in_memory().expect("runtime");
    let run = |sql: &str| {
        runtime
            .execute_query(sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
    };
    run("CREATE DOCUMENT docs");
    run("CREATE TABLE cells (id INTEGER, a INTEGER, b INTEGER, kind TEXT)");
    for id in 0..40 {
        // Some documents lack a field, and some have one named like a field
        // of the server.
        let b = if id % 5 == 3 {
            String::new()
        } else {
            format!(r#","b":{id}"#)
        };
        let kind = if id % 7 == 2 { r#","kind":"mine""# } else { "" };
        run(&format!(
            r#"INSERT INTO docs DOCUMENT VALUES ({{"id":{id},"a":{}{b}{kind}}})"#,
            id % 3
        ));
        let b = if id % 5 == 3 {
            "NULL".into()
        } else {
            id.to_string()
        };
        run(&format!(
            "INSERT INTO cells (id, a, b, kind) VALUES ({id}, {}, {b}, 'mine')",
            id % 3
        ));
    }
    for indexed in [false, true] {
        if indexed {
            run("CREATE INDEX docs_id ON docs (id) USING BTREE");
            run("CREATE INDEX cells_id ON cells (id) USING BTREE");
        }
        for table in ["docs", "cells"] {
            for select in [
                "id",
                "id, b",
                "id, kind",
                "id, rkind, kind",
                "id, a AS x",
                "*",
            ] {
                for (condition, order) in [
                    ("id >= 0", ""),
                    ("id >= 0 AND id < 30 AND a < 2", ""),
                    ("b > 4", ""),
                    ("a >= 0", " ORDER BY b"),
                    ("a >= 0", " ORDER BY a DESC, id LIMIT 25"),
                    ("id >= 5 AND id < 35", " ORDER BY id"),
                ] {
                    let sql = format!("SELECT {select} FROM {table} WHERE {condition}{order}");
                    let all = rows(&runtime, &sql);
                    assert!(all.len() > 9, "{sql}");
                    for row in all {
                        let id = row["id"].to_string();
                        let sql = format!(
                            "SELECT {select} FROM {table} WHERE {condition} AND id = {id}{order}"
                        );
                        assert_eq!(rows(&runtime, &sql), [row], "{indexed}: {sql}");
                    }
                }
            }
        }
    }
}
