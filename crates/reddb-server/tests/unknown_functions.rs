//! A call that can't have a value is an error, and no statement with one
//! changes a row: the function doesn't exist, or it doesn't take these
//! arguments.
use reddb_server::auth::Role;
use reddb_server::json::Value as Json;
use reddb_server::runtime::mvcc::{clear_current_auth_identity, set_current_auth_identity};
use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_types::Value;

fn run(runtime: &RedDBRuntime, statements: &[&str]) {
    for sql in statements {
        runtime.execute_query(sql).expect(sql);
    }
}

fn rows(runtime: &RedDBRuntime, sql: &str) -> Vec<(Option<Value>, Option<Value>)> {
    let mut rows: Vec<_> = runtime
        .execute_query(sql)
        .expect(sql)
        .result
        .records
        .iter()
        .map(|row| (row.get("n").cloned(), row.get("s").cloned()))
        .collect();
    rows.sort_by_key(|row| format!("{row:?}"));
    rows
}

#[test]
fn no_statement_with_an_unknown_function_runs() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    run(
        &runtime,
        &[
            "CREATE TABLE uf (n INT, s TEXT)",
            "INSERT INTO uf (n, s) VALUES (1, 'a'), (2, 'b')",
            "CREATE TABLE other (n INT, s TEXT)",
            "INSERT INTO other (n, s) VALUES (1, 'a')",
            "CREATE DOCUMENT docs",
            "INSERT INTO docs DOCUMENT VALUES ({\"n\": 1, \"s\": \"a\"})",
        ],
    );
    let all = |runtime: &RedDBRuntime| {
        ["uf", "other", "docs"].map(|table| rows(runtime, &format!("SELECT n, s FROM {table}")))
    };
    let before = all(&runtime);
    for sql in [
        "DELETE FROM uf WHERE NOT (no_such_function(n) = 1)",
        "DELETE FROM uf WHERE no_such_function(n) IS NULL",
        "DELETE FROM uf WHERE n = 1 OR NOT (LOWER(no_such_function(s)) = 'a')",
        "DELETE FROM uf USING other WHERE uf.n = other.n AND NOT (no_such_function(uf.n) = 1)",
        "DELETE FROM uf WHERE NOT EXISTS (SELECT 1 FROM other WHERE no_such_function(other.n) = 1)",
        "DELETE FROM uf WHERE n NOT IN (SELECT no_such_function(n) FROM other)",
        "DELETE FROM docs WHERE NOT (no_such_function(n) = 1)",
        "UPDATE uf SET s = no_such_function(s)",
        "UPDATE uf SET s = 'x' WHERE NOT (no_such_function(n) = 1)",
        "UPDATE docs SET s = 'x' WHERE NOT (no_such_function(n) = 1)",
        "INSERT INTO uf (n, s) VALUES (3, 'c'), (4, no_such_function('d'))",
        "INSERT INTO uf (n, s) SELECT n, no_such_function(s) FROM other",
        "SELECT n FROM uf WHERE NOT (no_such_function(n) = 1)",
        "SELECT n FROM uf ORDER BY no_such_function(n)",
        "SELECT s, COUNT(*) FROM uf GROUP BY s HAVING NOT (no_such_function(s) = 1)",
        "CREATE TABLE checked (n INT CHECK (no_such_function(n) > 0))",
        "CREATE VIEW v AS SELECT n FROM uf WHERE NOT (no_such_function(n) = 1)",
        "CREATE POLICY p ON uf USING (NOT (no_such_function(n) = 1))",
    ] {
        let error = runtime.execute_query(sql).expect_err(sql).to_string();
        assert!(
            error.contains("function no_such_function does not exist"),
            "{sql}: {error}"
        );
        assert_eq!(all(&runtime), before, "{sql}");
    }
    let sql = "DELETE FROM uf WHERE NOT (no_such_function(n) = $1)";
    let error = runtime
        .execute_query_with_params(sql, &[Value::Integer(1)])
        .expect_err(sql);
    assert!(error.to_string().contains("no_such_function"), "{error}");
    assert_eq!(all(&runtime), before);
}

/// A condition that can't be evaluated is neither NULL nor false. Otherwise
/// `NOT (…)` around it takes every row.
#[test]
fn every_function_with_every_wrong_argument_is_an_error_or_has_a_value() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    let fill = "INSERT INTO uf (n, s, b) VALUES (1, 'a', TRUE), (2, 'b', FALSE), (3, 'c', TRUE)";
    run(
        &runtime,
        &["CREATE TABLE uf (n INT, s TEXT, b BOOLEAN)", fill],
    );
    let all = rows(&runtime, "SELECT n, s FROM uf");
    let numbers = |sql: &str| -> Result<Vec<String>, String> {
        let answer = runtime.execute_query(sql).map_err(|e| e.to_string())?;
        let mut numbers: Vec<_> = answer
            .result
            .records
            .iter()
            .map(|row| format!("{:?}", row.get("n")))
            .collect();
        numbers.sort();
        Ok(numbers)
    };
    // EMBED would call a provider. MODEL_REGISTER answers another number at
    // each call. A DELETE takes `red.` for the system schema.
    let names: std::collections::BTreeSet<_> = reddb_rql::known_functions::names()
        .filter(|name| !["EMBED", "MODEL_REGISTER", "RED.LCA"].contains(name))
        .collect();
    assert!(names.len() > 100, "{}", names.len());
    let mut faults = Vec::new();
    let mut accepted = 0;
    for name in names {
        for count in [0, 1, 2, 3, 4, 5, 10] {
            for column in ["n", "s", "b"] {
                if count == 0 && column != "n" {
                    continue;
                }
                let call = format!("{name}({})", vec![column; count].join(", "));
                let condition = format!("NOT ({call} = 1)");
                let shown = numbers(&format!("SELECT n FROM uf WHERE {condition}"));
                let deleted = runtime.execute_query(&format!("DELETE FROM uf WHERE {condition}"));
                let left = rows(&runtime, "SELECT n, s FROM uf");
                if left != all {
                    run(&runtime, &["DELETE FROM uf", fill]);
                }
                match (shown, deleted) {
                    (Err(_), Err(_)) if left == all => {}
                    (Ok(shown), Ok(_)) if shown.len() + left.len() == all.len() => {
                        accepted += 1;
                        let null = numbers(&format!("SELECT n FROM uf WHERE {call} IS NULL"));
                        if null != Ok(Vec::new()) && !reddb_rql::known_functions::may_be_null(name)
                        {
                            faults.push(format!("{call} is NULL: {null:?}"));
                        }
                    }
                    (shown, deleted) => faults.push(format!(
                        "{call}: SELECT {shown:?}, DELETE {:?}, {} rows left",
                        deleted.map(|_| ()).map_err(|e| e.to_string()),
                        left.len()
                    )),
                }
            }
        }
    }
    assert!(faults.is_empty(), "{}", faults.join("\n"));
    assert!(accepted > 50, "{accepted}");
}

/// A call of every function that may answer NULL without a NULL argument.
const FINDS_NOTHING: &[&str] = &[
    "ARRAY_LENGTH(ARRAY[n], 2)",
    "CA_QUERY('none', 0, 'v')",
    "CA_STATE('none')",
    "CONFIG(none.at.all)",
    "CURRENT_ROLE()",
    "CURRENT_TENANT()",
    "CURRENT_USER()",
    "EMBED('')",
    "H3_CELL(p, 99)",
    "H3_PARENT(H3_INDEX(1.0, 1.0, 5), 99)",
    "HLL_COUNT(x)",
    "HYPERTABLE_GET_TTL('readings')",
    "JSON_ARRAY_LENGTH('{}')",
    "JSON_EXTRACT('{}', '$.a')",
    "JSON_EXTRACT_TEXT('{}', '$.a')",
    "JSON_EXTRACT_PATH_TEXT('{}', 'a')",
    "JSONB_EXTRACT_PATH_TEXT('{}', 'a')",
    "JSON_SET('[]', '$[4294967296]', n)",
    "JSON_TYPE('{}', '$.a')",
    "KV('red.config', 'none')",
    "NULLIF(n, n)",
    "PG_ADVISORY_LOCK(n)",
    "RED.LCA('a', 'b')",
    "SEMANTIC_CACHE_GET('none', [1.0, 0.0])",
    "SESSION_USER()",
    "SUBSTRING(s, 'z')",
    "TDIGEST_QUANTILE(x, 0.5)",
    "TEMPERATURE('warm')",
    "TS_ADAPTIVE_WINDOW('none', 'ts', '', 0, 'v', 0, 1500)",
    "USER()",
];

/// When a function finds nothing, the comparison is unknown, and `NOT (…)`
/// around it is unknown too.
#[test]
fn a_function_that_finds_nothing_matches_no_row_through_not() {
    let name = |call: &str| call[..call.find('(').expect("call")].to_string();
    for listed in reddb_rql::known_functions::names() {
        if reddb_rql::known_functions::may_be_null(listed) {
            assert!(
                FINDS_NOTHING.iter().any(|call| name(call) == listed),
                "no call of {listed}"
            );
        }
    }
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    run(
        &runtime,
        &[
            "CREATE HYPERTABLE readings TIME_COLUMN ts CHUNK_INTERVAL '1h'",
            "CREATE TABLE other (m INT)",
            "INSERT INTO other (m) VALUES (1), (2), (3)",
            "CREATE TABLE uf (n INT, s TEXT, x BLOB, p GEOPOINT)",
        ],
    );
    let fill = || {
        for n in 1..=3 {
            let sql = "INSERT INTO uf (n, s, x, p) VALUES ($1, 'a', $2, $3)";
            let values = [
                Value::Integer(n),
                Value::Blob(b"no".to_vec()),
                Value::GeoPoint(1_000_000, 1_000_000),
            ];
            runtime.execute_query_with_params(sql, &values).expect(sql);
        }
    };
    fill();
    let mut faults = Vec::new();
    let mut check = |sql: String| match runtime.execute_query(&sql) {
        Ok(_) => {
            let left = rows(&runtime, "SELECT n FROM uf WHERE s = 'a'").len();
            if left != 3 {
                faults.push(format!("{sql}: {left} rows left as they were"));
                run(&runtime, &["DELETE FROM uf"]);
                fill();
            }
        }
        Err(error) => faults.push(format!("{sql}: {error}")),
    };
    for call in FINDS_NOTHING {
        for condition in [
            format!("{call} IS NOT NULL"),
            format!("NOT ({call} = 1)"),
            format!("NOT ({call} <> 1)"),
            format!("NOT ({call} IN (1, 2))"),
            format!("n = 9 OR NOT (n > 0 AND {call} = 1)"),
        ] {
            // A DELETE takes `red.` for the system schema.
            if call.starts_with("RED.") {
                let sql = format!("SELECT n FROM uf WHERE {condition}");
                let found = runtime.execute_query(&sql).expect(&sql);
                assert!(found.result.records.is_empty(), "{sql}");
                continue;
            }
            check(format!("DELETE FROM uf WHERE {condition}"));
            check(format!("UPDATE uf SET s = 'changed' WHERE {condition}"));
        }
    }
    for call in ["NULLIF(uf.n, uf.n)", "JSON_EXTRACT('{}', '$.a')"] {
        check(format!(
            "DELETE FROM uf USING other WHERE uf.n = other.m AND NOT ({call} = 1)"
        ));
    }
    assert!(faults.is_empty(), "{}", faults.join("\n"));
}

#[test]
fn a_condition_that_cannot_be_evaluated_is_an_error_in_every_place() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    run(
        &runtime,
        &[
            "CREATE TABLE uf (n INT, s TEXT, b BOOLEAN)",
            "INSERT INTO uf (n, s, b) VALUES (1, 'a', TRUE), (2, 'b', FALSE)",
            "CREATE TABLE other (n INT, s TEXT)",
            "INSERT INTO other (n, s) VALUES (1, 'a')",
        ],
    );
    let before = rows(&runtime, "SELECT n, s FROM uf");
    for sql in [
        "DELETE FROM uf WHERE NOT (SUBSTR(s) = 'x')",
        "DELETE FROM uf WHERE NOT (SUBSTR(b, b) = 'x')",
        "DELETE FROM uf WHERE NOT (CA_STATE(n) = 'x')",
        "DELETE FROM uf WHERE NOT (n > 0 AND SUBSTR(b, b) = 'x') OR n = 9",
        "DELETE FROM uf USING other WHERE uf.n = other.n AND NOT (SUBSTR(uf.b, uf.b) = 'x')",
        "UPDATE uf SET s = 'x' WHERE NOT (SUBSTR(b, b) = 'x')",
        "UPDATE uf SET s = 'x' FROM other WHERE uf.n = other.n AND NOT (SUBSTR(uf.b, uf.b) = 'x')",
        "SELECT n FROM uf WHERE NOT (SUBSTR(b, b) = 'x')",
        "SELECT uf.n FROM uf JOIN other ON uf.n = other.n WHERE NOT (SUBSTR(uf.b, uf.b) = 'x')",
    ] {
        assert!(runtime.execute_query(sql).is_err(), "{sql}");
        assert_eq!(rows(&runtime, "SELECT n, s FROM uf"), before, "{sql}");
    }
    run(&runtime, &["DELETE FROM uf WHERE NOT (SUBSTR(s, 1) = 'a')"]);
    assert_eq!(rows(&runtime, "SELECT n, s FROM uf"), before[..1]);
}

/// Nobody declared the type of a document field. One document with another type
/// doesn't stop a statement over all of them, and it matches neither the
/// condition nor its opposite.
#[test]
fn a_document_with_another_type_matches_neither_a_condition_nor_its_opposite() {
    let mut faults = Vec::new();
    // A condition reads a body stored as text by its path only.
    for (binary, name) in [(true, "name"), (false, "body.name")] {
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
        let fill = "INSERT INTO docs DOCUMENT VALUES ({\"name\": \"a\"}), ({\"name\": \"x\"}), ({\"name\": 5})";
        run(
            &runtime,
            &[
                &format!("SET CONFIG storage.binary_document_body = {binary}"),
                "CREATE DOCUMENT docs",
                fill,
            ],
        );
        // LOWER takes the number 5 as the text '5'.
        for (condition, matching, opposite) in [
            (format!("LOWER({name}) = 'x'"), 1, 2),
            (format!("SUBSTR({name}, 1) = 'x'"), 1, 1),
            (format!("SUBSTR({name}, 1) IS NULL"), 0, 2),
            (format!("SUBSTR({name}, 1) IN ('x', 'y')"), 1, 1),
            (format!("{name} + 1 > 3"), 1, 0),
            (format!("ROUND({name}, 0) = 5"), 1, 0),
            (format!("CAST({name} AS INT) = 5"), 1, 0),
            (format!("GEO_DISTANCE({name}, 1.0, 1.0) < 5"), 0, 0),
        ] {
            for (condition, expected) in [
                (format!("NOT ({condition})"), opposite),
                (condition, matching),
            ] {
                let select = format!("SELECT {name} FROM docs WHERE {condition}");
                let update = format!("UPDATE docs SET seen = 1 WHERE {condition}");
                let delete = format!("DELETE FROM docs WHERE {condition}");
                for sql in [select, update, delete] {
                    let found = runtime.execute_query(&sql).map(|answer| {
                        if sql.starts_with("SELECT") {
                            answer.result.records.len() as u64
                        } else {
                            answer.affected_rows
                        }
                    });
                    if !matches!(found, Ok(found) if found == expected) {
                        let found = found.map_err(|error| error.to_string());
                        faults.push(format!("binary {binary}: {sql}: {found:?}"));
                    }
                }
                run(&runtime, &["DELETE FROM docs", fill]);
            }
        }
        // No document could make these work.
        for condition in [
            format!("NOT (SUBSTR({name}, TRUE) = 'x')"),
            format!("NOT (LOWER({name}, 1) = 'x')"),
            format!("NOT (CAST('many' AS INT) = {name})"),
        ] {
            for sql in [
                format!("SELECT {name} FROM docs WHERE {condition}"),
                format!("DELETE FROM docs WHERE {condition}"),
            ] {
                if runtime.execute_query(&sql).is_ok() {
                    faults.push(format!("binary {binary}: {sql}: no error"));
                }
            }
        }
    }
    assert!(faults.is_empty(), "{}", faults.join("\n"));
}

#[test]
fn a_database_with_an_unknown_function_in_a_stored_policy_opens_and_shows_no_row() {
    for condition in [
        "NOT (no_such_function(n) = 1)",
        "NOT (SUBSTR(s) = 'x')",
        "NOT (LOWER(s, s) = 'x')",
    ] {
        a_stored_policy_shows_no_row(condition);
    }
}

fn a_stored_policy_shows_no_row(condition: &str) {
    let directory = tempfile::tempdir().expect("directory");
    let path = directory.path().join("stored.rdb");
    let open = || RedDBRuntime::with_options(RedDBOptions::persistent(path.clone()));
    {
        let runtime = open().expect("runtime");
        run(
            &runtime,
            &[
                "CREATE TABLE notes (n INT, s TEXT)",
                "INSERT INTO notes (n, s) VALUES (1, 'a'), (2, 'b')",
                "CREATE POLICY own ON notes USING (n = 1)",
                "ALTER TABLE notes ENABLE ROW LEVEL SECURITY",
            ],
        );
        // What an earlier version stored.
        runtime
            .db()
            .store()
            .try_set_storage_metadata(
                "rls.policies.v1.notes",
                &Json::String(format!(
                    r#"{{"own":"CREATE POLICY own ON notes USING ({condition})"}}"#
                )),
            )
            .expect("policy text");
        runtime.checkpoint().expect("checkpoint");
    }
    let runtime = open().expect("the database opens");
    let read = |runtime: &RedDBRuntime| {
        set_current_auth_identity("clerk".into(), Role::Write);
        let rows = rows(runtime, "SELECT n, s FROM notes");
        clear_current_auth_identity();
        rows
    };
    assert!(read(&runtime).is_empty(), "{condition}");
    run(
        &runtime,
        &[
            "DROP POLICY own ON notes",
            "CREATE POLICY own ON notes USING (n = 1)",
        ],
    );
    assert_eq!(read(&runtime).len(), 1);
}

/// An unknown CHECK accepts the row, and one that can't be evaluated refuses
/// it. Both do the same with `NOT (…)` around the condition.
#[test]
fn a_check_and_its_opposite_do_the_same_without_a_value() {
    const FAILS: &[&str] = &["SUBSTR(b, b)", "SUBSTR(s)", "CA_STATE(n)", "NO_SUCH(n)"];
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    let stores_row = |condition: &str| -> Result<bool, String> {
        let create = format!(
            "CREATE TABLE checked (n INT, x BLOB, p GEOPOINT, b BOOLEAN, s TEXT CHECK ({condition}))"
        );
        if runtime.execute_query(&create).is_err() {
            return Ok(false);
        }
        let insert = "INSERT INTO checked (n, x, p, b, s) VALUES ($1, $2, $3, $4, 'a')";
        let values = [
            Value::Integer(1),
            Value::Blob(b"no".to_vec()),
            Value::GeoPoint(1_000_000, 1_000_000),
            Value::Boolean(true),
        ];
        let stored = runtime.execute_query_with_params(insert, &values);
        let found = rows(&runtime, "SELECT n FROM checked").len();
        run(&runtime, &["DROP TABLE checked"]);
        match stored {
            Ok(_) if found == 1 => Ok(true),
            Err(error) if found == 0 && !error.to_string().contains("violated") => Ok(false),
            other => Err(format!("{found} rows, {:?}", other.err())),
        }
    };
    let mut faults = Vec::new();
    let mut accepted = 0;
    for call in FINDS_NOTHING.iter().chain(FAILS) {
        let answers = [
            stores_row(&format!("{call} = 'x'")),
            stores_row(&format!("NOT ({call} = 'x')")),
        ];
        match &answers {
            [Ok(plain), Ok(opposite)] if plain == opposite && !(*plain && FAILS.contains(call)) => {
                accepted += i32::from(*plain);
            }
            _ => faults.push(format!("{call}: {answers:?}")),
        }
    }
    assert!(faults.is_empty(), "{}", faults.join("\n"));
    assert!(accepted > 0);
}
