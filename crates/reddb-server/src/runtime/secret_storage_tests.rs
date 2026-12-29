//! `SECRET()` and `PASSWORD()` values must be encrypted or hashed before the
//! server writes them anywhere. One row and several rows take different code,
//! so each statement runs with both. The search covers every file of the
//! database, before and after a checkpoint and after the database is closed.

use std::path::Path;
use std::sync::Arc;

use reddb_types::Value;
use reddb_wire::legacy::{WireValue, MSG_BULK_OK};
use reddb_wire::redwire::{
    encode_bulk_binary_payload, encode_bulk_json_payload, encode_bulk_stream_rows_payload,
    encode_bulk_stream_start_payload,
};

use crate::api::RedDBOptions;
use crate::application::ports::RuntimeEntityPort;
use crate::application::{CreateRowInput, CreateRowsBatchInput};
use crate::auth::{AuthConfig, AuthStore};
use crate::storage::unified::store::secret_guard::{has_unprotected_value, with_plaintext_allowed};
use crate::storage::StorageDeployPreset;
use crate::wire::listener::{
    handle_bulk_insert, handle_bulk_insert_binary, handle_bulk_insert_binary_prevalidated,
    handle_stream_commit, handle_stream_rows, handle_stream_start,
};
use crate::RedDBRuntime;

const TABLES: [&str; 6] = [
    "CREATE TABLE pw_plain (id INTEGER, pw PASSWORD)",
    "CREATE TABLE pw_keyed (id INTEGER PRIMARY KEY, pw PASSWORD)",
    "CREATE TABLE tok_plain (id INTEGER, tok SECRET)",
    "CREATE TABLE tok_keyed (id INTEGER PRIMARY KEY, tok SECRET)",
    "CREATE TABLE both_plain (id INTEGER, pw PASSWORD, tok SECRET)",
    "CREATE TABLE both_keyed (id INTEGER PRIMARY KEY, pw PASSWORD, tok SECRET)",
];

fn open(dir: &Path, paged: bool) -> (RedDBRuntime, [u8; 32]) {
    let options = RedDBOptions::persistent(dir.join("data.rdb"));
    let options = if paged {
        options
            .with_storage_profile(StorageDeployPreset::Serverless.selection())
            .expect("storage profile")
    } else {
        options
    };
    let runtime = RedDBRuntime::with_options(options).expect("runtime");
    let auth = Arc::new(AuthStore::new(AuthConfig::default()));
    auth.ensure_vault_secret_key();
    let key = auth.vault_secret_key().expect("vault key");
    runtime.set_auth_store(auth);
    for statement in TABLES {
        runtime.execute_query(statement).expect(statement);
    }
    (runtime, key)
}

fn files_with(dir: &Path, needle: &str, found: &mut Vec<String>) {
    for entry in std::fs::read_dir(dir).expect("folder") {
        let path = entry.expect("entry").path();
        if path.is_dir() {
            files_with(&path, needle, found);
        } else if let Ok(bytes) = std::fs::read(&path) {
            if bytes
                .windows(needle.len())
                .any(|part| part == needle.as_bytes())
            {
                found.push(path.file_name().expect("name").to_string_lossy().into());
            }
        }
    }
}

fn readable(dir: &Path, moment: &str, needles: &[(String, String)], wrong: &mut Vec<String>) {
    for (label, needle) in needles {
        let mut files = Vec::new();
        files_with(dir, needle, &mut files);
        if !files.is_empty() {
            wrong.push(format!("{moment}: {label}: plain text in {files:?}"));
        }
    }
}

/// `COUNT(*)` of the rows that match, which reads passwords and secrets
/// through the normal functions.
fn matches(runtime: &RedDBRuntime, table: &str, predicate: &str) -> usize {
    let sql = format!("SELECT id FROM {table} WHERE {predicate}");
    runtime
        .execute_query(&sql)
        .expect(&sql)
        .result
        .records
        .len()
}

/// An index stores the start of numbers, texts and ids as they are, and a hash
/// alone of everything else.
#[test]
fn no_index_leaves_a_secret_in_plain_text() {
    for paged in [true, false] {
        let dir = tempfile::tempdir().expect("temp dir");
        let (runtime, _key) = open(dir.path(), paged);
        for sql in [
            "CREATE TABLE notes (id INTEGER PRIMARY KEY, note TEXT)",
            "CREATE INDEX notes_note ON notes (note) USING HASH",
            "CREATE INDEX both_pw ON both_keyed (pw) USING HASH",
            "CREATE INDEX both_tok ON both_keyed (tok) USING HASH",
            "CREATE INDEX both_pair ON both_keyed (id, tok) USING HASH",
            "INSERT INTO both_keyed (id, pw, tok) VALUES (1, PASSWORD('zq900secret'), SECRET('zq901secret'))",
        ] {
            runtime.execute_query(sql).expect(sql);
        }
        // A text column may refuse these. If it takes them, then not as text.
        for sql in [
            "INSERT INTO notes (id, note) VALUES (1, PASSWORD('zq902secret'))",
            "INSERT INTO notes (id, note) VALUES (2, SECRET('zq903secret'))",
        ] {
            let _ = runtime.execute_query(sql);
        }
        // In an index on two columns only the first 8 bytes of each could show.
        let needles: Vec<_> = (900..904)
            .map(|n| (format!("text {n}"), format!("zq{n}sec")))
            .collect();
        let mut wrong = Vec::new();
        readable(dir.path(), "before a checkpoint", &needles, &mut wrong);
        runtime.checkpoint().expect("checkpoint");
        readable(dir.path(), "after a checkpoint", &needles, &mut wrong);
        drop(runtime);
        readable(dir.path(), "after the end", &needles, &mut wrong);
        assert!(wrong.is_empty(), "paged {paged}: {wrong:#?}");
    }
}

#[test]
fn no_statement_leaves_a_secret_in_plain_text() {
    // `#` becomes a different text for each statement.
    let statements = [
        "INSERT INTO pw_plain (id, pw) VALUES (1, PASSWORD('#a'))",
        "INSERT INTO pw_plain (id, pw) VALUES (2, PASSWORD('#a')), (3, PASSWORD('#b'))",
        "INSERT INTO pw_keyed (id, pw) VALUES (1, PASSWORD('#a'))",
        "INSERT INTO pw_keyed (id, pw) VALUES (2, PASSWORD('#a')), (3, PASSWORD('#b'))",
        "INSERT INTO tok_plain (id, tok) VALUES (1, SECRET('#a'))",
        "INSERT INTO tok_plain (id, tok) VALUES (2, SECRET('#a')), (3, SECRET('#b'))",
        "INSERT INTO tok_keyed (id, tok) VALUES (1, SECRET('#a'))",
        "INSERT INTO tok_keyed (id, tok) VALUES (2, SECRET('#a')), (3, SECRET('#b'))",
        "INSERT INTO both_plain (id, pw, tok) VALUES (1, PASSWORD('#a'), SECRET('#c'))",
        "INSERT INTO both_plain (id, pw, tok) VALUES (2, PASSWORD('#a'), SECRET('#c')), (3, PASSWORD('#b'), SECRET('#d'))",
        "INSERT INTO both_keyed (id, pw, tok) VALUES (1, PASSWORD('#a'), SECRET('#c'))",
        "INSERT INTO both_keyed (id, pw, tok) VALUES (2, PASSWORD('#a'), SECRET('#c')), (3, PASSWORD('#b'), SECRET('#d'))",
        // A table without declared columns takes another path once it exists.
        "INSERT INTO undeclared (id, v) VALUES (1, PASSWORD('#a')), (2, SECRET('#b'))",
        "INSERT INTO undeclared (id, v) VALUES (3, PASSWORD('#a')), (4, SECRET('#b'))",
        "INSERT INTO undeclared (id, v) VALUES (5, [PASSWORD('#a'), 1])",
        "INSERT INTO undeclared (id, v) VALUES (6, [SECRET('#a')]), (7, [[PASSWORD('#b')]])",
        "INSERT INTO pw_keyed (id, pw) VALUES (4, PASSWORD('#a')), (5, PASSWORD('#b')) RETURNING id",
        "INSERT INTO pw_keyed (id, pw) VALUES (4, PASSWORD('#a')), (6, PASSWORD('#b')) ON CONFLICT (id) DO NOTHING",
        "INSERT INTO pw_keyed (id, pw) VALUES (4, PASSWORD('#a')) ON CONFLICT (id) DO UPDATE SET pw = PASSWORD('#b')",
        "INSERT INTO pw_plain (id, pw) VALUES (7, PASSWORD('#a')), (8, PASSWORD('#b')) WITH TTL 1 d",
        "UPDATE pw_plain SET pw = PASSWORD('#a') WHERE id = 7",
        "UPDATE pw_keyed SET pw = PASSWORD('#a') WHERE id = 5",
        "INSERT INTO entries KV (key, value) VALUES ('a', PASSWORD('#a')), ('b', SECRET('#b'))",
        "KV PUT settings.a = SECRET('#a')",
        "KV PUT settings.b = PASSWORD('#a')",
        "KV CAS settings.c EXPECT NULL SET SECRET('#a')",
        "INSERT INTO people NODE (label, pw) VALUES ('x', PASSWORD('#a')), ('y', SECRET('#b'))",
        "QUEUE PUSH jobs SECRET('#a')",
        "QUEUE PUSH jobs BATCH (PASSWORD('#a'), SECRET('#b'))",
        "INSERT INTO points (metric, value, pw) VALUES ('cpu', 1, PASSWORD('#a')), ('cpu', 2, SECRET('#b'))",
    ];
    // Values and literals can also mix with parameters.
    let with_params: [(&str, &[&str]); 4] = [
        (
            "INSERT INTO pw_keyed (id, pw) VALUES ($1, PASSWORD('#a'))",
            &["20"],
        ),
        (
            "INSERT INTO pw_keyed (id, pw) VALUES ($1, PASSWORD('#a')), ($2, PASSWORD('#b'))",
            &["21", "22"],
        ),
        (
            "INSERT INTO pw_plain (id, pw) VALUES ($1, PASSWORD($2)), ($3, PASSWORD($4))",
            &["23", "#a", "24", "#b"],
        ),
        (
            "INSERT INTO both_plain (id, pw, tok) VALUES ($1, PASSWORD($2), SECRET($3)), ($4, PASSWORD($5), SECRET($6))",
            &["25", "#a", "#c", "26", "#b", "#d"],
        ),
    ];

    for paged in [true, false] {
        let dir = tempfile::tempdir().expect("temp dir");
        let (runtime, _key) = open(dir.path(), paged);
        for statement in ["CREATE QUEUE jobs", "CREATE TIMESERIES points"] {
            runtime.execute_query(statement).expect(statement);
        }
        let mut needles = Vec::new();
        let mut text_of = |statement: &str| {
            let text = format!("zq{:03}secret", needles.len());
            needles.push((statement.to_string(), text.clone()));
            text
        };
        for statement in statements {
            let sql = statement.replace('#', &text_of(statement));
            if let Err(error) = runtime.execute_query(&sql) {
                panic!("paged {paged}: {statement}: {error}");
            }
        }
        for (statement, params) in with_params {
            let text = text_of(statement);
            let params: Vec<Value> = params
                .iter()
                .map(|param| match param.parse() {
                    Ok(id) => Value::Integer(id),
                    Err(_) => Value::text(param.replace('#', &text)),
                })
                .collect();
            if let Err(error) =
                runtime.execute_query_with_params(&statement.replace('#', &text), &params)
            {
                panic!("paged {paged}: {statement}: {error}");
            }
        }

        let mut wrong = Vec::new();
        for table in ["pw_plain", "pw_keyed", "both_plain", "both_keyed"] {
            let first = needles
                .iter()
                .filter(|(statement, _)| statement.starts_with(&format!("INSERT INTO {table} ")))
                .map(|(_, text)| text.clone())
                .take(2)
                .collect::<Vec<_>>();
            for (id, password) in [
                (1, format!("{}a", first[0])),
                (2, format!("{}a", first[1])),
                (3, format!("{}b", first[1])),
            ] {
                let good = matches(
                    &runtime,
                    table,
                    &format!("id = {id} AND VERIFY_PASSWORD(pw, '{password}') = TRUE"),
                );
                let bad = matches(
                    &runtime,
                    table,
                    &format!("id = {id} AND VERIFY_PASSWORD(pw, 'wrong') = TRUE"),
                );
                if (good, bad) != (1, 0) {
                    wrong.push(format!(
                        "{table} row {id}: right password matched {good}, wrong password {bad}"
                    ));
                }
            }
        }
        for table in ["tok_plain", "tok_keyed", "both_plain", "both_keyed"] {
            let texts = needles
                .iter()
                .filter(|(statement, _)| statement.starts_with(&format!("INSERT INTO {table} ")))
                .map(|(_, text)| text.clone())
                .collect::<Vec<_>>();
            let suffixes = if table.starts_with("tok") {
                ["a", "b"]
            } else {
                ["c", "d"]
            };
            for (id, secret) in [
                (1, format!("{}{}", texts[0], suffixes[0])),
                (2, format!("{}{}", texts[1], suffixes[0])),
                (3, format!("{}{}", texts[1], suffixes[1])),
            ] {
                let found = matches(&runtime, table, &format!("id = {id} AND tok = '{secret}'"));
                if found != 1 {
                    wrong.push(format!("{table} row {id}: the secret can't be read back"));
                }
            }
        }

        // The search must be able to find text that is stored as text.
        runtime
            .execute_query("INSERT INTO control (id, v) VALUES (1, 'zqcontroltext')")
            .expect("control row");
        let mut control = Vec::new();
        files_with(dir.path(), "zqcontroltext", &mut control);
        assert!(!control.is_empty(), "the search misses a text column");

        readable(dir.path(), "before the checkpoint", &needles, &mut wrong);
        runtime.checkpoint().expect("checkpoint");
        readable(dir.path(), "after the checkpoint", &needles, &mut wrong);
        drop(runtime);
        readable(dir.path(), "after closing", &needles, &mut wrong);
        assert!(wrong.is_empty(), "paged {paged}:\n{}", wrong.join("\n"));
    }
}

/// Write the entries that wait in memory to the database file now.
fn flush_result_cache(runtime: &RedDBRuntime) {
    for _ in 0..2_000 {
        {
            let mut cache = runtime.inner.result_blob_entries.write();
            if cache.4.is_empty() {
                return;
            }
            cache.5 = Some(std::time::Instant::now());
        }
        // It writes nothing while a background write runs.
        runtime.promote_volatile_result_cache_entry();
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    panic!("the result cache still waits to write an entry");
}

/// The result cache writes the text of a query to the database file. A login
/// query has the typed password in it.
#[test]
fn the_result_cache_never_writes_a_typed_secret() {
    const CACHED: &str = "SELECT id FROM ordinary WHERE v = '#'";
    // SECRET() makes a value to store. No condition can compare with it.
    const REFUSED: &str = "SELECT id FROM both_keyed WHERE tok = SECRET('#')";
    let queries: [(&str, bool); 15] = [
        (CACHED, false),
        ("SELECT id FROM both_keyed WHERE id = 1 AND VERIFY_PASSWORD(pw, '#') = TRUE", false),
        ("SELECT id FROM both_keyed WHERE id = 1 AND VERIFY_PASSWORD(pw, $1) = TRUE", true),
        ("SELECT VERIFY_PASSWORD(pw, '#') AS ok FROM both_keyed", false),
        ("SELECT id FROM ordinary WHERE id IN (SELECT id FROM both_keyed WHERE VERIFY_PASSWORD(pw, '#') = TRUE)", false),
        ("SELECT id FROM people WHERE VERIFY_PASSWORD(pw, '#') = TRUE", false),
        ("WITH a AS (SELECT id FROM both_keyed WHERE VERIFY_PASSWORD(pw, '#') = TRUE) SELECT id FROM a", false),
        ("SELECT id FROM both_keyed WHERE tok = '#'", false),
        ("SELECT id FROM both_keyed WHERE tok = $1", true),
        (REFUSED, false),
        // No row matches the key, so the server never reads the stored secret.
        ("SELECT id FROM both_keyed WHERE id = 99 AND tok = '#'", false),
        ("SELECT id FROM people WHERE id = 99 AND tok = '#'", false),
        ("SELECT id FROM ordinary WHERE id IN (SELECT id FROM both_keyed WHERE tok = '#')", false),
        ("SELECT COUNT(*) AS n FROM both_keyed WHERE tok = '#'", false),
        // No declared column says that this value is a secret.
        ("SELECT id FROM undeclared WHERE v = '#'", false),
    ];
    for paged in [true, false] {
        let dir = tempfile::tempdir().expect("temp dir");
        let (runtime, _key) = open(dir.path(), paged);
        for statement in [
            "INSERT INTO both_keyed (id, pw, tok) VALUES (1, PASSWORD('right'), SECRET('hidden'))",
            "INSERT INTO undeclared (id, v) VALUES (1, SECRET('hidden'))",
            "INSERT INTO ordinary (id, v) VALUES (1, 'x')",
            "CREATE VIEW people AS SELECT id, pw, tok FROM both_keyed",
        ] {
            runtime.execute_query(statement).expect(statement);
        }
        let mut found = Vec::new();
        for (index, (query, parameter)) in queries.into_iter().enumerate() {
            let typed = format!("zq{index:03}typed");
            // A result isn't cached while a background write runs. One try could
            // miss the first query, and also a secret that reaches the files.
            for _ in 0..5 {
                let result = if parameter {
                    runtime.execute_query_with_params(query, &[Value::text(typed.clone())])
                } else {
                    runtime.execute_query(&query.replace('#', &typed))
                };
                match result {
                    Err(error) if query == REFUSED => {
                        let error = error.to_string();
                        assert!(error.contains("cannot be evaluated"), "{error}");
                        assert!(!error.contains(&typed), "the error tells the secret");
                    }
                    Err(error) => panic!("paged {paged}: {query}: {error}"),
                    Ok(_) => assert_ne!(query, REFUSED, "paged {paged}"),
                }
                flush_result_cache(&runtime);
                let mut files = Vec::new();
                files_with(dir.path(), &typed, &mut files);
                if !files.is_empty() {
                    found.push(query);
                    break;
                }
                std::thread::sleep(std::time::Duration::from_millis(20));
            }
        }
        // The first query shows that the test sees what the cache writes.
        assert_eq!(found, [CACHED], "paged {paged}");
    }
}

#[derive(Clone, Copy, Debug)]
enum Road {
    Json,
    Binary,
    Prevalidated,
    Stream,
    Copy,
}

fn send_text(
    runtime: &RedDBRuntime,
    road: Road,
    table: &str,
    column: &str,
    texts: &[String],
) -> Result<(), String> {
    let columns = ["id", column];
    let rows: Vec<Vec<WireValue>> = texts
        .iter()
        .enumerate()
        .map(|(id, text)| {
            vec![
                WireValue::I64(100 + id as i64),
                WireValue::Text(text.clone()),
            ]
        })
        .collect();
    let response = match road {
        Road::Json => {
            let objects: Vec<String> = texts
                .iter()
                .enumerate()
                .map(|(id, text)| {
                    format!(r#"{{"fields":{{"id":{},"{column}":"{text}"}}}}"#, 100 + id)
                })
                .collect();
            handle_bulk_insert(runtime, &encode_bulk_json_payload(table, &objects).unwrap())
        }
        Road::Binary => handle_bulk_insert_binary(
            runtime,
            &encode_bulk_binary_payload(table, &columns, &rows).unwrap(),
        ),
        Road::Prevalidated => handle_bulk_insert_binary_prevalidated(
            runtime,
            &encode_bulk_binary_payload(table, &columns, &rows).unwrap(),
        ),
        Road::Stream => {
            let mut session = None;
            handle_stream_start(
                &encode_bulk_stream_start_payload(table, &columns).unwrap(),
                &mut session,
            );
            let response = handle_stream_rows(
                runtime,
                &encode_bulk_stream_rows_payload(&rows, columns.len()).unwrap(),
                &mut session,
            );
            if session.is_none() {
                response
            } else {
                handle_stream_commit(runtime, &mut session)
            }
        }
        Road::Copy => {
            return runtime
                .create_rows_batch_columnar_count(
                    table.to_string(),
                    Arc::new(columns.map(String::from).to_vec()),
                    texts
                        .iter()
                        .enumerate()
                        .map(|(id, text)| {
                            vec![Value::Integer(100 + id as i64), Value::text(text.clone())]
                        })
                        .collect(),
                    false,
                )
                .map(|_| ())
                .map_err(|error| error.to_string())
        }
    };
    if response.get(4) == Some(&MSG_BULK_OK) {
        Ok(())
    } else {
        Err(String::from_utf8_lossy(&response[5..]).into_owned())
    }
}

/// A bulk client can't send a hash or ciphertext, only text. The server must
/// refuse text for these columns, or encrypt it.
#[test]
fn bulk_text_for_a_protected_column_is_never_stored_as_text() {
    let dir = tempfile::tempdir().expect("temp dir");
    let (runtime, _key) = open(dir.path(), true);
    let mut needles = Vec::new();
    let mut wrong = Vec::new();
    for (table, column) in [
        ("pw_plain", "pw"),
        ("pw_keyed", "pw"),
        ("tok_plain", "tok"),
        ("tok_keyed", "tok"),
    ] {
        for road in [
            Road::Json,
            Road::Binary,
            Road::Prevalidated,
            Road::Stream,
            Road::Copy,
        ] {
            for rows in [1, 2] {
                let label = format!("{road:?} of {rows} row(s) into {table}");
                let text = format!("zq{:03}secret", needles.len());
                let texts: Vec<String> = (0..rows).map(|row| format!("{text}{row}")).collect();
                let result = send_text(&runtime, road, table, column, &texts);
                let mut stored = 0;
                runtime
                    .db()
                    .store()
                    .get_collection(table)
                    .expect("table")
                    .for_each_entity(|entity| {
                        stored += 1;
                        let value = entity.data.as_row().and_then(|row| row.get_field(column));
                        if has_unprotected_value(entity)
                            || !matches!(value, Some(Value::Password(_) | Value::Secret(_)))
                        {
                            wrong.push(format!("{label}: stored {value:?}"));
                        }
                        true
                    });
                if column == "pw" && (result.is_ok() || stored != 0) {
                    wrong.push(format!("{label}: answered {result:?}, stored {stored}"));
                }
                runtime
                    .execute_query(&format!("DELETE FROM {table}"))
                    .expect("delete");
                needles.push((label, text));
            }
        }
    }
    readable(dir.path(), "before the checkpoint", &needles, &mut wrong);
    runtime.checkpoint().expect("checkpoint");
    readable(dir.path(), "after the checkpoint", &needles, &mut wrong);
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

fn typed_rows(table: &str, first_id: i64, rows: i64, password: &str) -> CreateRowsBatchInput {
    CreateRowsBatchInput {
        collection: table.to_string(),
        rows: (0..rows)
            .map(|row| CreateRowInput {
                collection: table.to_string(),
                fields: vec![
                    ("id".to_string(), Value::Integer(first_id + row)),
                    ("n".to_string(), Value::Integer(1)),
                    ("pw".to_string(), Value::Password(password.to_string())),
                ],
                metadata: Vec::new(),
                node_links: Vec::new(),
                vector_links: Vec::new(),
            })
            .collect(),
        suppress_events: false,
    }
}

/// The last check before storage does not depend on the caller.
#[test]
fn storage_refuses_a_password_that_is_not_hashed() {
    for in_memory in [true, false] {
        let dir = tempfile::tempdir().expect("temp dir");
        let runtime = if in_memory {
            RedDBRuntime::in_memory().expect("runtime")
        } else {
            open(dir.path(), true).0
        };
        for table in ["keyed", "plain"] {
            let key = if table == "keyed" { "PRIMARY KEY" } else { "" };
            runtime
                .execute_query(&format!(
                    "CREATE TABLE {table} (id INTEGER {key}, n INTEGER, pw PASSWORD)"
                ))
                .expect("table");
            let columns = || Arc::new(["id", "n", "pw"].map(String::from).to_vec());
            let values = |rows: i64| {
                (0..rows)
                    .map(|id| {
                        vec![
                            Value::Integer(id),
                            Value::Integer(1),
                            Value::Password("not a hash".into()),
                        ]
                    })
                    .collect::<Vec<_>>()
            };
            for rows in [1, 2] {
                let input = || typed_rows(table, 0, rows, "not a hash");
                for (road, result) in [
                    (
                        "batch",
                        runtime.create_rows_batch(input()).map(|out| out.len()),
                    ),
                    (
                        "prevalidated",
                        runtime.create_rows_batch_prevalidated(input()),
                    ),
                    (
                        "columnar",
                        runtime.create_rows_batch_columnar(table.into(), columns(), values(rows)),
                    ),
                    (
                        "prevalidated columnar",
                        runtime.create_rows_batch_prevalidated_columnar(
                            table.into(),
                            columns(),
                            values(rows),
                        ),
                    ),
                ] {
                    let error = match result {
                        Ok(stored) => panic!("{road} stored {stored} row(s) in {table}"),
                        Err(error) => error.to_string(),
                    };
                    assert!(error.contains("is not hashed"), "{road}: {error}");
                    assert!(!error.contains("not a hash"), "{road}: {error}");
                }
            }
            assert_eq!(matches(&runtime, table, "id >= 0"), 0, "{table}");

            // A refused update leaves the row as it was.
            runtime
                .execute_query(&format!(
                    "INSERT INTO {table} (id, n, pw) VALUES (1, 1, PASSWORD('right'))"
                ))
                .expect("row");
            let error = runtime
                .execute_query_with_params(
                    &format!("UPDATE {table} SET pw = $1 WHERE id = 1"),
                    &[Value::Password("not a hash".into())],
                )
                .expect_err("the update must fail")
                .to_string();
            assert!(!error.contains("not a hash"), "{error}");
            assert_eq!(
                matches(&runtime, table, "VERIFY_PASSWORD(pw, 'right') = TRUE"),
                1
            );
        }
    }
}

/// Rows that an older version stored in plain text must stay usable.
#[test]
fn a_row_from_an_older_version_can_still_be_updated() {
    let dir = tempfile::tempdir().expect("temp dir");
    let (runtime, _key) = open(dir.path(), true);
    for table in ["keyed", "plain"] {
        let key = if table == "keyed" { "PRIMARY KEY" } else { "" };
        runtime
            .execute_query(&format!(
                "CREATE TABLE {table} (id INTEGER {key}, n INTEGER, pw PASSWORD)"
            ))
            .expect("table");
        with_plaintext_allowed(|| {
            runtime.create_rows_batch(typed_rows(table, 1, 2, "@@plain@@old password"))
        })
        .expect("rows of an older version");

        for statement in [
            format!("UPDATE {table} SET n = n + 1 WHERE id = 1"),
            format!("UPDATE {table} SET n = 7 WHERE id > 0"),
            format!("UPDATE {table} SET pw = PASSWORD('new') WHERE id = 1"),
        ] {
            runtime
                .execute_query(&statement)
                .unwrap_or_else(|error| panic!("{statement}: {error}"));
        }
        assert_eq!(matches(&runtime, table, "n = 7"), 2, "{table}");
        assert_eq!(
            matches(&runtime, table, "VERIFY_PASSWORD(pw, 'new') = TRUE"),
            1,
            "{table}"
        );
    }
}
