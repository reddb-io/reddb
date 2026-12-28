//! `body.note` in the `SET` list of an UPDATE is the field `note` of the
//! document, as it is in a SELECT. The rest of the document stays (B-1028).

use reddb_server::application::entity::{
    PatchEntityInput, PatchEntityOperation, PatchEntityOperationType,
};
use reddb_server::application::ports::RuntimeEntityPort;
use reddb_server::storage::EntityId;
use reddb_server::{RedDBOptions, RedDBRuntime};
use reddb_types::document_body_codec::decode_container_to_json;
use reddb_types::serde_json::{from_slice, from_str, Value as Json};
use reddb_types::Value;

const START: &str =
    r#"{"id": 1, "note": "a", "extra": "keep", "n": 1, "pay": {"net": 5, "gross": 7}}"#;

fn run(runtime: &RedDBRuntime, sql: &str) -> u64 {
    runtime
        .execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
        .affected_rows
}

fn json(text: &str) -> Json {
    from_str(text).expect(text)
}

/// 5 and 5.0 are the same number here.
fn whole_numbers(value: Json) -> Json {
    match value {
        Json::Number(n) if n.fract() == 0.0 => value.as_i64().map_or(value, Json::Integer),
        Json::Object(fields) => Json::Object(
            fields
                .into_iter()
                .map(|(name, value)| (name, whole_numbers(value)))
                .collect(),
        ),
        other => other,
    }
}

/// The value `name` in the only row of `sql`.
fn value(runtime: &RedDBRuntime, sql: &str, name: &str) -> Value {
    let answer = runtime
        .execute_query(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    assert_eq!(answer.result.records.len(), 1, "{sql}");
    answer.result.records[0]
        .get(name)
        .cloned()
        .unwrap_or(Value::Null)
}

fn text(runtime: &RedDBRuntime, field: &str) -> String {
    let sql = format!("SELECT {field} AS x FROM docs WHERE id = 1");
    match value(runtime, &sql, "x") {
        Value::Text(text) => text.to_string(),
        other => other.to_string(),
    }
}

/// What `body` shows of the only document.
fn body(runtime: &RedDBRuntime) -> Json {
    match value(runtime, "SELECT * FROM docs WHERE id = 1", "body") {
        Value::Json(bytes) => whole_numbers(
            decode_container_to_json(&bytes)
                .unwrap_or_else(|| from_slice(&bytes).expect("the body is JSON")),
        ),
        other => panic!("body is {other:?}"),
    }
}

fn fill(runtime: &RedDBRuntime, binary: bool, document: &str) {
    for sql in [
        &format!("SET CONFIG storage.binary_document_body = {binary}"),
        "CREATE DOCUMENT docs",
        "CREATE UNIQUE INDEX docs_id ON docs (id) USING HASH",
        "CREATE INDEX docs_note ON docs (note) USING HASH",
        &format!("INSERT INTO docs DOCUMENT VALUES ({document})"),
        r#"INSERT INTO docs DOCUMENT VALUES ({"id": 2, "note": "other"})"#,
    ] {
        run(runtime, sql);
    }
}

fn runtime(binary: bool, document: &str) -> RedDBRuntime {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    fill(&runtime, binary, document);
    runtime
}

/// `set` and the document that it leaves.
const CHANGES: [(&str, &str); 9] = [
    (
        "body.note = 'b'",
        r#"{"id": 1, "note": "b", "extra": "keep", "n": 1, "pay": {"net": 5, "gross": 7}}"#,
    ),
    (
        "body.pay.net = 6",
        r#"{"id": 1, "note": "a", "extra": "keep", "n": 1, "pay": {"net": 6, "gross": 7}}"#,
    ),
    (
        "body.note = 'b', body.pay.net = 6, extra = 'new'",
        r#"{"id": 1, "note": "b", "extra": "new", "n": 1, "pay": {"net": 6, "gross": 7}}"#,
    ),
    (
        "body.n = body.n + 1",
        r#"{"id": 1, "note": "a", "extra": "keep", "n": 2, "pay": {"net": 5, "gross": 7}}"#,
    ),
    (
        "body.n = body.pay.net + docs.body.n",
        r#"{"id": 1, "note": "a", "extra": "keep", "n": 6, "pay": {"net": 5, "gross": 7}}"#,
    ),
    (
        "body.n += 4",
        r#"{"id": 1, "note": "a", "extra": "keep", "n": 5, "pay": {"net": 5, "gross": 7}}"#,
    ),
    (
        "body.added = 'x'",
        r#"{"id": 1, "note": "a", "extra": "keep", "n": 1, "pay": {"net": 5, "gross": 7}, "added": "x"}"#,
    ),
    (
        r#"body = {"id": 1, "note": "b"}"#,
        r#"{"id": 1, "note": "b"}"#,
    ),
    (
        "note = 'b'",
        r#"{"id": 1, "note": "b", "extra": "keep", "n": 1, "pay": {"net": 5, "gross": 7}}"#,
    ),
];

#[test]
fn a_field_of_the_document_changes_and_the_rest_stays() {
    for binary in [true, false] {
        for (set, expected) in CHANGES {
            let runtime = runtime(binary, START);
            let sql = format!("UPDATE docs SET {set} WHERE id = 1");
            assert_eq!(run(&runtime, &sql), 1, "{sql}");
            assert_eq!(body(&runtime), json(expected), "{sql}, binary: {binary}");
        }
    }
}

#[test]
fn an_upsert_and_an_update_from_a_table_too() {
    for binary in [true, false] {
        let runtime = runtime(binary, START);
        run(
            &runtime,
            r#"INSERT INTO docs DOCUMENT VALUES ({"id": 1, "note": "sent", "n": 9})
               ON CONFLICT (id) DO UPDATE SET body.note = EXCLUDED.body.note,
               body.n = body.n + EXCLUDED.n, body.pay.net = 6"#,
        );
        let expected = json(
            r#"{"id": 1, "note": "sent", "extra": "keep", "n": 10, "pay": {"net": 6, "gross": 7}}"#,
        );
        assert_eq!(body(&runtime), expected);

        run(&runtime, "CREATE TABLE s (id INT, n INT, v TEXT)");
        run(&runtime, "INSERT INTO s (id, n, v) VALUES (1, 100, 'from')");
        run(
            &runtime,
            "UPDATE docs SET body.note = s.v, body.n = docs.body.n + s.n FROM s WHERE docs.id = s.id",
        );
        let expected = json(
            r#"{"id": 1, "note": "from", "extra": "keep", "n": 110, "pay": {"net": 6, "gross": 7}}"#,
        );
        assert_eq!(body(&runtime), expected);
    }
}

/// `SET _ttl = 1` sets how long a row lives. A field of the document with such
/// a name would do the same later, when a client sends the document back.
#[test]
fn a_field_with_the_name_of_a_lifetime_is_refused() {
    for binary in [true, false] {
        let runtime = runtime(binary, START);
        let before = body(&runtime);
        for name in ["_ttl", "_ttl_ms", "_expires_at", "_TTL"] {
            for sql in [
                format!("UPDATE docs SET body.n = 7, body.{name} = 1 WHERE id = 1"),
                format!("UPDATE docs SET body.{name} = 1 WHERE id = 99"),
                format!(
                    r#"INSERT INTO docs DOCUMENT VALUES ({{"id": 1}}) ON CONFLICT (id)
                       DO UPDATE SET body.{name} = 2"#
                ),
            ] {
                let error = runtime.execute_query(&sql).expect_err(&sql).to_string();
                assert!(
                    error.contains(&format!("SET body.{name} is not")),
                    "{sql}: {error}"
                );
            }
        }
        assert_eq!(body(&runtime), before, "binary: {binary}");
        assert_eq!(run(&runtime, "UPDATE docs SET _ttl = 1000 WHERE id = 1"), 1);
        assert_eq!(body(&runtime), before, "binary: {binary}");
    }
}

#[test]
fn parameters_and_returning_see_the_new_value() {
    let runtime = runtime(true, START);
    let answer = runtime
        .execute_query_with_params(
            "UPDATE docs SET body.note = $1 WHERE id = $2 RETURNING note, extra",
            &[Value::text("b"), Value::Integer(1)],
        )
        .expect("update");
    let row = &answer.result.records[0];
    assert_eq!(row.get("note"), Some(&Value::text("b")));
    assert_eq!(row.get("extra"), Some(&Value::text("keep")));
}

#[test]
fn an_index_finds_the_new_value_also_after_a_restart() {
    let folder = tempfile::tempdir().expect("folder");
    let path = folder.path().join("data.rdb");
    let open = || RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("runtime");
    let check = |runtime: &RedDBRuntime, when: &str| {
        for (note, found) in [("a", 0), ("b", 1), ("other", 1)] {
            for field in ["note", "body.note"] {
                let sql = format!("SELECT id FROM docs WHERE {field} = '{note}'");
                let answer = runtime.execute_query(&sql).expect(&sql);
                assert_eq!(answer.result.records.len(), found, "{when}: {sql}");
            }
        }
        assert_eq!(body(runtime), json(CHANGES[0].1), "{when}");
    };
    {
        let runtime = open();
        fill(&runtime, true, START);
        run(&runtime, "UPDATE docs SET body.note = 'b' WHERE id = 1");
        check(&runtime, "before the restart");
    }
    let runtime = open();
    check(&runtime, "after the restart");
    runtime.checkpoint().expect("checkpoint");
    drop(runtime);
    check(&open(), "after a checkpoint and a restart");
}

#[test]
fn a_document_can_have_a_field_body_of_its_own() {
    let own = r#"{"id": 1, "note": "a", "n": 1, "body": {"note": "own", "n": 50}}"#;
    for binary in [true, false] {
        let runtime = runtime(binary, own);
        run(
            &runtime,
            "UPDATE docs SET body.note = 'b', body.n = body.n + 1 WHERE id = 1",
        );
        assert_eq!(text(&runtime, "note"), "b");
        assert_eq!(text(&runtime, "n"), "2");
        assert_eq!(body(&runtime), json(r#"{"note": "own", "n": 50}"#));

        run(
            &runtime,
            "UPDATE docs SET body.body.note = 'new' WHERE id = 1",
        );
        assert_eq!(body(&runtime), json(r#"{"note": "new", "n": 50}"#));
        run(
            &runtime,
            r#"UPDATE docs SET body.body = {"other": 1} WHERE id = 1"#,
        );
        assert_eq!(body(&runtime), json(r#"{"other": 1}"#));
        assert_eq!(text(&runtime, "note"), "b");
        assert_eq!(text(&runtime, "id"), "1");
    }
}

#[test]
fn a_json_column_called_body_loses_nothing() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    run(&runtime, "CREATE TABLE docs (id INT, note TEXT, body JSON)");
    run(
        &runtime,
        r#"INSERT INTO docs (id, note, body) VALUES (1, 'a', {"note": "own", "extra": 1})"#,
    );
    // A path in a column can't be set. The column `note` is something else.
    let error = runtime
        .execute_query("UPDATE docs SET body.note = 'b' WHERE id = 1")
        .expect_err("a table has no paths")
        .to_string();
    assert!(error.contains("body.note"), "{error}");
    assert_eq!(text(&runtime, "note"), "a");
    assert_eq!(body(&runtime), json(r#"{"note": "own", "extra": 1}"#));
}

fn patch(
    runtime: &RedDBRuntime,
    payload: &str,
    operations: Vec<PatchEntityOperation>,
) -> Result<(), String> {
    let id = match value(runtime, "SELECT rid FROM docs WHERE id = 1", "rid") {
        Value::UnsignedInteger(id) => id,
        Value::Integer(id) => id as u64,
        other => panic!("rid is {other:?}"),
    };
    runtime
        .patch_entity(PatchEntityInput {
            collection: "docs".into(),
            id: EntityId::new(id),
            payload: json(payload),
            operations,
        })
        .map(|_| ())
        .map_err(|error| error.to_string())
}

#[test]
fn a_patch_of_fields_body_changes_the_document() {
    for binary in [true, false] {
        let documents = runtime(binary, START);
        patch(&documents, r#"{"fields": {"body": {"note": "b"}}}"#, vec![]).expect("patch");
        assert_eq!(text(&documents, "note"), "b");
        assert_eq!(text(&documents, "extra"), "keep");
        assert_eq!(text(&documents, "pay.gross"), "7");
        assert_eq!(text(&documents, "body.note"), "b");
        assert!(matches!(body(&documents), Json::Object(body) if body.contains_key("extra")));
        let found = "SELECT id FROM docs WHERE note = 'b'";
        assert_eq!(value(&documents, found, "id").to_string(), "1");

        let error = patch(&documents, r#"{"fields": {"body": "text"}}"#, vec![]);
        assert!(error.expect_err("no document").contains("object"));
        assert_eq!(text(&documents, "note"), "b");

        let documents = runtime(binary, START);
        let set = |path: &[&str], value: Json| PatchEntityOperation {
            op: PatchEntityOperationType::Set,
            path: path.iter().map(|part| part.to_string()).collect(),
            value: Some(value),
        };
        let operations = vec![
            set(&["fields", "body", "note"], json(r#""b""#)),
            set(&["fields", "extra"], json(r#""new""#)),
        ];
        patch(&documents, "{}", operations).expect("patch");
        let expected = json(
            r#"{"id": 1, "note": "b", "extra": "new", "n": 1, "pay": {"net": 5, "gross": 7}}"#,
        );
        assert_eq!(body(&documents), expected);
    }
}

#[test]
fn a_patch_of_fields_stores_no_field_called_fields() {
    for binary in [true, false] {
        let documents = runtime(binary, START);
        patch(&documents, r#"{"fields": {"note": "b"}}"#, vec![]).expect("patch");
        patch(&documents, r#"{"fields": {}}"#, vec![]).expect("patch");
        patch(
            &documents,
            r#"{"fields": {"n": 2}, "extra": "new"}"#,
            vec![],
        )
        .expect("patch");
        let expected = json(
            r#"{"id": 1, "note": "b", "extra": "new", "n": 2, "pay": {"net": 5, "gross": 7}}"#,
        );
        assert_eq!(body(&documents), expected);

        // A document can still have such a field, and lose it again.
        patch(&documents, r#"{"body": {"fields": {"a": 1}}}"#, vec![]).expect("patch");
        assert_eq!(text(&documents, "fields.a"), "1");
        patch(&documents, r#"{"fields": {"note": "c"}}"#, vec![]).expect("patch");
        assert_eq!(text(&documents, "fields.a"), "1");
        assert_eq!(text(&documents, "fields.note"), Value::Null.to_string());
        patch(&documents, r#"{"fields": null}"#, vec![]).expect("patch");
        let gone = body(&documents);
        assert!(matches!(gone, Json::Object(body) if !body.contains_key("fields")));
    }
}

/// The last two are what a user stored, not numbers of the server.
const NUMBERS: &str = r#"{"id": 1, "note": "a", "n": 18446744073709551615,
    "long": 3.14159265358979323846, "low": -9223372036854775809, "safe": 9007199254740993,
    "small": 7, "half": 1.5, "list": [18446744073709551615, 1.5],
    "pay": {"net": 5, "big": 18446744073709551616},
    "own": {"$decimal": "18446744073709551615"}, "digits": "18446744073709551615"}"#;

fn numbers(runtime: &RedDBRuntime) -> Vec<Value> {
    [
        "n", "long", "low", "safe", "small", "half", "list", "pay.big", "own", "digits",
    ]
    .iter()
    .map(|field| {
        value(
            runtime,
            &format!("SELECT {field} AS x FROM docs WHERE id = 1"),
            "x",
        )
    })
    .collect()
}

fn found(runtime: &RedDBRuntime, condition: &str) -> usize {
    let sql = format!("SELECT id FROM docs WHERE {condition}");
    let answer = runtime
        .execute_query(&sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    answer.result.records.len()
}

/// A number beyond 64 bits, or with many digits, became the object
/// `{"$decimal": "..."}` when another field of its document changed (B-1199).
#[test]
fn numbers_stay_numbers_when_another_field_changes() {
    type Change = (&'static str, fn(&RedDBRuntime));
    let changes: [Change; 9] = [
        ("SET", |rt| {
            run(rt, "UPDATE docs SET note = 'b' WHERE id = 1");
        }),
        ("SET of a nested field", |rt| {
            run(rt, "UPDATE docs SET pay.net = 6, note = 'b' WHERE id = 1");
        }),
        ("SET of a new field", |rt| {
            run(rt, "UPDATE docs SET seen = 1, note = 'b' WHERE small < 9");
        }),
        ("RETURNING", |rt| {
            run(rt, "UPDATE docs SET note = 'b' WHERE id = 1 RETURNING *");
        }),
        ("ON CONFLICT", |rt| {
            run(
                rt,
                r#"INSERT INTO docs DOCUMENT VALUES ({"id": 1, "note": "b"})
                   ON CONFLICT (id) DO UPDATE SET note = EXCLUDED.note"#,
            );
        }),
        ("UPDATE FROM", |rt| {
            run(rt, "CREATE TABLE s (id INT, v TEXT)");
            run(rt, "INSERT INTO s (id, v) VALUES (1, 'b')");
            run(rt, "UPDATE docs SET note = s.v FROM s WHERE docs.id = s.id");
        }),
        ("PATCH", |rt| {
            patch(rt, r#"{"note": "b"}"#, vec![]).expect("patch");
        }),
        ("PATCH of fields", |rt| {
            patch(rt, r#"{"fields": {"note": "b"}}"#, vec![]).expect("patch");
        }),
        ("PATCH with operations", |rt| {
            let operation = PatchEntityOperation {
                op: PatchEntityOperationType::Set,
                path: vec!["fields".into(), "note".into()],
                value: Some(json(r#""b""#)),
            };
            patch(rt, "{}", vec![operation]).expect("patch");
        }),
    ];
    for binary in [true, false] {
        for (name, change) in changes {
            let runtime = runtime(binary, NUMBERS);
            run(&runtime, "CREATE INDEX docs_n ON docs (n) USING HASH");
            let before = numbers(&runtime);
            let conditions = [
                "n = '18446744073709551615'",
                "small = 7",
                "safe = 9007199254740993",
            ];
            let hits = conditions.map(|condition| found(&runtime, condition));
            if binary {
                assert_eq!(before[0], Value::DecimalText("18446744073709551615".into()));
                assert_eq!(hits, [1, 1, 1]);
            }
            // The second change reads what the first one stored.
            for _ in 0..2 {
                change(&runtime);
                if name == "UPDATE FROM" {
                    run(&runtime, "DROP TABLE s");
                }
                assert_eq!(text(&runtime, "note"), "b", "{name}, binary: {binary}");
                assert_eq!(numbers(&runtime), before, "{name}, binary: {binary}");
                assert_eq!(
                    conditions.map(|condition| found(&runtime, condition)),
                    hits,
                    "{name}, binary: {binary}"
                );
            }
        }
    }
}

#[test]
fn numbers_stay_numbers_after_a_checkpoint_and_a_restart() {
    let folder = tempfile::tempdir().expect("folder");
    let path = folder.path().join("data.rdb");
    let open = || RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("runtime");
    let before = {
        let runtime = open();
        fill(&runtime, true, NUMBERS);
        let before = numbers(&runtime);
        runtime.checkpoint().expect("checkpoint");
        before
    };
    {
        let runtime = open();
        run(&runtime, "UPDATE docs SET note = 'b' WHERE id = 1");
        assert_eq!(numbers(&runtime), before);
    }
    let runtime = open();
    assert_eq!(text(&runtime, "note"), "b");
    assert_eq!(numbers(&runtime), before);
    assert_eq!(found(&runtime, "n = '18446744073709551615'"), 1);
}

/// The new value of the statement must be a number too.
#[test]
fn a_statement_stores_the_number_that_it_gives() {
    let big = || Value::DecimalText("18446744073709551615".into());
    let runtime = runtime(true, NUMBERS);
    for (given, stored) in [
        (
            Value::Integer(9_007_199_254_740_993),
            Value::Integer(9_007_199_254_740_993),
        ),
        (Value::Integer(i64::MIN), Value::Integer(i64::MIN)),
        (Value::UnsignedInteger(5), Value::Integer(5)),
        (Value::UnsignedInteger(u64::MAX), big()),
        (big(), big()),
        (
            Value::text("18446744073709551615"),
            Value::text("18446744073709551615"),
        ),
    ] {
        runtime
            .execute_query_with_params(
                "UPDATE docs SET x = $1, pay.x = $1 WHERE id = 1",
                std::slice::from_ref(&given),
            )
            .expect("update");
        assert_eq!(
            value(&runtime, "SELECT x FROM docs WHERE id = 1", "x"),
            stored
        );
        let nested = value(&runtime, "SELECT pay.x AS x FROM docs WHERE id = 1", "x");
        assert_eq!(nested.to_string(), stored.to_string());
    }
    run(
        &runtime,
        "UPDATE docs SET x = 9007199254740993 WHERE id = 1",
    );
    assert_eq!(found(&runtime, "x = 9007199254740993"), 1);
    run(&runtime, "UPDATE docs SET x = n WHERE id = 1");
    assert_eq!(
        value(&runtime, "SELECT x FROM docs WHERE id = 1", "x"),
        big()
    );
}

/// The same way through JSON changed the other columns of a table.
#[test]
fn a_patch_with_operations_leaves_the_other_columns() {
    let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
    run(
        &runtime,
        "CREATE TABLE t (id INT, note TEXT, price DECIMAL, bytes BLOB, at TIMESTAMP, big BIGINT)",
    );
    run(
        &runtime,
        "INSERT INTO t (id, note, price, bytes, at, big)
         VALUES (1, 'a', 12.34, 'abc', 1700000000, 9007199254740993)",
    );
    let columns = || {
        ["price", "bytes", "at", "big"].map(|column| {
            value(
                &runtime,
                &format!("SELECT {column} FROM t WHERE id = 1"),
                column,
            )
        })
    };
    let before = columns();
    let id = match value(&runtime, "SELECT rid FROM t WHERE id = 1", "rid") {
        Value::UnsignedInteger(id) => id,
        Value::Integer(id) => id as u64,
        other => panic!("rid is {other:?}"),
    };
    runtime
        .patch_entity(PatchEntityInput {
            collection: "t".into(),
            id: EntityId::new(id),
            payload: json("{}"),
            operations: vec![PatchEntityOperation {
                op: PatchEntityOperationType::Set,
                path: vec!["fields".into(), "note".into()],
                value: Some(json(r#""b""#)),
            }],
        })
        .expect("patch");
    assert_eq!(
        value(&runtime, "SELECT note FROM t WHERE id = 1", "note"),
        Value::text("b")
    );
    assert_eq!(columns(), before);
}
