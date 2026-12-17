#![cfg(feature = "embedded")]

//! Integration coverage for `EmbeddedClient::query_with` (#364).
//!
//! Exercises int/text/null/vector params end-to-end through the
//! engine's `user_params::bind` path. Mirrors the cross-driver
//! integration contract in PRD #351.

use reddb_client::embedded::EmbeddedClient;
use reddb_client::{JsonValue, Value};

fn open() -> EmbeddedClient {
    EmbeddedClient::in_memory().expect("memory db")
}

fn make_users(c: &EmbeddedClient) {
    c.query("CREATE TABLE users (id INTEGER, name TEXT, age INTEGER, score FLOAT)")
        .expect("create users");
    c.insert(
        "users",
        &JsonValue::object([
            ("id", JsonValue::number(1)),
            ("name", JsonValue::string("Alice")),
            ("age", JsonValue::number(30)),
            ("score", JsonValue::number(9.5)),
        ]),
    )
    .expect("insert alice");
    c.insert(
        "users",
        &JsonValue::object([
            ("id", JsonValue::number(2)),
            ("name", JsonValue::string("Bob")),
            ("age", JsonValue::number(25)),
            ("score", JsonValue::number(7.1)),
        ]),
    )
    .expect("insert bob");
}

#[tokio::test]
async fn query_with_int_param_matches_one_row() {
    let c = open();
    make_users(&c);
    let r = c
        .query_with("SELECT * FROM users WHERE id = $1", &[Value::Int(2)])
        .expect("query_with int");
    assert_eq!(r.rows.len(), 1);
    let name = r.rows[0]
        .iter()
        .find(|(k, _)| k == "name")
        .map(|(_, v)| format!("{v}"))
        .unwrap();
    assert_eq!(name, "Bob");
}

#[tokio::test]
async fn query_with_text_and_null_params() {
    let c = open();
    make_users(&c);
    let r = c
        .query_with(
            "SELECT * FROM users WHERE name = $1 AND $2 IS NULL",
            &[Value::Text("Alice".into()), Value::Null],
        )
        .expect("query_with text+null");
    assert_eq!(r.rows.len(), 1);
}

#[tokio::test]
async fn query_with_limit_param_bounds_results() {
    let c = open();
    make_users(&c);
    let r = c
        .query_with("SELECT * FROM users LIMIT $1", &[Value::Int(1)])
        .expect("query_with limit");
    assert_eq!(r.rows.len(), 1);
}

#[tokio::test]
async fn query_with_vector_param_serializes_to_engine_value() {
    // Tracer half of #355 — `Value::Vector` survives the driver-side
    // conversion to the engine's `SchemaValue::Vector`. Full executor
    // round-trip for `SEARCH SIMILAR $1` is covered by the engine-side
    // `user_params::bind_search_similar_vector_param` test; the driver
    // contract verified here is that the conversion preserves bytes.
    let v = Value::Vector(vec![0.1, 0.2, 0.3]);
    let schema = v.into_schema_value();
    match schema {
        reddb_types::Value::Vector(v) => {
            assert_eq!(v, vec![0.1f32, 0.2, 0.3]);
        }
        other => panic!("expected SV::Vector, got {other:?}"),
    }
}

#[tokio::test]
async fn query_with_empty_params_routes_to_legacy_path() {
    let c = open();
    make_users(&c);
    let r = c
        .query_with("SELECT * FROM users", &[] as &[Value])
        .expect("query_with empty");
    assert_eq!(r.rows.len(), 2);
}

#[tokio::test]
async fn query_with_arity_mismatch_surfaces_error() {
    let c = open();
    make_users(&c);
    let err = c
        .query_with(
            "SELECT * FROM users WHERE id = $1 AND name = $2",
            &[Value::Int(1)],
        )
        .expect_err("arity mismatch should error");
    let msg = err.to_string();
    assert!(
        msg.contains("parameters") || msg.contains("expects"),
        "got {msg}"
    );
}

#[tokio::test]
async fn query_with_intovalue_ergonomic_form() {
    // Reddb::query_with takes anything implementing IntoValue. We don't
    // construct a Reddb here (avoids the async URL parser) — instead we
    // pre-build Values via IntoValue and feed them to EmbeddedClient
    // directly, which is the same path Reddb::Embedded forwards through.
    use reddb_client::IntoValue;
    let c = open();
    make_users(&c);
    let params: Vec<Value> = vec![1i64.into_value(), "Alice".into_value()];
    let r = c
        .query_with("SELECT * FROM users WHERE id = $1 AND name = $2", &params)
        .expect("query_with intovalue");
    assert_eq!(r.rows.len(), 1);
}

#[tokio::test]
async fn execute_with_inserts_then_query_with_tuple_selects() {
    let c = open();
    c.execute_with("CREATE TABLE exec_params (id INTEGER, name TEXT)", ())
        .expect("create table");
    let inserted = c
        .execute_with(
            "INSERT INTO exec_params (id, name) VALUES ($1, $2)",
            (3i64, "Cara"),
        )
        .expect("insert with tuple params");
    assert_eq!(inserted.affected, 1);

    let selected = c
        .query_with("SELECT * FROM exec_params WHERE id = $1", (3i64,))
        .expect("select with tuple params");
    assert_eq!(selected.rows.len(), 1);
}

#[test]
fn intoparams_supports_unit_slices_arrays_vecs_and_tuples_to_arity_8() {
    use reddb_client::{IntoParams, IntoValue};

    assert!(().into_params().is_empty());
    assert_eq!((&[Value::Int(1)]).into_params(), vec![Value::Int(1)]);
    assert_eq!([Value::Int(1), Value::Int(2)].into_params().len(), 2);
    assert_eq!(vec![Value::Int(1)].into_params(), vec![Value::Int(1)]);

    let values = (
        1i64,
        true,
        2.5f64,
        "text",
        String::from("owned"),
        vec![1u8, 2],
        vec![0.1f32, 0.2],
        Option::<i64>::None,
    )
        .into_params();
    assert_eq!(values.len(), 8);
    assert_eq!(values[0], 1i64.into_value());
    assert_eq!(values[7], Value::Null);
}

#[test]
fn embedded_json_v1_preserves_wide_numbers_and_rejects_ambiguous_parameters() {
    let db = open();
    db.query("CREATE TABLE docs (id INTEGER PRIMARY KEY, body JSON)")
        .unwrap();
    let insert = "INSERT INTO docs (id, body) VALUES (1, $1)";
    for bad in [
        JsonValue::object([("a", JsonValue::null()), ("a", JsonValue::bool(true))]),
        JsonValue::number(f64::NAN),
        JsonValue::number(f64::INFINITY),
    ] {
        assert!(db.query_with(insert, [Value::Json(bad)]).is_err());
    }
    let doc = JsonValue::object([
        ("😀", JsonValue::number(1e20)),
        ("Ａ", JsonValue::string("\x08")),
    ]);
    db.query_with(insert, [Value::Json(doc)]).unwrap();
    let result = db.query("SELECT body FROM docs").unwrap();
    assert_eq!(result.rows.len(), 1);
    assert_eq!(
        result.rows[0][0].1.to_string(),
        r#"{"Ａ":"\b","😀":100000000000000000000}"#
    );
}

#[test]
fn embedded_json_predicates_preserve_key_order_and_control_escapes() {
    let db = open();
    db.query("CREATE TABLE docs (id INTEGER PRIMARY KEY, body JSON)")
        .unwrap();
    let key = JsonValue::object([
        ("z\x08", JsonValue::string("\x0c")),
        ("a", JsonValue::number(1)),
    ]);
    let reversed = JsonValue::object([
        ("a", JsonValue::number(1)),
        ("z\x08", JsonValue::string("\x0c")),
    ]);
    assert_eq!(key.to_json_string(), r#"{"z\u0008":"\u000c","a":1}"#);
    for (id, doc) in [(1, &key), (2, &reversed)] {
        db.query_with(
            "INSERT INTO docs (id, body) VALUES ($1, $2)",
            [Value::Int(id), Value::Json(doc.clone())],
        )
        .unwrap();
    }
    for (id, doc) in [(1, key), (2, reversed)] {
        let rows = db
            .query_with("SELECT id FROM docs WHERE body = $1", [Value::Json(doc)])
            .unwrap()
            .rows;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0][0].1.to_string(), id.to_string());
    }
}
