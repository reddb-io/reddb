#[path = "support/runtime_ext.rs"]
mod runtime_ext;
use reddb_server::RedDBRuntime;
use reddb_types::Value;
use runtime_ext::RuntimeTestExt;

fn runtime() -> RedDBRuntime {
    RedDBRuntime::in_memory().expect("runtime boots")
}

#[test]
fn json_position_array_round_trips_with_exact_integers() {
    let rt = runtime();

    rt.exec("INSERT INTO settings KV (key, value) VALUES ('nums', [1, 2, 9007199254740993])");

    let read = rt.exec("SELECT key, value FROM settings WHERE key = 'nums'");

    let value = read.result.records[0]
        .get("value")
        .expect("value column present");

    assert_eq!(
        value,
        &Value::Array(vec![
            Value::Integer(1),
            Value::Integer(2),
            Value::Integer(9_007_199_254_740_993),
        ]),
        "large integers must survive the round-trip intact, not collapse to f32/f64"
    );
}

#[test]
fn json_position_mixed_type_array_round_trips() {
    let rt = runtime();

    rt.exec("INSERT INTO settings KV (key, value) VALUES ('mixed', ['a', 2, true, null])");

    let read = rt.exec("SELECT key, value FROM settings WHERE key = 'mixed'");

    let value = read.result.records[0]
        .get("value")
        .expect("value column present");

    assert_eq!(
        value,
        &Value::Array(vec![
            Value::text("a"),
            Value::Integer(2),
            Value::Boolean(true),
            Value::Null,
        ]),
    );
}

#[test]
fn vector_position_array_still_resolves_to_a_vector() {
    let rt = runtime();

    rt.exec("CREATE VECTOR v DIM 2 METRIC cosine");
    rt.exec("INSERT INTO v VECTOR (embedding, content) VALUES ([1, 0], 'near')");
    rt.exec("INSERT INTO v VECTOR (embedding, content) VALUES ([0, 1], 'far')");

    let result = rt.exec("VECTOR SEARCH v SIMILAR TO [1, 0] LIMIT 1");

    let content = result.result.records[0]
        .get("content")
        .expect("content column present");
    assert_eq!(content, &Value::text("near"));
}
