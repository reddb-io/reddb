use super::*;

#[test]
fn declared_types_keep_catalog_names_and_oids() {
    for (declared, reported, oid) in [
        ("smallserial", "smallint", 21),
        ("Serial4", "integer", 23),
        ("BIGSERIAL", "bigint", 20),
        ("float4", "real", 700),
        ("real", "double precision", 701),
        ("DECIMAL(12, 3)", "numeric", 1700),
        ("bool", "boolean", 16),
        ("bytes", "bytea", 17),
        ("json", "jsonb", 3802),
        ("UUID", "uuid", 2950),
        ("date", "date", 1082),
        ("time", "time without time zone", 1083),
        ("timetz", "time with time zone", 1083),
        (
            "timestamp(3) WITHOUT  TIME ZONE",
            "timestamp without time zone",
            1114,
        ),
        ("timestamp_ms", "timestamp with time zone", 1184),
        ("varchar(42)", "character varying", 1043),
        ("bpchar", "character", 1043),
        ("unrecognized", "text", 25),
    ] {
        assert_eq!(pg_data_type(declared), reported, "{declared}");
        assert_eq!(pg_type_oid(declared), oid, "{declared}");
        assert_eq!(PgOid::from_u32(oid).as_u32(), oid);
    }
    assert_eq!(namespace_oid("red"), 614_277);
    assert_eq!(relation_oid("users"), 544_583);
}

#[test]
fn array_oids_round_trip_even_without_a_named_variant() {
    for (element, array) in [
        (16, 1000),
        (21, 1005),
        (23, 1007),
        (25, 1009),
        (1043, 1015),
        (20, 1016),
        (700, 1021),
        (701, 1022),
        (2950, 2951),
    ] {
        assert_eq!(pg_array_oid(element), Some(array));
        assert_eq!(pg_array_element_oid(array), Some(element));
    }
    assert_eq!(PgOid::from_u32(1005), PgOid::Unknown);
    assert_eq!(pg_array_oid(0), None);
    assert_eq!(pg_array_element_oid(0), None);
}

fn assert_encoded(value: Value, oid: PgOid, expected: &str) {
    assert_eq!(PgOid::from_value(&value), oid);
    assert_eq!(
        value_to_pg_wire_bytes(&value).as_deref(),
        Some(expected.as_bytes())
    );
}

#[test]
fn scalar_text_preserves_bytes_and_null_does_not_append() {
    let mut out = b"prefix".to_vec();
    assert_eq!(append_text(&mut out, &Value::Null), None);
    assert_eq!(value_to_pg_wire_bytes(&Value::Null), None);
    assert_eq!(PgOid::from_value(&Value::Null), PgOid::Text);
    assert_eq!(append_text(&mut out, &Value::Boolean(false)), Some(()));
    assert_eq!(out, b"prefixf");

    assert_encoded(
        Value::Integer(i64::MIN),
        PgOid::Int8,
        "-9223372036854775808",
    );
    assert_encoded(
        Value::UnsignedInteger(u64::MAX),
        PgOid::Int8,
        "18446744073709551615",
    );
    assert_encoded(Value::Blob(vec![0, 0xab, 0xff]), PgOid::Bytea, r"\x00abff");
    assert_encoded(
        Value::Json(br#"{"n": 1}"#.to_vec()),
        PgOid::Jsonb,
        r#"{"n": 1}"#,
    );
    assert_encoded(
        Value::TimestampMs(-1),
        PgOid::TimestampTz,
        "1969-12-31 23:59:59.999+00",
    );
    assert_encoded(Value::Float(f64::NEG_INFINITY), PgOid::Float8, "-Infinity");
    assert_encoded(Value::Vector(vec![1.0, -0.5]), PgOid::Vector, "[1,-0.5]");
}

#[test]
fn text_arrays_distinguish_nulls_and_escape_quoted_elements() {
    assert_encoded(Value::Array(vec![]), PgOid::TextArray, "{}");
    assert_encoded(Value::Array(vec![Value::Null]), PgOid::TextArray, "{NULL}");
    assert_encoded(
        Value::Array(vec![
            Value::text("café"),
            Value::Null,
            Value::text("NuLl"),
            Value::text(""),
            Value::text("a,b"),
            Value::text(" x "),
            Value::text("{z}"),
            Value::text("a\"b"),
            Value::text(r"a\b"),
        ]),
        PgOid::TextArray,
        r#"{café,NULL,"NuLl","","a,b"," x ","{z}","a\"b","a\\b"}"#,
    );
}

#[test]
fn typed_arrays_and_mixed_values_keep_distinct_formats() {
    assert_encoded(
        Value::Array(vec![
            Value::BigInt(-1),
            Value::Null,
            Value::UnsignedInteger(3),
        ]),
        PgOid::Int8Array,
        "{-1,NULL,3}",
    );
    assert_encoded(
        Value::Array(vec![
            Value::Boolean(true),
            Value::Null,
            Value::Boolean(false),
        ]),
        PgOid::BoolArray,
        "{t,NULL,f}",
    );
    assert_encoded(
        Value::Array(vec![
            Value::Float(f64::NAN),
            Value::Float(f64::INFINITY),
            Value::Float(f64::NEG_INFINITY),
        ]),
        PgOid::Float8Array,
        "{NaN,Infinity,-Infinity}",
    );
    assert_encoded(
        Value::Array(vec![Value::Uuid([0xab; 16])]),
        PgOid::UuidArray,
        "{abababab-abab-abab-abab-abababababab}",
    );
    assert_encoded(
        Value::Array(vec![Value::Integer(1), Value::text("x")]),
        PgOid::Text,
        "[1, 'x']",
    );
}
