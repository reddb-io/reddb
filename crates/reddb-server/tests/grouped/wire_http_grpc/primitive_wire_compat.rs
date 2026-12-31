use crate::runtime_ext;
use reddb_server::runtime::query_request::ParamValue;
use reddb_server::wire::postgres;
use reddb_server::wire::postgres::types::{pg_param_to_param_value, value_to_pg_wire_bytes, PgOid};
use reddb_types::{serde_json, Value};
use reddb_wire::replication::{ReplicationPayloadError, WalStreamChunk};
use reddb_wire::topology::{
    decode_topology_from_hello_ack, encode_topology_for_hello_ack, Endpoint, Topology,
};
use runtime_ext::RuntimeTestExt;

#[test]
fn pg_oid_preserves_wire_numbers_and_unknown_fallback() {
    for (oid, number) in [
        (PgOid::Bool, 16),
        (PgOid::Bytea, 17),
        (PgOid::Int8, 20),
        (PgOid::Int2, 21),
        (PgOid::Int4, 23),
        (PgOid::Text, 25),
        (PgOid::Oid, 26),
        (PgOid::Json, 114),
        (PgOid::Float4, 700),
        (PgOid::Float8, 701),
        (PgOid::Unknown, 705),
        (PgOid::BoolArray, 1000),
        (PgOid::Int4Array, 1007),
        (PgOid::TextArray, 1009),
        (PgOid::Int8Array, 1016),
        (PgOid::Float8Array, 1022),
        (PgOid::Varchar, 1043),
        (PgOid::Date, 1082),
        (PgOid::Time, 1083),
        (PgOid::Timestamp, 1114),
        (PgOid::TimestampTz, 1184),
        (PgOid::Numeric, 1700),
        (PgOid::Uuid, 2950),
        (PgOid::UuidArray, 2951),
        (PgOid::Jsonb, 3802),
        (PgOid::Vector, 38000),
    ] {
        assert_eq!(oid.as_u32(), number);
        assert_eq!(postgres::PgOid::from_u32(number), oid);
    }
    assert_eq!(PgOid::from_u32(0), PgOid::Unknown);
    assert_eq!(PgOid::from_u32(u32::MAX), PgOid::Unknown);
}

fn assert_pg_text(value: Value, oid: PgOid, expected: &str) {
    assert_eq!(postgres::PgOid::from_value(&value), oid, "{value:?}");
    assert_eq!(
        postgres::value_to_pg_wire_bytes(&value).as_deref(),
        Some(expected.as_bytes()),
        "{value:?}"
    );
}

#[test]
fn pg_results_distinguish_sql_null_empty_text_and_json_null() {
    assert_eq!(PgOid::from_value(&Value::Null), PgOid::Text);
    assert_eq!(postgres::value_to_pg_wire_bytes(&Value::Null), None);
    assert_pg_text(Value::text(""), PgOid::Text, "");
    assert_pg_text(Value::text("NULL"), PgOid::Text, "NULL");
    assert_pg_text(Value::Json(b"null".to_vec()), PgOid::Jsonb, "null");
}

#[test]
fn pg_scalar_results_preserve_type_specific_text_and_fallbacks() {
    assert_pg_text(Value::Boolean(false), PgOid::Bool, "f");
    assert_pg_text(Value::Float(f64::INFINITY), PgOid::Float8, "Infinity");
    assert_pg_text(Value::Vector(vec![1.0, -0.5]), PgOid::Vector, "[1,-0.5]");
    assert_pg_text(Value::Date(0), PgOid::Date, "1970-01-01");
    assert_pg_text(Value::Time(1_000), PgOid::Text, "00:00:01");
    assert_pg_text(
        Value::UnsignedInteger(u64::MAX),
        PgOid::Int8,
        "18446744073709551615",
    );
}

#[test]
fn pg_timestamptz_preserves_units_and_trims_only_trailing_zeros() {
    for (value, expected) in [
        (Value::Timestamp(-1), "1969-12-31 23:59:59+00"),
        (Value::TimestampMs(-1), "1969-12-31 23:59:59.999+00"),
        (Value::TimestampMs(1), "1970-01-01 00:00:00.001+00"),
        (Value::TimestampMs(120), "1970-01-01 00:00:00.12+00"),
        (Value::TimestampMs(1_000), "1970-01-01 00:00:01+00"),
    ] {
        assert_pg_text(value, PgOid::TimestampTz, expected);
    }
}

#[test]
fn pg_text_array_quotes_literal_null_and_escapes_quotes_and_backslashes() {
    let values = vec![
        Value::text("plain"),
        Value::Null,
        Value::text("NuLl"),
        Value::text(""),
        Value::text("a,b"),
        Value::text(" x "),
        Value::text("{}"),
        Value::text(r#"a"b\c"#),
    ];
    let expected = r#"{plain,NULL,"NuLl","","a,b"," x ","{}","a\"b\\c"}"#;
    assert_pg_text(Value::Array(values.clone()), PgOid::TextArray, expected);
    assert_eq!(
        pg_param_to_param_value(1009, 0, Some(expected.as_bytes())).unwrap(),
        ParamValue::Array(values)
    );
}

#[test]
fn pg_array_oid_and_text_agree_for_nulls_typed_values_and_mixed_fallback() {
    assert_pg_text(Value::Array(vec![]), PgOid::TextArray, "{}");
    assert_pg_text(Value::Array(vec![Value::Null]), PgOid::TextArray, "{NULL}");
    assert_pg_text(
        Value::Array(vec![
            Value::Null,
            Value::Integer(-2),
            Value::UnsignedInteger(3),
        ]),
        PgOid::Int8Array,
        "{NULL,-2,3}",
    );
    assert_pg_text(
        Value::Array(vec![
            Value::Boolean(false),
            Value::Null,
            Value::Boolean(true),
        ]),
        PgOid::BoolArray,
        "{f,NULL,t}",
    );
    assert_pg_text(
        Value::Array(vec![
            Value::Float(f64::NEG_INFINITY),
            Value::Float(f64::NAN),
        ]),
        PgOid::Float8Array,
        "{-Infinity,NaN}",
    );
    assert_pg_text(
        Value::Array(vec![Value::Uuid([0xab; 16])]),
        PgOid::UuidArray,
        "{abababab-abab-abab-abab-abababababab}",
    );
    assert_pg_text(
        Value::Array(vec![Value::Integer(1), Value::text("2")]),
        PgOid::Text,
        "[1, '2']",
    );
}

#[test]
fn pg_text_and_json_writers_preserve_the_same_integer_digits() {
    let mut json = String::from("[");
    for n in [
        i64::MIN,
        -9_007_199_254_740_993,
        -1,
        0,
        9_007_199_254_740_993,
        i64::MAX,
    ] {
        let expected = n.to_string();
        for value in [Value::Integer(n), Value::BigInt(n)] {
            let text = value_to_pg_wire_bytes(&value).unwrap();
            assert_eq!(text, expected.as_bytes());
            assert_eq!(
                pg_param_to_param_value(PgOid::Int8.as_u32(), 0, Some(&text)).unwrap(),
                ParamValue::Int64(n)
            );
        }
        serde_json::write_i64(&mut json, n).unwrap();
        json.push(',');
    }
    for n in [1_712_345_678_123, i64::MAX as u64 + 1, u64::MAX] {
        let text = value_to_pg_wire_bytes(&Value::UnsignedInteger(n)).unwrap();
        assert_eq!(text, n.to_string().as_bytes());
        serde_json::write_u64(&mut json, n).unwrap();
        json.push(',');
    }
    json.pop();
    json.push(']');
    assert_eq!(
        json,
        concat!(
            "[-9223372036854775808,-9007199254740993,-1,0,9007199254740993,",
            "9223372036854775807,1712345678123,9223372036854775808,18446744073709551615]"
        )
    );
}

#[test]
fn pg_bytea_is_lowercase_hex_and_binary_parameters_stay_raw() {
    let oid = PgOid::Bytea.as_u32();
    for raw in [vec![], br"\xdead".to_vec(), (0..=255).collect()] {
        let expected = raw.iter().map(|b| format!("{b:02x}")).collect::<String>();
        let text = value_to_pg_wire_bytes(&Value::Blob(raw.clone())).unwrap();
        assert_eq!(text, format!(r"\x{expected}").as_bytes());
        for (format, data) in [(0, &text), (1, &raw)] {
            assert_eq!(
                pg_param_to_param_value(oid, format, Some(data)).unwrap(),
                ParamValue::Bytes(raw.clone())
            );
        }
    }
    for invalid in [r"\x1", r"\xzz", r"\x0011gg", r"\x00é"] {
        assert!(pg_param_to_param_value(oid, 0, Some(invalid.as_bytes())).is_err());
    }
    assert_eq!(value_to_pg_wire_bytes(&Value::Null), None);
}

#[test]
fn pg_uuid_rejects_a_bad_digit_in_every_position() {
    let oid = PgOid::Uuid.as_u32();
    let mut text = *b"00112233445566778899aAbBcCdDeEfF";
    let binary = std::array::from_fn(|i| (i * 17) as u8);
    assert_eq!(
        pg_param_to_param_value(oid, 0, Some(&text)).unwrap(),
        ParamValue::Uuid(binary)
    );
    for i in 0..text.len() {
        let digit = text[i];
        text[i] = b'G';
        assert!(pg_param_to_param_value(oid, 0, Some(&text)).is_err());
        text[i] = digit;
    }
}

#[test]
fn wal_stream_accepts_mixed_case_and_rejects_a_damaged_second_record() {
    let wire = r#"{"current_lsn":2,"records":[{"lsn":1,"data":"00"},{"lsn":2,"data":"00aBFf"}]}"#;
    let chunk = WalStreamChunk::decode_json(wire.as_bytes()).unwrap();
    assert_eq!(chunk.records[1].data, [0, 171, 255]);
    let encoded = String::from_utf8(chunk.encode_json()).unwrap();
    assert!(encoded.contains(r#""data":"00abff""#));
    for invalid in ["00abf", "00abfg", "00a bf", "00abé"] {
        let damaged = wire.replace("00aBFf", invalid);
        assert_eq!(
            WalStreamChunk::decode_json(damaged.as_bytes()),
            Err(ReplicationPayloadError::InvalidHex("data"))
        );
    }
}

#[test]
fn redwire_v1_hello_ack_emits_padding_and_reads_legacy_unpadded_topology() {
    let field = "AR4AAAD//////////wYAAABwOjUwNTAEAAAAc8OjbwAAAAA=";
    let topology = Topology {
        epoch: u64::MAX,
        primary: Endpoint {
            addr: "p:5050".into(),
            region: "são".into(),
        },
        replicas: vec![],
    };
    assert_eq!(encode_topology_for_hello_ack(&topology), field);
    for input in [field, field.trim_end_matches('=')] {
        assert_eq!(
            decode_topology_from_hello_ack(input).unwrap().as_ref(),
            Some(&topology)
        );
    }
    assert_eq!(
        decode_topology_from_hello_ack(&field.replace('/', "_")).unwrap(),
        None
    );
}

fn copy_released_database(path: &std::path::Path) {
    let fixture = include_bytes!("../../fixtures/uuid-index-1.46.0.rdb.gz");
    std::io::copy(
        &mut flate2::read::GzDecoder::new(&fixture[..]),
        &mut std::fs::File::create(path).unwrap(),
    )
    .unwrap();
}

#[test]
fn released_database_keeps_legacy_and_new_rows_after_checkpoint() {
    use reddb_server::{RedDBOptions, RedDBRuntime};
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("events.rdb");
    copy_released_database(&path);
    let open = || RedDBRuntime::with_options(RedDBOptions::persistent(&path)).unwrap();
    let read = |db: &RedDBRuntime| {
        let result = db.exec(
            "SELECT id,uid FROM events WHERE uid='00112233-4455-6677-8899-aabbccddeeff' ORDER BY id"
        );
        result
            .result
            .records
            .iter()
            .map(|record| {
                let Value::Integer(id) = record.get("id").unwrap() else {
                    panic!()
                };
                (*id, record.get("uid").unwrap().to_bytes())
            })
            .collect::<Vec<_>>()
    };
    let db = open();
    let prior = read(&db);
    assert_eq!(prior.len(), 1);
    assert_eq!(prior[0].0, 7);
    db.exec("INSERT INTO events (id,uid) VALUES (8,'00112233-4455-6677-8899-aabbccddeeff')");
    let mixed = read(&db);
    assert_eq!(mixed.len(), 2);
    assert_eq!(mixed[0], prior[0]);
    assert_eq!(mixed[1].0, 8);
    db.flush().unwrap();
    drop(db);
    assert_eq!(read(&open()), mixed);
}

#[test]
fn released_database_recovers_commits_but_not_open_transactions() {
    use reddb_server::api::DurabilityMode;
    use reddb_server::{RedDBOptions, RedDBRuntime};
    use std::process::Command;
    const CHILD: &str = "REDDB_PRIMITIVE_RECOVERY_CHILD";
    const COMMITTED: &str =
        "INSERT INTO events (id,uid) VALUES (8,'00112233-4455-6677-8899-aabbccddeeff')";
    const PENDING: &str =
        "INSERT INTO events (id,uid) VALUES (9,'00112233-4455-6677-8899-aabbccddeeff')";
    const LOOKUP: &str =
        "SELECT id,uid FROM events WHERE uid='00112233-4455-6677-8899-aabbccddeeff' ORDER BY id";
    if let Ok(mode) = std::env::var(CHILD) {
        let durability = match mode.as_str() {
            "strict" => DurabilityMode::Strict,
            "grouped" => DurabilityMode::WalDurableGrouped,
            _ => panic!(),
        };
        let path = std::env::current_dir().unwrap().join("events.rdb");
        let options = RedDBOptions::persistent(path).with_durability_mode(durability);
        let db = RedDBRuntime::with_options(options).unwrap();
        assert_eq!(db.exec(LOOKUP).result.records.len(), 1);
        db.exec("CREATE TABLE boundaries (id INTEGER, label TEXT, opt TEXT)");
        db.checkpoint().unwrap();
        db.exec("BEGIN");
        db.exec(COMMITTED);
        db.exec("INSERT INTO boundaries (id,label,opt) VALUES (9007199254740993,'北京𠮷👩‍💻',NULL)");
        db.exec("COMMIT");
        db.exec("BEGIN");
        db.exec(PENDING);
        assert_eq!(db.exec(LOOKUP).result.records.len(), 3);
        std::process::exit(77);
    }
    for mode in ["strict", "grouped"] {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("events.rdb");
        copy_released_database(&path);
        let child = Command::new(std::env::current_exe().unwrap())
            .current_dir(directory.path())
            .args([
                "--exact",
                "primitive_wire_compat::released_database_recovers_commits_but_not_open_transactions",
                "--nocapture",
            ])
            .env(CHILD, mode)
            .output()
            .unwrap();
        assert_eq!(child.status.code(), Some(77));
        for _ in 0..2 {
            let db = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).unwrap();
            let rows = db.exec(LOOKUP).result.records;
            assert_eq!(rows.len(), 2);
            assert_eq!(rows[0].get("id"), Some(&Value::Integer(7)));
            assert_eq!(rows[1].get("id"), Some(&Value::Integer(8)));
            assert_eq!(
                rows[0].get("uid"),
                Some(&Value::text("00112233445566778899AABBCCDDEEFF"))
            );
            assert_eq!(
                rows[1].get("uid"),
                Some(&Value::Uuid(
                    0x00112233445566778899aabbccddeeff_u128.to_be_bytes()
                ))
            );
            let all = db.exec("SELECT id FROM events ORDER BY id");
            assert_eq!(all.result.records.len(), 2);
            let written = db.exec("SELECT id,label,opt FROM boundaries");
            assert_eq!(written.result.records.len(), 1);
            let row = &written.result.records[0];
            assert_eq!(row.get("id"), Some(&Value::Integer(9_007_199_254_740_993)));
            assert_eq!(row.get("label"), Some(&Value::text("北京𠮷👩‍💻")));
            assert_eq!(row.get("opt"), Some(&Value::Null));
            db.checkpoint().unwrap();
        }
    }
}

#[test]
fn wide_integer_and_multilingual_columns_survive_reopen() {
    use reddb_server::{RedDBOptions, RedDBRuntime};
    let directory = tempfile::tempdir().unwrap();
    let options = RedDBOptions::persistent(directory.path().join("values.rdb"));
    let db = RedDBRuntime::with_options(options.clone()).unwrap();
    db.exec("CREATE TABLE boundary_rows (id INTEGER, label TEXT, optional TEXT)");
    db.exec(
        "INSERT INTO boundary_rows (id,label,optional) VALUES (9007199254740993,'北京𠮷👩‍💻',NULL)",
    );
    let check = |db: &RedDBRuntime| {
        let query =
            db.exec("SELECT id,label,optional FROM boundary_rows WHERE id=9007199254740993");
        assert_eq!(query.result.records.len(), 1);
        let row = &query.result.records[0];
        assert!(matches!(
            row.get("id"),
            Some(Value::Integer(9_007_199_254_740_993))
        ));
        assert_eq!(row.get("label"), Some(&Value::text("北京𠮷👩‍💻")));
        assert_eq!(row.get("optional"), Some(&Value::Null));
    };
    check(&db);
    db.flush().unwrap();
    drop(db);
    check(&RedDBRuntime::with_options(options).unwrap());
}

#[test]
fn bytes_parameters_use_canonical_base64_and_keep_legacy_document_fallback() {
    for (encoded, expected) in [("", &[][..]), ("AA==", &[0]), ("+/8=", &[251, 255])] {
        let obj = serde_json::json!({"$bytes": encoded});
        assert_eq!(
            ParamValue::decode_json(&obj).unwrap(),
            ParamValue::Bytes(expected.to_vec())
        );
    }
    for malformed in [
        "=AAA", "AA=A", "AB==", "AAB=", "AA==AA==", "AA", "-_8=", "!AAA",
    ] {
        let obj = serde_json::json!({"$bytes": malformed});
        assert!(ParamValue::decode_json(&obj).is_err());
        assert_eq!(
            ParamValue::decode_json_lossy(&obj),
            ParamValue::Json(obj.to_string().into_bytes())
        );
    }
}

#[test]
fn json_bind_cannot_clamp_out_of_range_integers_or_lose_vector_coordinates() {
    let boundary = 2f64.powi(63);
    let value = serde_json::Value::Number(boundary);
    assert_eq!(
        ParamValue::decode_json(&value).unwrap(),
        ParamValue::Float64(boundary)
    );
    assert!(ParamValue::decode_json(&serde_json::json!({"$int": boundary})).is_err());
    assert_eq!(
        ParamValue::decode_json(&serde_json::json!({"$int": -boundary})).unwrap(),
        ParamValue::Int64(i64::MIN)
    );
    for input in ["[1e39]", "[1e-50]", "[1e999]", "[1e-999]"] {
        let arr = serde_json::from_str(input).unwrap();
        assert!(ParamValue::decode_json(&arr).is_err());
    }
    let ok = serde_json::from_str("[1.0000000000000001,0,1e-40]").unwrap();
    assert_eq!(
        ParamValue::decode_json(&ok).unwrap(),
        ParamValue::Vector(vec![1.0, 0.0, 1e-40])
    );
}
