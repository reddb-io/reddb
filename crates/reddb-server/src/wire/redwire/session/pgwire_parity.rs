//! PG Bind and RedWire QueryWithParams must agree at the executor boundary.
//! Build the PostgreSQL fixtures independently of the server's row encoder.
use super::param_to_request_value;
use crate::runtime::query_request::ParamValue;
use crate::wire::postgres::types::{pg_param_to_param_value, PgOid};
use reddb_types::encoding::hex;
use reddb_wire::query_with_params::{
    decode_query_with_params_request, encode_query_with_params, ParamValue as Native,
};

#[test]
fn shared_postgres_fields_agree_with_redwire_driver_bytes() {
    #[derive(serde::Deserialize)]
    struct Case {
        oid: u32,
        text: Option<String>,
        pg_hex: Option<String>,
        redwire_hex: String,
    }
    let cases: Vec<Case> = serde_json::from_str(include_str!(
        "../../../../../../testdata/conformance/redwire/params/pgwire.json"
    ))
    .unwrap();
    assert!(!cases.is_empty());
    for case in cases {
        let bytes = hex::decode(&case.redwire_hex).unwrap();
        let mut pos = 0;
        let native = reddb_wire::query_with_params::decode_value(&bytes, &mut pos).unwrap();
        assert_eq!(pos, bytes.len());
        let expected = param_to_request_value(native).unwrap();
        let binary = case.pg_hex.as_ref().map(hex::decode).transpose().unwrap();
        for (format, value) in [
            (0, case.text.as_deref().map(str::as_bytes)),
            (1, binary.as_deref()),
        ] {
            let actual = pg_param_to_param_value(case.oid, format, value).unwrap();
            assert_eq!(
                actual, expected,
                "OID {} format {format} {:?}",
                case.oid, case.text
            );
        }
    }
}

fn redwire(value: Native) -> ParamValue {
    let payload = encode_query_with_params("SELECT $1", &[value]).unwrap();
    let request = decode_query_with_params_request(&payload).unwrap();
    assert_eq!(request.sql, "SELECT $1");
    let [value]: [Native; 1] = request.params.try_into().unwrap();
    param_to_request_value(value).unwrap()
}

fn compare(oid: PgOid, text: &str, binary: &[u8], native: Native, expected: ParamValue) {
    let reference = redwire(native);
    assert_eq!(reference, expected, "RedWire {oid:?} {text}");
    for (format, bytes) in [(0, text.as_bytes()), (1, binary)] {
        let pg = pg_param_to_param_value(oid.as_u32(), format, Some(bytes)).unwrap();
        assert_eq!(pg, reference, "{oid:?} {text} format {format}");
    }
}

fn integer(oid: PgOid, n: i64, bytes: &[u8]) {
    compare(
        oid,
        &n.to_string(),
        bytes,
        Native::Int(n),
        ParamValue::Int64(n),
    );
}

#[test]
fn every_smallint_including_all_high_bytes() {
    for n in i16::MIN..=i16::MAX {
        integer(PgOid::Int2, i64::from(n), &n.to_be_bytes());
    }
}

#[test]
fn integer_sign_endianness_and_precision() {
    for n in [
        i32::MIN,
        -65537,
        -133,
        -1,
        0,
        127,
        128,
        133,
        255,
        256,
        0x01020304,
        i32::MAX,
    ] {
        integer(PgOid::Int4, i64::from(n), &n.to_be_bytes());
    }
    for n in [
        i64::MIN,
        -(1 << 53) - 1,
        -1,
        0,
        1 << 32,
        (1 << 53) + 1,
        i64::MAX,
    ] {
        integer(PgOid::Int8, n, &n.to_be_bytes());
    }
}

#[test]
fn object_identifiers_keep_the_high_bit() {
    for n in [0_u32, 133, i32::MAX as u32, 1 << 31, u32::MAX] {
        integer(PgOid::Oid, i64::from(n), &n.to_be_bytes());
    }
    for n in [i32::MIN, -1] {
        let value = i64::from(n.cast_unsigned());
        compare(
            PgOid::Oid,
            &n.to_string(),
            &n.to_be_bytes(),
            Native::Int(value),
            ParamValue::Int64(value),
        );
    }
    for text in ["-2147483649", "4294967296"] {
        assert!(pg_param_to_param_value(26, 0, Some(text.as_bytes())).is_err());
    }
}

#[test]
fn declared_signed_width_is_enforced_before_binding() {
    for (oid, min, max) in [
        (PgOid::Int2, "-32769", "32768"),
        (PgOid::Int4, "-2147483649", "2147483648"),
        (PgOid::Int8, "-9223372036854775809", "9223372036854775808"),
    ] {
        for value in [min, max] {
            assert!(
                pg_param_to_param_value(oid.as_u32(), 0, Some(value.as_bytes())).is_err(),
                "{oid:?} accepted {value}"
            );
        }
    }
}

#[test]
fn floating_point_preserves_declared_precision_and_signed_zero() {
    for n in [0.1_f32, -0.0, 1.0, f32::MIN_POSITIVE, f32::MAX] {
        let expected = f64::from(n);
        compare(
            PgOid::Float4,
            &n.to_string(),
            &n.to_be_bytes(),
            Native::Float(expected),
            ParamValue::Float64(expected),
        );
    }
    for n in [
        -0.0_f64,
        0.1,
        f64::MIN_POSITIVE,
        f64::MAX,
        f64::NEG_INFINITY,
        f64::INFINITY,
        f64::NAN,
    ] {
        let ParamValue::Float64(native) = redwire(Native::Float(n)) else {
            panic!("float")
        };
        assert_eq!(native.to_bits(), n.to_bits());
        for (format, bytes) in [
            (0, n.to_string().into_bytes()),
            (1, n.to_be_bytes().to_vec()),
        ] {
            let ParamValue::Float64(pg) =
                pg_param_to_param_value(701, format, Some(&bytes)).unwrap()
            else {
                panic!("float")
            };
            if n.is_nan() {
                assert!(pg.is_nan());
            } else {
                assert_eq!(pg.to_bits(), native.to_bits());
            }
        }
    }
}

#[test]
fn null_is_distinct_from_false_empty_zero_and_text_null() {
    let null = redwire(Native::Null);
    assert_eq!(null, ParamValue::Null);
    for oid in [
        16, 17, 20, 21, 23, 25, 26, 114, 700, 701, 1043, 1114, 1184, 2950, 3802, 38000,
    ] {
        for format in [0, 1] {
            assert_eq!(pg_param_to_param_value(oid, format, None).unwrap(), null);
        }
    }
    for (v, s) in [(false, "f"), (true, "t")] {
        compare(
            PgOid::Bool,
            s,
            &[u8::from(v)],
            Native::Bool(v),
            ParamValue::Bool(v),
        );
    }
    for s in ["", "NULL", "0", "ação 🦀", "e\u{301}", "東京", "$1 ' \\ \n"] {
        for oid in [PgOid::Text, PgOid::Varchar] {
            compare(
                oid,
                s,
                s.as_bytes(),
                Native::Text(s.into()),
                ParamValue::Text(s.into()),
            );
        }
    }
}

#[test]
fn bytea_including_all_octets_and_empty_payload() {
    for bytes in [vec![], vec![0], (0..=255).collect::<Vec<u8>>()] {
        compare(
            PgOid::Bytea,
            &format!("\\x{}", hex::encode(&bytes)),
            &bytes,
            Native::Bytes(bytes.clone()),
            ParamValue::Bytes(bytes.clone()),
        );
    }
}

#[test]
fn jsonb_version_byte_does_not_leak_into_json() {
    for json in [r#"{"a":[1,true,null],"b":"ação"}"#, "null", "[]"] {
        let data = json.as_bytes();
        for oid in [PgOid::Json, PgOid::Jsonb] {
            let binary = if oid == PgOid::Jsonb {
                [&[1][..], data].concat()
            } else {
                data.to_vec()
            };
            compare(
                oid,
                json,
                &binary,
                Native::Json(data.to_vec()),
                ParamValue::Json(data.to_vec()),
            );
        }
    }
}

#[test]
fn uuid_and_vector_use_their_own_byte_orders() {
    let uuid = [
        0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee,
        0xff,
    ];
    compare(
        PgOid::Uuid,
        "00112233-4455-6677-8899-aabbccddeeff",
        &uuid,
        Native::Uuid(uuid),
        ParamValue::Uuid(uuid),
    );
    let values = vec![0.25_f32, -1.5, 0.0];
    let mut binary = vec![0, 3, 0, 0];
    for n in &values {
        binary.extend_from_slice(&n.to_be_bytes());
    }
    compare(
        PgOid::Vector,
        "[0.25,-1.5,0]",
        &binary,
        Native::Vector(values.clone()),
        ParamValue::Vector(values),
    );
}

#[test]
fn timestamp_epochs_agree_on_whole_seconds_without_losing_pg_milliseconds() {
    for (seconds, text) in [
        (-1_i64, "1969-12-31 23:59:59+00"),
        (0, "1970-01-01 00:00:00+00"),
        (946_684_800, "2000-01-01 01:00:00+01"),
    ] {
        let ParamValue::Timestamp(native) = redwire(Native::Timestamp(seconds)) else {
            panic!("timestamp")
        };
        assert_eq!(native, seconds);
        let micros = (seconds - 946_684_800) * 1_000_000;
        for (format, bytes) in [(0, text.as_bytes()), (1, &micros.to_be_bytes()[..])] {
            assert_eq!(
                pg_param_to_param_value(1184, format, Some(bytes)).unwrap(),
                ParamValue::TimestampMs(native * 1000)
            );
        }
    }
    assert_eq!(
        pg_param_to_param_value(1184, 1, Some(&(-1i64).to_be_bytes())).unwrap(),
        ParamValue::TimestampMs(946_684_799_999)
    );
}

#[test]
fn invalid_hex_and_fixed_width_payloads_are_rejected() {
    for (oid, text) in [
        (17, "\\xaé0"),
        (17, "\\x1"),
        (2950, "aé00000000000000000000000000000"),
    ] {
        assert!(pg_param_to_param_value(oid, 0, Some(text.as_bytes())).is_err());
    }
    for (oid, width) in [
        (16, 1),
        (20, 8),
        (21, 2),
        (23, 4),
        (26, 4),
        (700, 4),
        (701, 8),
        (1082, 4),
        (1083, 8),
        (1114, 8),
        (1184, 8),
        (2950, 16),
    ] {
        for len in (0..width).chain([width + 1]) {
            assert!(
                pg_param_to_param_value(oid, 1, Some(&vec![0; len])).is_err(),
                "oid {oid} accepted {len} bytes"
            );
        }
    }
}

#[test]
fn json_parameters_have_one_representation_before_binding() {
    let raw = r#" { "😀": 1e20, "Ａ": [ { "z": 2, "\u0061": 9007199254740993 }, 1 ] } "#;
    let expected = r#"{"Ａ":[{"a":9007199254740993,"z":2},1],"😀":100000000000000000000}"#;
    for oid in [PgOid::Json, PgOid::Jsonb] {
        let mut binary = Vec::new();
        if oid == PgOid::Jsonb {
            binary.push(1);
        }
        binary.extend_from_slice(raw.as_bytes());
        compare(
            oid,
            raw,
            &binary,
            Native::Json(raw.as_bytes().to_vec()),
            ParamValue::Json(expected.as_bytes().to_vec()),
        );
    }
}

#[test]
fn ambiguous_json_parameters_fail_before_binding() {
    for bad in [
        br#"{"a":1,"\u0061":2}"#.as_slice(),
        b"\xff",
        b"1 true",
        b"\"a\nb\"",
    ] {
        assert!(param_to_request_value(Native::Json(bad.to_vec())).is_err());
        for oid in [PgOid::Json, PgOid::Jsonb] {
            let versioned = [b"\x01".as_slice(), bad].concat();
            let binary = if oid == PgOid::Jsonb { &versioned } else { bad };
            assert!(pg_param_to_param_value(oid.as_u32(), 0, Some(bad)).is_err());
            assert!(pg_param_to_param_value(oid.as_u32(), 1, Some(binary)).is_err());
        }
    }
}

#[test]
fn json_v1_indexed_keys_survive_reopen_across_transports() {
    use crate::{RedDBOptions, RedDBRuntime};
    use reddb_types::Value;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("keys.rdb");
    let open = || RedDBRuntime::with_options(RedDBOptions::persistent(&path)).unwrap();
    let db = open();
    db.execute_query("CREATE TABLE docs (id INTEGER PRIMARY KEY, body JSON, hit_count INTEGER)")
        .unwrap();
    db.execute_query("CREATE UNIQUE INDEX doc_body ON docs (body)")
        .unwrap();
    let insert = "INSERT INTO docs (id, body, hit_count) VALUES ($1, $2, 0)";
    let raw = br#"{ "z": [1,2], "\u0061": 9007199254740993 }"#;
    let canonical = br#"{"a":9007199254740993,"z":[1,2]}"#;
    let other = br#"{"a":9007199254740993,"z":[2,1]}"#;
    for (id, bytes) in [(1, raw.as_slice()), (2, other.as_slice())] {
        db.execute_query_with_params(insert, &[Value::Integer(id), Value::Json(bytes.to_vec())])
            .unwrap();
    }
    db.flush().unwrap();
    drop(db);

    let db = open();
    let by_body = "SELECT id, body FROM docs WHERE body = $1";
    let key = Value::Json(canonical.to_vec());
    let rows = db
        .execute_query_with_params(by_body, std::slice::from_ref(&key))
        .unwrap();
    assert_eq!(rows.result.records.len(), 1);
    assert_eq!(rows.result.records[0].get("id"), Some(&Value::Integer(1)));
    assert_eq!(rows.result.records[0].get("body"), Some(&key));
    assert!(db
        .execute_query_with_params(insert, &[Value::Integer(3), key])
        .is_err());
    let key = redwire(Native::Json(
        br#"{"z":[1,2],"a":9007199254740993}"#.to_vec(),
    ));
    db.execute_query_with_params(
        "UPDATE docs SET hit_count = 1 WHERE body = $1",
        &[key.into()],
    )
    .unwrap();
    db.flush().unwrap();
    drop(db);

    let db = open();
    let rows = db
        .execute_query("SELECT hit_count FROM docs ORDER BY id")
        .unwrap();
    assert_eq!(rows.result.records.len(), 2);
    assert_eq!(
        rows.result.records[0].get("hit_count"),
        Some(&Value::Integer(1))
    );
    assert_eq!(
        rows.result.records[1].get("hit_count"),
        Some(&Value::Integer(0))
    );
    let binary = [b"\x01".as_slice(), raw].concat();
    let key = pg_param_to_param_value(PgOid::Jsonb.as_u32(), 1, Some(&binary)).unwrap();
    db.execute_query_with_params("DELETE FROM docs WHERE body = $1", &[key.into()])
        .unwrap();
    db.flush().unwrap();
    drop(db);

    let db = open();
    let rows = db.execute_query("SELECT id, body FROM docs").unwrap();
    assert_eq!(rows.result.records.len(), 1);
    assert_eq!(rows.result.records[0].get("id"), Some(&Value::Integer(2)));
    assert_eq!(
        rows.result.records[0].get("body"),
        Some(&Value::Json(other.to_vec()))
    );
}
