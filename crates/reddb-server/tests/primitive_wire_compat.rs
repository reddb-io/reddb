//! Exercise the public protocol adapters with independently specified bytes.
//! A matching encoder and decoder bug must not make these tests pass.
use reddb_server::runtime::query_request::ParamValue;
use reddb_server::wire::postgres::types::{pg_param_to_param_value, value_to_pg_wire_bytes, PgOid};
use reddb_types::{serde_json, Value};
use reddb_wire::replication::{ReplicationPayloadError, WalStreamChunk};
use reddb_wire::topology::{
    decode_topology_from_hello_ack, encode_topology_for_hello_ack, Endpoint, Topology,
};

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
        assert!(
            pg_param_to_param_value(oid, 0, Some(&text)).is_err(),
            "digit {i}"
        );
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
    // V1 little-endian fields encoded independently with Python struct and base64.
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
