//! Regression contracts for the production modules, independent of reference crates.
use primitive_compat::{
    hexadecimal::{decode, decode_to_slice, DecodeError},
    serde_json::{self as json, Value},
    text::levenshtein,
    utils::json::{parse_json, JsonValue},
};
use std::{borrow::Cow, collections::HashMap};

#[test]
fn hex_length_errors_precede_invalid_digits_and_leave_output_intact() {
    for (input, expected, message) in [
        ("!00", DecodeError::OddLength, "Odd number of digits"),
        ("!0", DecodeError::InvalidLength, "Invalid string length"),
        (
            "!00000",
            DecodeError::InvalidLength,
            "Invalid string length",
        ),
    ] {
        let mut output = [0x55, 0xaa];
        let error = decode_to_slice(input, &mut output).unwrap_err();
        assert_eq!(error, expected);
        assert_eq!(error.to_string(), message);
        assert_eq!(output, [0x55, 0xaa]);
    }
    assert_eq!(decode("!00"), Err(DecodeError::OddLength));
    let mut out = [0; 2];
    decode_to_slice("aB00", &mut out).unwrap();
    assert_eq!(out, [0xab, 0]);
    assert_eq!(decode("aB00").unwrap(), out);
    assert_eq!(decode("A0AF").unwrap(), [0xa0, 0xaf]);
    let err = DecodeError::InvalidDigit {
        byte: b'!',
        index: 2,
    };
    assert_eq!(decode("ab!0"), Err(err));
    assert_eq!(decode_to_slice("ab!0", &mut out), Err(err));
}

#[test]
fn ascii_distance_after_multibyte_prefix_is_symmetric() {
    for prefix in ["", "库𠀀", "e\u{301}"] {
        let a = format!("{prefix}kitten");
        let b = format!("{prefix}sitting");
        assert_eq!(levenshtein(&a, &b), 3);
        assert_eq!(levenshtein(&b, &a), 3);
    }
}

#[test]
fn wide_and_exponential_values_never_saturate_in_either_writer() {
    for n in [1e20, -1e20, 2f64.powi(63), -2f64.powi(63), f64::MAX] {
        let expected = format!("{n:.0}");
        assert_eq!(JsonValue::from(n).to_string(), expected);
        assert_eq!(json::to_string(&n).unwrap(), expected);
    }
    for input in ["1e20", "-1E+20"] {
        let expected = input.parse::<f64>().unwrap().to_string();
        assert_eq!(parse_json(input).unwrap().to_string(), expected);
        assert_eq!(
            json::from_str::<Value>(input).unwrap().to_string(),
            expected
        );
    }
}

#[test]
fn legacy_usize_preserves_every_digit_even_above_the_signed_range() {
    for n in [0, 1, i64::MAX as usize, usize::MAX] {
        assert_eq!(JsonValue::from(n).to_string(), n.to_string());
        assert_eq!(json::to_string(&n).unwrap(), n.to_string());
    }
}

#[test]
fn raw_control_bytes_inside_json_keys_and_values_are_rejected() {
    for byte in 0..=31u8 {
        let c = char::from(byte);
        for input in [format!("\"a{c}中\""), format!("{{\"{c}\":0}}")] {
            assert!(parse_json(&input).is_err(), "{input:?}");
        }
    }
}

#[test]
fn float_accessors_do_not_manufacture_signed_or_unsigned_limits() {
    let signed = 2f64.powi(63);
    let unsigned = 2f64.powi(64);
    for n in [
        signed,
        (-signed).next_down(),
        f64::NEG_INFINITY,
        f64::INFINITY,
        f64::NAN,
    ] {
        assert_eq!(Value::Number(n).as_i64(), None, "{n}");
    }
    for n in [unsigned, -0.5, f64::NEG_INFINITY, f64::INFINITY, f64::NAN] {
        assert_eq!(Value::Number(n).as_u64(), None, "{n}");
    }
    assert_eq!(Value::Number(-signed).as_i64(), Some(i64::MIN));
    assert_eq!(
        Value::Number(signed.next_down()).as_i64(),
        Some(i64::MAX - 1023)
    );
    assert_eq!(
        Value::Number(unsigned.next_down()).as_u64(),
        Some(u64::MAX - 2047)
    );
    assert_eq!(Value::Number(-0.0).as_u64(), Some(0));
    // Compatibility getters truncate in-range fractions. Typed decoding rejects them.
    assert_eq!(Value::Number(42.5).as_i64(), Some(42));
    assert_eq!(Value::Number(42.5).as_u64(), Some(42));
}

#[test]
fn each_string_escape_survives_keys_pretty_printing_and_every_output_limit() {
    assert_eq!(json::to_string(&"\x1f ").unwrap(), r#""\u001f ""#);
    let key = "a\"\\\n\r\t\x08\x0c\x01中";
    let mut doc = Value::Null;
    doc[key] = json::json!([key, true, false, -7i32, 1.25f32, u64::MAX, Value::Null]);
    doc["z"] = json::json!({});
    doc["zz"] = json::json!([]);
    let expected = r#"{"a\"\\\n\r\t\b\f\u0001中":["a\"\\\n\r\t\b\f\u0001中",true,false,-7,1.25,18446744073709551615,null],"z":{},"zz":[]}"#;
    assert_eq!(doc.to_string(), expected);
    for n in 0..expected.len() {
        assert_eq!(doc.to_string_compact_limited(n), None, "limit {n}");
    }
    assert_eq!(
        doc.to_string_compact_limited(expected.len()).unwrap(),
        expected
    );
    let pretty = json::to_string_pretty(&doc).unwrap();
    assert!(pretty.contains(r#"  "a\"\\\n\r\t\b\f\u0001中": ["#));
    let parsed = json::from_str::<Value>(&pretty).unwrap();
    assert_eq!(parsed.to_string(), expected);
    let values = parsed.get(key).unwrap().as_array().unwrap();
    assert_eq!(values[0].as_str(), Some(key));
    assert_eq!(values[1].as_bool(), Some(true));
    assert_eq!(values[3].as_i64(), Some(-7));
    assert_eq!(values[3].as_f64(), Some(-7.0));
    assert_eq!(values[4].as_f64(), Some(1.25));
    assert_eq!(values[5].as_i64(), None);
    assert_eq!(values[5].as_f64(), Some(u64::MAX as f64));
    assert_eq!(parsed.as_object().unwrap().len(), 3);
    assert_eq!(parsed["absent"], Value::Null);
}

#[test]
fn null_and_missing_fields_do_not_coerce_to_zero_or_empty_collections() {
    let v = Value::Null;
    assert!(v.as_str().is_none());
    assert!(v.as_bool().is_none());
    assert!(v.as_array().is_none());
    assert!(v.as_object().is_none());
    assert!(v.as_f64().is_none());
    assert!(v.as_i64().is_none());
    assert!(v.as_u64().is_none());
    assert!(v.get("missing").is_none());
    assert_eq!(v["missing"], Value::Null);
    assert!(json::from_str::<String>("null").is_err());
    assert!(json::from_str::<bool>("0").is_err());
    assert!(json::from_str::<f32>("false").is_err());
    assert!(json::from_str::<Vec<u8>>("{}").is_err());
    assert!(json::from_str::<HashMap<String, u8>>("[]").is_err());
    assert!(json::from_str::<[u8; 0]>("null").is_err());
}

#[test]
fn typed_rows_round_trip_and_reject_invalid_elements_anywhere() {
    let rows = HashMap::from([("a".to_owned(), Some([0u8, 255])), ("b".to_owned(), None)]);
    type Row = HashMap<String, Option<[u8; 2]>>;
    let encoded = json::to_vec(&rows).unwrap();
    assert_eq!(encoded, br#"{"a":[0,255],"b":null}"#);
    assert_eq!(json::from_slice::<Row>(&encoded).unwrap(), rows);
    for invalid in ["[]", "[0]", "[0,1,2]", "[0,256]", "[-1,0]", "[false,0]"] {
        let input = format!(r#"{{"a":[1,2],"b":{invalid}}}"#);
        assert!(json::from_str::<Row>(&input).is_err(), "{input}");
    }
    assert_eq!(json::from_str::<[u8; 0]>("[]").unwrap(), [0u8; 0]);
    assert_eq!(
        json::from_str::<Vec<bool>>("[true,false]").unwrap(),
        [true, false]
    );
    assert_eq!(json::from_str::<Vec<f32>>("[1,-1.5]").unwrap(), [1.0, -1.5]);
    let ids = vec![0u64, 9_007_199_254_740_993, u64::MAX];
    assert_eq!(json::to_value(&ids), json::to_value(&ids[..]));
    assert_eq!(
        json::from_value::<Vec<u64>>(json::to_value(&ids)).unwrap(),
        ids
    );
    assert_eq!(json::to_string(&&u8::MAX).unwrap(), "255");
    assert_eq!(json::to_string(&u16::MAX).unwrap(), "65535");
    assert_eq!(json::to_string(&u32::MAX).unwrap(), "4294967295");
    let text = "𠀀".to_owned();
    assert_eq!(json::to_value(&text), json::to_value(&Cow::Borrowed("𠀀")));
}

#[test]
fn legacy_objects_can_be_mutated_without_changing_adjacent_fields() {
    let mut obj = JsonValue::object(vec![
        ("key".into(), JsonValue::from("a\"\\\n\r\t\x01中")),
        (
            "array".into(),
            JsonValue::array(vec![JsonValue::from(true), JsonValue::Null]),
        ),
        ("count".into(), JsonValue::from(3i64)),
        ("ratio".into(), JsonValue::from(1.25)),
    ]);
    assert_eq!(obj.get("count").unwrap().as_i64(), Some(3));
    assert_eq!(obj.get("count").unwrap().as_f64(), Some(3.0));
    assert_eq!(obj.get("ratio").unwrap().as_f64(), Some(1.25));
    assert_eq!(obj.get("key").unwrap().as_str(), Some("a\"\\\n\r\t\x01中"));
    obj.get_mut("array")
        .unwrap()
        .as_array_mut()
        .unwrap()
        .push(false.into());
    obj.as_object_mut()
        .unwrap()
        .push(("end".into(), JsonValue::from(String::from("done"))));
    assert_eq!(obj.as_object().unwrap().len(), 5);
    let array = obj.get("array").unwrap().as_array().unwrap();
    assert_eq!(array[2].as_bool(), Some(false));
    assert!(obj.get("missing").is_none());
    assert!(obj.get_mut("missing").is_none());
    let encoded = obj.to_string();
    // Rendering sorts the output without reordering the caller's vector.
    assert_eq!(obj.as_object().unwrap()[0].0, "key");
    obj.as_object_mut().unwrap().sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(parse_json(&encoded).unwrap(), obj);
    let mut v = JsonValue::Null;
    assert!(v.as_bool().is_none());
    assert!(v.as_str().is_none());
    assert!(v.as_f64().is_none());
    assert!(v.as_i64().is_none());
    assert!(v.as_object().is_none());
    assert!(v.as_object_mut().is_none());
    assert!(v.as_array().is_none());
    assert!(v.as_array_mut().is_none());
    assert!(v.get("x").is_none());
    assert!(v.get_mut("x").is_none());
}

#[test]
fn malformed_and_truncated_documents_never_yield_partial_results() {
    for invalid in [
        "",
        " \t",
        "?",
        "tru",
        "fals",
        "nul",
        "-",
        "-.",
        "01",
        "1.",
        "1e",
        "1E+",
        "1e-",
        "[]x",
        "[1 2]",
        "[1,]",
        r#"{"k":1 "v":2}"#,
        r#"{"k" 1}"#,
        r#""\q""#,
        "\"\\",
        r#""\ud800\n""#,
        r#""\uZZZZ""#,
        r#""\u1""#,
    ] {
        assert!(parse_json(invalid).is_err(), "{invalid:?}");
    }
    let input = " \t\r\n{\"中\" : [null,true,false,[],{},\"𠀀\\/\",-2.5E+1,1e-3]}";
    for end in 0..input.len() {
        assert!(
            json::from_slice::<Value>(&input.as_bytes()[..end]).is_err(),
            "{end}"
        );
    }
    let parsed = json::from_str::<Value>(input).unwrap();
    assert_eq!(
        parsed.to_string(),
        r#"{"中":[null,true,false,[],{},"𠀀/",-25,0.001]}"#
    );
    for input in ["1e999", "-1234567890123456.0001"] {
        let parsed = parse_json(input).unwrap();
        assert_eq!(
            parsed.as_f64(),
            input.parse::<f64>().ok().filter(|n| n.is_finite())
        );
        assert_eq!(parsed.to_string(), input);
    }
}

#[test]
fn object_depth_limit_applies_to_mixed_containers_and_resets_for_siblings() {
    let depth = primitive_compat::utils::json::JSON_MAX_NESTING_DEPTH as usize;
    let prefix = r#"{"中":"#.repeat(depth - 2);
    let suffix = "}".repeat(depth - 2);
    let child = format!("{prefix}[]{suffix}");
    assert!(parse_json(&format!("[{child},{child}]")).is_ok());
    assert!(parse_json(&format!("[{prefix}{{\"k\":{{}}}}{suffix}]")).is_err());
}

#[test]
fn negative_integer_cannot_be_read_as_an_unsigned_id() {
    for n in [i64::MIN, -1, 0, 1, i64::MAX] {
        let v = json::from_str::<Value>(&n.to_string()).unwrap();
        assert_eq!(v.as_u64(), u64::try_from(n).ok());
    }
}

#[test]
fn bounded_json_cannot_return_a_partial_large_number() {
    for v in [
        Value::Integer(i64::MIN),
        Value::Number(1e20),
        Value::Number(1.25),
    ] {
        let encoded = v.to_string();
        assert!(v.to_string_compact_limited(encoded.len() - 1).is_none());
        assert_eq!(v.to_string_compact_limited(encoded.len()).unwrap(), encoded);
    }
}

#[test]
fn nonzero_decimal_underflow_does_not_silently_become_zero() {
    for input in ["1e-999", "-1.0E-400", "2e-324", "0.01e-325"] {
        assert_eq!(parse_json(input).unwrap().to_string(), input);
        assert_eq!(json::from_str::<Value>(input).unwrap().to_string(), input);
        assert!(json::from_str::<i64>(input).is_err());
    }
    for input in ["0e-999", "-0.0E-400"] {
        assert_eq!(json::from_str::<i64>(input).unwrap(), 0);
    }
}

#[test]
fn duplicate_decoded_keys_fail_before_object_lookup_or_map_conversion() {
    for input in [
        r#"{"a":1,"a":2}"#,
        r#"{"a":1,"\u0061":2}"#,
        r#"[{"𠀀":null,"\uD840\uDC00":false}]"#,
        r#"{"":0,"":0}"#,
        r#"{"a":0,"b":1,"c":2,"d":3,"e":4,"f":5,"g":6,"h":7,"i":8,"a":9}"#,
    ] {
        assert!(parse_json(input).is_err(), "{input}");
        assert!(json::from_str::<Value>(input).is_err(), "{input}");
    }
    let valid = r#"[{"é":1,"e\u0301":2,"A":3,"a":4},{"a":2}]"#;
    assert!(json::from_str::<Value>(valid).is_ok());
}

#[test]
fn scientific_integers_keep_exact_decimal_value_in_both_writers() {
    for (s, expected) in [
        ("1234567890123e7", "12345678901230000000"),
        ("1.234567890123E+19", "12345678901230000000"),
        ("0.123e20", "12300000000000000000"),
        ("-0.1e20", "-10000000000000000000"),
        ("3e-324", "3e-324"),
        ("-1234567890123e6", "-1234567890123000000"),
        ("1e23", "100000000000000000000000"),
        ("1e30", "1000000000000000000000000000000"),
    ] {
        let legacy = parse_json(s).unwrap();
        let canonical = json::from_str::<Value>(s).unwrap();
        for output in [legacy.to_string(), canonical.to_string()] {
            assert!(output == expected || output == s, "{s} became {output}");
        }
        assert_eq!(json::from_str::<u64>(s).ok(), expected.parse().ok());
        assert_eq!(json::from_str::<i64>(s).ok(), expected.parse().ok());
    }
}

#[test]
fn float_conversion_rejects_overflow_and_nonzero_underflow() {
    for s in ["1e999", "-1e999", "1e-999", "-1e-999"] {
        assert_eq!(parse_json(s).unwrap().as_f64(), None);
        assert_eq!(json::from_str::<Value>(s).unwrap().as_f64(), None);
    }
    for s in ["1e39", "-1e39", "1e-50", "-1e-50"] {
        assert!(json::from_str::<f32>(s).is_err(), "{s}");
    }
    for n in [
        f32::MAX,
        -f32::MAX,
        f32::MIN_POSITIVE,
        f32::from_bits(1),
        0.0,
    ] {
        assert_eq!(json::from_value::<f32>(json::to_value(&n)).unwrap(), n);
    }
}

#[test]
fn invalid_decimal_in_a_late_field_cannot_publish_a_partial_object() {
    let mut doc = Value::Null;
    doc["a"] = Value::Decimal("9007199254740993".into());
    doc["键\n"] = Value::Decimal("1e+".into());

    assert_eq!(doc["键\n"].as_f64(), None);
    assert_eq!(JsonValue::Decimal("1e+".into()).as_f64(), None);
    assert!(json::to_string_pretty(&doc).is_err());
    assert_eq!(doc.to_string_pretty(), "null");
    assert_eq!(doc.to_string_compact_limited(1024), None);

    doc["键\n"] = Value::Decimal("1e+2".into());
    let pretty = doc.to_string_pretty();
    assert_eq!(
        pretty,
        "{\n  \"a\": 9007199254740993,\n  \"键\\n\": 1e+2\n}"
    );
    let parsed = json::from_str::<Value>(&pretty).unwrap();
    assert_eq!(parsed["a"].as_u64(), Some(9007199254740993));
    assert_eq!(parsed["键\n"].as_f64(), Some(100.0));
}

#[test]
fn invalid_numeric_values_cannot_be_written_as_json_tokens() {
    for n in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
        assert!(json::to_string(&n).is_err());
        assert!(json::from_value::<f32>(Value::Number(n)).is_err());
        assert!(json::to_string_pretty(&vec![n]).is_err());
        assert!(Value::Number(n).to_string_compact_limited(100).is_none());
        assert_eq!(JsonValue::Number(n).to_string(), "null");
    }
    for s in [
        "", "-", "+1", "00", "1.", "1E+", "1,2", "0 ", "NaN", "null", "[]",
    ] {
        let doc = Value::Array(vec![Value::Decimal(s.into())]);
        assert!(json::to_vec(&doc).is_err(), "{s}");
        assert!(json::to_string_pretty(&doc).is_err());
        assert!(doc.to_string_compact_limited(100).is_none());
        assert_eq!(doc.to_string_compact(), "null");
        assert_eq!(doc.to_string_pretty(), "null");
        assert_eq!(JsonValue::Decimal(s.into()).to_string(), "null");
    }
    for s in [
        "0",
        "-0.0",
        "-0e-999",
        "1E+4",
        "9.999999999999999999999",
        "1e999",
    ] {
        assert_eq!(json::to_string(&Value::Decimal(s.into())).unwrap(), s);
    }
}

#[test]
fn only_the_outer_timeseries_tag_map_keeps_the_last_write() {
    let input = br#"{"host":"old","\u0068ost":"new","zone":3}"#;
    assert!(json::from_slice::<Value>(input).is_err());
    let tags = json::from_timeseries_tags_slice(input).unwrap();
    assert_eq!(tags.to_string(), r#"{"host":"new","zone":3}"#);
    for bad in [
        br#"{"host":{"a":1,"a":2}}"#.as_slice(),
        br#"{"host":[{"a":1,"a":2}]}"#,
        br#"{"host":1} {}"#,
        b"\xff",
    ] {
        assert!(json::from_timeseries_tags_slice(bad).is_err());
    }
}

#[test]
fn only_rql_literals_allow_unescaped_line_breaks() {
    use primitive_compat::utils::json::parse_rql_literal;
    let raw = "{\"tag\":1,\"tag\":2,\"v\":\"a\r\nb\"}";
    assert_eq!(
        Value::from(parse_rql_literal(raw).unwrap()).to_string(),
        r#"{"tag":2,"v":"a\r\nb"}"#
    );
    assert!(parse_json(raw).is_err());
    assert!(json::from_timeseries_tags_slice(raw.as_bytes()).is_err());
    assert!(parse_rql_literal("{\"k\":\"\0\"}").is_err());
}

#[test]
fn canonical_keys_and_escapes_are_independent_of_input_order() {
    let input =
        r#"{"😀":-0,"Ａ":"\u0008\u000C\u007F","中":[{"z":2,"a":1},3,2],"\u0061":":base64:Zm9v"}"#;
    let expected =
        "{\"a\":\":base64:Zm9v\",\"中\":[{\"a\":1,\"z\":2},3,2],\"Ａ\":\"\\b\\f\u{7f}\",\"😀\":0}";
    assert_eq!(
        json::from_str::<Value>(input).unwrap().to_string(),
        expected
    );
    assert_eq!(parse_json(input).unwrap().to_string(), expected);
}

#[test]
fn json_v1_is_idempotent_for_every_key_permutation() {
    // Seven keys, each used exactly once. Independently pin the bytes, including
    // the lexical order of numeric keys, UTF-8 vs UTF-16 and decomposed accents.
    let mut fields = [
        r#""10":-0.0"#,
        r#""2":1e20"#,
        r#""e\u0301":18446744073709551615"#,
        r#""é":9007199254740993"#,
        r#""中":"\ud842\udfb7""#,
        r#""Ａ":1.0000000000000000"#,
        r#""\ud83d\ude00":[{"z":0,"a":1},2,1]"#,
    ];
    let expected = r#"{"10":0,"2":100000000000000000000,"é":18446744073709551615,"é":9007199254740993,"中":"𠮷","Ａ":1.0000000000000000,"😀":[{"a":1,"z":0},2,1]}"#;
    assert_eq!(
        json::canonicalize_v1(expected.as_bytes()).unwrap(),
        expected.as_bytes()
    );
    fn visit(fields: &mut [&str], start: usize, expected: &str) -> usize {
        if start == fields.len() {
            let raw = format!(" {{ {} }} ", fields.join(" , "));
            let bytes = json::canonicalize_v1(raw.as_bytes()).unwrap();
            assert_eq!(
                json::canonicalize_v1_owned(raw.as_bytes().to_vec()).unwrap(),
                bytes
            );
            assert_eq!(bytes, expected.as_bytes(), "{raw}");
            assert_eq!(parse_json(&raw).unwrap().to_string(), expected, "{raw}");
            return 1;
        }
        let mut count = 0;
        for i in start..fields.len() {
            fields.swap(i, start);
            count += visit(fields, start + 1, expected);
            fields.swap(i, start);
        }
        count
    }
    assert_eq!(visit(&mut fields, 0, expected), 5040);
}

#[test]
fn json_v1_is_strict_even_for_nested_inputs() {
    for input in [
        b"\xff".as_slice(),
        br#"{"a":[{"a":1,"\u0061":2}]}"#,
        br#""\ud800""#,
        b"\"a\nb\"",
        b"true false",
        b"NaN",
        b"01",
        b"1e+",
    ] {
        assert!(json::canonicalize_v1(input).is_err(), "{input:?}");
        assert!(
            json::canonicalize_v1_owned(input.to_vec()).is_err(),
            "{input:?}"
        );
    }
    for input in [
        "1e-400",
        "5e-324",
        "1e400",
        "1.0000000000000000",
        "9007199254740993",
        r#"{"$bytes":"Zm9v"}"#,
        r#""\u0000""#,
        "[2,1]",
        "[1,2]",
    ] {
        assert_eq!(
            json::canonicalize_v1(input.as_bytes()).unwrap(),
            input.as_bytes()
        );
    }
}

#[test]
fn primitive_boundaries_keep_their_exact_units() {
    use primitive_compat::{b64::Base64, numeric};
    let mut buf = [0; 20];
    for n in [
        i64::MIN,
        -100_000_000,
        -10,
        -1,
        0,
        10,
        100,
        1000,
        10_000,
        i64::MAX,
    ] {
        assert_eq!(numeric::format_i64(&mut buf, n), n.to_string().as_bytes());
    }
    for n in [0, 9, 10, 9999, 10_000, 100_000_000, u64::MAX] {
        assert_eq!(numeric::format_u64(&mut buf, n), n.to_string().as_bytes());
    }
    for (codec, encoded, tail) in [
        (Base64::Standard, "+//vAQIDBAU=", "/w=="),
        (Base64::UrlSafeNoPad, "-__vAQIDBAU", "_w"),
    ] {
        let bytes = [251, 255, 239, 1, 2, 3, 4, 5];
        assert_eq!(codec.encode(bytes), encoded);
        assert_eq!(codec.decode(encoded).unwrap(), bytes);
        assert_eq!(codec.encode([255]), tail);
        assert_eq!(codec.decode(tail).unwrap(), [255]);
    }
    for bad in ["AB==", "AAB=", "AAAA!", "AA", "!AAA", "AA-_"] {
        assert_eq!(Base64::Standard.decode(bad), None, "{bad}");
    }
    assert_eq!(
        primitive_compat::hexadecimal::encode([0, 171, 255]),
        "00abff"
    );
    assert_eq!(levenshtein("库𠀀", ""), 2);
    assert_eq!(levenshtein("é", "e\u{301}"), 2);
    assert_eq!(levenshtein("𠀀x", "𠀁x"), 1);
}
