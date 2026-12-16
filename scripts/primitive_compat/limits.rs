//! Boundary contracts independent of the versions in Cargo.lock.
use primitive_compat::{
    b64::Base64, hexadecimal, serde_json as json, text, utils::json::JSON_MAX_NESTING_DEPTH,
};
use std::fmt::Write;

#[test]
fn every_unicode_scalar_survives_utf16_escapes_and_utf8_json() {
    // Keep the working set small, including for the 1,048,576 surrogate pairs.
    let mut plain = String::new();
    let mut escaped = String::new();
    for page in 0..=0x10ff {
        plain.clear();
        escaped.clear();
        escaped.push('"');
        for low in 0..=255 {
            if let Some(c) = char::from_u32(page * 256 + low) {
                plain.push(c);
                for unit in c.encode_utf16(&mut [0; 2]) {
                    write!(escaped, "\\u{unit:04X}").unwrap();
                }
            }
        }
        escaped.push('"');
        let decoded = json::from_str::<String>(&escaped).unwrap();
        assert_eq!(decoded, plain, "UTF-16 page {page:x}");
        let utf8 = json::to_vec(&decoded).unwrap();
        assert_eq!(
            json::from_slice::<String>(&utf8).unwrap(),
            plain,
            "UTF-8 page {page:x}"
        );
    }
}

#[test]
fn lone_surrogates_invalid_pairs_and_truncated_multibyte_sequences_fail() {
    for unit in 0xd800..=0xdfff {
        let input = format!(r#""中\u{unit:04x}文""#);
        assert!(json::from_str::<String>(&input).is_err(), "{unit:x}");
    }
    for broken in [
        r"\uD800\uDBFF",
        r"\uDBFF\uE000",
        r"\uDC00\uD800",
        r"\uD800中",
        r"\uD800\u0字",
    ] {
        assert!(json::from_str::<String>(&format!(r#""{broken}""#)).is_err());
    }
    for token in [r"\uD840\uDC00".as_bytes(), "𠀀".as_bytes(), "汉".as_bytes()] {
        for cut in 1..token.len() {
            let input = [b"\"".as_slice(), &token[..cut], b"\""].concat();
            assert!(json::from_slice::<String>(&input).is_err(), "{input:?}");
        }
    }
    // Overlong NUL, encoded surrogate, beyond U+10FFFF, raw UTF-16LE.
    for input in [
        b"\"\xc0\x80\"".as_slice(),
        b"\"\xed\xa0\x80\"",
        b"\"\xf4\x90\x80\x80\"",
        b"\xff\xfe\x22\x00\x2d\x4e\x22\x00",
    ] {
        assert!(json::from_slice::<String>(input).is_err());
    }
}

#[test]
fn multilingual_keys_values_and_binary_buffers_preserve_exact_units() {
    let text = "中文𠮷野家👩‍💻\0e\u{301}\u{feff}\u{10ffff}";
    let document = json::from_str::<json::Value>(
        r#"{"\u4e2d\u6587":"\ud842\udfb7","𠀀":18446744073709551615}"#,
    )
    .unwrap();
    assert_eq!(document["中文"].as_str(), Some("𠮷"));
    assert_eq!(document["𠀀"].as_u64(), Some(u64::MAX));
    let bytes = document.to_string_compact().len();
    assert_eq!(document.to_string_compact_limited(bytes - 1), None);
    assert_eq!(
        document.to_string_compact_limited(bytes).unwrap(),
        document.to_string_compact()
    );

    // Binary codecs preserve either byte order without interpreting a BOM.
    for order in [u16::to_le_bytes, u16::to_be_bytes] {
        let raw = text.encode_utf16().flat_map(order).collect::<Vec<_>>();
        assert_eq!(hexadecimal::decode(hexadecimal::encode(&raw)).unwrap(), raw);
        for codec in [Base64::Standard, Base64::UrlSafeNoPad] {
            assert_eq!(codec.decode(codec.encode(&raw)).unwrap(), raw);
        }
    }
    assert_eq!(text::levenshtein("中文𠮷", "中文𠮸"), 1);
    assert_eq!(text::levenshtein("👩‍💻", ""), 3);
    assert_eq!(text::levenshtein("汉é", "汉e\u{301}"), 2);
}

#[test]
fn nesting_limit_counts_containers_not_utf8_bytes() {
    let depth = JSON_MAX_NESTING_DEPTH as usize;
    for n in [depth - 1, depth, depth + 1] {
        let input = format!("{}\"𠀀\"{}", "[".repeat(n), "]".repeat(n));
        let parsed = json::from_str::<json::Value>(&input);
        if n <= depth {
            assert_eq!(parsed.unwrap().to_string_compact(), input);
        } else {
            assert!(parsed.is_err());
        }
    }
}

#[test]
fn integer_neighbours_of_all_binary_and_decimal_boundaries() {
    fn check<T: json::JsonDecode + TryFrom<i128> + Eq + std::fmt::Debug>(input: &str, n: i128) {
        assert_eq!(
            json::from_str::<T>(input).ok(),
            T::try_from(n).ok(),
            "{} {input}",
            std::any::type_name::<T>()
        );
    }

    let powers = (0..=64)
        .map(|i| 1i128 << i)
        .chain((0..=20).map(|i| 10i128.pow(i)));
    for power in powers {
        for centre in [power, -power] {
            for value in centre - 2..=centre + 2 {
                let decimal = value.to_string();
                let parsed = json::from_str::<json::Value>(&decimal).unwrap();
                assert_eq!(parsed.to_string_compact(), decimal);
                check::<i32>(&decimal, value);
                check::<i64>(&decimal, value);
                check::<u8>(&decimal, value);
                check::<u16>(&decimal, value);
                check::<u32>(&decimal, value);
                check::<u64>(&decimal, value);
                check::<usize>(&decimal, value);
            }
        }
    }
}

#[test]
fn typed_integer_decode_never_truncates_wraps_or_saturates() {
    for value in [
        f64::NAN,
        f64::INFINITY,
        f64::NEG_INFINITY,
        f64::MAX,
        f64::MIN,
        -0.5,
        1.5,
    ] {
        assert!(json::from_value::<u64>(json::Value::Number(value)).is_err());
        assert!(json::from_value::<i64>(json::Value::Number(value)).is_err());
    }
    assert_eq!(json::from_str::<u64>("42.0").unwrap(), 42);
    assert_eq!(json::from_str::<i64>("-0.0").unwrap(), 0);
    assert!(json::from_str::<Vec<u8>>("[0,255,256]").is_err());
    assert!(json::from_str::<u64>("-1.0").is_err());
    assert!(json::from_str::<i64>("1e30").is_err());
    assert!(json::from_str::<u64>("1e30").is_err());
    assert!(json::from_str::<u64>(&"9".repeat(4096)).is_err());
}

#[test]
fn long_mixed_script_runs_cross_escaped_and_raw_boundaries() {
    let raw = "汉𠮷".repeat(16_384);
    let encoded = format!(r#""{raw}\u0000{raw}A\uD840\uDC00{raw}""#);
    // Revalidating the remaining UTF-8 per scalar scanned over 16 GiB for
    // this 336 KiB input. Allow seconds for a normally sub-millisecond parse.
    let start = std::time::Instant::now();
    let decoded = json::from_str::<String>(&encoded).unwrap();
    let elapsed = start.elapsed();
    assert_eq!(decoded, format!("{raw}\0{raw}A𠀀{raw}"));
    assert!(
        elapsed.as_secs() < 5,
        "possible quadratic UTF-8 scan: {elapsed:?}"
    );
}
