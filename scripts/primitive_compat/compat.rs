//! Run with cargo test --release --locked --manifest-path scripts/primitive_compat/Cargo.toml.
use base64::engine::general_purpose::{GeneralPurpose, STANDARD, URL_SAFE_NO_PAD};
use base64::Engine;
use primitive_compat::{b64::Base64, hexadecimal, numeric, serde_json, text};

const CODECS: [(Base64, GeneralPurpose); 2] = [
    (Base64::Standard, STANDARD),
    (Base64::UrlSafeNoPad, URL_SAFE_NO_PAD),
];

// A fixed stream makes a failing case reproducible across machines.
fn samples() -> impl Iterator<Item = u64> {
    samples_from(0x4d59_5df4_d0f3_3173)
}

fn samples_from(seed: u64) -> impl Iterator<Item = u64> {
    std::iter::successors(Some(seed), |&n| {
        Some(n.wrapping_mul(6364136223846793005).wrapping_add(1))
    })
}

#[test]
fn binary_outputs_and_reused_buffers_match_originals() {
    use std::fmt::Write;

    let bytes: Vec<u8> = samples().take(131_072).flat_map(u64::to_le_bytes).collect();
    let mut appended = String::new();
    for n in (0..=1024).chain([4095, 4096, 4097, 65535, 65536, 65537, bytes.len()]) {
        let input = &bytes[..n];
        let expected = hex::encode(input);
        assert_eq!(hexadecimal::encode(input), expected);
        let mut wire = vec![0, 255, 0];
        hexadecimal::append(input, &mut wire);
        assert_eq!(&wire[..3], &[0, 255, 0]);
        assert_eq!(&wire[3..], expected.as_bytes());
        for (codec, original) in CODECS {
            let expected = original.encode(input);
            assert!(codec.encode(input) == expected, "encoding {n} bytes");
            assert!(
                codec.decode(&expected).as_deref() == Some(input),
                "decoding {n} bytes"
            );
            appended.clear();
            write!(&mut appended, "clé-{n}:").unwrap();
            let start = appended.len();
            codec.append(input, &mut appended);
            assert!(appended[start..] == expected, "appending {n} bytes");
        }
    }
}

#[test]
fn every_three_byte_group_matches_base64_in_both_alphabets() {
    // A complete 24-bit group cannot affect its neighbours. Compare in
    // batches to keep allocations bounded and exercise the wide loop.
    let mut input = Vec::with_capacity(3 * 4096);
    for high in 0..4096u32 {
        input.clear();
        for low in 0..4096u32 {
            let word = (high << 12) | low;
            input.extend_from_slice(&word.to_be_bytes()[1..]);
        }
        for (codec, original) in CODECS {
            let expected = original.encode(&input);
            assert!(
                codec.encode(&input) == expected,
                "encode high bits {high:#x}"
            );
            assert!(
                codec.decode(&expected).as_ref() == Some(&input),
                "decode high bits {high:#x}"
            );
        }
    }
}

#[test]
fn base64_substitutions_insertions_and_truncations_match_originals() {
    for (codec, original) in CODECS {
        let check = |encoded: &[u8]| {
            assert_eq!(
                codec.decode(encoded),
                original.decode(encoded).ok(),
                "{encoded:?}"
            );
        };
        for n in 0..=24 {
            let data: Vec<_> = samples().take(n).map(|v| (v >> 32) as u8).collect();
            let mut encoded = original.encode(data).into_bytes();
            for i in 0..=encoded.len() {
                check(&encoded[..i]);
                encoded.insert(i, 0);
                for byte in 0..=255 {
                    encoded[i] = byte;
                    check(&encoded);
                }
                encoded.remove(i);
                if i < encoded.len() {
                    let saved = encoded[i];
                    for byte in 0..=255 {
                        encoded[i] = byte;
                        check(&encoded);
                    }
                    encoded[i] = saved;
                }
            }
        }
    }
}

#[test]
fn hex_errors_and_partial_writes_match_originals() {
    // Compare the error text, first bad offset and the contents of the
    // destination on success and failure, including the untouched suffix.
    for pair in 0..=u16::MAX {
        let [a, b] = pair.to_be_bytes();
        let input = [b'a', b'B', a, b, b'0', b'1'];
        assert_eq!(
            hexadecimal::decode(input).map_err(|e| e.to_string()),
            hex::decode(input).map_err(|e| e.to_string()),
            "{input:?}"
        );
        let mut actual = [0x55; 3];
        let mut expected = actual;
        assert_eq!(
            hexadecimal::decode_to_slice(input, &mut actual).map_err(|e| e.to_string()),
            hex::decode_to_slice(input, &mut expected).map_err(|e| e.to_string()),
            "{input:?}"
        );
        assert_eq!(actual, expected, "{input:?}");
    }
}

#[test]
fn decimal_outputs_match_itoa_across_widths_and_signs() {
    let mut buf = [0xa5; 20];
    let mut oracle = itoa::Buffer::new();
    for (index, bits) in samples().take(1_000_000).enumerate() {
        let n = bits >> (index % 64);
        assert_eq!(
            numeric::format_u64(&mut buf, n),
            oracle.format(n).as_bytes(),
            "{n}"
        );
        let signed = (bits as i64) >> (index % 64);
        assert_eq!(
            numeric::format_i64(&mut buf, signed),
            oracle.format(signed).as_bytes(),
            "{signed}"
        );
    }
}

#[test]
fn json_integer_bytes_and_round_trips_match_itoa() {
    let mut oracle = itoa::Buffer::new();
    for bits in samples()
        .take(100_000)
        .chain([0, 1 << 53, (1 << 53) + 1, 1 << 63, u64::MAX])
    {
        let unsigned = serde_json::to_string(&bits).unwrap();
        assert_eq!(unsigned, oracle.format(bits));
        assert_eq!(serde_json::from_str::<u64>(&unsigned).unwrap(), bits);

        let signed = bits as i64;
        let encoded = serde_json::to_string(&signed).unwrap();
        assert_eq!(encoded, oracle.format(signed));
        assert_eq!(serde_json::from_str::<i64>(&encoded).unwrap(), signed);
    }
}

#[test]
fn edit_distance_matches_strsim_across_utf8_boundaries() {
    // Long shared prefixes ending inside a UTF-8 scalar must not change
    // the edit count or make a byte offset an invalid string boundary.
    let prefix = "a".repeat(16_384);
    assert_eq!(
        text::levenshtein(&(prefix.clone() + "🍎"), &(prefix + "🍏")),
        1
    );
    let mut stream = samples();
    let alphabet = [
        '\0',
        'a',
        'z',
        'é',
        'ê',
        '\u{301}',
        '中',
        '👩',
        '\u{200d}',
        '💻',
        '\u{10ffff}',
    ];
    let mut word = || {
        let len = stream.next().unwrap() >> 59;
        (0..len)
            .map(|_| {
                let index = (stream.next().unwrap() >> 32) as usize;
                alphabet[index % alphabet.len()]
            })
            .collect::<String>()
    };
    for _ in 0..10_000 {
        let prefix = word();
        let a = prefix.clone() + &word();
        let b = prefix + &word();
        assert_eq!(
            text::levenshtein(&a, &b),
            strsim::levenshtein(&a, &b),
            "{a:?}, {b:?}"
        );
    }
}

#[test]
fn differential_mutations() {
    let seed = std::env::var("PRIMITIVE_FUZZ_SEED")
        .map(|value| value.parse::<u64>().expect("numeric seed"))
        .unwrap_or(3408);
    eprintln!("PRIMITIVE_FUZZ_SEED={seed}");
    let mut stream = samples_from(seed);
    for _ in 0..4096 {
        let bits = stream.next().unwrap();
        let mut buf = [0; 20];
        let mut oracle = itoa::Buffer::new();
        assert_eq!(
            numeric::format_u64(&mut buf, bits),
            oracle.format(bits).as_bytes()
        );
        assert_eq!(
            numeric::format_i64(&mut buf, bits as i64),
            oracle.format(bits as i64).as_bytes()
        );

        let len = (bits >> 56) as usize;
        let bytes: Vec<_> = stream.by_ref().take(len).map(|n| (n >> 56) as u8).collect();
        let mut mutate = |mut encoded: Vec<u8>| {
            let n = stream.next().unwrap();
            let i = n as usize % (encoded.len() + 1);
            encoded.splice(i..(i + 1).min(encoded.len()), [(n >> 56) as u8]);
            encoded
        };
        for (codec, original) in CODECS {
            let encoded = original.encode(&bytes);
            assert_eq!(codec.encode(&bytes), encoded);
            let damaged = mutate(encoded.into_bytes());
            assert_eq!(
                codec.decode(&damaged),
                original.decode(&damaged).ok(),
                "{damaged:?}"
            );
        }
        let encoded = hex::encode(&bytes);
        assert_eq!(hexadecimal::encode(&bytes), encoded);
        let damaged = mutate(encoded.into_bytes());
        assert_eq!(
            hexadecimal::decode(&damaged).ok(),
            hex::decode(&damaged).ok(),
            "{damaged:?}"
        );

        let (a, b) = bytes.split_at(len / 2);
        let a = String::from_utf8_lossy(a);
        let b = String::from_utf8_lossy(b);
        assert_eq!(
            text::levenshtein(&a, &b),
            strsim::levenshtein(&a, &b),
            "{a:?} {b:?}"
        );
    }
}
