//! Adapted from base64 0.22.1, tests/encode.rs, tests/tests.rs,
//! src/encode.rs and src/engine/tests.rs. RedDB has two fixed engines.
use primitive_compat::b64::Base64::{self, Standard, UrlSafeNoPad};

fn check_vector(codec: Base64, raw: &[u8], expected: &str) {
    assert_eq!(codec.encode(raw), expected);
    assert_eq!(codec.decode(expected).as_deref(), Some(raw));
    let mut out = String::from("中:");
    codec.append(raw, &mut out);
    assert_eq!(out.strip_prefix("中:"), Some(expected));
}

#[test]
fn encode_all_ascii() {
    let bytes: Vec<u8> = (0..=127).collect();
    let expected =
        "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8gISIjJCUmJygpKissLS4vMDEyMzQ1Njc4OTo7\
         PD0+P0BBQkNERUZHSElKS0xNTk9QUVJTVFVWV1hZWltcXV5fYGFiY2RlZmdoaWprbG1ub3BxcnN0dXZ3\
         eHl6e3x9fn8=";
    check_vector(Standard, &bytes, expected);
}

#[test]
fn encode_all_bytes() {
    let bytes: Vec<u8> = (0..=255).collect();
    let expected =
        "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8gISIjJCUmJygpKissLS4vMDEyMzQ1Njc4OTo7\
         PD0+P0BBQkNERUZHSElKS0xNTk9QUVJTVFVWV1hZWltcXV5fYGFiY2RlZmdoaWprbG1ub3BxcnN0dXZ3\
         eHl6e3x9fn+AgYKDhIWGh4iJiouMjY6PkJGSk5SVlpeYmZqbnJ2en6ChoqOkpaanqKmqq6ytrq+wsbKz\
         tLW2t7i5uru8vb6/wMHCw8TFxsfIycrLzM3Oz9DR0tPU1dbX2Nna29zd3t/g4eLj5OXm5+jp6uvs7e7v\
         8PHy8/T19vf4+fr7/P3+/w==";
    check_vector(Standard, &bytes, expected);
}

#[test]
fn encode_all_bytes_url_no_pad() {
    let bytes: Vec<u8> = (0..=255).collect();
    let expected =
        "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8gISIjJCUmJygpKissLS4vMDEyMzQ1Njc4OTo7\
         PD0-P0BBQkNERUZHSElKS0xNTk9QUVJTVFVWV1hZWltcXV5fYGFiY2RlZmdoaWprbG1ub3BxcnN0dXZ3\
         eHl6e3x9fn-AgYKDhIWGh4iJiouMjY6PkJGSk5SVlpeYmZqbnJ2en6ChoqOkpaanqKmqq6ytrq-wsbKz\
         tLW2t7i5uru8vb6_wMHCw8TFxsfIycrLzM3Oz9DR0tPU1dbX2Nna29zd3t_g4eLj5OXm5-jp6uvs7e7v\
         8PHy8_T19vf4-fr7_P3-_w";
    check_vector(UrlSafeNoPad, &bytes, expected);
}

#[test]
fn encoded_size_correct_standard_and_no_pad() {
    for (n, padded, unpadded) in [
        (0, 0, 0),
        (1, 4, 2),
        (2, 4, 3),
        (3, 4, 4),
        (4, 8, 6),
        (5, 8, 7),
        (6, 8, 8),
        (7, 12, 10),
        (8, 12, 11),
        (9, 12, 12),
        (54, 72, 72),
        (55, 76, 74),
        (56, 76, 75),
        (57, 76, 76),
        (58, 80, 78),
    ] {
        let raw = vec![0; n];
        assert_eq!(Standard.encode(&raw).len(), padded);
        assert_eq!(UrlSafeNoPad.encode(&raw).len(), unpadded);
    }
}

#[test]
fn roundtrip_decode_trailing_10_bytes() {
    for quads in 0..25 {
        let encoded = "ABCD".repeat(quads) + "EFGHIJKLZg";
        let decoded = UrlSafeNoPad.decode(&encoded).unwrap();
        assert_eq!(decoded.len(), quads * 3 + 7);
        assert_eq!(UrlSafeNoPad.encode(decoded), encoded);
    }
}

// Keep the upstream sample counts and byte ranges. Use a fixed stream
// instead of entropy so the same failing input can be replayed in CI.
fn roundtrip_random(codec: Base64, lengths: std::ops::Range<usize>, max: usize) {
    let mut state = 0x49b26d4c3f7a5d19u64;
    let mut out = String::from("中💻:");
    let prefix = out.len();
    for len in lengths {
        let rounds = (0..len).fold(4usize, |n, _| n.saturating_mul(n).min(max));
        let mut data = vec![0; len];
        for _ in 0..rounds {
            for b in &mut data {
                state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
                *b = (state >> 32) as u8;
            }
            out.truncate(prefix);
            codec.append(&data, &mut out);
            assert_eq!(&out[..prefix], "中💻:");
            assert_eq!(
                codec.decode(&out[prefix..]).as_deref(),
                Some(data.as_slice())
            );
        }
    }
}

#[test]
fn roundtrip_random_short_standard() {
    roundtrip_random(Standard, 0..40, 10_000);
}

#[test]
fn roundtrip_random_with_fast_loop_standard() {
    roundtrip_random(Standard, 40..100, 1_000);
}

#[test]
fn roundtrip_random_short_no_padding() {
    roundtrip_random(UrlSafeNoPad, 0..40, 10_000);
}

#[test]
fn roundtrip_random_no_padding() {
    roundtrip_random(UrlSafeNoPad, 40..100, 1_000);
}

#[test]
fn decode_malleability_cases() {
    // Upstream's seven cases from ePrint 2022/361, table 2.
    check_vector(Standard, b"Hello", "SGVsbG8=");
    check_vector(Standard, b"Hell", "SGVsbA==");
    for input in ["SGVsbG9=", "SGVsbG9", "SGVsbA=", "SGVsbA", "SGVsbA===="] {
        assert_eq!(Standard.decode(input), None, "{input}");
    }
}

#[test]
fn decode_detect_invalid_last_symbol() {
    for quads in 0..256 {
        let prefix = "AAAA".repeat(quads);
        for bad in [
            "/x==", "/z==", "/0==", "/9==", "/+==", "//==", "iYV=", "iYW=", "iYX=",
        ] {
            let input = format!("{prefix}{bad}");
            assert!(Standard.decode(&input).is_none(), "{input}");
        }
    }
}

#[test]
fn decode_requires_canonical_or_no_padding() {
    for quads in 0..256 {
        let prefix = "AAAA".repeat(quads);
        for (codec, good, bad) in [
            (Standard, ["/w==", "iYU=", "AAAA"], ["/w", "/w=", "iYU"]),
            (UrlSafeNoPad, ["_w", "iYU", "AAAA"], ["_w=", "_w==", "iYU="]),
        ] {
            for suffix in good {
                let input = format!("{prefix}{suffix}");
                let bytes = codec.decode(&input).unwrap();
                assert_eq!(codec.encode(bytes), input);
            }
            for suffix in bad {
                assert!(codec.decode(format!("{prefix}{suffix}")).is_none());
            }
        }
    }
}

#[test]
fn decode_invalid_trailing_bytes_and_misplaced_padding() {
    for quads in 0..256 {
        let prefix = "ABCD".repeat(quads);
        for bad in [
            "Cg==*", "Cg==\n", "AA===", "AAA==", "AAAA=", "A", "=", "A===", "AA=A", "A=AA", "=AAA",
            "A==A", "AA==AAAA", "AAA=AAAA",
        ] {
            for codec in [Standard, UrlSafeNoPad] {
                let input = format!("{prefix}{bad}");
                assert!(codec.decode(&input).is_none(), "{input}");
            }
        }
    }
}

#[test]
fn decode_invalid_byte_at_every_position() {
    let mut encoded = [b'A'; 128];
    for i in 0..encoded.len() {
        for byte in 0..=u8::MAX {
            if !byte.is_ascii_alphanumeric() && !b"+/=".contains(&byte) {
                encoded[i] = byte;
                assert!(Standard.decode(encoded).is_none(), "byte {byte} at {i}");
            }
        }
        encoded[i] = b'A';
    }
}

#[test]
fn decode_every_two_and_three_symbol_suffix() {
    // As in the original engine tests, exhaust the suffix space. Derive
    // canonicality from the bits instead of trusting either encoder.
    let alphabet = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    for quads in 0..256 {
        let mut bytes = vec![b'A'; 4 * (quads + 1)];
        let start = 4 * quads;
        for (a, &symbol) in alphabet.iter().enumerate() {
            bytes[start] = symbol;
            for (b, &symbol) in alphabet.iter().enumerate() {
                bytes[start + 1] = symbol;
                bytes[start + 2..].fill(b'=');
                let decoded = Standard.decode(&bytes);
                assert_eq!(decoded.is_some(), b & 15 == 0);
                if let Some(raw) = decoded {
                    assert_eq!(&raw[3 * quads..], &[(a << 2 | b >> 4) as u8]);
                }
                for (c, &symbol) in alphabet.iter().enumerate() {
                    bytes[start + 2] = symbol;
                    let decoded = Standard.decode(&bytes);
                    assert_eq!(decoded.is_some(), c & 3 == 0);
                    if let Some(raw) = decoded {
                        assert_eq!(
                            &raw[3 * quads..],
                            &[(a << 2 | b >> 4) as u8, (b << 4 | c >> 2) as u8]
                        );
                    }
                }
            }
        }
    }
}

#[test]
fn decode_rejects_padding_before_the_last_data_symbol() {
    // Every position up to the last data symbol for all three legal suffixes.
    for quads in 0..=256 {
        for suffix in ["AA==", "AAA=", "AAAA"] {
            let mut encoded = ("AAAA".repeat(quads) + suffix).into_bytes();
            let last = encoded.len() - suffix.matches('=').count() - 1;
            for i in 0..last {
                encoded[i] = b'=';
                assert!(
                    Standard.decode(&encoded).is_none(),
                    "padding at {i} of {last}"
                );
                encoded[i] = b'A';
            }
        }
    }
}

#[test]
fn roundtrip_long_inputs_with_nonempty_prefix_and_invalid_byte() {
    let mut out = String::new();
    let mut state = 0x83c2_0472_d78b_3291u64;
    for n in 0..10_000 {
        let mut raw = vec![0; n % 1000];
        for byte in &mut raw {
            state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
            *byte = (state >> 32) as u8;
        }
        for codec in [Standard, UrlSafeNoPad] {
            out.clear();
            let prefix = "漢".repeat((state % 64) as usize);
            out.push_str(&prefix);
            codec.append(&raw, &mut out);
            let payload = out.strip_prefix(&prefix).unwrap();
            assert_eq!(codec.decode(payload).as_deref(), Some(raw.as_slice()));
            if !raw.is_empty() {
                let mut damaged = payload.as_bytes().to_vec();
                damaged[(state as usize) % raw.len()] = 0xff;
                assert!(codec.decode(damaged).is_none());
            }
        }
    }
}
