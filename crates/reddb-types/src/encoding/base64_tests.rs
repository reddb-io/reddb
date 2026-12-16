use super::Base64::{self, *};

#[test]
fn canonical_padding_and_alphabets() {
    assert_eq!(Standard.encode([251, 255]), "+/8=");
    assert_eq!(UrlSafeNoPad.encode([251, 255]), "-_8");
    for s in [
        "A", "AA", "AA=", "A===", "====", "AA=A", "A AA", "AB==", "AAB=", "-_8=", "AAAA====",
    ] {
        assert_eq!(Standard.decode(s), None, "{s}");
    }
    for s in ["A", "AA=", "AA==", "AB", "AAB", "+/8", "-_?", "AAAAA"] {
        assert_eq!(UrlSafeNoPad.decode(s), None, "{s}");
    }
}

// Independent scalar reference. Consume a stream of bits, six at a time,
// without using the encoder's tables, word loads or tail handling.
fn reference(input: &[u8], codec: Base64) -> String {
    let alphabet = match codec {
        Standard => b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/",
        UrlSafeNoPad => b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_",
    };
    let mut output = String::new();
    let mut bits = 0u16;
    let mut count = 0;
    for &byte in input {
        bits = (bits << 8) | u16::from(byte);
        count += 8;
        while count >= 6 {
            count -= 6;
            output.push(alphabet[usize::from((bits >> count) & 63)] as char);
        }
    }
    if count != 0 {
        output.push(alphabet[usize::from((bits << (6 - count)) & 63)] as char);
    }
    if matches!(codec, Standard) {
        while !output.len().is_multiple_of(4) {
            output.push('=');
        }
    }
    output
}

fn check(input: &[u8]) {
    for codec in [Standard, UrlSafeNoPad] {
        let expected = reference(input, codec);
        assert_eq!(codec.encode(input), expected);
        assert_eq!(codec.decode(&expected).as_deref(), Some(input));
        let mut out = String::from("pré:");
        codec.append(input, &mut out);
        assert_eq!(out.strip_prefix("pré:"), Some(expected.as_str()));
    }
}

#[test]
fn rfc_4648_vectors() {
    for (n, expected) in [
        "", "Zg==", "Zm8=", "Zm9v", "Zm9vYg==", "Zm9vYmE=", "Zm9vYmFy",
    ]
    .into_iter()
    .enumerate()
    {
        let bytes = &b"foobar"[..n];
        assert_eq!(Standard.encode(bytes), expected);
        assert_eq!(UrlSafeNoPad.encode(bytes), expected.trim_end_matches('='));
        check(bytes);
    }
}

#[test]
fn every_one_and_two_byte_tail() {
    for byte in 0..=u8::MAX {
        check(&[byte]);
    }
    for pair in 0..=u16::MAX {
        check(&pair.to_be_bytes());
    }
}

#[test]
fn every_pair_index_in_each_word_position() {
    for index in 0..4096u64 {
        // Distinct consecutive indices catch swapped or repeated lanes.
        let mut word = 0;
        for offset in 0..4 {
            word = (word << 12) | ((index + offset) & 4095);
        }
        check(&((word << 16) | 0xabcd).to_be_bytes());
    }
}

#[test]
fn unaligned_inputs_and_append_block_boundaries() {
    let data: Vec<_> = (0..=255).cycle().take(65544).collect();
    for len in (0..=780).chain([4095, 4096, 4097, 65535, 65536]) {
        let start = len % 8;
        check(&data[start..start + len]);
    }
}

#[test]
fn invalid_symbols_and_noncanonical_trailing_bits() {
    for codec in [Standard, UrlSafeNoPad] {
        for byte in 0..=u8::MAX {
            let valid = byte.is_ascii_alphanumeric()
                || match codec {
                    Standard => b"+/".contains(&byte),
                    UrlSafeNoPad => b"-_".contains(&byte),
                };
            for index in 0..4 {
                let mut input = *b"AAAAAAAA";
                input[index] = byte;
                assert_eq!(codec.decode(input).is_some(), valid, "{input:?}");
            }
        }
        for sextet in 0..64u8 {
            let symbol = reference(&[sextet << 2], codec).as_bytes()[0];
            for (prefix, padding, mask) in [("A", "==", 15), ("AA", "=", 3)] {
                let mut input = prefix.as_bytes().to_vec();
                input.push(symbol);
                if matches!(codec, Standard) {
                    input.extend_from_slice(padding.as_bytes());
                }
                assert_eq!(
                    codec.decode(&input).is_some(),
                    sextet & mask == 0,
                    "{input:?}"
                );
            }
        }
    }
}

// Run the const builders at runtime too. Check every entry, including the
// invalid-byte sentinel in each lane, independently of the decoder.
#[test]
fn lookup_tables_cover_every_pair_and_input_byte() {
    for alphabet in [super::STANDARD, super::URL_SAFE] {
        let alphabet = std::hint::black_box(alphabet);
        let pairs = super::pairs(alphabet);
        for (i, pair) in pairs.into_iter().enumerate() {
            assert_eq!(pair, [alphabet[i / 64], alphabet[i % 64]]);
        }
        let lanes = super::decode_tables(alphabet);
        for (lane, table) in lanes.iter().enumerate() {
            for byte in 0..=u8::MAX {
                let index = alphabet.iter().position(|&symbol| symbol == byte);
                let expected = index.map_or(1 << 31, |i| (i as u32) << (6 * (3 - lane)));
                assert_eq!(
                    table[usize::from(byte)],
                    expected,
                    "lane {lane}, byte {byte}"
                );
            }
        }
    }
}
