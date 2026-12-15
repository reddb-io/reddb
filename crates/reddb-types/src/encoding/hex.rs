//! Lowercase hexadecimal for stored values, wire payloads and identifiers.
use std::fmt;

const DIGITS: &[u8; 16] = b"0123456789abcdef";
const INVALID: u8 = 0xff;
const NIBBLE: [u8; 256] = {
    let mut table = [INVALID; 256];
    let mut i = 0;
    while i < 16 {
        table[DIGITS[i] as usize] = i as u8;
        if i >= 10 {
            table[b'A' as usize + i - 10] = i as u8;
        }
        i += 1;
    }
    table
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DecodeError {
    OddLength,
    InvalidLength,
    InvalidDigit { byte: u8, index: usize },
}

impl fmt::Display for DecodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match *self {
            Self::OddLength => f.write_str("Odd number of digits"),
            Self::InvalidLength => f.write_str("Invalid string length"),
            Self::InvalidDigit { byte, index } => {
                write!(
                    f,
                    "Invalid character {:?} at position {index}",
                    char::from(byte)
                )
            }
        }
    }
}

impl std::error::Error for DecodeError {}

pub fn encode(bytes: impl AsRef<[u8]>) -> String {
    let mut out = Vec::new();
    append(bytes.as_ref(), &mut out);
    String::from_utf8(out).expect("hex digits are ASCII")
}

/// Append directly to an existing wire buffer.
pub fn append(bytes: &[u8], out: &mut Vec<u8>) {
    let start = out.len();
    out.resize(start + bytes.len() * 2, 0);
    for (&byte, pair) in bytes.iter().zip(out[start..].chunks_exact_mut(2)) {
        pair[0] = DIGITS[usize::from(byte >> 4)];
        pair[1] = DIGITS[usize::from(byte & 15)];
    }
}

pub fn decode(input: impl AsRef<[u8]>) -> Result<Vec<u8>, DecodeError> {
    let input = input.as_ref();
    if !input.len().is_multiple_of(2) {
        return Err(DecodeError::OddLength);
    }
    let mut out = vec![0; input.len() / 2];
    decode_pairs(input, &mut out)?;
    Ok(out)
}

pub fn decode_to_slice(input: impl AsRef<[u8]>, out: &mut [u8]) -> Result<(), DecodeError> {
    let input = input.as_ref();
    if !input.len().is_multiple_of(2) {
        return Err(DecodeError::OddLength);
    }
    if input.len() / 2 != out.len() {
        return Err(DecodeError::InvalidLength);
    }
    decode_pairs(input, out)
}

fn decode_pairs(input: &[u8], out: &mut [u8]) -> Result<(), DecodeError> {
    for (i, (pair, dst)) in input.chunks_exact(2).zip(out).enumerate() {
        let high = NIBBLE[usize::from(pair[0])];
        let low = NIBBLE[usize::from(pair[1])];
        if high | low == INVALID {
            let offset = usize::from(high != INVALID);
            return Err(DecodeError::InvalidDigit {
                byte: pair[offset],
                index: 2 * i + offset,
            });
        }
        *dst = (high << 4) | low;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn all_bytes_round_trip_in_either_case() {
        let bytes: Vec<_> = (0..=255).collect();
        let mut expected = String::new();
        for b in &bytes {
            use std::fmt::Write;
            write!(expected, "{b:02x}").expect("write to string");
        }
        assert_eq!(encode(&bytes), expected);
        assert_eq!(decode(&expected).unwrap(), bytes);
        assert_eq!(decode(expected.to_uppercase()).unwrap(), bytes);
        let mut out = b"prefix".to_vec();
        append(&[0, 255], &mut out);
        assert_eq!(out, b"prefix00ff");
        assert!(decode("").unwrap().is_empty());
    }

    #[test]
    fn rejects_malformed_input_and_reports_first_bad_byte() {
        assert_eq!(decode("abc"), Err(DecodeError::OddLength));
        assert_eq!(
            decode_to_slice("abcd", &mut [0]),
            Err(DecodeError::InvalidLength)
        );
        for (s, byte, index) in [("aabb?%", b'?', 4), ("a!", b'!', 1), ("00é", 0xc3, 2)] {
            assert_eq!(decode(s), Err(DecodeError::InvalidDigit { byte, index }));
        }
    }

    #[test]
    fn every_pair_matches_independent_digit_parsing() {
        for pair in 0..=u16::MAX {
            let [a, b] = pair.to_be_bytes();
            let expected = match (char::from(a).to_digit(16), char::from(b).to_digit(16)) {
                (Some(high), Some(low)) => Ok([(high * 16 + low) as u8]),
                (None, _) => Err(DecodeError::InvalidDigit { byte: a, index: 0 }),
                (_, None) => Err(DecodeError::InvalidDigit { byte: b, index: 1 }),
            };
            let mut buf = [0xff];
            assert_eq!(decode_to_slice([a, b], &mut buf).map(|()| buf), expected);
            assert_eq!(decode([a, b]), expected.map(Vec::from));
        }
    }

    #[test]
    fn output_size_and_offsets_are_checked() {
        let mut buf = [0xff; 2];
        for input in ["", "00", "001122"] {
            assert_eq!(
                decode_to_slice(input, &mut buf),
                Err(DecodeError::InvalidLength)
            );
        }
        assert_eq!(
            decode_to_slice("001", &mut buf),
            Err(DecodeError::OddLength)
        );
        assert_eq!(buf, [0xff; 2]);
        assert_eq!(
            decode_to_slice("00a!", &mut buf),
            Err(DecodeError::InvalidDigit {
                byte: b'!',
                index: 3
            })
        );
    }
}
