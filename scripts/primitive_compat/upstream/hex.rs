//! Adapted from hex 0.4.3, src/lib.rs and src/error.rs.
//! Use RedDB's concrete functions in place of FromHex and ToHex.
use primitive_compat::hexadecimal::{append, decode, decode_to_slice, encode, DecodeError};

#[test]
fn test_encode_and_append() {
    for (plain, encoded) in [
        ("kiwi", "6b697769"),
        ("kiwis", "6b69776973"),
        ("foobar", "666f6f626172"),
    ] {
        assert_eq!(encode(plain), encoded);
        let mut frame = Vec::new();
        append(plain.as_bytes(), &mut frame);
        assert_eq!(frame, encoded.as_bytes());
    }
}

#[test]
fn test_decode_to_slice() {
    let mut four = [0; 4];
    decode_to_slice(b"6b697769", &mut four).unwrap();
    assert_eq!(&four, b"kiwi");
    let mut five = [0; 5];
    decode_to_slice(b"6b69776973", &mut five).unwrap();
    assert_eq!(&five, b"kiwis");
    assert_eq!(
        decode_to_slice(b"6", &mut four),
        Err(DecodeError::OddLength)
    );
}

#[test]
fn test_from_hex_okay_str_and_bytes() {
    for encoded in ["666f6f626172", "666F6F626172"] {
        assert_eq!(decode(encoded).unwrap(), b"foobar");
        assert_eq!(decode(encoded.as_bytes()).unwrap(), b"foobar");
    }
    assert_eq!(decode("").unwrap(), b"");
}

#[test]
fn test_from_hex_array() {
    let mut buf = [0; 6];
    decode_to_slice("666f6f626172", &mut buf).unwrap();
    assert_eq!(buf, [0x66, 0x6f, 0x6f, 0x62, 0x61, 0x72]);
    assert_eq!(
        decode_to_slice("666f6f626172", &mut [0; 5]),
        Err(DecodeError::InvalidLength)
    );
}

#[test]
fn test_invalid_length() {
    for input in ["1", "666f6f6261721"] {
        assert_eq!(decode(input), Err(DecodeError::OddLength));
    }
}

#[test]
fn test_invalid_char_and_whitespace() {
    for (input, byte, index) in [("66ag", b'g', 3), ("666f 6f62617", b' ', 4)] {
        assert_eq!(
            decode(input),
            Err(DecodeError::InvalidDigit { byte, index })
        );
    }
}

#[test]
fn test_display() {
    assert_eq!(
        decode("00000\n").unwrap_err().to_string(),
        "Invalid character '\\n' at position 5"
    );
    assert_eq!(DecodeError::OddLength.to_string(), "Odd number of digits");
    assert_eq!(
        DecodeError::InvalidLength.to_string(),
        "Invalid string length"
    );
}
