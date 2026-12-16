pub mod base64;
pub mod hex;

const HEX_DIGITS: &[u8; 16] = b"0123456789abcdef";

/// Encode bytes with the padded RFC 4648 standard base64 alphabet.
pub fn base64_encode(input: &[u8]) -> String {
    base64::Base64::Standard.encode(input)
}

/// Escape string content for insertion between JSON double quotes.
pub fn json_escape(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for character in input.chars() {
        match character {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            control if (control as u32) < 0x20 => {
                let byte = control as usize;
                out.push_str("\\u00");
                out.push(HEX_DIGITS[byte >> 4] as char);
                out.push(HEX_DIGITS[byte & 0x0f] as char);
            }
            other => out.push(other),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn base64_standard_vectors() {
        let vectors: &[(&[u8], &str)] = &[
            (b"", ""),
            (b"f", "Zg=="),
            (b"fo", "Zm8="),
            (b"foo", "Zm9v"),
            (b"foob", "Zm9vYg=="),
            (b"fooba", "Zm9vYmE="),
            (b"foobar", "Zm9vYmFy"),
            (&[0xfb, 0xff, 0xbf], "+/+/"),
        ];

        for (input, expected) in vectors {
            assert_eq!(base64_encode(input), *expected);
        }
    }

    #[test]
    fn json_escape_vectors() {
        let vectors = [
            ("", ""),
            ("plain / text", "plain / text"),
            ("\"\\\n\r\t", "\\\"\\\\\\n\\r\\t"),
            ("\0\u{0008}\u{000c}\u{001f}", "\\u0000\\u0008\\u000c\\u001f"),
            ("olá 🧪", "olá 🧪"),
        ];

        for (input, expected) in vectors {
            assert_eq!(json_escape(input), expected);
        }
    }
}
