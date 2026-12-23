//! JSON text that is already in the form RedDB writes needs no parsing before
//! it goes into an answer.

/// `text` itself if parsing it and writing it again
/// (`Value::write_compact_to`) gives the same bytes. `None` for any other text
/// and for every case that needs a closer look.
pub fn canonical(text: &[u8]) -> Option<&str> {
    let valid = std::str::from_utf8(text).ok()?;
    (value(text, 0, 0) == Some(text.len())).then_some(valid)
}

/// Far below the limit of the parser, which refuses deeper text.
const MAX_DEPTH: usize = 64;

/// The position after the value that begins at `at`.
fn value(text: &[u8], at: usize, depth: usize) -> Option<usize> {
    match *text.get(at)? {
        b'"' => string(text, at),
        b'{' if depth < MAX_DEPTH => object(text, at + 1, depth + 1),
        b'[' if depth < MAX_DEPTH => array(text, at + 1, depth + 1),
        b't' => word(text, at, b"true"),
        b'f' => word(text, at, b"false"),
        b'n' => word(text, at, b"null"),
        b'-' | b'0'..=b'9' => number(text, at),
        _ => None,
    }
}

fn word(text: &[u8], at: usize, word: &[u8]) -> Option<usize> {
    text[at..].starts_with(word).then_some(at + word.len())
}

fn array(text: &[u8], mut at: usize, depth: usize) -> Option<usize> {
    if *text.get(at)? == b']' {
        return Some(at + 1);
    }
    loop {
        at = value(text, at, depth)?;
        match *text.get(at)? {
            b',' => at += 1,
            b']' => return Some(at + 1),
            _ => return None,
        }
    }
}

/// The writer sorts the keys, and the parser refuses a key that comes twice.
fn object(text: &[u8], mut at: usize, depth: usize) -> Option<usize> {
    if *text.get(at)? == b'}' {
        return Some(at + 1);
    }
    let mut previous: Option<&[u8]> = None;
    loop {
        if *text.get(at)? != b'"' {
            return None;
        }
        let end = string(text, at)?;
        let key = &text[at + 1..end - 1];
        // An escaped character sorts by its value, not by its spelling.
        if key.contains(&b'\\') || previous.is_some_and(|previous| previous >= key) {
            return None;
        }
        previous = Some(key);
        if *text.get(end)? != b':' {
            return None;
        }
        at = value(text, end + 1, depth)?;
        match *text.get(at)? {
            b',' => at += 1,
            b'}' => return Some(at + 1),
            _ => return None,
        }
    }
}

fn string(text: &[u8], at: usize) -> Option<usize> {
    let mut at = at + 1;
    loop {
        match *text.get(at)? {
            b'"' => return Some(at + 1),
            b'\\' => match *text.get(at + 1)? {
                b'"' | b'\\' | b'n' | b'r' | b't' | b'b' | b'f' => at += 2,
                // The writer uses other spellings of a character.
                _ => return None,
            },
            0..=0x1f => return None,
            _ => at += 1,
        }
    }
}

/// Up to 18 digits fit in an `i64`. A decimal number with up to 15 digits
/// keeps them through an `f64`, except for zeros at its end. The parser keeps
/// a longer one as text.
fn number(text: &[u8], start: usize) -> Option<usize> {
    let digits = |mut at: usize| {
        while text.get(at).is_some_and(u8::is_ascii_digit) {
            at += 1;
        }
        at
    };
    let first = start + usize::from(text[start] == b'-');
    let point = digits(first);
    let whole = point - first;
    if whole == 0 || (whole > 1 && text[first] == b'0') {
        return None;
    }
    match text.get(point) {
        Some(b'.') => {
            let end = digits(point + 1);
            let fraction = end - point - 1;
            let exact = fraction > 0 && (whole + fraction > 15 || text[end - 1] != b'0');
            (exact && !matches!(text.get(end), Some(b'e' | b'E'))).then_some(end)
        }
        Some(b'e' | b'E') => None,
        _ => (whole <= 18 && &text[start..point] != b"-0").then_some(point),
    }
}

#[cfg(test)]
mod tests {
    use super::canonical;
    use crate::serde_json::{from_slice, Value};

    fn rewritten(text: &[u8]) -> Option<String> {
        let mut out = String::new();
        let value = from_slice::<Value>(text).ok()?;
        value.write_compact_to(&mut out).ok().map(|()| out)
    }

    /// Never accepts a text that the parser and the writer would change.
    fn check(text: &[u8]) -> bool {
        let taken = canonical(text);
        if let Some(taken) = taken {
            assert_eq!(rewritten(text).as_deref(), Some(taken));
        }
        taken.is_some()
    }

    #[test]
    fn takes_text_in_the_form_of_the_writer() {
        for text in [
            r#"{}"#,
            r#"[]"#,
            r#"null"#,
            r#"-7"#,
            r#""""#,
            r#"0.5"#,
            r#"-0.25"#,
            r#"999999999999999999"#,
            r#"0.1234567890123456"#,
            r#"1.0000000000000000"#,
            r#"{"a":[1,2.5,true,false,null],"b":{"z":[[],{}],"é":"\n\"\\"},"ü":"💩"}"#,
        ] {
            assert!(check(text.as_bytes()), "{text}");
        }
    }

    #[test]
    fn leaves_every_other_text_to_the_parser() {
        let deep = "[".repeat(200) + &"]".repeat(200);
        for text in [
            "",
            " 1",
            "1 ",
            "[1, 2]",
            "{\"a\": 1}",
            "[1,]",
            "[,1]",
            "{,}",
            "{\"a\":1,}",
            "tru",
            "-",
            "-0",
            "-0.0",
            "01",
            "1.",
            ".5",
            "1.0",
            "1.50",
            "1e3",
            "1.5e3",
            "1.5E-3",
            "NaN",
            "1234567890123456789",
            r#"{"b":1,"a":2}"#,
            r#"{"a":1,"a":2}"#,
            r#"{"\n":1}"#,
            r#"{a:1}"#,
            r#"{1:1}"#,
            r#""\/""#,
            r#""\u0041""#,
            r#""\u0001""#,
            r#""\"#,
            "\"a",
            "\"\n\"",
            "1 2",
            "{}{}",
            "[1",
            "{\"a\"",
            "{\"a\":",
            &deep,
        ] {
            assert!(!check(text.as_bytes()), "{text}");
        }
        assert!(!check(b"\"\xff\""));
        assert!(!check(b"RDOC\x03"));
    }

    /// Random texts from the pieces of JSON, most of them broken or in another
    /// form.
    #[test]
    fn agrees_with_the_parser_on_random_text() {
        const PIECES: [&str; 40] = [
            "{",
            "}",
            "[",
            "]",
            ",",
            ":",
            "\"",
            "\"a\"",
            "\"b\"",
            "\"a\":",
            "\"b\":",
            "\"c\":",
            "0",
            "1",
            "-",
            ".",
            "5",
            "00",
            "e",
            "E",
            "+",
            "1e2",
            "0.1",
            "-0",
            "123456789",
            " ",
            "\n",
            "\\",
            "\\n",
            "\\u0001",
            "\\/",
            "true",
            "false",
            "null",
            "é",
            "💩",
            "\u{1}",
            "[]",
            "{}",
            "99.990",
        ];
        let mut state = 7u64;
        let mut random = |below: usize| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state % below as u64) as usize
        };
        let mut taken = 0;
        for _ in 0..400_000 {
            let text: String = (0..1 + random(9)).map(|_| PIECES[random(40)]).collect();
            taken += usize::from(check(text.as_bytes()));
        }
        assert!(taken > 1_000, "{taken}");
        for _ in 0..200_000 {
            let digits = 1 + random(17);
            let mut text: String = (0..digits)
                .map(|_| (b'0' + random(10) as u8) as char)
                .collect();
            text.insert(random(digits + 1), '.');
            check(text.as_bytes());
            check(format!("-{text}").as_bytes());
        }
    }
}
