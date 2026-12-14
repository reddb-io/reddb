//! PostgreSQL's one-dimensional array wire formats.
use super::types::{pg_param_to_param_value, PgOid};
use reddb_types::Value;

const ARRAY_OIDS: &[(PgOid, u32)] = &[
    (PgOid::Bool, 1000),
    (PgOid::Int2, 1005),
    (PgOid::Int4, 1007),
    (PgOid::Text, 1009),
    (PgOid::Varchar, 1015),
    (PgOid::Int8, 1016),
    (PgOid::Float4, 1021),
    (PgOid::Float8, 1022),
    (PgOid::Uuid, 2951),
];

pub(super) fn pg_array_oid(element_oid: u32) -> Option<u32> {
    ARRAY_OIDS
        .iter()
        .find_map(|(element, array)| (element.as_u32() == element_oid).then_some(*array))
}

pub(super) fn pg_array_element_oid(array_oid: u32) -> Option<u32> {
    ARRAY_OIDS
        .iter()
        .find_map(|(element, array)| (*array == array_oid).then_some(element.as_u32()))
}

pub(super) fn is_text_array(values: &[Value]) -> bool {
    values
        .iter()
        .all(|value| matches!(value, Value::Text(_) | Value::Null))
}

/// Infer the PostgreSQL array type OID for a homogeneous `Value::Array`.
/// Preserves `TextArray` for empty and all-text/null arrays.
pub(super) fn array_oid_for_values(values: &[Value]) -> Option<PgOid> {
    if is_text_array(values) {
        return Some(PgOid::TextArray);
    }
    if values.iter().all(|v| {
        matches!(
            v,
            Value::Integer(_) | Value::BigInt(_) | Value::UnsignedInteger(_) | Value::Null
        )
    }) {
        return Some(PgOid::Int8Array);
    }
    if values
        .iter()
        .all(|v| matches!(v, Value::Boolean(_) | Value::Null))
    {
        return Some(PgOid::BoolArray);
    }
    if values
        .iter()
        .all(|v| matches!(v, Value::Float(_) | Value::Null))
    {
        return Some(PgOid::Float8Array);
    }
    if values
        .iter()
        .all(|v| matches!(v, Value::Uuid(_) | Value::Null))
    {
        return Some(PgOid::UuidArray);
    }
    None
}

/// Encode a homogeneous `Value::Array` in PostgreSQL `{elem1,elem2}` text
/// wire format (`NULL` unquoted for SQL null elements).
pub(super) fn encode_typed_array(values: &[Value]) -> Option<Vec<u8>> {
    if is_text_array(values) {
        return Some(encode_text_array(values));
    }
    let _oid = array_oid_for_values(values)?;
    let mut text = String::from("{");
    for (index, value) in values.iter().enumerate() {
        if index > 0 {
            text.push(',');
        }
        match value {
            Value::Null => text.push_str("NULL"),
            Value::Boolean(b) => text.push(if *b { 't' } else { 'f' }),
            Value::Integer(n) | Value::BigInt(n) => {
                use std::fmt::Write as _;
                let _ = write!(text, "{n}");
            }
            Value::UnsignedInteger(n) => {
                use std::fmt::Write as _;
                let _ = write!(text, "{n}");
            }
            Value::Float(f) => {
                if f.is_nan() {
                    text.push_str("NaN");
                } else if f.is_infinite() {
                    text.push_str(if f.is_sign_positive() {
                        "Infinity"
                    } else {
                        "-Infinity"
                    });
                } else {
                    use std::fmt::Write as _;
                    let _ = write!(text, "{f}");
                }
            }
            Value::Uuid(_) => {
                use std::fmt::Write as _;
                let _ = write!(text, "{value}");
            }
            _ => return None,
        }
    }
    text.push('}');
    Some(text.into_bytes())
}

pub(super) fn encode_text_array(values: &[Value]) -> Vec<u8> {
    let mut text = String::from("{");
    for (index, value) in values.iter().enumerate() {
        if index > 0 {
            text.push(',');
        }
        let Value::Text(value) = value else {
            text.push_str("NULL");
            continue;
        };
        let quote = value.is_empty()
            || value.eq_ignore_ascii_case("null")
            || value.chars().any(|character| {
                character.is_ascii_whitespace() || matches!(character, '{' | '}' | ',' | '"' | '\\')
            });
        if quote {
            text.push('"');
        }
        for character in value.chars() {
            if matches!(character, '"' | '\\') {
                text.push('\\');
            }
            text.push(character);
        }
        if quote {
            text.push('"');
        }
    }
    text.push('}');
    text.into_bytes()
}

pub(super) fn decode_array(
    element_oid: u32,
    format: i16,
    bytes: &[u8],
) -> Result<Vec<Value>, String> {
    match format {
        0 => {
            let text = std::str::from_utf8(bytes).map_err(|_| "invalid UTF-8 array parameter")?;
            decode_text_array(element_oid, text)
        }
        1 => decode_binary_array(element_oid, bytes),
        _ => Err(format!("unsupported PG parameter format code {format}")),
    }
}

fn read_i32(bytes: &mut &[u8]) -> Result<i32, String> {
    let (word, rest) = bytes
        .split_first_chunk::<4>()
        .ok_or("truncated binary array parameter")?;
    *bytes = rest;
    Ok(i32::from_be_bytes(*word))
}

fn decode_binary_array(element_oid: u32, mut bytes: &[u8]) -> Result<Vec<Value>, String> {
    let dimensions = read_i32(&mut bytes)?;
    let flags = read_i32(&mut bytes)?;
    let encoded_oid = read_i32(&mut bytes)?;
    if !matches!(flags, 0 | 1) || encoded_oid as u32 != element_oid {
        return Err("binary array parameter has invalid flags or element type".into());
    }
    if dimensions == 0 && bytes.is_empty() {
        return Ok(Vec::new());
    }
    if dimensions != 1 {
        return Err("expected a one-dimensional binary array parameter".into());
    }
    let length =
        usize::try_from(read_i32(&mut bytes)?).map_err(|_| "negative binary array length")?;
    let _lower_bound = read_i32(&mut bytes)?;
    // Every value needs a four-byte length, even when its value is NULL.
    if length > bytes.len() / 4 {
        return Err("truncated binary array elements".into());
    }
    let mut values = Vec::with_capacity(length);
    for _ in 0..length {
        let length = read_i32(&mut bytes)?;
        if length == -1 {
            values.push(Value::Null);
            continue;
        }
        let length = usize::try_from(length).map_err(|_| "invalid binary array element length")?;
        let (value, rest) = bytes
            .split_at_checked(length)
            .ok_or("truncated binary array element")?;
        values.push(pg_param_to_param_value(element_oid, 1, Some(value))?.into());
        bytes = rest;
    }
    if !bytes.is_empty() {
        return Err("trailing bytes in binary array parameter".into());
    }
    Ok(values)
}

fn decode_text_array(element_oid: u32, text: &str) -> Result<Vec<Value>, String> {
    let text = text.trim();
    let (text, declared_len) = if let Some(bounds) = text.strip_prefix('[') {
        let (bounds, body) = bounds.split_once("]=").ok_or("invalid text array bounds")?;
        let (lower, upper) = bounds.split_once(':').ok_or("invalid text array bounds")?;
        let bound = |value: &str| {
            value
                .parse::<i32>()
                .map(i64::from)
                .map_err(|_| "invalid text array bound")
        };
        let length = usize::try_from(bound(upper)? - bound(lower)? + 1)
            .map_err(|_| "invalid text array bounds")?;
        (body, Some(length))
    } else {
        (text, None)
    };
    let body = text
        .strip_prefix('{')
        .and_then(|body| body.strip_suffix('}'))
        .ok_or("expected a one-dimensional text array parameter")?;
    let mut source = body.chars().peekable();
    let mut values = Vec::new();
    if !body.trim().is_empty() {
        loop {
            while source.peek().is_some_and(|ch| ch.is_ascii_whitespace()) {
                source.next();
            }
            let quoted = source.next_if_eq(&'"').is_some();
            let mut value = String::new();
            let mut escaped = false;
            let mut present = false;
            let mut meaningful_len = 0;
            loop {
                match source.peek().copied() {
                    None if quoted => return Err("unterminated quoted array element".into()),
                    None => break,
                    Some('"') if quoted => {
                        source.next();
                        break;
                    }
                    Some(',') if !quoted => break,
                    Some('{' | '}' | '"') if !quoted => {
                        return Err("invalid unquoted array element".into());
                    }
                    Some('\\') => {
                        source.next();
                        value.push(source.next().ok_or("unterminated array escape")?);
                        meaningful_len = value.len();
                        escaped = true;
                        present = true;
                    }
                    Some(ch) => {
                        source.next();
                        value.push(ch);
                        if quoted || !ch.is_ascii_whitespace() {
                            meaningful_len = value.len();
                            present = true;
                        }
                    }
                }
            }
            if !quoted && !present {
                return Err("missing text array element".into());
            }
            value.truncate(meaningful_len);
            if !quoted && !escaped && value.eq_ignore_ascii_case("null") {
                values.push(Value::Null);
            } else {
                values
                    .push(pg_param_to_param_value(element_oid, 0, Some(value.as_bytes()))?.into());
            }
            while source.peek().is_some_and(|ch| ch.is_ascii_whitespace()) {
                source.next();
            }
            match source.next() {
                Some(',') => {}
                None => break,
                _ => return Err("expected a comma between text array elements".into()),
            }
        }
    }
    if declared_len.is_some_and(|length| length != values.len()) {
        return Err("text array bounds do not match its elements".into());
    }
    Ok(values)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn text_array_distinguishes_null_and_preserves_quoted_characters() {
        let decoded =
            decode_text_array(25, r#"[0:6]={"a,b", " x ",NULL,"NULL","",a\\b,N\ULL}"#).unwrap();
        assert_eq!(
            decoded,
            [
                Value::text("a,b"),
                Value::text(" x "),
                Value::Null,
                Value::text("NULL"),
                Value::text(""),
                Value::text(r"a\b"),
                Value::text("NULL"),
            ]
        );
        for invalid in [
            "{,}",
            "{a,}",
            "{{a}}",
            r#"{"a"x}"#,
            "[0:2]={one}",
            r#"{"a}"#,
        ] {
            assert!(decode_text_array(25, invalid).is_err(), "{invalid}");
        }
    }

    #[test]
    fn binary_array_checks_shape_length_and_element_oid() {
        let mut bytes = [1i32, 1, 25, 2, 1, 3]
            .into_iter()
            .flat_map(i32::to_be_bytes)
            .collect::<Vec<_>>();
        bytes.extend(b"a,b");
        bytes.extend((-1i32).to_be_bytes());
        assert_eq!(
            decode_binary_array(25, &bytes).unwrap(),
            [Value::text("a,b"), Value::Null]
        );
        assert!(decode_binary_array(1043, &bytes).is_err());
        assert!(decode_binary_array(25, &bytes[..bytes.len() - 1]).is_err());
        bytes.extend(b"x");
        assert!(decode_binary_array(25, &bytes).is_err());
    }
}
