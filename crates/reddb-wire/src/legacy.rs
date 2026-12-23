//! Legacy RedDB binary protocol vocabulary.
//!
//! This is the pre-RedWire frame shape still used by the direct TCP
//! handlers and fast paths:
//!
//! ```text
//! [total_len: u32 LE][msg_type: u8][payload...]
//! ```
//!
//! The crate owns the byte-level contract. The conversions between the
//! engine `Value` (now in the keystone crate `reddb-io-types`, below wire)
//! and `WireValue` live here: the orphan rule pins `From`/`TryFrom` impls
//! that mention `WireValue` to this, its home crate (ADR 0052, #1061).

use std::fmt::{self, Write as _};

use reddb_types::Value;

// Message type constants.
pub const MSG_QUERY: u8 = 0x01;
pub const MSG_RESULT: u8 = 0x02;
pub const MSG_ERROR: u8 = 0x03;
pub const MSG_BULK_INSERT: u8 = 0x04;
pub const MSG_BULK_OK: u8 = 0x05;
pub const MSG_BULK_INSERT_BINARY: u8 = 0x06;
pub const MSG_QUERY_BINARY: u8 = 0x07;
pub const MSG_BULK_INSERT_PREVALIDATED: u8 = 0x08;
pub const MSG_BULK_STREAM_START: u8 = 0x09;
pub const MSG_BULK_STREAM_ROWS: u8 = 0x0A;
pub const MSG_BULK_STREAM_COMMIT: u8 = 0x0B;
pub const MSG_BULK_STREAM_ACK: u8 = 0x0C;
pub const MSG_PREPARE: u8 = 0x0D;
pub const MSG_PREPARED_OK: u8 = 0x0E;
pub const MSG_EXECUTE_PREPARED: u8 = 0x0F;
pub const MSG_DEALLOCATE: u8 = 0x10;
pub const MSG_DECLARE_CURSOR: u8 = 0x11;
pub const MSG_CURSOR_OK: u8 = 0x12;
pub const MSG_FETCH: u8 = 0x13;
pub const MSG_CURSOR_BATCH: u8 = 0x14;
pub const MSG_CLOSE_CURSOR: u8 = 0x15;

// Value type tags.
pub const VAL_NULL: u8 = 0;
pub const VAL_I64: u8 = 1;
pub const VAL_F64: u8 = 2;
pub const VAL_TEXT: u8 = 3;
pub const VAL_BOOL: u8 = 4;
pub const VAL_U64: u8 = 5;

#[derive(Debug, Clone, PartialEq)]
pub enum WireValue {
    Null,
    I64(i64),
    U64(u64),
    F64(f64),
    Text(String),
    Bool(bool),
    Bytes(Vec<u8>),
    Timestamp(u64),
}

// Conversions between the engine `Value` (keystone crate `reddb-io-types`)
// and the legacy `WireValue`. Re-homed from `reddb-server`'s
// `wire::protocol` (ADR 0052, #1061): once `Value` moved below wire, the
// orphan rule required these impls to live in `WireValue`'s home crate.
// Bodies are byte-faithful relocations; the byte contract is unchanged.

impl From<&Value> for WireValue {
    fn from(value: &Value) -> Self {
        match value {
            Value::Null => WireValue::Null,
            Value::UnsignedInteger(n) | Value::Phone(n) => WireValue::U64(*n),
            Value::PageRef(n) => WireValue::U64(u64::from(*n)),
            Value::Float(f) => WireValue::F64(*f),
            Value::Latitude(n) | Value::Longitude(n) => WireValue::F64(degrees(*n)),
            Value::Blob(bytes) => WireValue::Bytes(bytes.clone()),
            Value::Boolean(b) => WireValue::Bool(*b),
            Value::Timestamp(t) => WireValue::Timestamp(*t as u64),
            _ => match signed_integer(value) {
                Some(n) => WireValue::I64(n),
                None => {
                    let mut text = String::new();
                    write_text(&mut text, value).expect("writing to a String cannot fail");
                    WireValue::Text(text)
                }
            },
        }
    }
}

impl From<Value> for WireValue {
    fn from(value: Value) -> Self {
        match value {
            Value::Blob(bytes) => WireValue::Bytes(bytes),
            value => WireValue::from(&value),
        }
    }
}

/// The types that the JSON answer writes as a signed integer.
#[inline]
fn signed_integer(value: &Value) -> Option<i64> {
    match value {
        Value::Integer(n) | Value::BigInt(n) | Value::Duration(n) | Value::TimestampMs(n) => {
            Some(*n)
        }
        Value::Date(days) => Some(i64::from(*days)),
        Value::Time(milliseconds) => Some(i64::from(*milliseconds)),
        Value::EnumValue(index) => Some(i64::from(*index)),
        Value::Port(port) => Some(i64::from(*port)),
        _ => None,
    }
}

fn degrees(microdegrees: i32) -> f64 {
    f64::from(microdegrees) / 1_000_000.0
}

/// Write a value that has no tag of its own as text, as the JSON answer shows
/// it. Lists and objects are JSON.
///
/// Every type is named here. A new one must not compile before somebody has
/// decided whether an answer may show it.
fn write_text(out: &mut impl fmt::Write, value: &Value) -> fmt::Result {
    match value {
        Value::Secret(_) | Value::Password(_) => out.write_str("***"),
        Value::Text(text) => out.write_str(text),
        Value::Email(text)
        | Value::Url(text)
        | Value::NodeRef(text)
        | Value::EdgeRef(text)
        | Value::AssetCode(text)
        | Value::TableRef(text)
        | Value::DecimalText(text) => out.write_str(text),
        Value::Decimal(_) => out.write_str(&value.display_string()),
        Value::Cron(cron) => out.write_str(cron.as_str()),
        Value::Temperature(temperature) => write!(out, "{temperature}"),
        Value::Blob(bytes) => write_hex(out, bytes),
        Value::Uuid(bytes) => write_hex(out, bytes),
        Value::Array(_) => write_json(out, value),
        Value::Vector(numbers) => {
            out.write_char('[')?;
            for (index, number) in numbers.iter().enumerate() {
                if index > 0 {
                    out.write_char(',')?;
                }
                // Without the sign of `-0`, as in JSON.
                let number = if *number == 0.0 { 0.0 } else { *number };
                write!(out, "{}", f64::from(number))?;
            }
            out.write_char(']')
        }
        Value::Null
        | Value::Integer(_)
        | Value::UnsignedInteger(_)
        | Value::Float(_)
        | Value::Boolean(_)
        | Value::Timestamp(_)
        | Value::Duration(_)
        | Value::IpAddr(_)
        | Value::MacAddr(_)
        | Value::Json(_)
        | Value::VectorRef(..)
        | Value::RowRef(..)
        | Value::Color(_)
        | Value::Phone(_)
        | Value::Semver(_)
        | Value::Cidr(..)
        | Value::Date(_)
        | Value::Time(_)
        | Value::EnumValue(_)
        | Value::TimestampMs(_)
        | Value::Ipv4(_)
        | Value::Ipv6(_)
        | Value::Subnet(..)
        | Value::Port(_)
        | Value::Latitude(_)
        | Value::Longitude(_)
        | Value::GeoPoint(..)
        | Value::Country2(_)
        | Value::Country3(_)
        | Value::Lang2(_)
        | Value::Lang5(_)
        | Value::Currency(_)
        | Value::Money(_)
        | Value::ColorAlpha(_)
        | Value::BigInt(_)
        | Value::KeyRef(_)
        | Value::DocRef(..)
        | Value::PageRef(_) => match value.to_json() {
            reddb_types::json::Value::String(text) => out.write_str(&text),
            json => out.write_str(&json.to_string_compact()),
        },
    }
}

/// The items of a list. JSON has no number for `NaN` and the infinities.
fn write_json(out: &mut impl fmt::Write, value: &Value) -> fmt::Result {
    match value {
        Value::Array(items) => {
            out.write_char('[')?;
            for (index, item) in items.iter().enumerate() {
                if index > 0 {
                    out.write_char(',')?;
                }
                write_json(out, item)?;
            }
            out.write_char(']')
        }
        Value::Float(number) if number.is_nan() => out.write_str(r#"{"$float":"NaN"}"#),
        Value::Float(number) if number.is_infinite() => {
            let sign = if *number < 0.0 { "-" } else { "" };
            write!(out, r#"{{"$float":"{sign}Infinity"}}"#)
        }
        value => out.write_str(&value.to_json().to_string_compact()),
    }
}

fn write_hex(out: &mut impl fmt::Write, bytes: &[u8]) -> fmt::Result {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    for byte in bytes {
        out.write_char(char::from(DIGITS[usize::from(byte >> 4)]))?;
        out.write_char(char::from(DIGITS[usize::from(byte & 0x0f)]))?;
    }
    Ok(())
}

/// Counts bytes without storing them.
struct TextLength(usize);

impl fmt::Write for TextLength {
    fn write_str(&mut self, text: &str) -> fmt::Result {
        self.0 += text.len();
        Ok(())
    }
}

struct TextBytes<'a>(&'a mut Vec<u8>);

impl fmt::Write for TextBytes<'_> {
    fn write_str(&mut self, text: &str) -> fmt::Result {
        self.0.extend_from_slice(text.as_bytes());
        Ok(())
    }
}

/// A text value whose length is known only after `write` has run.
fn encode_text(buf: &mut Vec<u8>, write: impl FnOnce(&mut TextBytes<'_>) -> fmt::Result) {
    buf.push(VAL_TEXT);
    let start = buf.len() + 4;
    buf.extend_from_slice(&[0; 4]);
    write(&mut TextBytes(buf)).expect("writing to a buffer cannot fail");
    let length = (buf.len() - start) as u32;
    buf[start - 4..start].copy_from_slice(&length.to_le_bytes());
}

impl TryFrom<WireValue> for Value {
    type Error = &'static str;

    fn try_from(value: WireValue) -> Result<Self, Self::Error> {
        match value {
            WireValue::Null => Ok(Value::Null),
            WireValue::I64(n) => Ok(Value::Integer(n)),
            WireValue::U64(n) => Ok(Value::UnsignedInteger(n)),
            WireValue::F64(f) => Ok(Value::Float(f)),
            WireValue::Text(s) => Ok(Value::text(s)),
            WireValue::Bool(b) => Ok(Value::Boolean(b)),
            WireValue::Bytes(bytes) => Ok(Value::Blob(bytes)),
            WireValue::Timestamp(t) => {
                let timestamp = i64::try_from(t).map_err(|_| "timestamp exceeds i64 range")?;
                Ok(Value::Timestamp(timestamp))
            }
        }
    }
}

/// Write a legacy frame header: [total_len: u32 LE][msg_type: u8].
#[inline]
pub fn write_frame_header(buf: &mut Vec<u8>, msg_type: u8, payload_len: u32) {
    let total = payload_len + 1; // +1 for msg_type
    buf.extend_from_slice(&total.to_le_bytes());
    buf.push(msg_type);
}

pub fn build_legacy_frame(msg_type: u8, payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(5 + payload.len());
    write_frame_header(&mut out, msg_type, payload.len() as u32);
    out.extend_from_slice(payload);
    out
}

pub fn build_legacy_result_frame(payload: &[u8]) -> Vec<u8> {
    build_legacy_frame(MSG_RESULT, payload)
}

/// Encode a result payload directly into its final frame allocation. The
/// callback must append after the reserved header without modifying it.
/// Capacity is a hint, not an admission limit.
pub fn build_legacy_result_frame_with(
    payload_capacity: usize,
    encode: impl FnOnce(&mut Vec<u8>),
) -> Vec<u8> {
    let mut out = Vec::with_capacity(payload_capacity.saturating_add(5));
    write_frame_header(&mut out, MSG_RESULT, 0);
    encode(&mut out);
    assert!(
        out.len() >= 5,
        "encoder must preserve the legacy frame header"
    );
    let total = u32::try_from(out.len() - 4).expect("legacy frame length fits u32");
    out[..4].copy_from_slice(&total.to_le_bytes());
    out
}

/// Finish a result in caller-owned, already admitted capacity. The first five
/// bytes are reserved for the legacy envelope; no payload copy or growth occurs.
pub fn build_legacy_result_frame_in_place(out: &mut [u8]) -> Result<(), &'static str> {
    if out.len() < 5 {
        return Err("truncated legacy result buffer");
    }
    let total = u32::try_from(out.len() - 4).map_err(|_| "legacy result exceeds frame length")?;
    out[..4].copy_from_slice(&total.to_le_bytes());
    out[4] = MSG_RESULT;
    Ok(())
}

pub fn build_legacy_error_frame(message: &[u8]) -> Vec<u8> {
    build_legacy_frame(MSG_ERROR, message)
}

pub fn build_legacy_bulk_ok_frame(payload: &[u8]) -> Vec<u8> {
    build_legacy_frame(MSG_BULK_OK, payload)
}

pub fn build_legacy_bulk_stream_ack_frame() -> Vec<u8> {
    build_legacy_frame(MSG_BULK_STREAM_ACK, &[])
}

pub fn build_legacy_prepared_ok_frame(payload: &[u8]) -> Vec<u8> {
    build_legacy_frame(MSG_PREPARED_OK, payload)
}

pub fn build_legacy_cursor_ok_frame(payload: &[u8]) -> Vec<u8> {
    build_legacy_frame(MSG_CURSOR_OK, payload)
}

pub fn build_legacy_cursor_batch_frame(payload: &[u8]) -> Vec<u8> {
    build_legacy_frame(MSG_CURSOR_BATCH, payload)
}

#[inline]
pub fn encode_value(buf: &mut Vec<u8>, value: &WireValue) {
    match value {
        WireValue::Null => buf.push(VAL_NULL),
        // This format has no tag for bytes. JSON has none either.
        WireValue::Bytes(bytes) => encode_text(buf, |out| write_hex(out, bytes)),
        WireValue::I64(n) => {
            buf.push(VAL_I64);
            buf.extend_from_slice(&n.to_le_bytes());
        }
        WireValue::U64(n) | WireValue::Timestamp(n) => {
            buf.push(VAL_U64);
            buf.extend_from_slice(&n.to_le_bytes());
        }
        WireValue::F64(f) => {
            buf.push(VAL_F64);
            buf.extend_from_slice(&f.to_le_bytes());
        }
        WireValue::Text(s) => {
            buf.push(VAL_TEXT);
            let bytes = s.as_bytes();
            buf.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
            buf.extend_from_slice(bytes);
        }
        WireValue::Bool(b) => {
            buf.push(VAL_BOOL);
            buf.push(*b as u8);
        }
    }
}

/// Encode borrowed engine values without constructing owned WireValue text/blob
/// copies. Types without a tag of their own are written as the JSON answer shows
/// them. Installed clients refuse a tag that they don't know.
#[inline]
pub fn encode_native_value(buf: &mut Vec<u8>, value: &Value) {
    match value {
        Value::Null => buf.push(VAL_NULL),
        Value::Text(text) => {
            buf.push(VAL_TEXT);
            buf.extend_from_slice(&(text.len() as u32).to_le_bytes());
            buf.extend_from_slice(text.as_bytes());
        }
        Value::UnsignedInteger(value) | Value::Phone(value) => {
            encode_value(buf, &WireValue::U64(*value))
        }
        Value::PageRef(value) => encode_value(buf, &WireValue::U64(u64::from(*value))),
        Value::Float(value) => encode_value(buf, &WireValue::F64(*value)),
        Value::Latitude(value) | Value::Longitude(value) => {
            encode_value(buf, &WireValue::F64(degrees(*value)))
        }
        Value::Boolean(value) => encode_value(buf, &WireValue::Bool(*value)),
        Value::Timestamp(value) => encode_value(buf, &WireValue::Timestamp(*value as u64)),
        _ => match signed_integer(value) {
            Some(value) => encode_value(buf, &WireValue::I64(value)),
            None => encode_text(buf, |out| write_text(out, value)),
        },
    }
}

/// The exact length of what [`encode_native_value`] writes.
#[inline]
pub fn native_value_encoded_len(value: &Value) -> usize {
    match value {
        Value::Null => 1,
        Value::Text(text) => 5 + text.len(),
        Value::Blob(bytes) => 5 + 2 * bytes.len(),
        Value::UnsignedInteger(_)
        | Value::Phone(_)
        | Value::PageRef(_)
        | Value::Float(_)
        | Value::Latitude(_)
        | Value::Longitude(_)
        | Value::Timestamp(_) => 9,
        Value::Boolean(_) => 2,
        _ if signed_integer(value).is_some() => 9,
        _ => {
            let mut length = TextLength(5);
            write_text(&mut length, value).expect("counting cannot fail");
            length.0
        }
    }
}

#[inline]
pub fn decode_value(data: &[u8], pos: &mut usize) -> WireValue {
    try_decode_value(data, pos).unwrap_or(WireValue::Null)
}

#[inline]
pub fn try_decode_value(data: &[u8], pos: &mut usize) -> Result<WireValue, &'static str> {
    if *pos >= data.len() {
        return Err("missing value tag");
    }

    let tag = data[*pos];
    *pos += 1;

    match tag {
        VAL_NULL => Ok(WireValue::Null),
        VAL_I64 => Ok(WireValue::I64(i64::from_le_bytes(read_array::<8>(
            data,
            pos,
            "truncated i64 value",
        )?))),
        VAL_U64 => Ok(WireValue::U64(u64::from_le_bytes(read_array::<8>(
            data,
            pos,
            "truncated u64 value",
        )?))),
        VAL_F64 => Ok(WireValue::F64(f64::from_le_bytes(read_array::<8>(
            data,
            pos,
            "truncated f64 value",
        )?))),
        VAL_TEXT => {
            let len =
                u32::from_le_bytes(read_array::<4>(data, pos, "truncated text length")?) as usize;
            let bytes = read_bytes(data, pos, len, "truncated text value")?;
            let cow = std::string::String::from_utf8_lossy(bytes);
            Ok(WireValue::Text(cow.into_owned()))
        }
        VAL_BOOL => {
            let bytes = read_bytes(data, pos, 1, "truncated bool value")?;
            Ok(WireValue::Bool(bytes[0] != 0))
        }
        _ => Err("unknown value tag"),
    }
}

#[inline]
fn read_bytes<'a>(
    data: &'a [u8],
    pos: &mut usize,
    len: usize,
    err: &'static str,
) -> Result<&'a [u8], &'static str> {
    let end = pos.saturating_add(len);
    if end > data.len() {
        return Err(err);
    }
    let bytes = &data[*pos..end];
    *pos = end;
    Ok(bytes)
}

#[inline]
fn read_array<const N: usize>(
    data: &[u8],
    pos: &mut usize,
    err: &'static str,
) -> Result<[u8; N], &'static str> {
    let bytes = read_bytes(data, pos, N, err)?;
    let mut array = [0u8; N];
    array.copy_from_slice(bytes);
    Ok(array)
}

#[inline]
pub fn encode_column_name(buf: &mut Vec<u8>, name: &str) {
    let bytes = name.as_bytes();
    buf.extend_from_slice(&(bytes.len() as u16).to_le_bytes());
    buf.extend_from_slice(bytes);
}

pub fn encode_result_payload_header<'a, I>(buf: &mut Vec<u8>, columns: I, row_count: u32) -> usize
where
    I: IntoIterator<Item = &'a str>,
    I::IntoIter: ExactSizeIterator,
{
    let columns = columns.into_iter();
    buf.extend_from_slice(&(columns.len() as u16).to_le_bytes());
    for column in columns {
        encode_column_name(buf, column);
    }
    let row_count_offset = buf.len();
    buf.extend_from_slice(&row_count.to_le_bytes());
    row_count_offset
}

pub fn set_result_payload_row_count(
    buf: &mut [u8],
    row_count_offset: usize,
    row_count: u32,
) -> Result<(), &'static str> {
    let end = row_count_offset.saturating_add(4);
    if end > buf.len() {
        return Err("result payload row-count offset out of bounds");
    }
    buf[row_count_offset..end].copy_from_slice(&row_count.to_le_bytes());
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn admitted_in_place_result_matches_canonical_envelope() {
        for payload in [b"".as_slice(), b"hello", &[0, 255, 1, 2]] {
            let expected = build_legacy_result_frame(payload);
            let mut actual = vec![0; 5 + payload.len()];
            actual[5..].copy_from_slice(payload);
            build_legacy_result_frame_in_place(&mut actual).unwrap();
            assert_eq!(actual, expected);
        }
        for length in 0..5 {
            let mut truncated = vec![0; length];
            assert!(build_legacy_result_frame_in_place(&mut truncated).is_err());
        }
    }

    #[test]
    fn borrowed_native_encoding_matches_owned_conversion_and_exact_length() {
        let values = [
            Value::Null,
            Value::Integer(i64::MIN),
            Value::UnsignedInteger(u64::MAX),
            Value::Float(-1.25),
            Value::Boolean(true),
            Value::Boolean(false),
            Value::Timestamp(-1),
            Value::text(""),
            Value::text("quotes\"雪\n"),
            Value::text("x".repeat(192 * 1024)),
            Value::Blob(vec![1; 192 * 1024]),
        ];
        for value in values {
            let mut expected = Vec::new();
            encode_value(&mut expected, &WireValue::from(&value));
            let mut actual = Vec::with_capacity(native_value_encoded_len(&value));
            encode_native_value(&mut actual, &value);
            assert_eq!(actual, expected);
            assert_eq!(actual.len(), native_value_encoded_len(&value));
            assert_eq!(actual.len(), actual.capacity());
        }
    }

    /// What the JSON answer shows, as a value of this format.
    fn shown(value: &Value) -> WireValue {
        use reddb_types::json::Value as Json;
        match value.to_json() {
            Json::Null => WireValue::Null,
            Json::Bool(value) => WireValue::Bool(value),
            Json::Integer(number) => WireValue::I64(number),
            Json::Number(number) => WireValue::F64(number),
            Json::String(text) => WireValue::Text(text),
            json => {
                let tagged = |tag: &str| Some(json.get(tag)?.as_str()?.to_string());
                if let Some(number) = tagged("$int") {
                    WireValue::I64(number.parse().expect("integer"))
                } else if let Some(number) = tagged("$uint") {
                    WireValue::U64(number.parse().expect("integer"))
                } else {
                    let json = || json.to_string_compact();
                    WireValue::Text(tagged("$decimal").unwrap_or_else(json))
                }
            }
        }
    }

    /// B-658: types without a tag of their own came back as NULL.
    #[test]
    fn every_type_has_the_value_of_the_json_answer() {
        let values = [
            Value::Null,
            Value::Integer(-42),
            Value::UnsignedInteger(u64::MAX),
            Value::Float(1.5),
            Value::text("hello"),
            Value::Blob(vec![0x00, 0xff]),
            Value::Boolean(true),
            Value::Timestamp(1_700_000_000),
            Value::Duration(-500),
            Value::IpAddr(std::net::Ipv6Addr::LOCALHOST.into()),
            Value::MacAddr([0x00, 0x1a, 0x2b, 0x3c, 0x4d, 0x5e]),
            Value::Vector(vec![1.5, -2.0, 0.1, -0.0]),
            Value::Vector(vec![]),
            Value::Json(br#"{"nested": [1, 2.5], "text": "ok"}"#.to_vec()),
            Value::Json(b"\"only text\"".to_vec()),
            Value::Uuid([7; 16]),
            Value::NodeRef("node:1".into()),
            Value::EdgeRef("edge:1".into()),
            Value::VectorRef("embeddings".into(), 7),
            Value::RowRef("users".into(), 8),
            Value::Color([0x12, 0xab, 0xff]),
            Value::Email("a@b.test".into()),
            Value::Url("https://example.test".into()),
            Value::Phone(55_119_999),
            Value::Semver(1_002_003),
            Value::Cidr(0xc0a8_0100, 24),
            Value::Date(-20_000),
            Value::Time(3_723_000),
            Value::Decimal(1_234_567),
            Value::DecimalText("3.141592653589793238462643383279".into()),
            Value::EnumValue(3),
            Value::Array(vec![
                Value::text("a \"quote\""),
                Value::Null,
                Value::Array(vec![Value::BigInt(i64::MAX), Value::Float(0.5)]),
            ]),
            Value::TimestampMs(1_700_000_000_123),
            Value::Ipv4(0x7f00_0001),
            Value::Ipv6(std::net::Ipv6Addr::LOCALHOST.octets()),
            Value::Subnet(0x0a00_0000, 0xff00_0000),
            Value::Port(5432),
            Value::Latitude(12_345_678),
            Value::Longitude(-87_654_321),
            Value::GeoPoint(12_345_678, -87_654_321),
            Value::Country2(*b"BR"),
            Value::Country3(*b"BRA"),
            Value::Lang2(*b"pt"),
            Value::Lang5(*b"pt-BR"),
            Value::Currency(*b"BRL"),
            Value::AssetCode("BTC".into()),
            Value::money("BRL", 12_345, 2),
            Value::ColorAlpha([0x12, 0xab, 0xff, 0x80]),
            Value::BigInt(i64::MIN),
            Value::BigInt(8),
            Value::key_ref("settings", "theme"),
            Value::DocRef("profiles".into(), 9),
            Value::TableRef("users".into()),
            Value::PageRef(17),
            Value::Secret(b"hidden".to_vec()),
            Value::Password("hidden".into()),
            Value::Array(vec![Value::Password("hidden".into())]),
        ];
        for value in values {
            let mut bytes = Vec::new();
            encode_native_value(&mut bytes, &value);
            assert_eq!(bytes.len(), native_value_encoded_len(&value), "{value:?}");
            assert!(!bytes.windows(6).any(|part| part == b"hidden"), "{value:?}");
            let mut position = 0;
            let decoded = match try_decode_value(&bytes, &mut position).expect("decode") {
                WireValue::U64(number) if i64::try_from(number).is_ok() => {
                    WireValue::I64(number as i64)
                }
                decoded => decoded,
            };
            assert_eq!(position, bytes.len(), "{value:?}");
            assert_eq!(decoded, shown(&value), "{value:?}");

            // Cursors convert each value first.
            let mut converted = Vec::new();
            encode_value(&mut converted, &WireValue::from(&value));
            assert_eq!(converted, bytes, "{value:?}");
        }

        let mut bytes = Vec::new();
        let list = [f64::NAN, f64::INFINITY, f64::NEG_INFINITY].map(Value::Float);
        encode_native_value(&mut bytes, &Value::Array(list.to_vec()));
        assert_eq!(
            try_decode_value(&bytes, &mut 0),
            Ok(WireValue::Text(
                r#"[{"$float":"NaN"},{"$float":"Infinity"},{"$float":"-Infinity"}]"#.into()
            ))
        );
    }

    // Pins the WireValue<->Value field mapping re-homed here from
    // reddb-server's wire::protocol (ADR 0052, #1061). The conversion is a
    // byte-faithful relocation, so this round-trips every losslessly-mapped
    // variant and locks the supported tag correspondence.
    #[test]
    fn value_wirevalue_field_mapping_round_trips() {
        let cases = [
            (Value::Null, WireValue::Null),
            (Value::Integer(-7), WireValue::I64(-7)),
            (Value::UnsignedInteger(9), WireValue::U64(9)),
            (Value::Float(1.5), WireValue::F64(1.5)),
            (Value::text("hi"), WireValue::Text("hi".to_string())),
            (Value::Blob(vec![1, 2, 3]), WireValue::Bytes(vec![1, 2, 3])),
            (Value::Boolean(true), WireValue::Bool(true)),
            (Value::Timestamp(42), WireValue::Timestamp(42)),
        ];
        for (value, wire) in cases {
            // Value -> WireValue (owned and borrowed paths agree).
            assert_eq!(WireValue::from(value.clone()), wire);
            assert_eq!(WireValue::from(&value), wire);
            // WireValue -> Value round-trips back to the original.
            assert_eq!(Value::try_from(wire.clone()), Ok(value));
        }
    }

    #[test]
    fn wirevalue_timestamp_rejects_i64_overflow() {
        let overflow = WireValue::Timestamp(u64::MAX);
        assert_eq!(
            Value::try_from(overflow),
            Err("timestamp exceeds i64 range")
        );
    }

    #[test]
    fn frame_header_keeps_legacy_length_shape() {
        let mut out = Vec::new();
        write_frame_header(&mut out, MSG_RESULT, 10);
        assert_eq!(out, [11, 0, 0, 0, MSG_RESULT]);
    }

    #[test]
    fn legacy_frame_builders_wrap_payloads() {
        assert_eq!(
            build_legacy_result_frame(b"ok"),
            [3, 0, 0, 0, MSG_RESULT, b'o', b'k']
        );
        assert_eq!(
            build_legacy_error_frame(b"no"),
            [3, 0, 0, 0, MSG_ERROR, b'n', b'o']
        );
        assert_eq!(
            build_legacy_bulk_ok_frame(b"\x02\0\0\0\0\0\0\0"),
            [9, 0, 0, 0, MSG_BULK_OK, 2, 0, 0, 0, 0, 0, 0, 0]
        );
        assert_eq!(
            build_legacy_bulk_stream_ack_frame(),
            [1, 0, 0, 0, MSG_BULK_STREAM_ACK]
        );
        assert_eq!(
            build_legacy_prepared_ok_frame(b"p"),
            [2, 0, 0, 0, MSG_PREPARED_OK, b'p']
        );
        assert_eq!(
            build_legacy_cursor_ok_frame(b"c"),
            [2, 0, 0, 0, MSG_CURSOR_OK, b'c']
        );
        assert_eq!(
            build_legacy_cursor_batch_frame(b"b"),
            [2, 0, 0, 0, MSG_CURSOR_BATCH, b'b']
        );
    }

    #[test]
    fn direct_result_frame_encoder_matches_legacy_bytes_across_growth() {
        for size in [0, 1, 255, 1024, 192 * 1024] {
            let payload = vec![0x71; size];
            let frame = build_legacy_result_frame_with(8, |out| {
                out.extend_from_slice(&payload[..size / 2]);
                out.extend_from_slice(&payload[size / 2..]);
            });
            assert_eq!(frame, build_legacy_result_frame(&payload));
        }
    }

    #[test]
    fn wire_values_round_trip_legacy_tags() {
        let values = [
            WireValue::Null,
            WireValue::I64(-7),
            WireValue::U64(42),
            WireValue::F64(3.5),
            WireValue::Text("hello".to_string()),
            WireValue::Bool(true),
            WireValue::Timestamp(1234),
        ];

        let mut bytes = Vec::new();
        for value in &values {
            encode_value(&mut bytes, value);
        }

        let mut pos = 0;
        assert_eq!(try_decode_value(&bytes, &mut pos), Ok(WireValue::Null));
        assert_eq!(try_decode_value(&bytes, &mut pos), Ok(WireValue::I64(-7)));
        assert_eq!(try_decode_value(&bytes, &mut pos), Ok(WireValue::U64(42)));
        assert_eq!(try_decode_value(&bytes, &mut pos), Ok(WireValue::F64(3.5)));
        assert_eq!(
            try_decode_value(&bytes, &mut pos),
            Ok(WireValue::Text("hello".to_string()))
        );
        assert_eq!(
            try_decode_value(&bytes, &mut pos),
            Ok(WireValue::Bool(true))
        );
        assert_eq!(try_decode_value(&bytes, &mut pos), Ok(WireValue::U64(1234)));
        assert_eq!(pos, bytes.len());
    }

    #[test]
    fn result_payload_header_encodes_columns_and_row_count() {
        let mut bytes = Vec::new();
        let row_count_offset = encode_result_payload_header(&mut bytes, ["id", "name"], 3);

        assert_eq!(
            bytes,
            [
                2, 0, // ncols
                2, 0, b'i', b'd', // "id"
                4, 0, b'n', b'a', b'm', b'e', // "name"
                3, 0, 0, 0, // nrows
            ]
        );
        assert_eq!(row_count_offset, bytes.len() - 4);
        set_result_payload_row_count(&mut bytes, row_count_offset, 5).unwrap();
        assert_eq!(
            &bytes[row_count_offset..row_count_offset + 4],
            &[5, 0, 0, 0]
        );
    }
}

#[cfg(test)]
mod temperature_wire_tests {
    use super::*;

    #[test]
    fn temperature_uses_existing_text_tag_in_legacy_wire() {
        let value = Value::Temperature(
            reddb_types::Temperature::new(29_315, 2, reddb_types::TemperatureUnit::Kelvin)
                .expect("temperature"),
        );
        let expected = WireValue::Text("293.15 K".into());
        assert_eq!(WireValue::from(&value), expected);
        assert_eq!(WireValue::from(value.clone()), expected);

        let mut bytes = Vec::new();
        encode_native_value(&mut bytes, &value);
        assert_eq!(bytes.len(), native_value_encoded_len(&value));
        assert_eq!(try_decode_value(&bytes, &mut 0).expect("decode"), expected);
    }
}
