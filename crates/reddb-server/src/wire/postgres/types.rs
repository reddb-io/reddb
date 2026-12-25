//! PostgreSQL type OID mapping (Phase 3.1 PG parity).
//!
//! PG clients identify column types by OID (see `pg_catalog.pg_type`).
//! RedDB's `Value` enum is richer than PG's canonical set, so we collapse
//! domain-specific variants (`Email`, `Phone`, `Money`, ...) onto their
//! closest PG equivalent — TEXT, NUMERIC, etc. This keeps generic clients
//! working; clients that need the fine-grained types call the native
//! gRPC path.
//!
//! Reference: PostgreSQL source `src/include/catalog/pg_type_d.h`.

pub(super) use super::arrays::pg_array_oid;
use crate::runtime::query_request::ParamValue;
use reddb_types::coerce::trim_integer_whitespace;
use reddb_types::encoding::hex;
use reddb_types::Value;

/// A subset of PG type OIDs that cover every case we need to encode.
#[allow(dead_code)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PgOid {
    Bool = 16,
    Bytea = 17,
    Int8 = 20,
    Int2 = 21,
    Int4 = 23,
    Text = 25,
    Oid = 26,
    Json = 114,
    Float4 = 700,
    Float8 = 701,
    Unknown = 705,
    BoolArray = 1000,
    Int4Array = 1007,
    TextArray = 1009,
    Int8Array = 1016,
    Float8Array = 1022,
    Varchar = 1043,
    Date = 1082,
    Time = 1083,
    Timestamp = 1114,
    TimestampTz = 1184,
    Numeric = 1700,
    Uuid = 2950,
    UuidArray = 2951,
    Jsonb = 3802,
    /// RedDB-reserved synthetic vector OID. PostgreSQL extension OIDs are
    /// cluster-local; RedDB uses a stable high value for wire clients that
    /// want to bind vector parameters explicitly.
    Vector = 38000,
}

impl PgOid {
    pub fn as_u32(self) -> u32 {
        self as u32
    }

    pub fn from_u32(oid: u32) -> Self {
        match oid {
            16 => PgOid::Bool,
            17 => PgOid::Bytea,
            20 => PgOid::Int8,
            21 => PgOid::Int2,
            23 => PgOid::Int4,
            25 => PgOid::Text,
            26 => PgOid::Oid,
            114 => PgOid::Json,
            700 => PgOid::Float4,
            701 => PgOid::Float8,
            705 => PgOid::Unknown,
            1000 => PgOid::BoolArray,
            1007 => PgOid::Int4Array,
            1009 => PgOid::TextArray,
            1016 => PgOid::Int8Array,
            1022 => PgOid::Float8Array,
            1043 => PgOid::Varchar,
            1082 => PgOid::Date,
            1083 => PgOid::Time,
            1114 => PgOid::Timestamp,
            1184 => PgOid::TimestampTz,
            1700 => PgOid::Numeric,
            2950 => PgOid::Uuid,
            2951 => PgOid::UuidArray,
            3802 => PgOid::Jsonb,
            38000 => PgOid::Vector,
            _ => PgOid::Unknown,
        }
    }

    /// Preferred type OID for a runtime `Value`. Used by
    /// `RowDescription` to tell the client what each column is.
    pub fn from_value(value: &Value) -> Self {
        match value {
            Value::Null => PgOid::Text,
            Value::Boolean(_) => PgOid::Bool,
            Value::Integer(_) => PgOid::Int8,
            Value::UnsignedInteger(_) => PgOid::Int8,
            Value::BigInt(_) => PgOid::Int8,
            Value::Float(_) => PgOid::Float8,
            Value::Text(_) => PgOid::Text,
            Value::Array(values) => {
                super::arrays::array_oid_for_values(values).unwrap_or(PgOid::Text)
            }
            Value::Blob(_) => PgOid::Bytea,
            Value::Json(_) => PgOid::Jsonb,
            Value::Uuid(_) => PgOid::Uuid,
            Value::Date(_) => PgOid::Date,
            Value::Timestamp(_) => PgOid::TimestampTz,
            Value::TimestampMs(_) => PgOid::TimestampTz,
            Value::Vector(_) => PgOid::Vector,
            // Domain / richer types collapse to TEXT so psql can render them.
            _ => PgOid::Text,
        }
    }

    /// The one type of a column with these values. A field of documents can
    /// hold several kinds: whole numbers beside decimal ones are NUMERIC, and
    /// everything else that differs is TEXT, the form in which it is sent.
    pub(super) fn of_column<'a>(values: impl Iterator<Item = &'a Value>) -> Self {
        let number = |value: &Value| {
            matches!(
                value,
                Value::Integer(_)
                    | Value::BigInt(_)
                    | Value::UnsignedInteger(_)
                    | Value::Float(_)
                    | Value::Decimal(_)
                    | Value::DecimalText(_)
            )
        };
        let mut values = values.filter(|value| !matches!(value, Value::Null));
        let Some(first) = values.next() else {
            return PgOid::Text;
        };
        let (mut oid, numbers) = (Self::from_value(first), number(first));
        for value in values {
            if numbers != number(value) {
                return PgOid::Text;
            }
            if oid != Self::from_value(value) {
                if !numbers {
                    return PgOid::Text;
                }
                oid = PgOid::Numeric;
            }
        }
        oid
    }
}

pub fn pg_param_to_param_value(
    oid: u32,
    format_code: i16,
    bytes: Option<&[u8]>,
) -> Result<ParamValue, String> {
    let Some(bytes) = bytes else {
        return Ok(ParamValue::Null);
    };
    if let Some(element_oid) = super::arrays::pg_array_element_oid(oid) {
        return super::arrays::decode_array(element_oid, format_code, bytes).map(ParamValue::Array);
    }
    match format_code {
        0 => pg_text_param_to_value(PgOid::from_u32(oid), bytes),
        1 => pg_binary_param_to_value(PgOid::from_u32(oid), bytes),
        other => Err(format!("unsupported PG parameter format code {other}")),
    }
}

fn pg_text_param_to_value(oid: PgOid, bytes: &[u8]) -> Result<ParamValue, String> {
    let text = std::str::from_utf8(bytes).map_err(|e| format!("invalid UTF-8 parameter: {e}"))?;
    match oid {
        PgOid::Bool => match text.to_ascii_lowercase().as_str() {
            "t" | "true" | "1" | "yes" | "on" => Ok(ParamValue::Bool(true)),
            "f" | "false" | "0" | "no" | "off" => Ok(ParamValue::Bool(false)),
            _ => Err(format!("invalid bool parameter {text:?}")),
        },
        PgOid::Int2 | PgOid::Int4 | PgOid::Int8 => {
            let text = trim_integer_whitespace(text);
            let value = match oid {
                PgOid::Int2 => text.parse::<i16>().map(i64::from),
                PgOid::Int4 => text.parse::<i32>().map(i64::from),
                _ => text.parse::<i64>(),
            };
            value
                .map(ParamValue::Int64)
                .map_err(|e| format!("invalid integer parameter {text:?}: {e}"))
        }
        PgOid::Oid => {
            // PostgreSQL accepts signed 32-bit spellings of unsigned OIDs.
            let oid = text
                .parse::<u32>()
                .or_else(|_| text.parse::<i32>().map(i32::cast_unsigned))
                .map_err(|e| format!("invalid oid parameter {text:?}: {e}"))?;
            Ok(ParamValue::Int64(i64::from(oid)))
        }
        PgOid::Float4 => text
            .parse::<f32>()
            .map(|value| ParamValue::Float64(f64::from(value)))
            .map_err(|e| format!("invalid float parameter {text:?}: {e}")),
        PgOid::Float8 | PgOid::Numeric => text
            .parse::<f64>()
            .map(ParamValue::Float64)
            .map_err(|e| format!("invalid float parameter {text:?}: {e}")),
        PgOid::Bytea => parse_bytea_text(text).map(ParamValue::Bytes),
        PgOid::Json | PgOid::Jsonb => ParamValue::from_json_bytes(bytes),
        PgOid::Timestamp | PgOid::TimestampTz => {
            if let Ok(seconds) = text.parse::<i64>() {
                return Ok(ParamValue::Timestamp(seconds));
            }
            let parts = jiff::fmt::temporal::Pieces::parse(text)
                .map_err(|_| format!("invalid or unsupported timestamp {text:?}"))?;
            if parts.time_zone_annotation().is_some() {
                return Err("timestamp requires a numeric offset or UTC".to_string());
            }
            let offset = if oid == PgOid::TimestampTz {
                parts.to_numeric_offset().unwrap_or(jiff::tz::Offset::UTC)
            } else {
                jiff::tz::Offset::UTC
            };
            let civil = parts
                .date()
                .to_datetime(parts.time().unwrap_or(jiff::civil::Time::MIN));
            let instant = offset.to_timestamp(civil).map_err(|e| e.to_string())?;
            Ok(ParamValue::TimestampMs(instant.as_millisecond()))
        }
        PgOid::Uuid => parse_uuid_text(text).map(ParamValue::Uuid),
        PgOid::Vector => parse_vector_text(text).map(ParamValue::Vector),
        PgOid::BoolArray => {
            super::arrays::decode_array(PgOid::Bool.as_u32(), 0, bytes).map(ParamValue::Array)
        }
        PgOid::Int4Array => {
            super::arrays::decode_array(PgOid::Int4.as_u32(), 0, bytes).map(ParamValue::Array)
        }
        PgOid::Int8Array => {
            super::arrays::decode_array(PgOid::Int8.as_u32(), 0, bytes).map(ParamValue::Array)
        }
        PgOid::Float8Array => {
            super::arrays::decode_array(PgOid::Float8.as_u32(), 0, bytes).map(ParamValue::Array)
        }
        PgOid::UuidArray => {
            super::arrays::decode_array(PgOid::Uuid.as_u32(), 0, bytes).map(ParamValue::Array)
        }
        PgOid::TextArray => {
            super::arrays::decode_array(PgOid::Text.as_u32(), 0, bytes).map(ParamValue::Array)
        }
        PgOid::Text | PgOid::Varchar | PgOid::Unknown | PgOid::Date | PgOid::Time => {
            Ok(ParamValue::Text(text.to_string()))
        }
    }
}

fn pg_binary_param_to_value(oid: PgOid, bytes: &[u8]) -> Result<ParamValue, String> {
    match oid {
        PgOid::Bool if bytes.len() == 1 => Ok(ParamValue::Bool(bytes[0] != 0)),
        PgOid::Int2 if bytes.len() == 2 => {
            Ok(ParamValue::Int64(
                i16::from_be_bytes([bytes[0], bytes[1]]) as i64
            ))
        }
        PgOid::Oid if bytes.len() == 4 => Ok(ParamValue::Int64(i64::from(u32::from_be_bytes([
            bytes[0], bytes[1], bytes[2], bytes[3],
        ])))),
        PgOid::Int4 if bytes.len() == 4 => {
            Ok(ParamValue::Int64(
                i32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]) as i64,
            ))
        }
        PgOid::Int8 if bytes.len() == 8 => Ok(ParamValue::Int64(i64::from_be_bytes([
            bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
        ]))),
        PgOid::Float4 if bytes.len() == 4 => {
            Ok(ParamValue::Float64(
                f32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]) as f64,
            ))
        }
        PgOid::Float8 if bytes.len() == 8 => Ok(ParamValue::Float64(f64::from_be_bytes([
            bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
        ]))),
        PgOid::Text | PgOid::Varchar => std::str::from_utf8(bytes)
            .map(|text| ParamValue::Text(text.to_owned()))
            .map_err(|_| "invalid UTF-8 binary text parameter".to_string()),
        PgOid::Bytea => Ok(ParamValue::Bytes(bytes.to_vec())),
        PgOid::Json => ParamValue::from_json_bytes(bytes),
        PgOid::Jsonb => match bytes.split_first() {
            // PostgreSQL binary JSONB wire format prefixes a 0x01 version byte.
            Some((&1, payload)) => ParamValue::from_json_bytes(payload),
            Some((version, _)) => Err(format!("unsupported binary jsonb version {version}")),
            None => Err("empty binary jsonb parameter".to_string()),
        },
        PgOid::Date if bytes.len() == 4 => {
            let days_since_2000 = i32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]);
            if matches!(days_since_2000, i32::MIN | i32::MAX) {
                return Err("infinite dates are unsupported".to_string());
            }
            let unix_days = days_since_2000
                .checked_add(10_957)
                .ok_or_else(|| "date parameter overflow".to_string())?;
            Ok(ParamValue::Text(Value::Date(unix_days).display_string()))
        }
        PgOid::Time if bytes.len() == 8 => {
            let micros = i64::from_be_bytes([
                bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
            ]);
            if !(0..86_400_000_000).contains(&micros) {
                return Err("time parameter out of range".to_string());
            }
            let ms = (micros / 1000) as u32;
            Ok(ParamValue::Text(Value::Time(ms).display_string()))
        }
        PgOid::Uuid if bytes.len() == 16 => {
            let mut out = [0u8; 16];
            out.copy_from_slice(bytes);
            Ok(ParamValue::Uuid(out))
        }
        PgOid::Timestamp | PgOid::TimestampTz if bytes.len() == 8 => {
            let micros = i64::from_be_bytes(bytes.try_into().expect("timestamp length checked"));
            if matches!(micros, i64::MIN | i64::MAX) {
                return Err("infinite timestamps are unsupported".to_string());
            }
            // PostgreSQL counts microseconds from 2000. RedDB stores milliseconds from 1970.
            Ok(ParamValue::TimestampMs(
                946_684_800_000 + micros.div_euclid(1000),
            ))
        }
        PgOid::Vector => parse_vector_binary(bytes).map(ParamValue::Vector),
        _ => Err(format!(
            "unsupported binary parameter for OID {} with {} bytes",
            oid.as_u32(),
            bytes.len()
        )),
    }
}

fn parse_bytea_text(text: &str) -> Result<Vec<u8>, String> {
    let Some(hex) = text.strip_prefix("\\x") else {
        return Ok(text.as_bytes().to_vec());
    };
    if hex.len() % 2 != 0 {
        return Err("invalid bytea hex length".to_string());
    }
    hex::decode(hex).map_err(|e| format!("invalid bytea hex: {e}"))
}

fn parse_vector_text(text: &str) -> Result<Vec<f32>, String> {
    let parsed: crate::json::Value =
        crate::json::from_str(text).map_err(|e| format!("invalid vector parameter: {e}"))?;
    let crate::json::Value::Array(items) = parsed else {
        return Err("invalid vector parameter: expected JSON number array".to_string());
    };
    items
        .iter()
        .map(|item| {
            item.as_f64().map(|value| value as f32).ok_or_else(|| {
                "invalid vector parameter: array must contain only numbers".to_string()
            })
        })
        .collect()
}

fn parse_vector_binary(bytes: &[u8]) -> Result<Vec<f32>, String> {
    if bytes.len() < 4 {
        return Err("invalid binary vector parameter: payload too short".to_string());
    }
    let dims = i16::from_be_bytes([bytes[0], bytes[1]]);
    if dims < 0 {
        return Err("invalid binary vector parameter: negative dimension".to_string());
    }
    let dims = dims as usize;
    let expected = 4 + dims * 4;
    if bytes.len() != expected {
        return Err(format!(
            "invalid binary vector parameter: expected {expected} bytes, got {}",
            bytes.len()
        ));
    }
    (0..dims)
        .map(|idx| {
            let off = 4 + idx * 4;
            Ok(f32::from_be_bytes([
                bytes[off],
                bytes[off + 1],
                bytes[off + 2],
                bytes[off + 3],
            ]))
        })
        .collect()
}

fn parse_uuid_text(text: &str) -> Result<[u8; 16], String> {
    let compact = text.replace('-', "");
    if compact.len() != 32 {
        return Err(format!("invalid uuid parameter {text:?}"));
    }
    let mut out = [0u8; 16];
    hex::decode_to_slice(compact, &mut out)
        .map_err(|e| format!("invalid uuid parameter {text:?}: {e}"))?;
    Ok(out)
}

/// Encode a `Value` as the UTF-8 text representation PG's text mode expects.
///
/// Returns `None` for `Value::Null` (the caller emits a `-1` length).
pub fn value_to_pg_wire_bytes(value: &Value) -> Option<Vec<u8>> {
    let mut out = Vec::new();
    append_text(&mut out, value)?;
    Some(out)
}

/// Append directly to a DataRow. A NULL leaves the output unchanged.
pub(super) fn append_text(out: &mut Vec<u8>, value: &Value) -> Option<()> {
    use std::io::Write;
    match value {
        Value::Null => return None,
        Value::Boolean(b) => out.push(if *b { b't' } else { b'f' }),
        Value::Integer(n) | Value::BigInt(n) => {
            out.extend_from_slice(reddb_types::numeric::format_i64(&mut [0; 20], *n))
        }
        Value::UnsignedInteger(n) => {
            out.extend_from_slice(reddb_types::numeric::format_u64(&mut [0; 20], *n))
        }
        Value::Float(f) if f.is_infinite() => {
            if f.is_sign_negative() {
                out.push(b'-');
            }
            out.extend_from_slice(b"Infinity");
        }
        Value::Float(f) => write!(out, "{f}").expect("write to Vec"),
        Value::Text(s) => out.extend_from_slice(s.as_bytes()),
        Value::Array(values) => match super::arrays::encode_typed_array(values) {
            Some(encoded) => out.extend_from_slice(&encoded),
            None => write!(out, "{value}").expect("write to Vec"),
        },
        Value::Vector(floats) => {
            out.push(b'[');
            for (i, f) in floats.iter().enumerate() {
                if i > 0 {
                    out.push(b',');
                }
                write!(out, "{f}").expect("write to Vec");
            }
            out.push(b']');
        }
        Value::Blob(b) => {
            // PG bytea text format: `\xHEX...`. Two chars per byte.
            out.extend_from_slice(b"\\x");
            hex::append(b, out);
        }
        Value::Json(bytes) => out.extend_from_slice(bytes),
        Value::Timestamp(_) | Value::TimestampMs(_) => {
            out.extend_from_slice(reddb_types::coerce::sql_timestamp_text(value)?.as_bytes())
        }
        // Other values use their RedDB display representation.
        other => write!(out, "{other}").expect("write to Vec"),
    }
    Some(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn timestamps_preserve_milliseconds_and_use_postgres_text() {
        let binary = (-1_i64).to_be_bytes();
        let oid = PgOid::TimestampTz.as_u32();
        let from_wire = pg_param_to_param_value(oid, 1, Some(&binary)).unwrap();
        assert_eq!(from_wire, ParamValue::TimestampMs(946_684_799_999));
        assert_eq!(
            pg_param_to_param_value(oid, 0, Some(b"2000-01-01 00:59:59.999+01")).unwrap(),
            from_wire
        );
        assert_eq!(
            pg_param_to_param_value(
                PgOid::Timestamp.as_u32(),
                0,
                Some(b"2000-01-01 00:00:00+01")
            )
            .unwrap(),
            ParamValue::TimestampMs(946_684_800_000)
        );
        assert_eq!(
            value_to_pg_wire_bytes(&Value::TimestampMs(-1)).as_deref(),
            Some(b"1969-12-31 23:59:59.999+00".as_slice())
        );
        assert!(pg_param_to_param_value(oid, 1, Some(&i64::MAX.to_be_bytes())).is_err());
    }

    #[test]
    fn pg_text_params_decode_common_oids() {
        assert_eq!(
            pg_param_to_param_value(PgOid::Bool.as_u32(), 0, Some(b"t")).unwrap(),
            ParamValue::Bool(true)
        );
        for oid in [PgOid::Int2, PgOid::Int4, PgOid::Int8] {
            assert_eq!(
                pg_param_to_param_value(oid.as_u32(), 0, Some(b"\x0b -42 \r")).unwrap(),
                ParamValue::Int64(-42)
            );
            assert!(pg_param_to_param_value(oid.as_u32(), 0, Some(b"4 2")).is_err());
        }
        assert_eq!(
            pg_param_to_param_value(PgOid::Float8.as_u32(), 0, Some(b"1.5")).unwrap(),
            ParamValue::Float64(1.5)
        );
        assert_eq!(
            pg_param_to_param_value(PgOid::Bytea.as_u32(), 0, Some(br"\xdeadbeef")).unwrap(),
            ParamValue::Bytes(vec![0xde, 0xad, 0xbe, 0xef])
        );
        assert_eq!(
            pg_param_to_param_value(PgOid::Jsonb.as_u32(), 0, Some(br#"{"a":1}"#)).unwrap(),
            ParamValue::Json(br#"{"a":1}"#.to_vec())
        );
        assert_eq!(
            pg_param_to_param_value(
                PgOid::Uuid.as_u32(),
                0,
                Some(b"00112233-4455-6677-8899-aabbccddeeff")
            )
            .unwrap(),
            ParamValue::Uuid([
                0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd,
                0xee, 0xff,
            ])
        );
    }

    #[test]
    fn pg_binary_params_decode_numeric_and_uuid_oids() {
        assert_eq!(
            pg_param_to_param_value(PgOid::Int2.as_u32(), 1, Some(&7i16.to_be_bytes())).unwrap(),
            ParamValue::Int64(7)
        );
        assert_eq!(
            pg_param_to_param_value(PgOid::Int8.as_u32(), 1, Some(&42i64.to_be_bytes())).unwrap(),
            ParamValue::Int64(42)
        );
        assert_eq!(
            pg_param_to_param_value(PgOid::Float4.as_u32(), 1, Some(&1.5f32.to_be_bytes()))
                .unwrap(),
            ParamValue::Float64(1.5)
        );
        assert_eq!(
            pg_param_to_param_value(PgOid::Uuid.as_u32(), 1, Some(&[0x11; 16])).unwrap(),
            ParamValue::Uuid([0x11; 16])
        );
        let mut vector = Vec::new();
        vector.extend_from_slice(&2i16.to_be_bytes());
        vector.extend_from_slice(&0i16.to_be_bytes());
        vector.extend_from_slice(&1.0f32.to_be_bytes());
        vector.extend_from_slice(&(-0.5f32).to_be_bytes());
        assert_eq!(
            pg_param_to_param_value(PgOid::Vector.as_u32(), 1, Some(&vector)).unwrap(),
            ParamValue::Vector(vec![1.0, -0.5])
        );
    }

    #[test]
    fn pg_binary_text_parameters_validate_utf8() {
        for oid in [PgOid::Text, PgOid::Varchar] {
            assert_eq!(
                pg_param_to_param_value(oid.as_u32(), 1, Some("olá".as_bytes())).unwrap(),
                ParamValue::Text("olá".to_string())
            );
            assert!(pg_param_to_param_value(oid.as_u32(), 1, Some(&[0xff])).is_err());
        }
    }

    #[test]
    fn pg_null_param_decodes_to_value_null() {
        assert_eq!(
            pg_param_to_param_value(PgOid::Text.as_u32(), 0, None).unwrap(),
            ParamValue::Null
        );
    }

    #[test]
    fn pg_vector_text_param_decodes_json_array() {
        assert_eq!(
            pg_param_to_param_value(PgOid::Vector.as_u32(), 0, Some(b"[1.0, -0.5]")).unwrap(),
            ParamValue::Vector(vec![1.0, -0.5])
        );
    }

    #[test]
    fn pg_binary_jsonb_date_time_and_typed_array_vector_float_wire_codecs() {
        // Binary JSONB strips 0x01 version byte; invalid version or empty is rejected.
        let binary_jsonb = [b"\x01".as_slice(), br#"{"ok":true}"#].concat();
        assert_eq!(
            pg_param_to_param_value(PgOid::Jsonb.as_u32(), 1, Some(&binary_jsonb)).unwrap(),
            ParamValue::Json(br#"{"ok":true}"#.to_vec())
        );
        assert!(pg_param_to_param_value(PgOid::Jsonb.as_u32(), 1, Some(b"\x02{}")).is_err());
        assert!(pg_param_to_param_value(PgOid::Jsonb.as_u32(), 1, Some(b"")).is_err());
        // Binary JSON (OID 114) has no version byte prefix.
        assert_eq!(
            pg_param_to_param_value(PgOid::Json.as_u32(), 1, Some(br#"{"ok":true}"#)).unwrap(),
            ParamValue::Json(br#"{"ok":true}"#.to_vec())
        );

        // Binary DATE (0 = 2000-01-01) and binary TIME (14:30:00 = 52_200_000_000 us).
        assert_eq!(
            pg_param_to_param_value(PgOid::Date.as_u32(), 1, Some(&0i32.to_be_bytes())).unwrap(),
            ParamValue::Text("2000-01-01".to_string())
        );
        assert_eq!(
            pg_param_to_param_value(
                PgOid::Time.as_u32(),
                1,
                Some(&52_200_000_000i64.to_be_bytes())
            )
            .unwrap(),
            ParamValue::Text("14:30:00".to_string())
        );

        // Non-finite floats emit PostgreSQL text literals, not Rust `inf`/`-inf`.
        assert_eq!(
            value_to_pg_wire_bytes(&Value::Float(f64::INFINITY)).as_deref(),
            Some(b"Infinity".as_slice())
        );
        assert_eq!(
            value_to_pg_wire_bytes(&Value::Float(f64::NEG_INFINITY)).as_deref(),
            Some(b"-Infinity".as_slice())
        );
        assert_eq!(
            value_to_pg_wire_bytes(&Value::Float(f64::NAN)).as_deref(),
            Some(b"NaN".as_slice())
        );

        // Vector text encoding matches pgvector `[f0,f1,...]` round-trip format.
        assert_eq!(
            value_to_pg_wire_bytes(&Value::Vector(vec![1.0, -0.5])).as_deref(),
            Some(b"[1,-0.5]".as_slice())
        );

        // Homogeneous non-text arrays report typed PostgreSQL array OIDs and `{...}` text.
        let int_arr = Value::Array(vec![Value::BigInt(1), Value::Null, Value::Integer(3)]);
        assert_eq!(PgOid::from_value(&int_arr), PgOid::Int8Array);
        assert_eq!(
            value_to_pg_wire_bytes(&int_arr).as_deref(),
            Some(b"{1,NULL,3}".as_slice())
        );
        let bool_arr = Value::Array(vec![Value::Boolean(true), Value::Boolean(false)]);
        assert_eq!(PgOid::from_value(&bool_arr), PgOid::BoolArray);
        assert_eq!(
            value_to_pg_wire_bytes(&bool_arr).as_deref(),
            Some(b"{t,f}".as_slice())
        );
    }
}
