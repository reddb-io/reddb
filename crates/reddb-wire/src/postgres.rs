use reddb_types::encoding::hex;
use reddb_types::Value;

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
    pub fn from_value(value: &Value) -> Self {
        match value {
            Value::Null => PgOid::Text,
            Value::Boolean(_) => PgOid::Bool,
            Value::Integer(_) => PgOid::Int8,
            Value::UnsignedInteger(_) => PgOid::Int8,
            Value::BigInt(_) => PgOid::Int8,
            Value::Float(_) => PgOid::Float8,
            Value::Text(_) => PgOid::Text,
            Value::Array(values) => array_oid_for_values(values).unwrap_or(PgOid::Text),
            Value::Blob(_) => PgOid::Bytea,
            Value::Json(_) => PgOid::Jsonb,
            Value::Uuid(_) => PgOid::Uuid,
            Value::Date(_) => PgOid::Date,
            Value::Timestamp(_) => PgOid::TimestampTz,
            Value::TimestampMs(_) => PgOid::TimestampTz,
            Value::Vector(_) => PgOid::Vector,
            _ => PgOid::Text,
        }
    }
}

pub fn pg_data_type(red_type: &str) -> String {
    let parsed = reddb_types::SqlTypeName::parse_declared(red_type);
    let base = parsed
        .name
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_ascii_uppercase();
    match base.as_str() {
        "SMALLINT" | "INT2" | "SMALLSERIAL" | "SERIAL2" => "smallint",
        "INT" | "INTEGER" | "INT4" | "SERIAL" | "SERIAL4" => "integer",
        "BIGINT" | "INT8" | "BIGSERIAL" | "SERIAL8" => "bigint",
        "FLOAT4" => "real",
        "FLOAT" | "FLOAT8" | "DOUBLE" | "DOUBLE PRECISION" | "REAL" => "double precision",
        "NUMERIC" | "DECIMAL" => "numeric",
        "BOOLEAN" | "BOOL" => "boolean",
        "BYTEA" | "BLOB" | "BYTES" => "bytea",
        "JSON" | "JSONB" => "jsonb",
        "UUID" => "uuid",
        "DATE" => "date",
        "TIME" | "TIME WITHOUT TIME ZONE" => "time without time zone",
        "TIME WITH TIME ZONE" | "TIMETZ" => "time with time zone",
        "TIMESTAMP WITHOUT TIME ZONE" => "timestamp without time zone",
        "TIMESTAMP"
        | "TIMESTAMPTZ"
        | "TIMESTAMP WITH TIME ZONE"
        | "TIMESTAMP_MS"
        | "TIMESTAMPMS" => "timestamp with time zone",
        "VARCHAR" | "CHARACTER VARYING" => "character varying",
        "CHAR" | "CHARACTER" | "BPCHAR" => "character",
        _ => "text",
    }
    .to_string()
}

pub fn pg_type_oid(red_type: &str) -> u32 {
    match pg_data_type(red_type).as_str() {
        "boolean" => 16,
        "bytea" => 17,
        "bigint" => 20,
        "smallint" => 21,
        "integer" => 23,
        "text" => 25,
        "real" => 700,
        "double precision" => 701,
        "character varying" | "character" => 1043,
        "date" => 1082,
        "time without time zone" | "time with time zone" => 1083,
        "timestamp without time zone" => 1114,
        "timestamp with time zone" => 1184,
        "numeric" => 1700,
        "uuid" => 2950,
        "jsonb" => 3802,
        _ => 25,
    }
}

pub fn namespace_oid(name: &str) -> u32 {
    stable_oid(&format!("namespace:{name}"))
}

pub fn relation_oid(name: &str) -> u32 {
    stable_oid(&format!("relation:{name}"))
}

fn stable_oid(input: &str) -> u32 {
    let mut hash = 2166136261u32;
    for byte in input.as_bytes() {
        hash ^= u32::from(*byte);
        hash = hash.wrapping_mul(16777619);
    }
    16_384 + (hash % 1_000_000)
}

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

pub fn pg_array_oid(element_oid: u32) -> Option<u32> {
    ARRAY_OIDS
        .iter()
        .find_map(|(element, array)| (element.as_u32() == element_oid).then_some(*array))
}

pub fn pg_array_element_oid(array_oid: u32) -> Option<u32> {
    ARRAY_OIDS
        .iter()
        .find_map(|(element, array)| (*array == array_oid).then_some(element.as_u32()))
}

fn is_text_array(values: &[Value]) -> bool {
    values
        .iter()
        .all(|value| matches!(value, Value::Text(_) | Value::Null))
}

fn array_oid_for_values(values: &[Value]) -> Option<PgOid> {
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

fn encode_typed_array(values: &[Value]) -> Option<Vec<u8>> {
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

fn encode_text_array(values: &[Value]) -> Vec<u8> {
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

pub fn value_to_pg_wire_bytes(value: &Value) -> Option<Vec<u8>> {
    let mut out = Vec::new();
    append_text(&mut out, value)?;
    Some(out)
}

pub fn append_text(out: &mut Vec<u8>, value: &Value) -> Option<()> {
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
        Value::Array(values) => match encode_typed_array(values) {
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
            out.extend_from_slice(b"\\x");
            hex::append(b, out);
        }
        Value::Json(bytes) => out.extend_from_slice(bytes),
        Value::Timestamp(_) | Value::TimestampMs(_) => {
            out.extend_from_slice(reddb_types::coerce::sql_timestamp_text(value)?.as_bytes())
        }
        other => write!(out, "{other}").expect("write to Vec"),
    }
    Some(())
}

#[cfg(test)]
mod tests;
