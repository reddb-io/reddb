use crate::json::{Map, Value as JsonValue};
use crate::key_dictionary::KeyDictionary;
use crate::types::{read_varint, DataType, Value, ValueError};
use crate::value_codec;

pub fn decode_container_to_json(bytes: &[u8]) -> Option<JsonValue> {
    decode_container_with_fields(bytes, |_, _, _| {})
}

pub fn decode_container_with_fields(
    bytes: &[u8],
    mut visit: impl FnMut(&str, &Value, &JsonValue),
) -> Option<JsonValue> {
    if !bytes.starts_with(MAGIC) {
        return None;
    }
    let fields = decode(bytes).ok()?;
    let mut map = Map::new();
    for (key, value) in fields {
        let json = match &value {
            Value::Integer(n) => JsonValue::Integer(*n),
            other => other.to_json(),
        };
        visit(&key, &value, &json);
        map.insert(key, json);
    }
    Some(JsonValue::Object(map))
}

pub fn decode_container_to_stored_json(bytes: &[u8]) -> Option<JsonValue> {
    if !bytes.starts_with(MAGIC) {
        return None;
    }
    let fields = decode(bytes).ok()?;
    Some(JsonValue::Object(
        fields
            .into_iter()
            .map(|(key, value)| (key, value.to_stored_json()))
            .collect(),
    ))
}

pub const MAGIC: &[u8; 4] = b"RDOC";

pub const VERSION: u8 = 0x03;

pub const VERSION_DICT: u8 = 0x04;

const SUPERSEDED_VERSION: u8 = 0x01;
const SUPERSEDED_VERSION_DICT: u8 = 0x02;

const ENTRY_SIZE: usize = 6;

const DICT_ENTRY_SIZE: usize = 9;

const KEY_KIND_DICT: u8 = 0x00;

const KEY_KIND_INLINE: u8 = 0x01;

pub type DictEntry = (u8, u32, u32);

#[derive(Debug, PartialEq)]
pub enum DocBodyError {
    TruncatedData,
    BadMagic,
    UnsupportedVersion(u8),
    SupersededVersion(u8),
    OffsetOutOfBounds,
    InvalidFieldName,
    FieldLimitExceeded,
    UnknownKeyId(u32),
    BadKeyKind(u8),
    ValueCodecError(crate::types::ValueError),
}

impl From<crate::types::ValueError> for DocBodyError {
    fn from(e: crate::types::ValueError) -> Self {
        DocBodyError::ValueCodecError(e)
    }
}

impl std::fmt::Display for DocBodyError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::TruncatedData => write!(f, "document body: truncated data"),
            Self::BadMagic => write!(f, "document body: bad magic bytes (expected RDOC)"),
            Self::UnsupportedVersion(v) => write!(f, "document body: unsupported version {v}"),
            Self::SupersededVersion(v) => write!(
                f,
                "document body: format version {v} is superseded by version {VERSION} for the \
                 lossless-integer clean break (#1768). Pre-bump bodies stored numbers as f64, \
                 so they are refused rather than silently reinterpreted; re-insert the document \
                 to rewrite it in the current format."
            ),
            Self::OffsetOutOfBounds => write!(f, "document body: offset points outside buffer"),
            Self::InvalidFieldName => write!(f, "document body: field name is not valid UTF-8"),
            Self::FieldLimitExceeded => {
                write!(f, "document body: field or key-length limit exceeded")
            }
            Self::UnknownKeyId(id) => {
                write!(f, "document body: key-id {id} not found in dictionary")
            }
            Self::BadKeyKind(k) => write!(f, "document body: unrecognised key kind {k:#04x}"),
            Self::ValueCodecError(e) => write!(f, "document body: value codec error: {e}"),
        }
    }
}

impl std::error::Error for DocBodyError {}

pub fn encode(fields: &[(&str, &Value)], out: &mut Vec<u8>) -> Result<(), DocBodyError> {
    let count = u16::try_from(fields.len()).map_err(|_| DocBodyError::FieldLimitExceeded)?;
    let directory_len = fields.len() * ENTRY_SIZE;
    let mut values_start = 7 + directory_len;
    for (key, _) in fields {
        if key.len() > u16::MAX as usize {
            return Err(DocBodyError::FieldLimitExceeded);
        }
        values_start = values_start
            .checked_add(key.len())
            .ok_or(DocBodyError::OffsetOutOfBounds)?;
    }
    if values_start > u32::MAX as usize {
        return Err(DocBodyError::OffsetOutOfBounds);
    }

    let start = out.len();
    out.reserve(values_start);
    out.extend_from_slice(MAGIC);
    out.push(VERSION);
    out.extend_from_slice(&count.to_le_bytes());

    let directory = out.len();
    out.resize(directory + directory_len, 0);
    for (key, _) in fields {
        out.extend_from_slice(key.as_bytes());
    }

    for (i, (key, value)) in fields.iter().enumerate() {
        let Ok(offset) = u32::try_from(out.len() - start) else {
            out.truncate(start);
            return Err(DocBodyError::OffsetOutOfBounds);
        };
        let entry = directory + i * ENTRY_SIZE;
        out[entry..entry + 2].copy_from_slice(&(key.len() as u16).to_le_bytes());
        out[entry + 2..entry + ENTRY_SIZE].copy_from_slice(&offset.to_le_bytes());
        value_codec::encode(value, out);
    }
    Ok(())
}

pub fn decode(data: &[u8]) -> Result<Vec<(String, Value)>, DocBodyError> {
    let fields = named_offsets(data)?;
    let mut result = Vec::with_capacity(fields.len());
    for field in fields {
        let (name, offset) = field?;
        result.push((name.to_owned(), decode_value_at_offset(data, offset)?));
    }
    Ok(result)
}

pub fn visit_selected_fields(
    data: &[u8],
    includes: impl Fn(&str) -> bool,
    mut visit: impl FnMut(&str, Value),
) -> Result<(), DocBodyError> {
    for field in named_offsets(data)? {
        let (name, offset) = field?;
        if includes(name) {
            visit(name, decode_value_at_offset(data, offset)?);
        }
    }
    Ok(())
}

fn named_offsets(
    data: &[u8],
) -> Result<impl ExactSizeIterator<Item = Result<(&str, u32), DocBodyError>> + '_, DocBodyError> {
    let (count, entries) = parse_header_entries(data)?;
    let mut key_start = 7 + count * ENTRY_SIZE;
    Ok(entries.map(move |(key_len, offset)| {
        let end = key_start + usize::from(key_len);
        let name = data
            .get(key_start..end)
            .ok_or(DocBodyError::OffsetOutOfBounds)?;
        key_start = end;
        let name = std::str::from_utf8(name).map_err(|_| DocBodyError::InvalidFieldName)?;
        Ok((name, offset))
    }))
}

pub fn field_names(data: &[u8]) -> Result<Vec<String>, DocBodyError> {
    let (n, table) = parse_header_entries(data)?;
    let header_end = 7 + n * ENTRY_SIZE;
    let mut key_cursor = header_end;
    let mut names = Vec::with_capacity(n);

    for (key_len, _val_offset) in table {
        let key_end = key_cursor + key_len as usize;
        if key_end > data.len() {
            return Err(DocBodyError::OffsetOutOfBounds);
        }
        let key = std::str::from_utf8(&data[key_cursor..key_end])
            .map_err(|_| DocBodyError::InvalidFieldName)?
            .to_string();
        key_cursor = key_end;
        names.push(key);
    }

    Ok(names)
}

pub fn read_field_by_name(data: &[u8], name: &str) -> Result<Option<Value>, DocBodyError> {
    let (n, table) = parse_header_entries(data)?;
    let header_end = 7 + n * ENTRY_SIZE;
    let mut key_cursor = header_end;

    for (key_len, val_offset) in table {
        let key_end = key_cursor + key_len as usize;
        if key_end > data.len() {
            return Err(DocBodyError::OffsetOutOfBounds);
        }
        let key_bytes = &data[key_cursor..key_end];
        key_cursor = key_end;

        if key_bytes == name.as_bytes() {
            let value = decode_value_at_offset(data, val_offset)?;
            return Ok(Some(value));
        }
    }

    Ok(None)
}

pub fn decode_value_at_offset(data: &[u8], val_offset: u32) -> Result<Value, DocBodyError> {
    let off = val_offset as usize;
    if off >= data.len() {
        return Err(DocBodyError::OffsetOutOfBounds);
    }
    let (value, _) = value_codec::decode(&data[off..])?;
    Ok(value)
}

#[inline]
fn take_bytes<'a>(data: &mut &'a [u8]) -> Result<&'a [u8], ValueError> {
    let (len, header) = read_varint(data)?;
    let len = usize::try_from(len).map_err(|_| ValueError::TruncatedData)?;
    let (bytes, tail) = data[header..]
        .split_at_checked(len)
        .ok_or(ValueError::TruncatedData)?;
    *data = tail;
    Ok(bytes)
}

#[inline]
fn take_text<'a>(data: &mut &'a [u8]) -> Result<&'a str, ValueError> {
    std::str::from_utf8(take_bytes(data)?).map_err(|_| ValueError::InvalidUtf8)
}

pub fn fold_text_array_at_offset<'a, T>(
    data: &'a [u8],
    val_offset: u32,
    mut state: T,
    mut fold: impl FnMut(T, Option<&'a str>) -> T,
) -> Result<Option<T>, DocBodyError> {
    let (&tag, payload) = data
        .get(val_offset as usize..)
        .and_then(<[u8]>::split_first)
        .ok_or(DocBodyError::OffsetOutOfBounds)?;
    if tag != DataType::Array.to_byte() {
        return Ok(None);
    }
    let (count, header) = read_varint(payload)?;
    let mut rest = &payload[header..];
    if count > rest.len() as u64 {
        return Err(ValueError::TruncatedData.into());
    }
    for _ in 0..count {
        let (&tag, tail) = rest.split_first().ok_or(ValueError::TruncatedData)?;
        rest = tail;
        let item = match tag {
            0 => None,
            tag if tag == DataType::Text.to_byte() => Some(take_text(&mut rest)?),
            _ => return Ok(None),
        };
        state = fold(state, item);
    }
    Ok(Some(state))
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum BorrowedDocValue<'a> {
    Null,
    Bool(bool),
    Integer(i64),
    BigInt(i64),
    UnsignedInteger(u64),
    Float(f64),
    Text(&'a str),
    Json(&'a [u8]),
    Secret { offset: u32 },
    Other { offset: u32 },
}

impl<'a> BorrowedDocValue<'a> {
    #[inline]
    pub fn to_owned_value(self, data: &[u8]) -> Result<Value, DocBodyError> {
        match self {
            Self::Null => Ok(Value::Null),
            Self::Bool(b) => Ok(Value::Boolean(b)),
            Self::Integer(n) => Ok(Value::Integer(n)),
            Self::BigInt(n) => Ok(Value::BigInt(n)),
            Self::UnsignedInteger(u) => Ok(Value::UnsignedInteger(u)),
            Self::Float(f) => Ok(Value::Float(f)),
            Self::Text(s) => Ok(Value::text_str(s)),
            Self::Json(bytes) => Ok(Value::Json(bytes.to_vec())),
            Self::Secret { offset } | Self::Other { offset } => {
                decode_value_at_offset(data, offset)
            }
        }
    }

    #[inline]
    pub fn to_aggregate_f64(self, data: &[u8]) -> Result<Option<f64>, DocBodyError> {
        match self {
            Self::Integer(n) | Self::BigInt(n) => Ok(Some(n as f64)),
            Self::UnsignedInteger(u) => Ok(Some(u as f64)),
            Self::Float(f) => Ok(Some(f)),
            Self::Bool(b) => Ok(Some(if b { 1.0 } else { 0.0 })),
            Self::Null | Self::Text(_) | Self::Json(_) | Self::Secret { .. } => Ok(None),
            Self::Other { offset } => match decode_value_at_offset(data, offset)? {
                Value::Decimal(raw) => Ok(Some(crate::types::decimal_to_f64(raw))),
                Value::DecimalText(s) => Ok(s.parse::<f64>().ok()),
                Value::Integer(n) | Value::BigInt(n) => Ok(Some(n as f64)),
                Value::UnsignedInteger(u) => Ok(Some(u as f64)),
                Value::Float(f) => Ok(Some(f)),
                Value::Boolean(b) => Ok(Some(if b { 1.0 } else { 0.0 })),
                _ => Ok(None),
            },
        }
    }
}

#[inline]
pub fn decode_borrowed_value_at_offset<'a>(
    data: &'a [u8],
    val_offset: u32,
) -> Result<BorrowedDocValue<'a>, DocBodyError> {
    let off = val_offset as usize;
    let Some(&tag) = data.get(off) else {
        return Err(DocBodyError::OffsetOutOfBounds);
    };
    if tag == 0 {
        return Ok(BorrowedDocValue::Null);
    }
    let Some(dt) = DataType::from_byte(tag) else {
        return Err(DocBodyError::ValueCodecError(ValueError::InvalidType(tag)));
    };
    let mut rest = &data[off + 1..];
    match dt {
        DataType::Integer => {
            let bytes: [u8; 8] = rest
                .get(..8)
                .ok_or(DocBodyError::ValueCodecError(ValueError::TruncatedData))?
                .try_into()
                .expect("checked 8 bytes");
            Ok(BorrowedDocValue::Integer(i64::from_le_bytes(bytes)))
        }
        DataType::BigInt => {
            let bytes: [u8; 8] = rest
                .get(..8)
                .ok_or(DocBodyError::ValueCodecError(ValueError::TruncatedData))?
                .try_into()
                .expect("checked 8 bytes");
            Ok(BorrowedDocValue::BigInt(i64::from_le_bytes(bytes)))
        }
        DataType::UnsignedInteger => {
            let bytes: [u8; 8] = rest
                .get(..8)
                .ok_or(DocBodyError::ValueCodecError(ValueError::TruncatedData))?
                .try_into()
                .expect("checked 8 bytes");
            Ok(BorrowedDocValue::UnsignedInteger(u64::from_le_bytes(bytes)))
        }
        DataType::Float => {
            let bytes: [u8; 8] = rest
                .get(..8)
                .ok_or(DocBodyError::ValueCodecError(ValueError::TruncatedData))?
                .try_into()
                .expect("checked 8 bytes");
            Ok(BorrowedDocValue::Float(f64::from_le_bytes(bytes)))
        }
        DataType::Boolean => {
            let b = *rest
                .first()
                .ok_or(DocBodyError::ValueCodecError(ValueError::TruncatedData))?;
            Ok(BorrowedDocValue::Bool(b != 0))
        }
        DataType::Text => Ok(BorrowedDocValue::Text(take_text(&mut rest)?)),
        DataType::Json => Ok(BorrowedDocValue::Json(take_bytes(&mut rest)?)),
        DataType::Secret => Ok(BorrowedDocValue::Secret { offset: val_offset }),
        _ => Ok(BorrowedDocValue::Other { offset: val_offset }),
    }
}

#[inline]
pub fn visit_field_offsets_with_dict<'a>(
    data: &'a [u8],
    dict: Option<&'a KeyDictionary>,
    mut visit: impl FnMut(&'a str, u32),
) -> Result<(), DocBodyError> {
    if data.len() < 7 {
        return Err(DocBodyError::TruncatedData);
    }
    if &data[0..4] != MAGIC.as_slice() {
        return Err(DocBodyError::BadMagic);
    }
    let version = data[4];
    let n = u16::from_le_bytes([data[5], data[6]]) as usize;
    match version {
        VERSION => {
            let table_end = 7 + n * ENTRY_SIZE;
            if data.len() < table_end {
                return Err(DocBodyError::TruncatedData);
            }
            let mut key_cursor = table_end;
            for entry in data[7..table_end].chunks_exact(ENTRY_SIZE) {
                let key_len = u16::from_le_bytes([entry[0], entry[1]]) as usize;
                let val_offset = u32::from_le_bytes([entry[2], entry[3], entry[4], entry[5]]);
                let key_end = key_cursor + key_len;
                let key_bytes = data
                    .get(key_cursor..key_end)
                    .ok_or(DocBodyError::OffsetOutOfBounds)?;
                key_cursor = key_end;
                let key_name =
                    std::str::from_utf8(key_bytes).map_err(|_| DocBodyError::InvalidFieldName)?;
                visit(key_name, val_offset);
            }
            Ok(())
        }
        VERSION_DICT => {
            let Some(dict) = dict else {
                return Err(DocBodyError::UnsupportedVersion(VERSION_DICT));
            };
            let table_end = 7 + n * DICT_ENTRY_SIZE;
            if data.len() < table_end {
                return Err(DocBodyError::TruncatedData);
            }
            let mut key_cursor = table_end;
            for entry in data[7..table_end].chunks_exact(DICT_ENTRY_SIZE) {
                let kind = entry[0];
                let key_ref = u32::from_le_bytes([entry[1], entry[2], entry[3], entry[4]]);
                let val_offset = u32::from_le_bytes([entry[5], entry[6], entry[7], entry[8]]);
                let key_name = match kind {
                    KEY_KIND_DICT => dict
                        .name_of(key_ref)
                        .ok_or(DocBodyError::UnknownKeyId(key_ref))?,
                    KEY_KIND_INLINE => {
                        let key_end = key_cursor + key_ref as usize;
                        let key_bytes = data
                            .get(key_cursor..key_end)
                            .ok_or(DocBodyError::OffsetOutOfBounds)?;
                        key_cursor = key_end;
                        std::str::from_utf8(key_bytes)
                            .map_err(|_| DocBodyError::InvalidFieldName)?
                    }
                    other => return Err(DocBodyError::BadKeyKind(other)),
                };
                visit(key_name, val_offset);
            }
            Ok(())
        }
        other => Err(version_error(other)),
    }
}

pub fn resolve_field_offsets_last_wins(
    data: &[u8],
    dict: Option<&KeyDictionary>,
    requested: &[&str],
    out_offsets: &mut [Option<u32>],
) -> Result<(), DocBodyError> {
    let slots = requested.len().min(out_offsets.len());
    out_offsets[..slots].fill(None);
    if slots == 0 {
        return visit_field_offsets_with_dict(data, dict, |_, _| {});
    }
    visit_field_offsets_with_dict(data, dict, |name, val_offset| {
        let name_bytes = name.as_bytes();
        for (idx, req) in requested[..slots].iter().enumerate() {
            if name_bytes.len() == req.len() && name_bytes == req.as_bytes() {
                out_offsets[idx] = Some(val_offset);
            }
        }
    })
}

pub fn read_field_by_name_last_wins(
    data: &[u8],
    dict: Option<&KeyDictionary>,
    name: &str,
) -> Result<Option<Value>, DocBodyError> {
    let mut offset = [None; 1];
    resolve_field_offsets_last_wins(data, dict, &[name], &mut offset)?;
    match offset[0] {
        Some(off) => Ok(Some(decode_value_at_offset(data, off)?)),
        None => Ok(None),
    }
}

pub fn visit_selected_fields_with_dict(
    data: &[u8],
    dict: Option<&KeyDictionary>,
    includes: impl Fn(&str) -> bool,
    mut visit: impl FnMut(&str, Value),
) -> Result<(), DocBodyError> {
    let mut decode_err: Option<DocBodyError> = None;
    visit_field_offsets_with_dict(data, dict, |name, offset| {
        if decode_err.is_some() || !includes(name) {
            return;
        }
        match decode_value_at_offset(data, offset) {
            Ok(value) => visit(name, value),
            Err(err) => decode_err = Some(err),
        }
    })?;
    if let Some(err) = decode_err {
        return Err(err);
    }
    Ok(())
}

fn version_error(version: u8) -> DocBodyError {
    if version == SUPERSEDED_VERSION || version == SUPERSEDED_VERSION_DICT {
        DocBodyError::SupersededVersion(version)
    } else {
        DocBodyError::UnsupportedVersion(version)
    }
}

pub fn parse_header(data: &[u8]) -> Result<(usize, Vec<(u16, u32)>), DocBodyError> {
    let (count, entries) = parse_header_entries(data)?;
    Ok((count, entries.collect()))
}

fn parse_header_entries(
    data: &[u8],
) -> Result<(usize, impl ExactSizeIterator<Item = (u16, u32)> + '_), DocBodyError> {
    if data.len() < 7 {
        return Err(DocBodyError::TruncatedData);
    }
    if &data[0..4] != MAGIC.as_slice() {
        return Err(DocBodyError::BadMagic);
    }
    if data[4] != VERSION {
        return Err(version_error(data[4]));
    }

    let n = u16::from_le_bytes([data[5], data[6]]) as usize;
    let table_end = 7 + n * ENTRY_SIZE;
    if data.len() < table_end {
        return Err(DocBodyError::TruncatedData);
    }

    let entries = data[7..table_end].chunks_exact(ENTRY_SIZE).map(|entry| {
        let key_len = u16::from_le_bytes([entry[0], entry[1]]);
        let val_offset = u32::from_le_bytes([entry[2], entry[3], entry[4], entry[5]]);
        (key_len, val_offset)
    });
    Ok((n, entries))
}

pub fn encode_with_dictionary(
    fields: &[(&str, &Value)],
    dict: &mut KeyDictionary,
    classify: impl Fn(&str) -> bool,
    out: &mut Vec<u8>,
) -> Result<(), DocBodyError> {
    let n = fields.len();
    if n > u16::MAX as usize {
        return Err(DocBodyError::FieldLimitExceeded);
    }

    let mut key_buf: Vec<u8> = Vec::new();
    let mut val_buf: Vec<u8> = Vec::new();
    let mut kinds: Vec<u8> = Vec::with_capacity(n);
    let mut refs: Vec<u32> = Vec::with_capacity(n);
    let mut val_starts: Vec<u32> = Vec::with_capacity(n);

    for (key, value) in fields {
        if classify(key) {
            let id = dict.intern(key);
            kinds.push(KEY_KIND_DICT);
            refs.push(id);
        } else {
            let kb = key.as_bytes();
            if kb.len() > u16::MAX as usize {
                return Err(DocBodyError::FieldLimitExceeded);
            }
            kinds.push(KEY_KIND_INLINE);
            refs.push(kb.len() as u32);
            key_buf.extend_from_slice(kb);
        }
        val_starts.push(val_buf.len() as u32);
        value_codec::encode(value, &mut val_buf);
    }

    let vals_abs_start = 4 + 1 + 2 + n * DICT_ENTRY_SIZE + key_buf.len();

    out.extend_from_slice(MAGIC);
    out.push(VERSION_DICT);
    out.extend_from_slice(&(n as u16).to_le_bytes());

    for i in 0..n {
        let abs_val_offset = vals_abs_start + val_starts[i] as usize;
        out.push(kinds[i]);
        out.extend_from_slice(&refs[i].to_le_bytes());
        out.extend_from_slice(&(abs_val_offset as u32).to_le_bytes());
    }

    out.extend_from_slice(&key_buf);
    out.extend_from_slice(&val_buf);

    Ok(())
}

pub fn decode_with_dictionary(
    data: &[u8],
    dict: &KeyDictionary,
) -> Result<Vec<(String, Value)>, DocBodyError> {
    let (n, table) = parse_dict_header(data)?;
    let header_end = 7 + n * DICT_ENTRY_SIZE;
    let mut key_cursor = header_end;
    let mut result = Vec::with_capacity(n);

    for &(kind, key_ref, val_offset) in &table {
        let key = match kind {
            KEY_KIND_DICT => dict
                .name_of(key_ref)
                .ok_or(DocBodyError::UnknownKeyId(key_ref))?
                .to_string(),
            KEY_KIND_INLINE => {
                let key_end = key_cursor + key_ref as usize;
                if key_end > data.len() {
                    return Err(DocBodyError::OffsetOutOfBounds);
                }
                let name = std::str::from_utf8(&data[key_cursor..key_end])
                    .map_err(|_| DocBodyError::InvalidFieldName)?
                    .to_string();
                key_cursor = key_end;
                name
            }
            other => return Err(DocBodyError::BadKeyKind(other)),
        };

        let value = decode_value_at_offset(data, val_offset)?;
        result.push((key, value));
    }

    Ok(result)
}

pub fn parse_dict_header(data: &[u8]) -> Result<(usize, Vec<DictEntry>), DocBodyError> {
    if data.len() < 7 {
        return Err(DocBodyError::TruncatedData);
    }
    if &data[0..4] != MAGIC.as_slice() {
        return Err(DocBodyError::BadMagic);
    }
    if data[4] != VERSION_DICT {
        return Err(version_error(data[4]));
    }

    let n = u16::from_le_bytes([data[5], data[6]]) as usize;
    let table_end = 7 + n * DICT_ENTRY_SIZE;
    if data.len() < table_end {
        return Err(DocBodyError::TruncatedData);
    }

    let mut table = Vec::with_capacity(n);
    for i in 0..n {
        let base = 7 + i * DICT_ENTRY_SIZE;
        let kind = data[base];
        let key_ref = u32::from_le_bytes([
            data[base + 1],
            data[base + 2],
            data[base + 3],
            data[base + 4],
        ]);
        let val_offset = u32::from_le_bytes([
            data[base + 5],
            data[base + 6],
            data[base + 7],
            data[base + 8],
        ]);
        table.push((kind, key_ref, val_offset));
    }

    Ok((n, table))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::Value;
    use std::net::{IpAddr, Ipv4Addr};

    fn round_trip(fields: &[(&str, Value)]) -> Vec<(String, Value)> {
        let refs: Vec<(&str, &Value)> = fields.iter().map(|(k, v)| (*k, v)).collect();
        let mut buf = Vec::new();
        encode(&refs, &mut buf).expect("encode");
        decode(&buf).expect("decode")
    }

    #[test]
    fn b147h_v3_bytes_match_buffered_layout_with_prefix_and_duplicate_keys() {
        fn buffered(fields: &[(&str, &Value)]) -> Vec<u8> {
            let mut bytes = b"RDOC\x03".to_vec();
            bytes.extend_from_slice(&(fields.len() as u16).to_le_bytes());
            let mut values = Vec::new();
            let keys: Vec<u8> = fields.iter().flat_map(|(key, _)| key.bytes()).collect();
            let start = 7 + 6 * fields.len() + keys.len();
            for (key, value) in fields {
                bytes.extend_from_slice(&(key.len() as u16).to_le_bytes());
                bytes.extend_from_slice(&((start + values.len()) as u32).to_le_bytes());
                value_codec::encode(value, &mut values);
            }
            bytes.extend(keys);
            bytes.extend(values);
            bytes
        }

        let long = "k".repeat(u16::MAX as usize);
        let fields = [
            ("", &Value::Null),
            ("café", &Value::text("東京")),
            ("café", &Value::Integer(i64::MIN)),
            (
                long.as_str(),
                &Value::Json(br#"{"nested":[true,0]}"#.to_vec()),
            ),
            ("🦀", &Value::Boolean(true)),
        ];
        let mut out = b"prefix".to_vec();
        for len in 0..=fields.len() {
            let prefix = out.clone();
            encode(&fields[..len], &mut out).unwrap();
            assert_eq!(&out[..prefix.len()], prefix);
            let body = &out[prefix.len()..];
            assert_eq!(body, buffered(&fields[..len]));
            assert_eq!(decode(body).unwrap().len(), len);
        }
    }

    #[test]
    fn b147h_v3_limit_errors_preserve_buffer_and_allow_reuse() {
        let oversized = "é".repeat(32768);
        let mut out = b"previous body".to_vec();
        let too_many = vec![("k", &Value::Null); u16::MAX as usize + 1];
        let late_key = [
            ("valid", &Value::Integer(1)),
            (oversized.as_str(), &Value::Null),
        ];
        for fields in [too_many.as_slice(), &late_key[..]] {
            assert_eq!(
                encode(fields, &mut out),
                Err(DocBodyError::FieldLimitExceeded)
            );
            assert_eq!(out, b"previous body");
        }
        encode(&[], &mut out).unwrap();
        assert_eq!(out, b"previous bodyRDOC\x03\x00\x00");
    }

    #[test]
    fn empty_document_round_trips() {
        let got = round_trip(&[]);
        assert!(got.is_empty());
    }

    #[test]
    fn single_field_round_trip() {
        let fields = [("name", Value::text("Alice"))];
        let got = round_trip(&fields);
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].0, "name");
        assert_eq!(got[0].1, Value::text("Alice"));
    }

    #[test]
    fn multi_field_round_trip() {
        let fields = [
            ("id", Value::Integer(42)),
            ("email", Value::Email("a@example.com".to_string())),
            ("active", Value::Boolean(true)),
            ("score", Value::Float(9.5)),
        ];
        let got = round_trip(&fields);
        assert_eq!(got.len(), 4);
        for (i, (k, v)) in fields.iter().enumerate() {
            assert_eq!(got[i].0, *k);
            assert_eq!(got[i].1, *v);
        }
    }

    #[test]
    fn rich_semantic_types_round_trip() {
        let fields = [
            ("email", Value::Email("user@example.com".to_string())),
            ("ipv4", Value::Ipv4(0x7f000001)),
            ("subnet", Value::Subnet(0x0a000000, 0xff000000)),
            ("color", Value::Color([0xDE, 0xAD, 0xBE])),
            ("phone", Value::Phone(5511999000000)),
            ("semver", Value::Semver(1_002_003)),
            ("uuid", Value::Uuid([0xAB; 16])),
            ("money", Value::money("USD", 9999, 2)),
            ("geo", Value::GeoPoint(-23_550_520, -46_633_308)),
            (
                "ip_mixed",
                Value::IpAddr(IpAddr::V4(Ipv4Addr::new(192, 168, 1, 1))),
            ),
            ("url", Value::Url("https://reddb.io".to_string())),
            ("color_alpha", Value::ColorAlpha([1, 2, 3, 255])),
            ("lang", Value::Lang2(*b"en")),
            ("country", Value::Country3(*b"USA")),
        ];
        let got = round_trip(&fields);
        assert_eq!(got.len(), fields.len());
        for (i, (k, v)) in fields.iter().enumerate() {
            assert_eq!(got[i].0, *k, "key mismatch at {i}");
            assert_eq!(got[i].1, *v, "value mismatch for field {k}");
        }
    }

    #[test]
    fn read_field_by_name_skips_other_fields() {
        let fields = [
            ("a", Value::Integer(1)),
            ("b", Value::text("hello")),
            ("c", Value::Boolean(false)),
        ];
        let refs: Vec<(&str, &Value)> = fields.iter().map(|(k, v)| (*k, v)).collect();
        let mut buf = Vec::new();
        encode(&refs, &mut buf).expect("encode");

        let v = read_field_by_name(&buf, "b")
            .expect("lookup")
            .expect("found");
        assert_eq!(v, Value::text("hello"));

        let missing = read_field_by_name(&buf, "z").expect("lookup");
        assert!(missing.is_none());
    }

    #[test]
    fn selected_fields_preserve_types_and_duplicate_order() {
        let fields = [
            ("owner", Value::text("São Paulo")),
            ("payload", Value::text("skip")),
            ("owner", Value::text("Recife")),
            ("seq", Value::UnsignedInteger(u64::MAX)),
        ];
        let refs: Vec<_> = fields.iter().map(|(name, value)| (*name, value)).collect();
        let mut bytes = Vec::new();
        encode(&refs, &mut bytes).expect("encode fixture");

        let mut selected = Vec::new();
        visit_selected_fields(
            &bytes,
            |name| matches!(name, "owner" | "seq"),
            |name, value| selected.push((name.to_owned(), value)),
        )
        .expect("project fields");
        let expected: Vec<_> = decode(&bytes)
            .expect("full decode")
            .into_iter()
            .filter(|(name, _)| name != "payload")
            .collect();
        assert_eq!(selected, expected);
    }

    #[test]
    fn borrowed_field_reads_match_owned_offsets_and_preserve_first_duplicate() {
        let fields = [
            ("", Value::Null),
            ("cidade", Value::text("São Paulo")),
            ("重复", Value::Integer(7)),
            ("cidade", Value::text("Recife")),
        ];
        let references: Vec<_> = fields.iter().map(|(key, value)| (*key, value)).collect();
        let mut bytes = Vec::new();
        encode(&references, &mut bytes).expect("encode fixture");
        let (_, offsets) = parse_header(&bytes).expect("owned header");
        for (index, (name, _)) in fields[..3].iter().enumerate() {
            assert_eq!(
                read_field_by_name(&bytes, name).expect("borrowed lookup"),
                Some(decode_value_at_offset(&bytes, offsets[index].1).expect("owned offset"))
            );
        }
        assert_eq!(read_field_by_name(&bytes, "absent"), Ok(None));

        bytes[7 + 3 * ENTRY_SIZE + 2..7 + 4 * ENTRY_SIZE].copy_from_slice(&u32::MAX.to_le_bytes());
        assert_eq!(
            read_field_by_name(&bytes, "cidade"),
            Ok(Some(Value::text("São Paulo")))
        );
        assert!(decode(&bytes).is_err());
    }

    #[test]
    fn borrowed_field_reads_reject_truncated_headers_and_out_of_bounds_fields() {
        let mut bytes = Vec::new();
        encode(&[("x", &Value::Integer(1))], &mut bytes).expect("encode fixture");
        for length in 0..7 + ENTRY_SIZE {
            assert_eq!(
                read_field_by_name(&bytes[..length], "x"),
                Err(DocBodyError::TruncatedData)
            );
        }
        let mut invalid = bytes.clone();
        invalid[7..9].copy_from_slice(&u16::MAX.to_le_bytes());
        assert_eq!(
            read_field_by_name(&invalid, "x"),
            Err(DocBodyError::OffsetOutOfBounds)
        );
        bytes[9..13].copy_from_slice(&u32::MAX.to_le_bytes());
        assert_eq!(
            read_field_by_name(&bytes, "x"),
            Err(DocBodyError::OffsetOutOfBounds)
        );
    }

    #[test]
    fn field_names_lists_keys_in_encode_order() {
        let fields = [
            ("name", Value::text("Alice")),
            ("score", Value::Integer(30)),
            ("active", Value::Boolean(true)),
        ];
        let refs: Vec<(&str, &Value)> = fields.iter().map(|(k, v)| (*k, v)).collect();
        let mut buf = Vec::new();
        encode(&refs, &mut buf).expect("encode");

        let names = field_names(&buf).expect("field_names");
        assert_eq!(names, vec!["name", "score", "active"]);

        assert!(field_names(&[]).is_err());
    }

    #[test]
    fn decode_value_at_offset_matches_full_decode() {
        let fields = [("x", Value::Integer(100)), ("y", Value::Float(1.5))];
        let refs: Vec<(&str, &Value)> = fields.iter().map(|(k, v)| (*k, v)).collect();
        let mut buf = Vec::new();
        encode(&refs, &mut buf).expect("encode");

        let (n, table) = parse_header(&buf).expect("parse_header");
        assert_eq!(n, 2);

        for (i, (k, v)) in fields.iter().enumerate() {
            let (_key_len, val_offset) = table[i];
            let got = decode_value_at_offset(&buf, val_offset).expect("decode_at_offset");
            assert_eq!(got, *v, "field {k} mismatch");
        }
    }

    #[test]
    fn rejects_bad_magic() {
        let mut buf = vec![b'X', b'X', b'X', b'X', VERSION, 0, 0];
        assert_eq!(decode(&buf), Err(DocBodyError::BadMagic));
        buf[0..4].copy_from_slice(MAGIC);
        buf[4] = 0x99;
        assert_eq!(decode(&buf), Err(DocBodyError::UnsupportedVersion(0x99)));
    }

    #[test]
    fn superseded_plain_version_is_rejected_didactically() {
        let fields = [("id", Value::Integer(1))];
        let refs: Vec<(&str, &Value)> = fields.iter().map(|(k, v)| (*k, v)).collect();
        let mut buf = Vec::new();
        encode(&refs, &mut buf).expect("encode");
        assert_eq!(buf[4], VERSION);

        buf[4] = SUPERSEDED_VERSION;
        let err = decode(&buf).expect_err("pre-bump body must be refused");
        assert_eq!(err, DocBodyError::SupersededVersion(SUPERSEDED_VERSION));

        let msg = err.to_string();
        assert!(msg.contains("superseded"), "{msg}");
        assert!(msg.contains("#1768"), "{msg}");
        assert!(msg.contains("re-insert"), "{msg}");
    }

    #[test]
    fn superseded_dict_version_is_rejected_didactically() {
        let fields = [("id", Value::Integer(1))];
        let refs: Vec<(&str, &Value)> = fields.iter().map(|(k, v)| (*k, v)).collect();
        let mut dict = KeyDictionary::new();
        let mut buf = Vec::new();
        encode_with_dictionary(&refs, &mut dict, |_| true, &mut buf).expect("encode");
        assert_eq!(buf[4], VERSION_DICT);

        buf[4] = SUPERSEDED_VERSION_DICT;
        let err = decode_with_dictionary(&buf, &dict).expect_err("pre-bump body must be refused");
        assert_eq!(
            err,
            DocBodyError::SupersededVersion(SUPERSEDED_VERSION_DICT)
        );
    }

    #[test]
    fn rejects_truncated_buffer() {
        assert_eq!(decode(&[]), Err(DocBodyError::TruncatedData));
        assert_eq!(
            decode(&[b'R', b'D', b'O', b'C', 1, 0]),
            Err(DocBodyError::TruncatedData)
        );
    }

    #[test]
    fn null_values_round_trip() {
        let fields = [("nothing", Value::Null), ("something", Value::Integer(7))];
        let got = round_trip(&fields);
        assert_eq!(got[0].1, Value::Null);
        assert_eq!(got[1].1, Value::Integer(7));
    }

    #[test]
    fn array_value_round_trip() {
        let fields = [(
            "tags",
            Value::Array(vec![Value::text("a"), Value::text("b"), Value::Integer(3)]),
        )];
        let got = round_trip(&fields);
        assert_eq!(
            got[0].1,
            Value::Array(vec![Value::text("a"), Value::text("b"), Value::Integer(3)])
        );
    }

    #[test]
    fn offset_table_offsets_are_valid() {
        let fields = [("k", Value::Boolean(true))];
        let refs: Vec<(&str, &Value)> = fields.iter().map(|(k, v)| (*k, v)).collect();
        let mut buf = Vec::new();
        encode(&refs, &mut buf).expect("encode");

        let (n, table) = parse_header(&buf).expect("header");
        assert_eq!(n, 1);
        let (_klen, val_offset) = table[0];
        let (v, _) = value_codec::decode(&buf[val_offset as usize..]).expect("decode at offset");
        assert_eq!(v, Value::Boolean(true));
    }

    fn all_common(_: &str) -> bool {
        true
    }

    #[test]
    fn common_keys_are_interned_as_key_ids() {
        let fields = [
            ("id", Value::Integer(1)),
            ("name", Value::text("Alice")),
            ("active", Value::Boolean(true)),
        ];
        let refs: Vec<(&str, &Value)> = fields.iter().map(|(k, v)| (*k, v)).collect();
        let mut dict = KeyDictionary::new();
        let mut buf = Vec::new();
        encode_with_dictionary(&refs, &mut dict, all_common, &mut buf).expect("encode");

        assert_eq!(dict.len(), 3);
        assert_eq!(dict.id_of("id"), Some(0));
        assert_eq!(dict.id_of("name"), Some(1));
        assert_eq!(dict.id_of("active"), Some(2));

        let (n, table) = parse_dict_header(&buf).expect("header");
        assert_eq!(n, 3);
        for (kind, _key_ref, _off) in &table {
            assert_eq!(*kind, KEY_KIND_DICT);
        }
        assert!(!buf.windows(4).any(|w| w == b"name"));
    }

    #[test]
    fn new_common_key_appends_to_dictionary() {
        let mut dict = KeyDictionary::new();

        let doc1 = [("id", Value::Integer(1)), ("name", Value::text("Alice"))];
        let r1: Vec<(&str, &Value)> = doc1.iter().map(|(k, v)| (*k, v)).collect();
        let mut b1 = Vec::new();
        encode_with_dictionary(&r1, &mut dict, all_common, &mut b1).expect("encode 1");
        assert_eq!(dict.len(), 2);

        let doc2 = [
            ("id", Value::Integer(2)),
            ("name", Value::text("Bob")),
            ("email", Value::Email("bob@example.com".to_string())),
        ];
        let r2: Vec<(&str, &Value)> = doc2.iter().map(|(k, v)| (*k, v)).collect();
        let mut b2 = Vec::new();
        encode_with_dictionary(&r2, &mut dict, all_common, &mut b2).expect("encode 2");

        assert_eq!(dict.len(), 3);
        assert_eq!(dict.id_of("id"), Some(0));
        assert_eq!(dict.id_of("name"), Some(1));
        assert_eq!(dict.id_of("email"), Some(2));

        let g1 = decode_with_dictionary(&b1, &dict).expect("decode 1");
        assert_eq!(g1[1], ("name".to_string(), Value::text("Alice")));
        let g2 = decode_with_dictionary(&b2, &dict).expect("decode 2");
        assert_eq!(
            g2[2],
            (
                "email".to_string(),
                Value::Email("bob@example.com".to_string())
            )
        );
    }

    #[test]
    fn rare_key_stays_inline_and_out_of_dictionary() {
        let common = |k: &str| k == "id" || k == "name";
        let fields = [
            ("id", Value::Integer(7)),
            ("name", Value::text("Carol")),
            ("x9f3_one_off_attr", Value::text("rare-value")),
        ];
        let refs: Vec<(&str, &Value)> = fields.iter().map(|(k, v)| (*k, v)).collect();
        let mut dict = KeyDictionary::new();
        let mut buf = Vec::new();
        encode_with_dictionary(&refs, &mut dict, common, &mut buf).expect("encode");

        assert_eq!(dict.len(), 2);
        assert_eq!(dict.id_of("x9f3_one_off_attr"), None);

        let (_n, table) = parse_dict_header(&buf).expect("header");
        assert_eq!(table[0].0, KEY_KIND_DICT);
        assert_eq!(table[1].0, KEY_KIND_DICT);
        assert_eq!(table[2].0, KEY_KIND_INLINE);
        assert!(buf
            .windows("x9f3_one_off_attr".len())
            .any(|w| w == b"x9f3_one_off_attr"));

        let got = decode_with_dictionary(&buf, &dict).expect("decode");
        assert_eq!(
            got[2],
            ("x9f3_one_off_attr".to_string(), Value::text("rare-value"))
        );
    }

    #[test]
    fn mixed_dictionary_and_inline_round_trip() {
        let common = |k: &str| matches!(k, "id" | "email" | "active");
        let fields = [
            ("id", Value::Integer(42)),
            ("email", Value::Email("a@example.com".to_string())),
            ("active", Value::Boolean(true)),
            ("one_off_color", Value::Color([0xDE, 0xAD, 0xBE])),
            ("rare_geo", Value::GeoPoint(-23_550_520, -46_633_308)),
        ];
        let refs: Vec<(&str, &Value)> = fields.iter().map(|(k, v)| (*k, v)).collect();
        let mut dict = KeyDictionary::new();
        let mut buf = Vec::new();
        encode_with_dictionary(&refs, &mut dict, common, &mut buf).expect("encode");

        let mut dict_bytes = Vec::new();
        dict.encode(&mut dict_bytes);
        let reloaded = KeyDictionary::decode(&dict_bytes).expect("reload dict");

        let got = decode_with_dictionary(&buf, &reloaded).expect("decode");
        assert_eq!(got.len(), fields.len());
        for (i, (k, v)) in fields.iter().enumerate() {
            assert_eq!(got[i].0, *k, "key mismatch at {i}");
            assert_eq!(got[i].1, *v, "value mismatch for field {k}");
        }
    }

    #[test]
    fn empty_dictionary_document_round_trips() {
        let mut dict = KeyDictionary::new();
        let mut buf = Vec::new();
        encode_with_dictionary(&[], &mut dict, all_common, &mut buf).expect("encode");
        let got = decode_with_dictionary(&buf, &dict).expect("decode");
        assert!(got.is_empty());
        assert!(dict.is_empty());
    }

    #[test]
    fn unknown_key_id_is_rejected() {
        let fields = [("only_key", Value::Integer(1))];
        let refs: Vec<(&str, &Value)> = fields.iter().map(|(k, v)| (*k, v)).collect();
        let mut dict = KeyDictionary::new();
        let mut buf = Vec::new();
        encode_with_dictionary(&refs, &mut dict, all_common, &mut buf).expect("encode");

        let empty = KeyDictionary::new();
        assert_eq!(
            decode_with_dictionary(&buf, &empty),
            Err(DocBodyError::UnknownKeyId(0))
        );
    }

    #[test]
    fn v1_and_v2_versions_do_not_alias() {
        let fields = [("k", Value::Integer(1))];
        let refs: Vec<(&str, &Value)> = fields.iter().map(|(k, v)| (*k, v)).collect();

        let mut v1 = Vec::new();
        encode(&refs, &mut v1).expect("v1");
        assert_eq!(v1[4], VERSION);

        let mut dict = KeyDictionary::new();
        let mut v2 = Vec::new();
        encode_with_dictionary(&refs, &mut dict, all_common, &mut v2).expect("v2");
        assert_eq!(v2[4], VERSION_DICT);

        assert_eq!(
            decode(&v2),
            Err(DocBodyError::UnsupportedVersion(VERSION_DICT))
        );
        assert_eq!(
            parse_dict_header(&v1),
            Err(DocBodyError::UnsupportedVersion(VERSION))
        );
    }

    #[test]
    fn single_pass_last_wins_resolves_duplicate_keys_and_matches_visit_selected() {
        let fields = [
            ("score", Value::Integer(10)),
            ("tenant", Value::text("alpha")),
            ("payload", Value::text("ignored")),
            ("score", Value::Integer(90)),
            ("tenant", Value::text("beta")),
            ("balance", Value::UnsignedInteger(750)),
        ];
        let refs: Vec<(&str, &Value)> = fields.iter().map(|(k, v)| (*k, v)).collect();
        let mut buf = Vec::new();
        encode(&refs, &mut buf).expect("encode");

        assert_eq!(
            read_field_by_name(&buf, "score"),
            Ok(Some(Value::Integer(10)))
        );
        assert_eq!(
            read_field_by_name_last_wins(&buf, None, "score"),
            Ok(Some(Value::Integer(90)))
        );

        let requested = ["score", "tenant", "balance", "missing"];
        let mut offsets = [None; 4];
        resolve_field_offsets_last_wins(&buf, None, &requested, &mut offsets).expect("resolve");
        assert!(offsets[3].is_none());

        assert_eq!(
            decode_borrowed_value_at_offset(&buf, offsets[0].unwrap()),
            Ok(BorrowedDocValue::Integer(90))
        );
        assert_eq!(
            decode_borrowed_value_at_offset(&buf, offsets[1].unwrap()),
            Ok(BorrowedDocValue::Text("beta"))
        );
        assert_eq!(
            decode_borrowed_value_at_offset(&buf, offsets[2].unwrap()),
            Ok(BorrowedDocValue::UnsignedInteger(750))
        );

        let mut expected = std::collections::HashMap::new();
        visit_selected_fields(
            &buf,
            |k| matches!(k, "score" | "tenant" | "balance"),
            |k, v| {
                expected.insert(k.to_string(), v);
            },
        )
        .expect("visit");
        assert_eq!(expected.get("score"), Some(&Value::Integer(90)));
        assert_eq!(expected.get("tenant"), Some(&Value::text("beta")));
        assert_eq!(expected.get("balance"), Some(&Value::UnsignedInteger(750)));
    }

    #[test]
    fn single_pass_last_wins_supports_dictionary_encoded_bodies_and_inline_duplicates() {
        let common = |k: &str| matches!(k, "score" | "tenant" | "meta");
        let nested_json = br#"{"org":"acme","tier":3}"#.to_vec();
        let fields = [
            ("score", Value::Integer(10)),
            ("rare_attr", Value::text("old")),
            ("tenant", Value::text("eu")),
            ("meta", Value::Json(nested_json.clone())),
            ("score", Value::Integer(90)),
            ("rare_attr", Value::text("new")),
            ("amount", Value::DecimalText("12.50".to_string())),
            ("secret_tok", Value::Secret(vec![1, 2, 3])),
        ];
        let refs: Vec<(&str, &Value)> = fields.iter().map(|(k, v)| (*k, v)).collect();
        let mut dict = KeyDictionary::new();
        let mut buf = Vec::new();
        encode_with_dictionary(&refs, &mut dict, common, &mut buf).expect("encode dict");

        let mut offsets = [None; 6];
        let req = [
            "score",
            "rare_attr",
            "tenant",
            "meta",
            "amount",
            "secret_tok",
        ];
        assert_eq!(
            resolve_field_offsets_last_wins(&buf, None, &req, &mut offsets),
            Err(DocBodyError::UnsupportedVersion(VERSION_DICT))
        );

        resolve_field_offsets_last_wins(&buf, Some(&dict), &req, &mut offsets).expect("resolve");
        assert_eq!(
            decode_borrowed_value_at_offset(&buf, offsets[0].unwrap()),
            Ok(BorrowedDocValue::Integer(90))
        );
        assert_eq!(
            decode_borrowed_value_at_offset(&buf, offsets[1].unwrap()),
            Ok(BorrowedDocValue::Text("new"))
        );
        assert_eq!(
            decode_borrowed_value_at_offset(&buf, offsets[2].unwrap()),
            Ok(BorrowedDocValue::Text("eu"))
        );
        assert_eq!(
            decode_borrowed_value_at_offset(&buf, offsets[3].unwrap()),
            Ok(BorrowedDocValue::Json(nested_json.as_slice()))
        );
        let amt = decode_borrowed_value_at_offset(&buf, offsets[4].unwrap()).expect("amount");
        assert!(matches!(amt, BorrowedDocValue::Other { .. }));
        assert_eq!(amt.to_aggregate_f64(&buf), Ok(Some(12.5)));
        assert_eq!(
            amt.to_owned_value(&buf),
            Ok(Value::DecimalText("12.50".to_string()))
        );
        assert!(matches!(
            decode_borrowed_value_at_offset(&buf, offsets[5].unwrap()),
            Ok(BorrowedDocValue::Secret { .. })
        ));
    }

    #[test]
    fn borrowed_value_decode_covers_all_primitives_and_rejects_truncation() {
        let long_text = "x".repeat(4096);
        let fields = [
            ("n", Value::Null),
            ("b", Value::Boolean(true)),
            ("i", Value::Integer(-42)),
            ("bi", Value::BigInt(123_456_789_012)),
            ("u", Value::UnsignedInteger(u64::MAX)),
            ("f", Value::Float(3.25)),
            ("s", Value::text("hello")),
            ("big_s", Value::text(long_text.clone())),
            (
                "arr",
                Value::Array(vec![Value::Integer(1), Value::Integer(2)]),
            ),
        ];
        let refs: Vec<(&str, &Value)> = fields.iter().map(|(k, v)| (*k, v)).collect();
        let mut buf = Vec::new();
        encode(&refs, &mut buf).expect("encode");

        let req = ["n", "b", "i", "bi", "u", "f", "s", "big_s", "arr"];
        let mut offsets = [None; 9];
        resolve_field_offsets_last_wins(&buf, None, &req, &mut offsets).expect("resolve");
        for (idx, (_, expected)) in fields.iter().enumerate() {
            let borrowed =
                decode_borrowed_value_at_offset(&buf, offsets[idx].unwrap()).expect("borrowed");
            assert_eq!(borrowed.to_owned_value(&buf).expect("owned"), *expected);
        }

        let int_off = offsets[2].unwrap() as usize;
        assert!(decode_borrowed_value_at_offset(&buf[..int_off + 4], int_off as u32).is_err());
    }

    #[test]
    fn borrowed_text_array_matches_owned_values() {
        for items in [
            vec![],
            vec![Value::Null, Value::text(""), Value::Null],
            vec![
                Value::text("cor1"),
                Value::text("cor10"),
                Value::text("cor1"),
            ],
            vec![Value::text("café\0".repeat(32)), Value::Null],
            vec![Value::text("many"); 130],
        ] {
            let mut data = Vec::new();
            encode(
                &[
                    ("other", &Value::Integer(77)),
                    ("tags", &Value::Array(items)),
                ],
                &mut data,
            )
            .unwrap();
            let mut offsets = [None];
            resolve_field_offsets_last_wins(&data, None, &["tags"], &mut offsets).unwrap();
            let offset = offsets[0].unwrap();
            let expected = decode_value_at_offset(&data, offset).unwrap();
            let actual = fold_text_array_at_offset(&data, offset, Vec::new(), |mut out, item| {
                out.push(item.map(Value::text_str).unwrap_or(Value::Null));
                out
            })
            .unwrap()
            .unwrap();
            assert_eq!(Value::Array(actual), expected);
        }
    }

    #[test]
    fn borrowed_text_array_requires_a_complete_supported_array() {
        for value in [
            Value::text("hit"),
            Value::Array(vec![Value::text("hit"), Value::Integer(1)]),
            Value::Array(vec![Value::text("hit"), Value::Array(vec![])]),
            Value::Array(vec![Value::text("hit"), Value::text("x".repeat(8192))]),
        ] {
            let mut data = Vec::new();
            value_codec::encode(&value, &mut data);
            let result =
                fold_text_array_at_offset(&data, 0, false, |_, item| item == Some("hit")).unwrap();
            assert_eq!(result, None);
            assert_eq!(decode_value_at_offset(&data, 0).unwrap(), value);
        }
        let mut data = Vec::new();
        value_codec::encode(
            &Value::Array(vec![Value::text("hit"), Value::text("tail")]),
            &mut data,
        );
        for len in 0..data.len() {
            assert!(fold_text_array_at_offset(&data[..len], 0, (), |_, _| ()).is_err());
        }
        *data.last_mut().unwrap() = 0xff;
        assert!(matches!(
            fold_text_array_at_offset(&data, 0, (), |_, _| ()),
            Err(DocBodyError::ValueCodecError(ValueError::InvalidUtf8))
        ));
    }
}
