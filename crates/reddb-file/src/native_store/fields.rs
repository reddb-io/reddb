//! Field encodings shared by the native store page formats.
use super::{RdbFileError, RdbFileResult};

pub(super) fn push_native_string(data: &mut Vec<u8>, value: &str) {
    let bytes = value.as_bytes();
    let len = bytes.len().min(u16::MAX as usize) as u16;
    data.extend_from_slice(&len.to_le_bytes());
    data.extend_from_slice(&bytes[..len as usize]);
}

pub(super) fn read_native_string(content: &[u8], pos: &mut usize) -> RdbFileResult<String> {
    if *pos + 2 > content.len() {
        return Err(RdbFileError::InvalidOperation(
            "truncated native string length".to_string(),
        ));
    }
    let len = u16::from_le_bytes([content[*pos], content[*pos + 1]]) as usize;
    *pos += 2;
    if *pos + len > content.len() {
        return Err(RdbFileError::InvalidOperation(
            "truncated native string payload".to_string(),
        ));
    }
    let value = String::from_utf8(content[*pos..*pos + len].to_vec())
        .map_err(|err| RdbFileError::InvalidOperation(err.to_string()))?;
    *pos += len;
    Ok(value)
}

pub(super) fn push_native_string_list(data: &mut Vec<u8>, values: &[String]) {
    let count = values.len().min(u16::MAX as usize) as u16;
    data.extend_from_slice(&count.to_le_bytes());
    for value in values.iter().take(count as usize) {
        push_native_string(data, value);
    }
}

pub(super) fn read_native_string_list(
    content: &[u8],
    pos: &mut usize,
) -> RdbFileResult<Vec<String>> {
    if *pos + 2 > content.len() {
        return Err(RdbFileError::InvalidOperation(
            "truncated native string list count".to_string(),
        ));
    }
    let count = u16::from_le_bytes([content[*pos], content[*pos + 1]]) as usize;
    *pos += 2;
    let mut values = Vec::with_capacity(count);
    for _ in 0..count {
        values.push(read_native_string(content, pos)?);
    }
    Ok(values)
}

pub(super) fn read_flagged_string(
    content: &[u8],
    pos: &mut usize,
) -> RdbFileResult<Option<String>> {
    match content.get(*pos).copied() {
        Some(1) => {
            *pos += 1;
            Ok(Some(read_native_string(content, pos)?))
        }
        Some(_) => {
            *pos += 1;
            Ok(None)
        }
        None => Ok(None),
    }
}

pub(super) fn read_flagged_u64(
    content: &[u8],
    pos: &mut usize,
    label: &str,
) -> RdbFileResult<Option<u64>> {
    match content.get(*pos).copied() {
        Some(1) => {
            *pos += 1;
            if *pos + 8 > content.len() {
                return Err(RdbFileError::InvalidOperation(format!("truncated {label}")));
            }
            Ok(Some(read_u64(content, pos)))
        }
        Some(_) => {
            *pos += 1;
            Ok(None)
        }
        None => Ok(None),
    }
}

pub(super) fn read_flagged_u128(
    content: &[u8],
    pos: &mut usize,
    label: &str,
) -> RdbFileResult<Option<u128>> {
    match content.get(*pos).copied() {
        Some(1) => {
            *pos += 1;
            if *pos + 16 > content.len() {
                return Err(RdbFileError::InvalidOperation(format!("truncated {label}")));
            }
            Ok(Some(read_u128(content, pos)))
        }
        Some(_) => {
            *pos += 1;
            Ok(None)
        }
        None => Ok(None),
    }
}

pub(super) fn read_u32(content: &[u8], pos: &mut usize) -> u32 {
    let value = u32::from_le_bytes([
        content[*pos],
        content[*pos + 1],
        content[*pos + 2],
        content[*pos + 3],
    ]);
    *pos += 4;
    value
}

pub(super) fn read_u64(content: &[u8], pos: &mut usize) -> u64 {
    let value = u64::from_le_bytes([
        content[*pos],
        content[*pos + 1],
        content[*pos + 2],
        content[*pos + 3],
        content[*pos + 4],
        content[*pos + 5],
        content[*pos + 6],
        content[*pos + 7],
    ]);
    *pos += 8;
    value
}

pub(super) fn read_u128(content: &[u8], pos: &mut usize) -> u128 {
    let mut bytes = [0u8; 16];
    bytes.copy_from_slice(&content[*pos..*pos + 16]);
    *pos += 16;
    u128::from_le_bytes(bytes)
}
