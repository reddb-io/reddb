use super::{invalid, write_native_value, NativeReader, RdbFileResult, Value};
use crate::native_store::{write_native_varu32, write_native_varu64};
use std::collections::HashMap;

/// One logical record owns its vocabulary. The common single-name case needs
/// no hash table. Offsets are local to this record, including during WAL replay.
#[derive(Default)]
pub struct StorageValueWriter {
    names: Vec<u8>,
    first_name: std::ops::Range<usize>,
    other: HashMap<String, u32>,
}

impl StorageValueWriter {
    pub fn names(&self) -> &[u8] {
        &self.names
    }

    /// Intern a short identifier (table/column/property name) only if the
    /// resulting record vocabulary stays within `max_vocab_bytes` (e.g. 127 B
    /// so `RER2` leaf dictionaries and `RER3` snapshot slots stay eligible).
    pub fn intern_name_bounded(&mut self, name: &str, max_vocab_bytes: usize) -> Option<u32> {
        self.intern_with_limit(name, max_vocab_bytes.min(u16::MAX as usize))
    }

    fn intern(&mut self, name: &str) -> Option<u32> {
        self.intern_with_limit(name, u16::MAX as usize)
    }

    fn intern_with_limit(&mut self, name: &str, limit: usize) -> Option<u32> {
        if !self.names.is_empty() && self.names[self.first_name.clone()] == *name.as_bytes() {
            return Some(0);
        }
        if let Some(offset) = self.other.get(name) {
            return Some(*offset);
        }
        // Very large row-local vocabularies keep the established inline spelling.
        let len_prefix = var_len(name.len() as u64);
        if name.len() > u16::MAX as usize || self.names.len() + len_prefix + name.len() > limit {
            return None;
        }
        let offset = self.names.len() as u32;
        write_native_varu32(&mut self.names, name.len() as u32);
        self.names.extend_from_slice(name.as_bytes());
        if offset == 0 {
            self.first_name = self.names.len() - name.len()..self.names.len();
        } else {
            self.other.insert(name.to_owned(), offset);
        }
        Some(offset)
    }

    pub fn write(&mut self, out: &mut Vec<u8>, value: &Value) {
        let (kind, name, id) = match value {
            Value::RowRef(n, id) => (0, n.as_ref(), *id),
            Value::VectorRef(n, id) => (1, n.as_ref(), *id),
            Value::DocRef(n, id) => (2, n.as_ref(), *id),
            Value::BigInt(i) => {
                let zigzag = ((*i as u64) << 1) ^ ((*i >> 63) as u64);
                if var_len(zigzag) < 8 {
                    out.push(0xd9);
                    write_native_varu64(out, zigzag);
                } else {
                    write_native_value(out, value);
                }
                return;
            }
            Value::Integer(i) => {
                let zigzag = ((*i as u64) << 1) ^ ((*i >> 63) as u64);
                if var_len(zigzag) < 8 {
                    out.push(0xda);
                    write_native_varu64(out, zigzag);
                } else {
                    write_native_value(out, value);
                }
                return;
            }
            Value::UnsignedInteger(u) => {
                if var_len(*u) < 8 {
                    out.push(0xdb);
                    write_native_varu64(out, *u);
                } else {
                    write_native_value(out, value);
                }
                return;
            }
            Value::Array(items) => {
                self.write_array(out, items);
                return;
            }
            _ => {
                write_native_value(out, value);
                return;
            }
        };
        let short = var_len(id) < 8;
        if let Some(offset) = self.intern(name) {
            out.push(0xd0 + 2 * kind + u8::from(short));
            write_native_varu32(out, offset);
        } else if short {
            out.push(0xd6 + kind);
            write_native_varu32(out, name.len().try_into().expect("native reference length"));
            out.extend_from_slice(name.as_bytes());
        } else {
            write_native_value(out, value);
            return;
        }
        if short {
            write_native_varu64(out, id);
        } else {
            out.extend_from_slice(&id.to_le_bytes());
        }
    }

    fn write_array(&mut self, out: &mut Vec<u8>, items: &[Value]) {
        // One type tag for a homogeneous sequence. Compare all three lengths
        // so a large outlier cannot force a wider encoding for the whole array.
        if let Some((signed, _, _)) = items.first().and_then(number) {
            let mut variable = 0usize;
            let mut individual = 0usize;
            let homogeneous = items.iter().all(|v| {
                let Some((sign, _, n)) = number(v) else {
                    return false;
                };
                let width = var_len(n);
                variable += width;
                individual += 1 + width.min(8);
                signed == sign
            });
            let fixed = 8 * items.len();
            if homogeneous && fixed.min(variable) <= individual {
                let fixed = fixed <= variable;
                out.push(0xdc + u8::from(!signed) + 2 * u8::from(fixed));
                write_native_varu32(out, items.len().try_into().expect("native array count"));
                for item in items {
                    let (_, bits, n) = number(item).expect("homogeneous integer array");
                    if fixed {
                        out.extend_from_slice(&bits.to_le_bytes());
                    } else {
                        write_native_varu64(out, n);
                    }
                }
                return;
            }
        }
        out.push(28);
        write_native_varu32(out, items.len().try_into().expect("native array count"));
        for item in items {
            if let Some((signed, _, n)) = number(item) {
                if var_len(n) < 8 {
                    out.push(if signed { 0xda } else { 0xdb });
                    write_native_varu64(out, n);
                    continue;
                }
            }
            self.write(out, item);
        }
    }
}

fn var_len(x: u64) -> usize {
    ((64 - x.leading_zeros()).max(1) as usize).div_ceil(7)
}
fn number(value: &Value) -> Option<(bool, u64, u64)> {
    match value {
        Value::Integer(i) => Some((true, *i as u64, ((*i as u64) << 1) ^ ((*i >> 63) as u64))),
        Value::UnsignedInteger(u) => Some((false, *u, *u)),
        _ => None,
    }
}

pub(super) fn read_reference(reader: &mut NativeReader<'_, '_>, tag: u8) -> RdbFileResult<Value> {
    let (kind, name, short) = if tag < 0xd6 {
        let mut at = reader.variable_u32()? as usize;
        let bytes = NativeReader::new(reader.reference_names, &mut at).bytes()?;
        reader.reserve_bytes(bytes.len())?;
        (
            (tag - 0xd0) / 2,
            std::str::from_utf8(bytes).map_err(invalid)?.to_owned(),
            tag & 1 != 0,
        )
    } else {
        (tag - 0xd6, reader.string()?, true)
    };
    let id = if short {
        reader.variable_u64()?
    } else {
        u64::from_le_bytes(reader.fixed()?)
    };
    let name: std::sync::Arc<str> = name.into();
    Ok(match kind {
        0 => Value::RowRef(name, id),
        1 => Value::VectorRef(name, id),
        _ => Value::DocRef(name, id),
    })
}

pub(super) fn read_bigint(r: &mut NativeReader<'_, '_>) -> RdbFileResult<Value> {
    let n = r.variable_u64()?;
    Ok(Value::BigInt(((n >> 1) as i64) ^ -((n & 1) as i64)))
}

pub(super) fn read_integer(r: &mut NativeReader<'_, '_>, signed: bool) -> RdbFileResult<Value> {
    let n = r.variable_u64()?;
    Ok(if signed {
        Value::Integer(((n >> 1) as i64) ^ -((n & 1) as i64))
    } else {
        Value::UnsignedInteger(n)
    })
}
pub(super) fn read_array(r: &mut NativeReader<'_, '_>, tag: u8) -> RdbFileResult<Value> {
    let fixed = tag >= 0xde;
    let signed = tag & 1 == 0;
    let count = r.count(if fixed { 8 } else { 1 })?;
    r.reserve_elements::<Value>(count)?;
    let mut items = Vec::with_capacity(count);
    for _ in 0..count {
        items.push(if fixed && signed {
            Value::Integer(i64::from_le_bytes(r.fixed()?))
        } else if fixed {
            Value::UnsignedInteger(u64::from_le_bytes(r.fixed()?))
        } else {
            read_integer(r, signed)?
        });
    }
    Ok(Value::Array(items))
}
