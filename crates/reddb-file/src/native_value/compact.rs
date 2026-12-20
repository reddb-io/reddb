use super::{invalid, write_native_value, NativeReader, RdbFileResult, Value};
use crate::native_store::{write_native_varu32, write_native_varu64};
use std::collections::HashMap;

/// Only used for checkpoint values on the opted-in second mirror.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReplicaCompression {
    Dense,
    Fast,
}

fn write_dense(out: &mut Vec<u8>, value: &Value, tag: u8, bytes: &[u8], mode: ReplicaCompression) {
    // Large fields may already use Zstd level 3. Keep the smaller spelling,
    // including both length prefixes, even when level 15 does worse.
    let start = out.len();
    write_native_value(out, value);
    let level = match mode {
        ReplicaCompression::Dense => 15,
        // While a writer waits, never compress a large value twice. The
        // existing native writer has already attempted level 3 on it.
        ReplicaCompression::Fast if bytes.len() >= super::NATIVE_COMPRESS_THRESHOLD => return,
        ReplicaCompression::Fast => 6,
    };
    let Ok(compressed) = zstd::bulk::compress(bytes, level) else {
        return;
    };
    let size =
        1 + var_len(bytes.len() as u64) + var_len(compressed.len() as u64) + compressed.len();
    if size < out.len() - start {
        out.truncate(start);
        out.push(tag);
        write_native_varu32(out, bytes.len() as u32);
        write_native_varu32(out, compressed.len() as u32);
        out.extend_from_slice(&compressed);
    }
}

/// Stack-inline vocabulary capacity (exceeds the 127-byte compact record
/// vocabulary budget so ordinary table rows allocate zero heap bytes).
const INLINE_VOCAB_BYTES: usize = 160;
/// Stack-inline lookup slot count (covers all common tables up to 16 distinct
/// interned table/column/reference names with zero `HashMap` or `String` allocs).
const INLINE_NAME_SLOTS: usize = 16;

/// One logical record owns its vocabulary. Ordinary rows (<= 16 distinct names
/// and <= 160 vocabulary bytes) stay 100% stack-resident with zero `HashMap`,
/// `String`, or `Vec` heap allocations, spilling transparently for wider rows.
/// Offsets are local to this record, including during WAL replay.
pub struct StorageValueWriter {
    inline_names: [u8; INLINE_VOCAB_BYTES],
    inline_names_len: u16,
    heap_names: Vec<u8>,
    /// `(vocab_offset, text_start, text_len)` inside the active names buffer.
    inline_slots: [(u32, u32, u16); INLINE_NAME_SLOTS],
    inline_slot_len: u8,
    other: Option<HashMap<String, u32>>,
    compression: Option<ReplicaCompression>,
}

impl Default for StorageValueWriter {
    fn default() -> Self {
        Self {
            inline_names: [0u8; INLINE_VOCAB_BYTES],
            inline_names_len: 0,
            heap_names: Vec::new(),
            inline_slots: [(0, 0, 0); INLINE_NAME_SLOTS],
            inline_slot_len: 0,
            other: None,
            compression: None,
        }
    }
}

impl StorageValueWriter {
    /// Spend more CPU on text and blobs at checkpoint time. Both encodings
    /// use the existing native value tags and the same bounded decoder.
    pub fn for_replica(mode: ReplicaCompression) -> Self {
        Self {
            compression: Some(mode),
            ..Self::default()
        }
    }

    /// Reset this writer's per-record vocabulary in O(1) without re-zeroing
    /// the inline stack buffer or dropping heap capacity across rows in a batch.
    #[inline]
    pub fn reset(&mut self) {
        self.inline_names_len = 0;
        self.inline_slot_len = 0;
        self.heap_names.clear();
        if let Some(other) = self.other.as_mut() {
            other.clear();
        }
    }

    #[inline]
    pub fn names(&self) -> &[u8] {
        if self.heap_names.is_empty() {
            &self.inline_names[..self.inline_names_len as usize]
        } else {
            &self.heap_names
        }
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
        let name_bytes = name.as_bytes();
        let name_len = name_bytes.len();
        {
            let buf = self.names();
            let count = self.inline_slot_len as usize;
            for &(offset, start, len) in &self.inline_slots[..count] {
                if len as usize == name_len {
                    let s = start as usize;
                    if &buf[s..s + name_len] == name_bytes {
                        return Some(offset);
                    }
                }
            }
        }
        if let Some(other) = self.other.as_ref() {
            if let Some(&offset) = other.get(name) {
                return Some(offset);
            }
        }
        // Very large row-local vocabularies keep the established inline spelling.
        let len_prefix = var_len(name_len as u64);
        let cur_len = self.names().len();
        let needed = cur_len.checked_add(len_prefix)?.checked_add(name_len)?;
        if name_len > u16::MAX as usize || needed > limit {
            return None;
        }
        let offset = cur_len as u32;
        let text_start = (cur_len + len_prefix) as u32;
        if self.heap_names.is_empty() && needed <= INLINE_VOCAB_BYTES {
            let mut pos = cur_len;
            let mut v = name_len as u32;
            while v >= 0x80 {
                self.inline_names[pos] = (v as u8) | 0x80;
                v >>= 7;
                pos += 1;
            }
            self.inline_names[pos] = v as u8;
            pos += 1;
            self.inline_names[pos..pos + name_len].copy_from_slice(name_bytes);
            self.inline_names_len = (pos + name_len) as u16;
        } else {
            if self.heap_names.is_empty() {
                self.heap_names.reserve(needed.max(256));
                self.heap_names
                    .extend_from_slice(&self.inline_names[..self.inline_names_len as usize]);
            }
            write_native_varu32(&mut self.heap_names, name_len as u32);
            self.heap_names.extend_from_slice(name_bytes);
        }
        let slot_idx = self.inline_slot_len as usize;
        if slot_idx < INLINE_NAME_SLOTS {
            self.inline_slots[slot_idx] = (offset, text_start, name_len as u16);
            self.inline_slot_len = (slot_idx + 1) as u8;
        } else {
            self.other
                .get_or_insert_with(HashMap::new)
                .insert(name.to_owned(), offset);
        }
        Some(offset)
    }

    pub fn write(&mut self, out: &mut Vec<u8>, value: &Value) {
        if let Some(mode) = self.compression {
            match value {
                Value::Text(text) if text.len() >= 256 => {
                    return write_dense(out, value, 0x85, text.as_bytes(), mode);
                }
                Value::Blob(bytes) if bytes.len() >= 256 => {
                    return write_dense(out, value, 0x86, bytes, mode);
                }
                _ => {}
            }
        }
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::native_value::read_native_value;

    #[test]
    fn dense_values_round_trip_using_native_tags_and_never_grow() {
        for value in [
            Value::text("a".repeat(255)),
            Value::text("ação".repeat(160)),
            Value::Blob(vec![42; 1024]),
            Value::Blob((0..=255).collect()),
            Value::text("test".repeat(2048)),
        ] {
            let mut normal = Vec::new();
            StorageValueWriter::default().write(&mut normal, &value);
            let mut dense = Vec::new();
            StorageValueWriter::for_replica(ReplicaCompression::Dense).write(&mut dense, &value);
            assert!(dense.len() <= normal.len());
            match &value {
                Value::Text(s) if s.len() == 255 => assert_eq!(dense, normal),
                Value::Blob(b) if b.len() == 256 => assert_eq!(dense, normal),
                _ => {
                    assert!(matches!(dense[0], 0x85 | 0x86));
                    assert!(dense.len() < 100);
                }
            }
            let mut pos = 0;
            assert_eq!(read_native_value(&dense, &mut pos).unwrap(), value);
            assert_eq!(pos, dense.len());
            let mut fast = Vec::new();
            StorageValueWriter::for_replica(ReplicaCompression::Fast).write(&mut fast, &value);
            assert!(fast.len() <= normal.len());
            let mut pos = 0;
            assert_eq!(read_native_value(&fast, &mut pos).unwrap(), value);
            assert_eq!(pos, fast.len());
            if matches!(&value, Value::Blob(b) if b.len() == 1024) {
                assert!(fast.len() < 100);
            }
        }
    }

    #[test]
    fn busy_mirror_reuses_the_native_encoding_starting_at_two_kib() {
        for size in [2047, 2048, 16384] {
            let bytes = (0..size).map(|n| (n % 79) as u8).collect::<Vec<_>>();
            let value = Value::Blob(bytes.clone());
            let mut fast = Vec::new();
            StorageValueWriter::for_replica(ReplicaCompression::Fast).write(&mut fast, &value);
            let mut expected = Vec::new();
            if size >= 2048 {
                write_native_value(&mut expected, &value);
            } else {
                let compressed = zstd::bulk::compress(&bytes, 6).unwrap();
                expected.push(0x86);
                write_native_varu32(&mut expected, size);
                write_native_varu32(&mut expected, compressed.len() as u32);
                expected.extend_from_slice(&compressed);
            }
            assert_eq!(fast, expected);
        }
    }

    #[test]
    fn storage_value_writer_inline_and_spill_vocab_round_trip() {
        // 1. Common table row (<= 16 names, <= 160 B): stays 100% stack-inline.
        let mut w = StorageValueWriter::default();
        let mut seen = Vec::new();
        for name in ["items", "id", "org_id", "score", "title", "payload"] {
            let off = w
                .intern_name_bounded(name, 127)
                .expect("fits compact budget");
            seen.push((name, off));
        }
        assert!(w.heap_names.is_empty(), "must not spill to heap_names");
        assert!(w.other.is_none(), "must not allocate HashMap");
        for (name, expected_off) in &seen {
            assert_eq!(w.intern_name_bounded(name, 127), Some(*expected_off));
        }
        let mut out = Vec::new();
        w.write(&mut out, &Value::RowRef("items".into(), 42));
        let mut pos = 0;
        let decoded = NativeReader::new(&out, &mut pos)
            .with_reference_names(w.names())
            .value()
            .expect("decode inline rowref");
        assert_eq!(decoded, Value::RowRef("items".into(), 42));

        // 2. Wide row (> 16 distinct names & > 160 B): spills transparently to heap + HashMap.
        let mut wide = StorageValueWriter::default();
        let mut wide_offsets = Vec::new();
        for i in 0..24 {
            let name = format!("wide_column_identifier_{i:02}");
            let off = wide.intern(&name).expect("wide intern");
            wide_offsets.push((name, off));
        }
        assert!(!wide.heap_names.is_empty());
        assert!(wide.other.is_some());
        for (name, expected_off) in &wide_offsets {
            assert_eq!(wide.intern(name), Some(*expected_off));
        }
        let mut wide_out = Vec::new();
        wide.write(
            &mut wide_out,
            &Value::RowRef("wide_column_identifier_23".into(), 99),
        );
        let mut pos = 0;
        let decoded_wide = NativeReader::new(&wide_out, &mut pos)
            .with_reference_names(wide.names())
            .value()
            .expect("decode spilled rowref");
        assert_eq!(
            decoded_wide,
            Value::RowRef("wide_column_identifier_23".into(), 99)
        );
    }
}
