use crate::embedded::{RdbFileError, RdbFileResult};
use crate::native_store::write_native_varu32 as write_varu32;
use reddb_types::Value;

#[path = "native_value/compact.rs"]
mod compact;
pub use compact::{ReplicaCompression, StorageValueWriter};

const NATIVE_COMPRESS_THRESHOLD: usize = 2048;
const NATIVE_ZSTD_LEVEL: i32 = 3;
#[cfg(not(target_family = "wasm"))]
const MAX_TLS_ZSTD_SCRATCH_CAP: usize = 256 * 1024;

#[inline]
fn write_compressed_native_bytes_oneshot(
    buf: &mut Vec<u8>,
    compressed_tag: u8,
    src: &[u8],
) -> bool {
    if let Ok(compressed) = zstd::bulk::compress(src, NATIVE_ZSTD_LEVEL) {
        if compressed.len() < src.len() {
            buf.push(compressed_tag);
            write_varu32(buf, src.len() as u32);
            write_varu32(buf, compressed.len() as u32);
            buf.extend_from_slice(&compressed);
            return true;
        }
    }
    false
}

#[cfg(not(target_family = "wasm"))]
fn write_compressed_native_bytes(buf: &mut Vec<u8>, compressed_tag: u8, src: &[u8]) -> bool {
    use std::cell::RefCell;
    struct TlsZstdState {
        compressor: zstd::bulk::Compressor<'static>,
        scratch: Vec<u8>,
    }
    thread_local! {
        static TLS_ZSTD: RefCell<Option<TlsZstdState>> = const { RefCell::new(None) };
    }
    TLS_ZSTD.with(|cell| {
        let Ok(mut slot) = cell.try_borrow_mut() else {
            return write_compressed_native_bytes_oneshot(buf, compressed_tag, src);
        };
        let state = match slot.as_mut() {
            Some(state) => state,
            None => {
                let Ok(compressor) = zstd::bulk::Compressor::new(NATIVE_ZSTD_LEVEL) else {
                    return false;
                };
                slot.insert(TlsZstdState {
                    compressor,
                    scratch: Vec::new(),
                })
            }
        };
        let bound = zstd::zstd_safe::compress_bound(src.len());
        if state.scratch.len() < bound {
            state.scratch.resize(bound, 0);
        }
        let written = match state
            .compressor
            .compress_to_buffer(src, &mut state.scratch[..bound])
        {
            Ok(n) if n < src.len() => {
                buf.push(compressed_tag);
                write_varu32(buf, src.len() as u32);
                write_varu32(buf, n as u32);
                buf.extend_from_slice(&state.scratch[..n]);
                true
            }
            _ => false,
        };
        if state.scratch.capacity() > MAX_TLS_ZSTD_SCRATCH_CAP {
            state.scratch = Vec::new();
        }
        written
    })
}

#[cfg(target_family = "wasm")]
#[inline]
fn write_compressed_native_bytes(buf: &mut Vec<u8>, compressed_tag: u8, src: &[u8]) -> bool {
    write_compressed_native_bytes_oneshot(buf, compressed_tag, src)
}

#[cfg(not(target_family = "wasm"))]
struct TlsZstdDecompressorState {
    decompressor: zstd::bulk::Decompressor<'static>,
    scratch: Vec<u8>,
}

#[cfg(not(target_family = "wasm"))]
thread_local! {
    static TLS_ZSTD_DECOMPRESS: std::cell::RefCell<Option<TlsZstdDecompressorState>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(all(test, not(target_family = "wasm")))]
fn tls_zstd_decompress_scratch_capacity() -> usize {
    TLS_ZSTD_DECOMPRESS.with(|cell| {
        cell.borrow()
            .as_ref()
            .map_or(0, |state| state.scratch.capacity())
    })
}

fn decompress_native_bytes_oneshot(compressed: &[u8], original: usize) -> RdbFileResult<Vec<u8>> {
    let decoded = zstd::bulk::decompress(compressed, original).map_err(invalid)?;
    if decoded.len() != original {
        return Err(invalid("native compressed value length mismatch"));
    }
    Ok(decoded)
}

#[cfg(not(target_family = "wasm"))]
fn decompress_native_bytes_with<R>(
    compressed: &[u8],
    original: usize,
    consume: impl FnOnce(&[u8]) -> RdbFileResult<R>,
) -> RdbFileResult<R> {
    TLS_ZSTD_DECOMPRESS.with(|cell| {
        let Ok(mut slot) = cell.try_borrow_mut() else {
            let decoded = decompress_native_bytes_oneshot(compressed, original)?;
            return consume(&decoded);
        };
        let state = match slot.as_mut() {
            Some(state) => state,
            None => {
                let decompressor = zstd::bulk::Decompressor::new().map_err(invalid)?;
                slot.insert(TlsZstdDecompressorState {
                    decompressor,
                    scratch: Vec::new(),
                })
            }
        };
        if original > MAX_TLS_ZSTD_SCRATCH_CAP {
            let decoded = state
                .decompressor
                .decompress(compressed, original)
                .map_err(invalid)?;
            if decoded.len() != original {
                return Err(invalid("native compressed value length mismatch"));
            }
            return consume(&decoded);
        }
        if state.scratch.len() < original {
            state.scratch.resize(original, 0);
        }
        let decompress_result = state
            .decompressor
            .decompress_to_buffer(compressed, &mut state.scratch[..original]);
        let result = match decompress_result {
            Ok(written) if written == original => consume(&state.scratch[..written]),
            Ok(_) => Err(invalid("native compressed value length mismatch")),
            Err(err) => Err(invalid(err)),
        };
        if state.scratch.capacity() > MAX_TLS_ZSTD_SCRATCH_CAP {
            state.scratch = Vec::new();
        }
        result
    })
}

#[cfg(target_family = "wasm")]
#[inline]
fn decompress_native_bytes_with<R>(
    compressed: &[u8],
    original: usize,
    consume: impl FnOnce(&[u8]) -> RdbFileResult<R>,
) -> RdbFileResult<R> {
    let decoded = decompress_native_bytes_oneshot(compressed, original)?;
    consume(&decoded)
}

#[cfg(not(target_family = "wasm"))]
fn decompress_native_bytes_owned(compressed: &[u8], original: usize) -> RdbFileResult<Vec<u8>> {
    TLS_ZSTD_DECOMPRESS.with(|cell| {
        let Ok(mut slot) = cell.try_borrow_mut() else {
            return decompress_native_bytes_oneshot(compressed, original);
        };
        let state = match slot.as_mut() {
            Some(state) => state,
            None => {
                let decompressor = zstd::bulk::Decompressor::new().map_err(invalid)?;
                slot.insert(TlsZstdDecompressorState {
                    decompressor,
                    scratch: Vec::new(),
                })
            }
        };
        let decoded = state
            .decompressor
            .decompress(compressed, original)
            .map_err(invalid)?;
        if decoded.len() != original {
            return Err(invalid("native compressed value length mismatch"));
        }
        Ok(decoded)
    })
}

#[cfg(target_family = "wasm")]
#[inline]
fn decompress_native_bytes_owned(compressed: &[u8], original: usize) -> RdbFileResult<Vec<u8>> {
    decompress_native_bytes_oneshot(compressed, original)
}

fn invalid(error: impl std::fmt::Display) -> RdbFileError {
    RdbFileError::InvalidOperation(error.to_string())
}

#[derive(Debug)]
pub struct DecodeBudget {
    pub limit_bytes: usize,
    pub used_bytes: usize,
}

impl DecodeBudget {
    pub fn new(limit_bytes: usize) -> Self {
        Self {
            limit_bytes,
            used_bytes: 0,
        }
    }
    pub fn charge(&mut self, bytes: usize) -> RdbFileResult<()> {
        let required_bytes =
            self.used_bytes
                .checked_add(bytes)
                .ok_or(RdbFileError::ReadLimitExceeded {
                    required_bytes: usize::MAX,
                    limit_bytes: self.limit_bytes,
                })?;
        if required_bytes > self.limit_bytes {
            return Err(RdbFileError::ReadLimitExceeded {
                required_bytes,
                limit_bytes: self.limit_bytes,
            });
        }
        self.used_bytes = required_bytes;
        Ok(())
    }
    pub fn elements<T>(&mut self, count: usize) -> RdbFileResult<()> {
        let bytes =
            count
                .checked_mul(std::mem::size_of::<T>())
                .ok_or(RdbFileError::ReadLimitExceeded {
                    required_bytes: usize::MAX,
                    limit_bytes: self.limit_bytes,
                })?;
        self.charge(bytes)
    }
    pub fn map<K, V>(&mut self, count: usize) -> RdbFileResult<()> {
        if count == 0 {
            return Ok(());
        }
        let bytes = count
            .max(2)
            .checked_next_power_of_two()
            .and_then(|capacity| capacity.checked_mul(3))
            .and_then(|capacity| capacity.checked_mul(std::mem::size_of::<(K, V)>() + 1))
            .and_then(|bytes| bytes.checked_add(64))
            .ok_or(RdbFileError::ReadLimitExceeded {
                required_bytes: usize::MAX,
                limit_bytes: self.limit_bytes,
            })?;
        self.charge(bytes)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BorrowedGroupValue<'a> {
    Null,
    Bool(bool),
    Int(i64),
    BigInt(i64),
    UInt(u64),
    Uuid([u8; 16]),
    Text(&'a str),
    Unsupported,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum BorrowedNumber {
    Null,
    Int(i64),
    BigInt(i64),
    Float(f64),
    Other,
}

pub struct NativeReader<'a, 'p> {
    data: &'a [u8],
    reference_names: &'a [u8],
    position: &'p mut usize,
    budget: Option<&'p mut DecodeBudget>,
}

impl<'a, 'p> NativeReader<'a, 'p> {
    pub fn new(data: &'a [u8], position: &'p mut usize) -> Self {
        Self {
            data,
            reference_names: &[],
            position,
            budget: None,
        }
    }
    pub fn with_budget(
        data: &'a [u8],
        position: &'p mut usize,
        budget: &'p mut DecodeBudget,
    ) -> Self {
        Self {
            data,
            reference_names: &[],
            position,
            budget: Some(budget),
        }
    }
    pub fn with_reference_names(mut self, names: &'a [u8]) -> Self {
        self.reference_names = names;
        self
    }
    pub fn reserve_bytes(&mut self, bytes: usize) -> RdbFileResult<()> {
        match self.budget.as_mut() {
            Some(budget) => budget.charge(bytes),
            None => Ok(()),
        }
    }
    pub fn reserve_elements<T>(&mut self, count: usize) -> RdbFileResult<()> {
        match self.budget.as_mut() {
            Some(budget) => budget.elements::<T>(count),
            None => Ok(()),
        }
    }
    pub fn reserve_map<K, V>(&mut self, count: usize) -> RdbFileResult<()> {
        match self.budget.as_mut() {
            Some(budget) => budget.map::<K, V>(count),
            None => Ok(()),
        }
    }
    pub fn owned_bytes(&mut self) -> RdbFileResult<Vec<u8>> {
        let bytes = self.bytes()?;
        self.reserve_bytes(bytes.len())?;
        Ok(bytes.to_vec())
    }
    fn text(&mut self, compressed: bool) -> RdbFileResult<Value> {
        if compressed {
            let (original, compressed_bytes) = self.read_compressed_frame()?;
            self.reserve_bytes(original)?;
            self.reserve_bytes(original.saturating_add(2 * std::mem::size_of::<usize>()))?;
            return decompress_native_bytes_with(compressed_bytes, original, |decoded| {
                let text = std::str::from_utf8(decoded).map_err(invalid)?;
                Ok(Value::text_str(text))
            });
        }
        let bytes = self.bytes()?;
        self.reserve_bytes(bytes.len().saturating_add(2 * std::mem::size_of::<usize>()))?;
        let text = std::str::from_utf8(bytes).map_err(invalid)?;
        Ok(Value::text_str(text))
    }
    pub fn remaining(&self) -> usize {
        self.data.len().saturating_sub(*self.position)
    }
    pub fn take(&mut self, size: usize) -> RdbFileResult<&'a [u8]> {
        let end = self
            .position
            .checked_add(size)
            .ok_or_else(|| invalid("native payload offset overflow"))?;
        let bytes = self
            .data
            .get(*self.position..end)
            .ok_or_else(|| invalid("truncated native payload"))?;
        *self.position = end;
        Ok(bytes)
    }
    pub fn fixed<const N: usize>(&mut self) -> RdbFileResult<[u8; N]> {
        Ok(self
            .take(N)?
            .try_into()
            .expect("checked native payload length"))
    }
    pub fn byte(&mut self) -> RdbFileResult<u8> {
        Ok(self.fixed::<1>()?[0])
    }
    pub fn variable_u32(&mut self) -> RdbFileResult<u32> {
        crate::native_store::read_native_varu32(
            self.data,
            self.position,
            "truncated native payload varu32",
        )
    }
    pub fn variable_u64(&mut self) -> RdbFileResult<u64> {
        crate::native_store::read_native_varu64(
            self.data,
            self.position,
            "truncated native payload varu64",
        )
    }
    pub fn length(&mut self) -> RdbFileResult<usize> {
        usize::try_from(self.variable_u32()?).map_err(invalid)
    }
    pub fn count(&mut self, minimum_bytes: usize) -> RdbFileResult<usize> {
        assert!(minimum_bytes > 0);
        let count = self.length()?;
        if count > self.remaining() / minimum_bytes {
            return Err(invalid("native payload count exceeds remaining bytes"));
        }
        Ok(count)
    }
    pub fn bytes(&mut self) -> RdbFileResult<&'a [u8]> {
        let size = self.length()?;
        self.take(size)
    }
    pub fn f32_vector(&mut self) -> RdbFileResult<Vec<f32>> {
        let count = self.count(4)?;
        self.reserve_elements::<f32>(count)?;
        let (words, _) = self.take(count * 4)?.as_chunks::<4>();
        Ok(words.iter().copied().map(f32::from_le_bytes).collect())
    }
    pub fn string(&mut self) -> RdbFileResult<String> {
        String::from_utf8(self.owned_bytes()?).map_err(invalid)
    }
    pub fn reference_name(&mut self) -> RdbFileResult<&'a str> {
        let mut at = self.variable_u32()? as usize;
        let bytes = NativeReader::new(self.reference_names, &mut at).bytes()?;
        self.reserve_bytes(bytes.len())?;
        std::str::from_utf8(bytes).map_err(invalid)
    }
    pub fn reference_names(&self) -> &'a [u8] {
        self.reference_names
    }
    pub fn str_slice(&mut self) -> RdbFileResult<&'a str> {
        std::str::from_utf8(self.bytes()?).map_err(invalid)
    }
    #[inline]
    pub fn skip_value(&mut self) -> RdbFileResult<()> {
        let tag = self.byte()?;
        self.skip_value_after_tag(tag)
    }
    #[inline]
    pub fn skip_value_and_tag(&mut self) -> RdbFileResult<u8> {
        let tag = self.byte()?;
        self.skip_value_after_tag(tag)?;
        Ok(tag)
    }
    #[inline]
    pub fn read_aggregate_f64(&mut self) -> RdbFileResult<Option<f64>> {
        let tag = self.byte()?;
        match tag {
            1 => Ok(Some(if self.byte()? != 0 { 1.0 } else { 0.0 })),
            2 => Ok(Some(i64::from_le_bytes(self.fixed()?) as f64)),
            3 => Ok(Some(u64::from_le_bytes(self.fixed()?) as f64)),
            4 => Ok(Some(f64::from_le_bytes(self.fixed()?))),
            26 => Ok(Some(reddb_types::types::decimal_to_f64(
                i64::from_le_bytes(self.fixed()?),
            ))),
            43 => Ok(Some(i64::from_le_bytes(self.fixed()?) as f64)),
            0xd9 | 0xda => {
                let n = self.variable_u64()?;
                Ok(Some((((n >> 1) as i64) ^ -((n & 1) as i64)) as f64))
            }
            0xdb => Ok(Some(self.variable_u64()? as f64)),
            other => {
                self.skip_value_after_tag(other)?;
                Ok(None)
            }
        }
    }
    #[inline]
    pub fn read_number(&mut self) -> RdbFileResult<BorrowedNumber> {
        let tag = self.byte()?;
        match tag {
            0 => Ok(BorrowedNumber::Null),
            2 => Ok(BorrowedNumber::Int(i64::from_le_bytes(self.fixed()?))),
            43 => Ok(BorrowedNumber::BigInt(i64::from_le_bytes(self.fixed()?))),
            4 => Ok(BorrowedNumber::Float(f64::from_le_bytes(self.fixed()?))),
            0xd9 | 0xda => {
                let n = self.variable_u64()?;
                let n = ((n >> 1) as i64) ^ -((n & 1) as i64);
                Ok(if tag == 0xd9 {
                    BorrowedNumber::BigInt(n)
                } else {
                    BorrowedNumber::Int(n)
                })
            }
            other => {
                self.skip_value_after_tag(other)?;
                Ok(BorrowedNumber::Other)
            }
        }
    }
    #[inline]
    pub fn read_borrowed_group_value(&mut self) -> RdbFileResult<BorrowedGroupValue<'a>> {
        let tag = self.byte()?;
        match tag {
            0 => Ok(BorrowedGroupValue::Null),
            1 => Ok(BorrowedGroupValue::Bool(self.byte()? != 0)),
            2 => Ok(BorrowedGroupValue::Int(i64::from_le_bytes(self.fixed()?))),
            3 => Ok(BorrowedGroupValue::UInt(u64::from_le_bytes(self.fixed()?))),
            5 => Ok(BorrowedGroupValue::Text(self.str_slice()?)),
            13 => Ok(BorrowedGroupValue::Uuid(self.fixed()?)),
            43 => Ok(BorrowedGroupValue::BigInt(i64::from_le_bytes(
                self.fixed()?,
            ))),
            0xd9 => {
                let n = self.variable_u64()?;
                Ok(BorrowedGroupValue::BigInt(
                    ((n >> 1) as i64) ^ -((n & 1) as i64),
                ))
            }
            0xda => {
                let n = self.variable_u64()?;
                Ok(BorrowedGroupValue::Int(
                    ((n >> 1) as i64) ^ -((n & 1) as i64),
                ))
            }
            0xdb => Ok(BorrowedGroupValue::UInt(self.variable_u64()?)),
            other => {
                self.skip_value_after_tag(other)?;
                Ok(BorrowedGroupValue::Unsupported)
            }
        }
    }
    fn skip_value_after_tag(&mut self, first_tag: u8) -> RdbFileResult<()> {
        if first_tag != 28 {
            return self.skip_atom(first_tag);
        }
        let max_depth = reddb_types::utils::json::JSON_MAX_NESTING_DEPTH as usize;
        let first_count = self.count(1)?;
        if first_count == 0 {
            return Ok(());
        }
        let mut inline_stack = [0usize; 16];
        inline_stack[0] = first_count;
        let mut inline_len = 1usize;
        let mut heap_stack: Vec<usize> = Vec::new();
        loop {
            let tag = self.byte()?;
            let depth = inline_len + heap_stack.len();
            if (tag == 28 || (0xdc..=0xdf).contains(&tag)) && depth >= max_depth {
                return Err(invalid("native value array nesting limit exceeded"));
            }
            if tag == 28 {
                let count = self.count(1)?;
                if count != 0 {
                    if heap_stack.is_empty() && inline_len < inline_stack.len() {
                        inline_stack[inline_len] = count;
                        inline_len += 1;
                    } else {
                        heap_stack.push(count);
                    }
                    continue;
                }
            } else {
                self.skip_atom(tag)?;
            }
            loop {
                if let Some(rem) = heap_stack.last_mut() {
                    *rem -= 1;
                    if *rem != 0 {
                        break;
                    }
                    heap_stack.pop();
                } else if inline_len > 0 {
                    inline_stack[inline_len - 1] -= 1;
                    if inline_stack[inline_len - 1] != 0 {
                        break;
                    }
                    inline_len -= 1;
                } else {
                    return Ok(());
                }
                if inline_len == 0 && heap_stack.is_empty() {
                    return Ok(());
                }
            }
        }
    }
    #[inline]
    fn skip_atom(&mut self, tag: u8) -> RdbFileResult<()> {
        match tag {
            0 => Ok(()),
            1 | 27 => {
                let _ = self.take(1)?;
                Ok(())
            }
            2 | 3 | 4 | 7 | 8 | 21 | 26 | 29 | 32 | 36 | 43 => {
                let _ = self.take(8)?;
                Ok(())
            }
            5 | 6 | 12 | 14 | 15 | 19 | 20 | 46 | 48 | 49 | 50 | 52 | 54 => {
                let _ = self.bytes()?;
                Ok(())
            }
            9 => {
                if self.byte()? == 4 {
                    let _ = self.take(4)?;
                } else {
                    let _ = self.take(16)?;
                }
                Ok(())
            }
            10 => {
                let _ = self.take(6)?;
                Ok(())
            }
            11 => {
                let count = self.count(4)?;
                let bytes = count
                    .checked_mul(4)
                    .ok_or_else(|| invalid("native vector length overflow"))?;
                let _ = self.take(bytes)?;
                Ok(())
            }
            13 | 31 => {
                let _ = self.take(16)?;
                Ok(())
            }
            16 | 17 | 45 => {
                let _ = self.bytes()?;
                let _ = self.take(8)?;
                Ok(())
            }
            18 | 38 | 41 => {
                let _ = self.take(3)?;
                Ok(())
            }
            22 | 24 | 25 | 30 | 34 | 35 | 42 | 47 => {
                let _ = self.take(4)?;
                Ok(())
            }
            23 | 40 => {
                let _ = self.take(5)?;
                Ok(())
            }
            33 | 37 | 39 => {
                let _ = self.take(2)?;
                Ok(())
            }
            44 => {
                let _ = self.bytes()?;
                let _ = self.bytes()?;
                Ok(())
            }
            51 => {
                let _ = self.bytes()?;
                let _ = self.take(9)?;
                Ok(())
            }
            53 => {
                let _ = self.take(10)?;
                Ok(())
            }
            0x85 | 0x86 => {
                let _ = self.length()?;
                let _ = self.bytes()?;
                Ok(())
            }
            0xd0..=0xd5 => {
                let _ = self.variable_u32()?;
                if tag & 1 != 0 {
                    let _ = self.variable_u64()?;
                } else {
                    let _ = self.take(8)?;
                }
                Ok(())
            }
            0xd6..=0xd8 => {
                let _ = self.bytes()?;
                let _ = self.variable_u64()?;
                Ok(())
            }
            0xd9..=0xdb => {
                let _ = self.variable_u64()?;
                Ok(())
            }
            0xdc | 0xdd => {
                let count = self.count(1)?;
                for _ in 0..count {
                    let _ = self.variable_u64()?;
                }
                Ok(())
            }
            0xde | 0xdf => {
                let count = self.count(8)?;
                let bytes = count
                    .checked_mul(8)
                    .ok_or_else(|| invalid("native array length overflow"))?;
                let _ = self.take(bytes)?;
                Ok(())
            }
            _ => Err(invalid(format!("Unknown Value type: {tag}"))),
        }
    }
    pub fn value(&mut self) -> RdbFileResult<Value> {
        read_native_value_from_reader(self)
    }
    fn read_compressed_frame(&mut self) -> RdbFileResult<(usize, &'a [u8])> {
        let original = self.length()?;
        let compressed = self.bytes()?;
        let content_size = zstd::zstd_safe::get_frame_content_size(compressed)
            .map_err(|_| invalid("invalid native compressed value frame"))?;
        if let Some(size) = content_size {
            let expected = u64::try_from(original).map_err(invalid)?;
            if size != expected {
                return Err(invalid("native compressed value length mismatch"));
            }
        }
        Ok((original, compressed))
    }
    fn compressed(&mut self) -> RdbFileResult<Vec<u8>> {
        let (original, compressed_bytes) = self.read_compressed_frame()?;
        self.reserve_bytes(original)?;
        decompress_native_bytes_owned(compressed_bytes, original)
    }
}

pub fn read_native_value(data: &[u8], position: &mut usize) -> RdbFileResult<Value> {
    read_native_value_from_reader(&mut NativeReader::new(data, position))
}

fn read_native_value_from_reader(reader: &mut NativeReader<'_, '_>) -> RdbFileResult<Value> {
    let mut arrays: Vec<(usize, Vec<Value>)> = Vec::new();
    loop {
        let tag = reader.byte()?;
        if (tag == 28 || (0xdc..=0xdf).contains(&tag))
            && arrays.len() >= reddb_types::utils::json::JSON_MAX_NESTING_DEPTH as usize
        {
            return Err(invalid("native value array nesting limit exceeded"));
        }
        let mut value = if tag == 28 {
            let count = reader.count(1)?;
            if count != 0 {
                reader.reserve_elements::<Value>(count)?;
                if arrays.len() == arrays.capacity() {
                    let capacity_next = arrays.capacity().max(2) * 2;
                    reader.reserve_elements::<(usize, Vec<Value>)>(capacity_next)?;
                    arrays.reserve_exact(capacity_next - arrays.len());
                }
                arrays.push((count, Vec::with_capacity(count)));
                continue;
            }
            Value::Array(Vec::new())
        } else {
            read_atom(reader, tag)?
        };
        loop {
            let Some((remaining, items)) = arrays.last_mut() else {
                return Ok(value);
            };
            items.push(value);
            *remaining -= 1;
            if *remaining != 0 {
                break;
            }
            value = Value::Array(arrays.pop().expect("completed native array frame").1);
        }
    }
}

fn read_atom(reader: &mut NativeReader<'_, '_>, tag: u8) -> RdbFileResult<Value> {
    use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
    Ok(match tag {
        0xd0..=0xd8 => compact::read_reference(reader, tag)?,
        0xd9 => compact::read_bigint(reader)?,
        0xda | 0xdb => compact::read_integer(reader, tag == 0xda)?,
        0xdc..=0xdf => compact::read_array(reader, tag)?,
        0 => Value::Null,
        1 => Value::Boolean(reader.byte()? != 0),
        2 => Value::Integer(i64::from_le_bytes(reader.fixed()?)),
        3 => Value::UnsignedInteger(u64::from_le_bytes(reader.fixed()?)),
        4 => Value::Float(f64::from_le_bytes(reader.fixed()?)),
        5 => reader.text(false)?,
        6 => Value::Blob(reader.owned_bytes()?),
        7 => Value::Timestamp(i64::from_le_bytes(reader.fixed()?)),
        8 => Value::Duration(i64::from_le_bytes(reader.fixed()?)),
        9 => {
            if reader.byte()? == 4 {
                Value::IpAddr(IpAddr::V4(Ipv4Addr::from(reader.fixed::<4>()?)))
            } else {
                Value::IpAddr(IpAddr::V6(Ipv6Addr::from(reader.fixed::<16>()?)))
            }
        }
        10 => Value::MacAddr(reader.fixed()?),
        11 => Value::Vector(reader.f32_vector()?),
        12 => Value::Json(reader.owned_bytes()?),
        13 => Value::Uuid(reader.fixed()?),
        14 => Value::NodeRef(reader.string()?),
        15 => Value::EdgeRef(reader.string()?),
        16 => Value::VectorRef(reader.string()?.into(), u64::from_le_bytes(reader.fixed()?)),
        17 => Value::RowRef(reader.string()?.into(), u64::from_le_bytes(reader.fixed()?)),
        18 => Value::Color(reader.fixed()?),
        19 => Value::Email(reader.string()?),
        20 => Value::Url(reader.string()?),
        21 => Value::Phone(u64::from_le_bytes(reader.fixed()?)),
        22 => Value::Semver(u32::from_le_bytes(reader.fixed()?)),
        23 => Value::Cidr(u32::from_le_bytes(reader.fixed()?), reader.byte()?),
        24 => Value::Date(i32::from_le_bytes(reader.fixed()?)),
        25 => Value::Time(u32::from_le_bytes(reader.fixed()?)),
        26 => Value::Decimal(i64::from_le_bytes(reader.fixed()?)),
        27 => Value::EnumValue(reader.byte()?),
        29 => Value::TimestampMs(i64::from_le_bytes(reader.fixed()?)),
        30 => Value::Ipv4(u32::from_le_bytes(reader.fixed()?)),
        31 => Value::Ipv6(reader.fixed()?),
        32 => Value::Subnet(
            u32::from_le_bytes(reader.fixed()?),
            u32::from_le_bytes(reader.fixed()?),
        ),
        33 => Value::Port(u16::from_le_bytes(reader.fixed()?)),
        34 => Value::Latitude(i32::from_le_bytes(reader.fixed()?)),
        35 => Value::Longitude(i32::from_le_bytes(reader.fixed()?)),
        36 => Value::GeoPoint(
            i32::from_le_bytes(reader.fixed()?),
            i32::from_le_bytes(reader.fixed()?),
        ),
        37 => Value::Country2(reader.fixed()?),
        38 => Value::Country3(reader.fixed()?),
        39 => Value::Lang2(reader.fixed()?),
        40 => Value::Lang5(reader.fixed()?),
        41 => Value::Currency(reader.fixed()?),
        42 => Value::ColorAlpha(reader.fixed()?),
        43 => Value::BigInt(i64::from_le_bytes(reader.fixed()?)),
        44 => Value::key_ref(reader.string()?, reader.string()?),
        45 => Value::DocRef(reader.string()?.into(), u64::from_le_bytes(reader.fixed()?)),
        46 => Value::TableRef(reader.string()?),
        47 => Value::PageRef(u32::from_le_bytes(reader.fixed()?)),
        48 => Value::Secret(reader.owned_bytes()?),
        49 => Value::Password(reader.string()?),
        50 => Value::AssetCode(reader.string()?),
        51 => {
            let asset_code = reader.string()?;
            let scale = reader.byte()?;
            let minor_units = i64::from_le_bytes(reader.fixed()?);
            Value::money(asset_code, minor_units, scale)
        }
        52 => Value::DecimalText(reader.string()?),
        53 => {
            let unit = reddb_types::TemperatureUnit::from_byte(reader.byte()?)
                .ok_or_else(|| invalid("invalid temperature unit"))?;
            let scale = reader.byte()?;
            let minor_units = i64::from_le_bytes(reader.fixed()?);
            Value::Temperature(
                reddb_types::Temperature::new(minor_units, scale, unit).map_err(invalid)?,
            )
        }
        54 => {
            let bytes = reader.bytes()?;
            if bytes.len() > reddb_types::cron::MAX_ENCODED_LEN {
                return Err(invalid("cron payload is too long"));
            }
            reader.reserve_elements::<reddb_types::CronSchedule>(1)?;
            reader.reserve_bytes(bytes.len().saturating_mul(2))?;
            let encoded = std::str::from_utf8(bytes).map_err(invalid)?;
            let value = reddb_types::CronSchedule::from_encoded(encoded).map_err(invalid)?;
            Value::Cron(std::sync::Arc::new(value))
        }
        0x85 => reader.text(true)?,
        0x86 => Value::Blob(reader.compressed()?),
        _ => return Err(invalid(format!("Unknown Value type: {tag}"))),
    })
}

/// Encodes a [`Value`] in native binary format without per-value ZSTD
/// compression on top-level `Value::Blob` payloads (e.g. payloads that are
/// already LZ4-compressed). Emits the standard uncompressed blob tag (`6`),
/// readable by every native decoder.
pub fn write_native_value_uncompressed(buf: &mut Vec<u8>, value: &Value) {
    match value {
        Value::Blob(bytes) => {
            buf.push(6);
            write_varu32(buf, bytes.len() as u32);
            buf.extend_from_slice(bytes);
        }
        other => write_native_value(buf, other),
    }
}

pub fn write_native_value(buf: &mut Vec<u8>, value: &Value) {
    use std::net::IpAddr;
    match value {
        Value::Null => buf.push(0),
        Value::Boolean(b) => {
            buf.push(1);
            buf.push(if *b { 1 } else { 0 });
        }
        Value::Integer(i) => {
            buf.push(2);
            buf.extend_from_slice(&i.to_le_bytes());
        }
        Value::UnsignedInteger(u) => {
            buf.push(3);
            buf.extend_from_slice(&u.to_le_bytes());
        }
        Value::Float(f) => {
            buf.push(4);
            buf.extend_from_slice(&f.to_le_bytes());
        }
        Value::Text(s) => {
            if s.len() >= NATIVE_COMPRESS_THRESHOLD
                && write_compressed_native_bytes(buf, 0x85, s.as_bytes())
            {
                return;
            }
            buf.push(5);
            write_varu32(buf, s.len() as u32);
            buf.extend_from_slice(s.as_bytes());
        }
        Value::Blob(bytes) => {
            if bytes.len() >= NATIVE_COMPRESS_THRESHOLD
                && write_compressed_native_bytes(buf, 0x86, bytes.as_slice())
            {
                return;
            }
            buf.push(6);
            write_varu32(buf, bytes.len() as u32);
            buf.extend_from_slice(bytes);
        }
        Value::Timestamp(t) => {
            buf.push(7);
            buf.extend_from_slice(&t.to_le_bytes());
        }
        Value::Duration(d) => {
            buf.push(8);
            buf.extend_from_slice(&d.to_le_bytes());
        }
        Value::IpAddr(ip) => {
            buf.push(9);
            match ip {
                IpAddr::V4(v4) => {
                    buf.push(4);
                    buf.extend_from_slice(&v4.octets());
                }
                IpAddr::V6(v6) => {
                    buf.push(6);
                    buf.extend_from_slice(&v6.octets());
                }
            }
        }
        Value::MacAddr(mac) => {
            buf.push(10);
            buf.extend_from_slice(mac);
        }
        Value::Vector(vec) => {
            buf.push(11);
            write_varu32(buf, vec.len() as u32);
            for f in vec {
                buf.extend_from_slice(&f.to_le_bytes());
            }
        }
        Value::Json(bytes) => {
            buf.push(12);
            write_varu32(buf, bytes.len() as u32);
            buf.extend_from_slice(bytes);
        }
        Value::Uuid(uuid) => {
            buf.push(13);
            buf.extend_from_slice(uuid);
        }
        Value::NodeRef(s) => {
            buf.push(14);
            write_varu32(buf, s.len() as u32);
            buf.extend_from_slice(s.as_bytes());
        }
        Value::EdgeRef(s) => {
            buf.push(15);
            write_varu32(buf, s.len() as u32);
            buf.extend_from_slice(s.as_bytes());
        }
        Value::VectorRef(s, id) => {
            buf.push(16);
            write_varu32(buf, s.len() as u32);
            buf.extend_from_slice(s.as_bytes());
            buf.extend_from_slice(&id.to_le_bytes());
        }
        Value::RowRef(s, id) => {
            buf.push(17);
            write_varu32(buf, s.len() as u32);
            buf.extend_from_slice(s.as_bytes());
            buf.extend_from_slice(&id.to_le_bytes());
        }
        Value::Color(rgb) => {
            buf.push(18);
            buf.extend_from_slice(rgb);
        }
        Value::Email(s) => {
            buf.push(19);
            write_varu32(buf, s.len() as u32);
            buf.extend_from_slice(s.as_bytes());
        }
        Value::Url(s) => {
            buf.push(20);
            write_varu32(buf, s.len() as u32);
            buf.extend_from_slice(s.as_bytes());
        }
        Value::Phone(n) => {
            buf.push(21);
            buf.extend_from_slice(&n.to_le_bytes());
        }
        Value::Semver(v) => {
            buf.push(22);
            buf.extend_from_slice(&v.to_le_bytes());
        }
        Value::Cidr(ip, prefix) => {
            buf.push(23);
            buf.extend_from_slice(&ip.to_le_bytes());
            buf.push(*prefix);
        }
        Value::Date(d) => {
            buf.push(24);
            buf.extend_from_slice(&d.to_le_bytes());
        }
        Value::Time(t) => {
            buf.push(25);
            buf.extend_from_slice(&t.to_le_bytes());
        }
        Value::Decimal(v) => {
            buf.push(26);
            buf.extend_from_slice(&v.to_le_bytes());
        }
        Value::EnumValue(i) => {
            buf.push(27);
            buf.push(*i);
        }
        Value::Array(elems) => {
            buf.push(28);
            write_varu32(buf, elems.len() as u32);
            for elem in elems {
                write_native_value(buf, elem);
            }
        }
        Value::TimestampMs(v) => {
            buf.push(29);
            buf.extend_from_slice(&v.to_le_bytes());
        }
        Value::Ipv4(v) => {
            buf.push(30);
            buf.extend_from_slice(&v.to_le_bytes());
        }
        Value::Ipv6(bytes) => {
            buf.push(31);
            buf.extend_from_slice(bytes);
        }
        Value::Subnet(ip, mask) => {
            buf.push(32);
            buf.extend_from_slice(&ip.to_le_bytes());
            buf.extend_from_slice(&mask.to_le_bytes());
        }
        Value::Port(v) => {
            buf.push(33);
            buf.extend_from_slice(&v.to_le_bytes());
        }
        Value::Latitude(v) => {
            buf.push(34);
            buf.extend_from_slice(&v.to_le_bytes());
        }
        Value::Longitude(v) => {
            buf.push(35);
            buf.extend_from_slice(&v.to_le_bytes());
        }
        Value::GeoPoint(lat, lon) => {
            buf.push(36);
            buf.extend_from_slice(&lat.to_le_bytes());
            buf.extend_from_slice(&lon.to_le_bytes());
        }
        Value::Country2(c) => {
            buf.push(37);
            buf.extend_from_slice(c);
        }
        Value::Country3(c) => {
            buf.push(38);
            buf.extend_from_slice(c);
        }
        Value::Lang2(c) => {
            buf.push(39);
            buf.extend_from_slice(c);
        }
        Value::Lang5(c) => {
            buf.push(40);
            buf.extend_from_slice(c);
        }
        Value::Currency(c) => {
            buf.push(41);
            buf.extend_from_slice(c);
        }
        Value::AssetCode(code) => {
            buf.push(50);
            write_varu32(buf, code.len() as u32);
            buf.extend_from_slice(code.as_bytes());
        }
        Value::Money(money) => {
            buf.push(51);
            write_varu32(buf, money.asset_code.len() as u32);
            buf.extend_from_slice(money.asset_code.as_bytes());
            buf.push(money.scale);
            buf.extend_from_slice(&money.minor_units.to_le_bytes());
        }
        Value::ColorAlpha(rgba) => {
            buf.push(42);
            buf.extend_from_slice(rgba);
        }
        Value::BigInt(v) => {
            buf.push(43);
            buf.extend_from_slice(&v.to_le_bytes());
        }
        Value::KeyRef(pair) => {
            buf.push(44);
            write_varu32(buf, pair.0.len() as u32);
            buf.extend_from_slice(pair.0.as_bytes());
            write_varu32(buf, pair.1.len() as u32);
            buf.extend_from_slice(pair.1.as_bytes());
        }
        Value::DocRef(col, id) => {
            buf.push(45);
            write_varu32(buf, col.len() as u32);
            buf.extend_from_slice(col.as_bytes());
            buf.extend_from_slice(&id.to_le_bytes());
        }
        Value::TableRef(name) => {
            buf.push(46);
            write_varu32(buf, name.len() as u32);
            buf.extend_from_slice(name.as_bytes());
        }
        Value::PageRef(page_id) => {
            buf.push(47);
            buf.extend_from_slice(&page_id.to_le_bytes());
        }
        Value::Secret(bytes) => {
            buf.push(48);
            write_varu32(buf, bytes.len() as u32);
            buf.extend_from_slice(bytes);
        }
        Value::Password(hash) => {
            buf.push(49);
            write_varu32(buf, hash.len() as u32);
            buf.extend_from_slice(hash.as_bytes());
        }
        Value::DecimalText(value) => {
            buf.push(52);
            write_varu32(buf, value.len() as u32);
            buf.extend_from_slice(value.as_bytes());
        }
        Value::Cron(value) => {
            buf.push(54);
            let encoded = value.as_str().as_bytes();
            write_varu32(buf, encoded.len() as u32);
            buf.extend_from_slice(encoded);
        }
        Value::Temperature(value) => {
            buf.push(53);
            buf.push(value.unit() as u8);
            buf.push(value.scale());
            buf.extend_from_slice(&value.minor_units().to_le_bytes());
        }
    }
}

pub fn required_file_capabilities_for_data_type(data_type: reddb_types::DataType) -> u64 {
    match data_type {
        reddb_types::DataType::Temperature => crate::FILE_CAPABILITY_TEMPERATURE,
        reddb_types::DataType::Array
        | reddb_types::DataType::RowRef
        | reddb_types::DataType::VectorRef
        | reddb_types::DataType::DocRef => crate::file_format::FILE_CAPABILITY_COMPACT_VALUES,
        reddb_types::DataType::Cron => crate::file_format::FILE_CAPABILITY_CRON,
        _ => 0,
    }
}

pub fn required_file_capabilities(value: &Value) -> u64 {
    match value {
        Value::Cron(_) => required_file_capabilities_for_data_type(reddb_types::DataType::Cron),
        Value::Temperature(_) => {
            required_file_capabilities_for_data_type(reddb_types::DataType::Temperature)
        }
        Value::RowRef(..) | Value::DocRef(..) | Value::VectorRef(..) => {
            crate::file_format::FILE_CAPABILITY_COMPACT_VALUES
        }
        Value::Array(values) => values.iter().fold(
            crate::file_format::FILE_CAPABILITY_COMPACT_VALUES,
            |required, value| required | required_file_capabilities(value),
        ),
        _ => 0,
    }
}

pub fn read_native_value_with_budget(
    data: &[u8],
    position: &mut usize,
    limit_bytes: usize,
) -> RdbFileResult<Value> {
    let mut budget = DecodeBudget::new(limit_bytes);
    budget.elements::<Value>(1)?;
    let mut next = *position;
    let value = read_native_value_from_reader(&mut NativeReader::with_budget(
        data,
        &mut next,
        &mut budget,
    ))?;
    *position = next;
    Ok(value)
}

#[cfg(test)]
mod skip_and_project_tests {
    use super::*;
    use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
    use std::sync::Arc;
    #[test]
    fn native_vector_checks_budget_and_preserves_bits_and_cursor() {
        let words = [0_u32, 0x8000_0000, 1, 0x7f80_0000, 0xff80_0000, 0x7fc0_1234];
        for bits in [Vec::new(), words.repeat(64)] {
            let mut bytes = vec![11];
            write_varu32(&mut bytes, u32::try_from(bits.len()).unwrap());
            bytes.extend(bits.iter().flat_map(|v| v.to_le_bytes()));
            let end = bytes.len();
            bytes.push(0xff);
            let required = std::mem::size_of::<Value>() + bits.len() * 4;
            let mut pos = 0;
            let Value::Vector(values) =
                read_native_value_with_budget(&bytes, &mut pos, required).unwrap()
            else {
                panic!();
            };
            assert_eq!(pos, end);
            assert!(values
                .into_iter()
                .map(f32::to_bits)
                .eq(bits.iter().copied()));
            if !bits.is_empty() {
                pos = 0;
                assert!(matches!(
                    read_native_value_with_budget(&bytes, &mut pos, required - 1),
                    Err(RdbFileError::ReadLimitExceeded { required_bytes, limit_bytes })
                        if required_bytes == required && limit_bytes == required - 1
                ));
                assert_eq!(pos, 0);
                assert!(matches!(
                    read_native_value_with_budget(&bytes[..end - 1], &mut pos, required),
                    Err(RdbFileError::InvalidOperation(message))
                        if message == "native payload count exceeds remaining bytes"
                ));
                assert_eq!(pos, 0);
            }
        }
    }
    #[test]
    fn skip_value_matches_full_decode_position_for_every_variant() {
        let mut writer = StorageValueWriter::default();
        let samples = vec![
            Value::Null,
            Value::Boolean(false),
            Value::Boolean(true),
            Value::Integer(0),
            Value::Integer(42),
            Value::Integer(-123456),
            Value::Integer(i64::MAX),
            Value::UnsignedInteger(0),
            Value::UnsignedInteger(99),
            Value::UnsignedInteger(u64::MAX),
            Value::BigInt(123),
            Value::BigInt(i64::MIN),
            Value::Float(3.5),
            Value::text("tenant-07"),
            Value::text("compressed-".repeat(300)),
            Value::Blob(vec![1, 2, 3, 4]),
            Value::Blob(vec![7u8; 4096]),
            Value::Timestamp(1_700_000_000),
            Value::Duration(500),
            Value::IpAddr(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1))),
            Value::IpAddr(IpAddr::V6(Ipv6Addr::LOCALHOST)),
            Value::MacAddr([1, 2, 3, 4, 5, 6]),
            Value::Vector(vec![0.1, 0.2, 0.3, 0.4]),
            Value::Json(br#"{"k":1}"#.to_vec()),
            Value::Uuid([9u8; 16]),
            Value::NodeRef("n1".into()),
            Value::EdgeRef("e1".into()),
            Value::VectorRef(Arc::from("vecs"), 42),
            Value::RowRef(Arc::from("accounts"), 7),
            Value::RowRef(Arc::from("accounts"), u64::MAX),
            Value::DocRef(Arc::from("docs"), 11),
            Value::Color([10, 20, 30]),
            Value::Email("a@b.c".into()),
            Value::Url("https://reddb.io".into()),
            Value::Phone(15551234567),
            Value::Semver(0x010203),
            Value::Cidr(0x0a000000, 8),
            Value::Date(19000),
            Value::Time(3600),
            Value::Decimal(12345),
            Value::EnumValue(2),
            Value::Array(vec![]),
            Value::Array(vec![
                Value::Integer(1),
                Value::Integer(-2),
                Value::Integer(3),
            ]),
            Value::Array(vec![
                Value::UnsignedInteger(u64::MAX),
                Value::UnsignedInteger(1),
            ]),
            Value::Array(vec![
                Value::text("nested"),
                Value::Array(vec![Value::Boolean(true), Value::Null]),
            ]),
            Value::TimestampMs(1_700_000_000_000),
            Value::Ipv4(0x7f000001),
            Value::Ipv6([1u8; 16]),
            Value::Subnet(0x0a000000, 0xff000000),
            Value::Port(5432),
            Value::Latitude(100),
            Value::Longitude(-200),
            Value::GeoPoint(100, -200),
            Value::Country2(*b"US"),
            Value::Country3(*b"USA"),
            Value::Lang2(*b"en"),
            Value::Lang5(*b"en-US"),
            Value::Currency(*b"USD"),
            Value::ColorAlpha([1, 2, 3, 255]),
            Value::key_ref("ns".to_string(), "k".to_string()),
            Value::TableRef("accounts".into()),
            Value::PageRef(99),
            Value::Secret(vec![5, 6, 7]),
            Value::Password("hash".into()),
            Value::AssetCode("BTC".into()),
            Value::money("USD".to_string(), 1999, 2),
            Value::DecimalText("123.45".into()),
            Value::Temperature(
                reddb_types::Temperature::new(225, 1, reddb_types::TemperatureUnit::Celsius)
                    .unwrap(),
            ),
            Value::Cron(Arc::new(
                reddb_types::CronSchedule::parse("0 * * * *", "UTC").unwrap(),
            )),
        ];
        let mut raw_buf = Vec::new();
        let mut compact_buf = Vec::new();
        for v in &samples {
            write_native_value(&mut raw_buf, v);
            writer.write(&mut compact_buf, v);
        }
        let ref_names = writer.names();
        for (label, buf, names) in [
            ("raw", &raw_buf, &[][..]),
            ("compact", &compact_buf, ref_names),
        ] {
            let mut pos_read = 0usize;
            let mut pos_skip = 0usize;
            let mut pos_f64 = 0usize;
            let mut pos_grp = 0usize;
            for (i, expected) in samples.iter().enumerate() {
                let decoded = NativeReader::new(buf, &mut pos_read)
                    .with_reference_names(names)
                    .value()
                    .unwrap_or_else(|e| panic!("{label} {i} {e}"));
                assert_eq!(&decoded, expected);
                NativeReader::new(buf, &mut pos_skip)
                    .with_reference_names(names)
                    .skip_value()
                    .unwrap_or_else(|e| panic!("{label} {i} {e}"));
                assert_eq!(pos_skip, pos_read);
                let got_f64 = NativeReader::new(buf, &mut pos_f64)
                    .with_reference_names(names)
                    .read_aggregate_f64()
                    .unwrap_or_else(|e| panic!("{label} {i} {e}"));
                assert_eq!(pos_f64, pos_read);
                let exp_f64 = match expected {
                    Value::Integer(n) => Some(*n as f64),
                    Value::UnsignedInteger(n) => Some(*n as f64),
                    Value::BigInt(n) => Some(*n as f64),
                    Value::Float(f) => Some(*f),
                    Value::Decimal(d) => Some(reddb_types::types::decimal_to_f64(*d)),
                    Value::Boolean(b) => Some(if *b { 1.0 } else { 0.0 }),
                    _ => None,
                };
                assert_eq!(got_f64, exp_f64);
                let got_grp = NativeReader::new(buf, &mut pos_grp)
                    .with_reference_names(names)
                    .read_borrowed_group_value()
                    .unwrap_or_else(|e| panic!("{label} {i} {e}"));
                assert_eq!(pos_grp, pos_read);
                match expected {
                    Value::Null => assert_eq!(got_grp, BorrowedGroupValue::Null),
                    Value::Boolean(b) => assert_eq!(got_grp, BorrowedGroupValue::Bool(*b)),
                    Value::Integer(n) => assert_eq!(got_grp, BorrowedGroupValue::Int(*n)),
                    Value::BigInt(n) => assert_eq!(got_grp, BorrowedGroupValue::BigInt(*n)),
                    Value::UnsignedInteger(n) => assert_eq!(got_grp, BorrowedGroupValue::UInt(*n)),
                    Value::Uuid(u) => assert_eq!(got_grp, BorrowedGroupValue::Uuid(*u)),
                    Value::Text(s) if s.len() < NATIVE_COMPRESS_THRESHOLD => {
                        assert_eq!(got_grp, BorrowedGroupValue::Text(s.as_ref()))
                    }
                    _ => assert_eq!(got_grp, BorrowedGroupValue::Unsupported),
                }
            }
            assert_eq!(pos_read, buf.len());
            assert_eq!(pos_skip, buf.len());
        }
    }
    #[test]
    fn b114a_tls_zstd_level3_compressor_byte_for_byte_identical_across_1500_payloads() {
        fn oneshot_encode(value: &Value) -> Vec<u8> {
            let mut out = Vec::new();
            match value {
                Value::Text(s) => {
                    if s.len() >= NATIVE_COMPRESS_THRESHOLD
                        && write_compressed_native_bytes_oneshot(&mut out, 0x85, s.as_bytes())
                    {
                        return out;
                    }
                    out.push(5);
                    write_varu32(&mut out, s.len() as u32);
                    out.extend_from_slice(s.as_bytes());
                }
                Value::Blob(bytes) => {
                    if bytes.len() >= NATIVE_COMPRESS_THRESHOLD
                        && write_compressed_native_bytes_oneshot(&mut out, 0x86, bytes.as_slice())
                    {
                        return out;
                    }
                    out.push(6);
                    write_varu32(&mut out, bytes.len() as u32);
                    out.extend_from_slice(bytes);
                }
                _ => write_native_value(&mut out, value),
            }
            out
        }
        fn build_payload(seed: usize) -> Value {
            let sizes = [0, 32, 2047, 2048, 2049, 4096, 8192, 16384];
            let len = if seed == 777 {
                300 * 1024
            } else {
                sizes[seed % sizes.len()] + (seed % 19)
            };
            let mut prng = (seed as u64)
                .wrapping_mul(0x9E37_79B9_7F4A_7C15)
                .wrapping_add(0xBF58_476D_1CE4_E5B9);
            let mut next_byte = || -> u8 {
                prng ^= prng << 13;
                prng ^= prng >> 7;
                prng ^= prng << 17;
                (prng >> 56) as u8
            };
            match seed % 5 {
                0 => {
                    let pattern = format!("{{\"row\":{seed},\"region\":\"us-east-1\",\"payload\":\"abcdefghij0123456789\"}}");
                    let mut s = String::with_capacity(len);
                    while s.len() < len {
                        s.push_str(&pattern);
                    }
                    s.truncate(len);
                    Value::text(s)
                }
                1 => {
                    let pattern = format!("row-{seed}-café-東京-🚀-");
                    let mut s = String::with_capacity(len + 16);
                    while s.len() < len {
                        s.push_str(&pattern);
                    }
                    Value::text(s)
                }
                2 => {
                    let mut s = String::with_capacity(len);
                    for _ in 0..len {
                        s.push((0x20 + (next_byte() % 95)) as char);
                    }
                    Value::text(s)
                }
                3 => {
                    let mut b = Vec::with_capacity(len);
                    for i in 0..len {
                        b.push(((i / 4 + seed) & 0x3F) as u8);
                    }
                    Value::Blob(b)
                }
                _ => {
                    let mut b = Vec::with_capacity(len);
                    for _ in 0..len {
                        b.push(next_byte());
                    }
                    Value::Blob(b)
                }
            }
        }
        let mut compressed_hits = 0usize;
        let mut uncompressed_hits = 0usize;
        for seed in 0..1_500usize {
            let value = build_payload(seed);
            let mut tls_buf = Vec::new();
            write_native_value(&mut tls_buf, &value);
            let oneshot_buf = oneshot_encode(&value);
            assert_eq!(tls_buf, oneshot_buf);
            if matches!(tls_buf.first(), Some(0x85 | 0x86)) {
                compressed_hits += 1;
            } else {
                uncompressed_hits += 1;
            }
            let mut pos = 0usize;
            let decoded = NativeReader::new(&tls_buf, &mut pos)
                .value()
                .unwrap_or_else(|e| panic!("{seed} {e}"));
            assert_eq!(pos, tls_buf.len());
            assert_eq!(decoded, value);
        }
        assert!(compressed_hits > 400);
        assert!(uncompressed_hits > 200);
        std::thread::scope(|scope| {
            for tid in 0..4usize {
                scope.spawn(move || {
                    for i in 0..64usize {
                        let value = build_payload(tid * 100 + i);
                        let mut tls_buf = Vec::new();
                        write_native_value(&mut tls_buf, &value);
                        assert_eq!(tls_buf, oneshot_encode(&value));
                    }
                });
            }
        });
    }
    #[test]
    fn skip_value_matches_read_native_value_for_zstd_4kib_and_deep_arrays() {
        let large_text =
            Value::text("{\"thread_id\":\"t-1\",\"payload\":\"0123456789abcdef\"}".repeat(200));
        let large_blob = Value::Blob(
            (0..8192usize)
                .map(|i| u8::try_from((i / 8) & 0x3F).expect(""))
                .collect(),
        );
        let mut text_wire = Vec::new();
        write_native_value(&mut text_wire, &large_text);
        assert_eq!(text_wire.first().copied(), Some(0x85));
        let mut blob_wire = Vec::new();
        write_native_value(&mut blob_wire, &large_blob);
        assert_eq!(blob_wire.first().copied(), Some(0x86));
        let mut deep_array = Value::Array(vec![
            large_text.clone(),
            large_blob.clone(),
            Value::Integer(i64::MIN),
            Value::UnsignedInteger(u64::MAX),
        ]);
        for _ in 0..24 {
            deep_array = Value::Array(vec![deep_array, Value::Null]);
        }
        let compact_signed_varint = Value::Array(vec![
            Value::Integer(-5),
            Value::Integer(0),
            Value::Integer(17),
        ]);
        let compact_unsigned_varint = Value::Array(vec![
            Value::UnsignedInteger(0),
            Value::UnsignedInteger(7),
            Value::UnsignedInteger(128),
        ]);
        let compact_signed_fixed = Value::Array(vec![
            Value::Integer(i64::MIN),
            Value::Integer(i64::MAX),
            Value::Integer(i64::MIN + 1),
        ]);
        let compact_unsigned_fixed = Value::Array(vec![
            Value::UnsignedInteger(u64::MAX),
            Value::UnsignedInteger(u64::MAX - 1),
            Value::UnsignedInteger(u64::MAX - 2),
        ]);
        let mut tag_check_writer = StorageValueWriter::default();
        for (value, expected_tag) in [
            (&compact_signed_varint, 0xdc_u8),
            (&compact_unsigned_varint, 0xdd_u8),
            (&compact_signed_fixed, 0xde_u8),
            (&compact_unsigned_fixed, 0xdf_u8),
        ] {
            let mut probe = Vec::new();
            tag_check_writer.write(&mut probe, value);
            assert_eq!(probe.first().copied(), Some(expected_tag));
        }
        let samples = vec![
            large_text,
            large_blob,
            deep_array,
            compact_signed_varint,
            compact_unsigned_varint,
            compact_signed_fixed,
            compact_unsigned_fixed,
            Value::Array(Vec::new()),
            Value::RowRef(Arc::from("rows"), 7),
            Value::RowRef(Arc::from("rows"), u64::MAX),
            Value::VectorRef(Arc::from("vecs"), 9),
            Value::VectorRef(Arc::from("vecs"), u64::MAX),
            Value::DocRef(Arc::from("docs"), 11),
            Value::DocRef(Arc::from("docs"), u64::MAX),
        ];
        let mut writer = StorageValueWriter::default();
        let mut raw_buf = Vec::new();
        let mut compact_buf = Vec::new();
        for value in &samples {
            write_native_value(&mut raw_buf, value);
            writer.write(&mut compact_buf, value);
        }
        let ref_names = writer.names();
        for (label, buf, names) in [
            ("raw", &raw_buf, &[][..]),
            ("compact", &compact_buf, ref_names),
        ] {
            let mut pos_read = 0usize;
            let mut pos_skip = 0usize;
            let mut pos_skip_tag = 0usize;
            for (idx, expected) in samples.iter().enumerate() {
                let expected_tag = buf[pos_read];
                let decoded = NativeReader::new(buf, &mut pos_read)
                    .with_reference_names(names)
                    .value()
                    .unwrap_or_else(|e| panic!("{label} {idx} {e}"));
                assert_eq!(&decoded, expected);
                NativeReader::new(buf, &mut pos_skip)
                    .with_reference_names(names)
                    .skip_value()
                    .unwrap_or_else(|e| panic!("{label} {idx} {e}"));
                assert_eq!(pos_skip, pos_read);
                let skipped_tag = NativeReader::new(buf, &mut pos_skip_tag)
                    .with_reference_names(names)
                    .skip_value_and_tag()
                    .unwrap_or_else(|e| panic!("{label} {idx} {e}"));
                assert_eq!(skipped_tag, expected_tag);
                assert_eq!(pos_skip_tag, pos_read);
            }
            assert_eq!(pos_read, buf.len());
            assert_eq!(pos_skip, buf.len());
            assert_eq!(pos_skip_tag, buf.len());
        }
    }
    #[test]
    fn skip_value_matches_compact_inline_reference_tags() {
        for tag in 0xd6_u8..=0xd8_u8 {
            let mut inline_ref = vec![tag];
            let name = b"inline_collection";
            write_varu32(&mut inline_ref, u32::try_from(name.len()).expect(""));
            inline_ref.extend_from_slice(name);
            crate::native_store::write_native_varu64(&mut inline_ref, 42);
            let mut pos_read = 0usize;
            let mut pos_skip = 0usize;
            let _ = NativeReader::new(&inline_ref, &mut pos_read)
                .value()
                .expect("");
            let skipped_tag = NativeReader::new(&inline_ref, &mut pos_skip)
                .skip_value_and_tag()
                .expect("");
            assert_eq!(skipped_tag, tag);
            assert_eq!(pos_skip, pos_read);
            assert_eq!(pos_skip, inline_ref.len());
        }
    }
    #[test]
    fn skip_value_never_decompresses_zstd_payloads() {
        for compressed_tag in [0x85_u8, 0x86_u8] {
            let mut buf = vec![compressed_tag];
            write_varu32(&mut buf, 8192);
            let garbage = [0xDE_u8, 0xAD, 0xBE, 0xEF, 0x01, 0x02, 0x03, 0x04];
            write_varu32(&mut buf, u32::try_from(garbage.len()).expect(""));
            buf.extend_from_slice(&garbage);
            let sentinel_offset = buf.len();
            write_native_value(&mut buf, &Value::Integer(42));
            let mut read_pos = 0usize;
            assert!(NativeReader::new(&buf, &mut read_pos).value().is_err());
            let mut skip_pos = 0usize;
            let tag = NativeReader::new(&buf, &mut skip_pos)
                .skip_value_and_tag()
                .expect("");
            assert_eq!(tag, compressed_tag);
            assert_eq!(skip_pos, sentinel_offset);
            let sentinel = NativeReader::new(&buf, &mut skip_pos).value().expect("");
            assert_eq!(sentinel, Value::Integer(42));
            assert_eq!(skip_pos, buf.len());
        }
    }
    #[test]
    fn skip_value_enforces_nesting_limit_and_rejects_truncation() {
        let max_depth =
            usize::try_from(reddb_types::utils::json::JSON_MAX_NESTING_DEPTH).expect("");
        let mut valid_nested = Vec::with_capacity(max_depth * 2 + 1);
        for _ in 0..max_depth {
            valid_nested.push(28);
            valid_nested.push(1);
        }
        valid_nested.push(0);
        let mut read_pos = 0usize;
        let mut skip_pos = 0usize;
        let _ = NativeReader::new(&valid_nested, &mut read_pos)
            .value()
            .expect("");
        NativeReader::new(&valid_nested, &mut skip_pos)
            .skip_value()
            .expect("");
        assert_eq!(skip_pos, read_pos);
        let mut too_deep = Vec::with_capacity((max_depth + 1) * 2 + 1);
        for _ in 0..=max_depth {
            too_deep.push(28);
            too_deep.push(1);
        }
        too_deep.push(0);
        assert!(NativeReader::new(&too_deep, &mut 0).value().is_err());
        assert!(NativeReader::new(&too_deep, &mut 0).skip_value().is_err());
        let mut trunc_zstd = vec![0x85];
        write_varu32(&mut trunc_zstd, 4096);
        write_varu32(&mut trunc_zstd, 32);
        trunc_zstd.extend_from_slice(&[1, 2, 3]);
        assert!(NativeReader::new(&trunc_zstd, &mut 0).skip_value().is_err());
        assert!(NativeReader::new(&[0xfe], &mut 0).skip_value().is_err());
    }
    #[test]
    fn native_reader_text_uncompressed_and_zstd_tls_roundtrip_budget_and_utf8() {
        let short = Value::text("ready");
        let medium = Value::text("medium-text-value-for-zero-copy-decode-check");
        let compressed_medium =
            Value::text("{\"kind\":\"msg\",\"body\":\"0123456789abcdef\"}".repeat(96));
        let compressed_oversized =
            Value::text("oversized-zstd-payload-chunk-café-東京-".repeat(9_000));
        assert!(matches!(&compressed_oversized, Value::Text(s) if s.len() > 256 * 1024));

        for sample in [&short, &medium, &compressed_medium, &compressed_oversized] {
            let mut buf = Vec::new();
            write_native_value(&mut buf, sample);
            if matches!(sample, Value::Text(s) if s.len() >= NATIVE_COMPRESS_THRESHOLD) {
                assert_eq!(buf.first().copied(), Some(0x85));
            } else {
                assert_eq!(buf.first().copied(), Some(5));
            }
            let mut pos = 0usize;
            let decoded = NativeReader::new(&buf, &mut pos)
                .value()
                .expect("invariant: valid encoded text must decode");
            assert_eq!(pos, buf.len());
            assert_eq!(&decoded, sample);
        }

        #[cfg(not(target_family = "wasm"))]
        assert!(
            tls_zstd_decompress_scratch_capacity() <= MAX_TLS_ZSTD_SCRATCH_CAP,
            "TLS decompress scratch must stay capped after >256 KiB payload"
        );

        let mut empty_compressed = vec![0x85];
        let empty_zstd = zstd::bulk::compress(&[], NATIVE_ZSTD_LEVEL)
            .expect("invariant: empty zstd compression succeeds");
        write_varu32(&mut empty_compressed, 0);
        write_varu32(
            &mut empty_compressed,
            u32::try_from(empty_zstd.len()).expect("invariant: frame len fits in u32"),
        );
        empty_compressed.extend_from_slice(&empty_zstd);
        let mut pos = 0usize;
        assert_eq!(
            NativeReader::new(&empty_compressed, &mut pos)
                .value()
                .expect("invariant: empty compressed text decodes"),
            Value::text("")
        );
        assert_eq!(pos, empty_compressed.len());

        let mut bad_utf8_inline = vec![5];
        write_varu32(&mut bad_utf8_inline, 3);
        bad_utf8_inline.extend_from_slice(&[0xff, 0xfe, 0xfd]);
        assert!(NativeReader::new(&bad_utf8_inline, &mut 0).value().is_err());

        let bad_utf8_payload = vec![0xff_u8; 4096];
        let bad_utf8_zstd = zstd::bulk::compress(&bad_utf8_payload, NATIVE_ZSTD_LEVEL)
            .expect("invariant: raw byte compression succeeds");
        let mut bad_utf8_compressed = vec![0x85];
        write_varu32(
            &mut bad_utf8_compressed,
            u32::try_from(bad_utf8_payload.len()).expect("invariant: len fits in u32"),
        );
        write_varu32(
            &mut bad_utf8_compressed,
            u32::try_from(bad_utf8_zstd.len()).expect("invariant: len fits in u32"),
        );
        bad_utf8_compressed.extend_from_slice(&bad_utf8_zstd);
        assert!(NativeReader::new(&bad_utf8_compressed, &mut 0)
            .value()
            .is_err());

        let mut mismatch_compressed = vec![0x85];
        let valid_zstd = zstd::bulk::compress(b"hello world", NATIVE_ZSTD_LEVEL)
            .expect("invariant: small zstd compression succeeds");
        write_varu32(&mut mismatch_compressed, 12);
        write_varu32(
            &mut mismatch_compressed,
            u32::try_from(valid_zstd.len()).expect("invariant: len fits in u32"),
        );
        mismatch_compressed.extend_from_slice(&valid_zstd);
        assert!(NativeReader::new(&mismatch_compressed, &mut 0)
            .value()
            .is_err());

        for (sample, compressed) in [(&medium, false), (&compressed_medium, true)] {
            let Value::Text(text) = sample else {
                unreachable!("invariant: sample is Value::Text");
            };
            let mut buf = Vec::new();
            write_native_value(&mut buf, sample);
            let expansion = if compressed { text.len() } else { 0 };
            let required = std::mem::size_of::<Value>()
                + expansion
                + text.len()
                + 2 * std::mem::size_of::<usize>();
            let mut pos = 0usize;
            assert!(matches!(
                read_native_value_with_budget(&buf, &mut pos, required - 1),
                Err(RdbFileError::ReadLimitExceeded {
                    required_bytes,
                    limit_bytes,
                }) if required_bytes == required && limit_bytes == required - 1
            ));
            assert_eq!(pos, 0);
            let decoded = read_native_value_with_budget(&buf, &mut pos, required)
                .expect("invariant: exact budget succeeds");
            assert_eq!(&decoded, sample);
            assert_eq!(pos, buf.len());
        }
    }
}
