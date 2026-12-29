use crate::storage::overflow::{OverflowChain, OverflowError};
use crate::storage::page_store::PageStore;
use reddb_file::vector_value_codec as value_codec;
use reddb_file::BTreeValueCell;

pub const OVERFLOW_THRESHOLD: usize = reddb_file::BTREE_VALUE_OVERFLOW_THRESHOLD;

pub const COMPRESSION_THRESHOLD: usize = reddb_file::BTREE_VALUE_COMPRESSION_THRESHOLD;

pub const MAX_VALUE_SIZE: usize = reddb_file::BTREE_VALUE_MAX_SIZE;

pub const POINTER_CELL_LEN: usize = reddb_file::BTREE_VALUE_POINTER_CELL_LEN;

#[derive(Debug)]
pub enum ValueLayoutError {
    ValueTooLarge(usize),
    UnknownFlag(u8),
    TruncatedPointer {
        got: usize,
    },
    Codec(value_codec::ValueCodecError),
    Overflow(OverflowError),
    ReadLimitExceeded {
        required_bytes: usize,
        limit_bytes: usize,
    },
}

impl std::fmt::Display for ValueLayoutError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ValueTooLarge(n) => {
                write!(f, "value too large: {} bytes (max {})", n, MAX_VALUE_SIZE)
            }
            Self::UnknownFlag(b) => write!(f, "unknown leaf-cell flag byte: 0b{:08b}", b),
            Self::TruncatedPointer { got } => {
                write!(
                    f,
                    "pointer cell truncated: need {} bytes after flag, got {}",
                    POINTER_CELL_LEN - 1,
                    got
                )
            }
            Self::Codec(e) => write!(f, "value codec: {}", e),
            Self::Overflow(e) => write!(f, "overflow chain: {}", e),
            Self::ReadLimitExceeded {
                required_bytes,
                limit_bytes,
            } => write!(
                f,
                "read needs {required_bytes} bytes over read memory limit {limit_bytes}"
            ),
        }
    }
}

impl std::error::Error for ValueLayoutError {}

impl From<value_codec::ValueCodecError> for ValueLayoutError {
    fn from(e: value_codec::ValueCodecError) -> Self {
        Self::Codec(e)
    }
}

impl From<reddb_file::BTreeValueCellError> for ValueLayoutError {
    fn from(e: reddb_file::BTreeValueCellError) -> Self {
        match e {
            reddb_file::BTreeValueCellError::UnknownFlag(flag) => Self::UnknownFlag(flag),
            reddb_file::BTreeValueCellError::TruncatedPointer { got } => {
                Self::TruncatedPointer { got }
            }
        }
    }
}

impl From<OverflowError> for ValueLayoutError {
    fn from(e: OverflowError) -> Self {
        Self::Overflow(e)
    }
}

fn try_compression(value: &[u8]) -> bool {
    value.len() > COMPRESSION_THRESHOLD
        || (value.len() < COMPRESSION_THRESHOLD
            && value.starts_with(reddb_file::native_store::ENTITY_RECORD_MAGIC)
            && single_vector_row(value) == Some(true))
}

fn single_vector_row(value: &[u8]) -> Option<bool> {
    let frame = reddb_file::decode_native_entity_record_frame(value).ok()??;
    let mut pos = 0;
    let mut r = reddb_file::native_value::NativeReader::new(frame.entity, &mut pos);
    r.variable_u64().ok()?;
    if r.byte().ok()? != 0 {
        return Some(false);
    }
    let name_len = r.variable_u32().ok()?;
    r.take(name_len as usize).ok()?;
    r.variable_u64().ok()?;
    let shape = r.byte().ok()?;
    if !matches!(shape, 0 | 6) || r.variable_u32().ok()? != 1 {
        return Some(false);
    }
    if shape == 6 {
        let field_len = r.variable_u32().ok()?;
        r.take(field_len as usize).ok()?;
    }
    Some(r.byte().ok()? == reddb_types::DataType::Vector.to_byte())
}

pub(crate) fn encode_inline_without_pages(
    value: &[u8],
) -> Result<Option<Vec<u8>>, ValueLayoutError> {
    if value.len() > MAX_VALUE_SIZE {
        return Err(ValueLayoutError::ValueTooLarge(value.len()));
    }
    if !try_compression(value) {
        return Ok(Some(reddb_file::encode_btree_inline_raw(value)));
    }
    let (flag, bytes) = value_codec::encode(value);
    if bytes.len() <= OVERFLOW_THRESHOLD {
        return Ok(Some(match flag {
            value_codec::ValueFlag::Raw => reddb_file::encode_btree_inline_raw(&bytes),
            value_codec::ValueFlag::Lz4 => reddb_file::encode_btree_inline_compressed(&bytes),
        }));
    }
    Ok(None)
}

pub fn encode<P: PageStore>(pager: &P, value: &[u8]) -> Result<Vec<u8>, ValueLayoutError> {
    if value.len() > MAX_VALUE_SIZE {
        return Err(ValueLayoutError::ValueTooLarge(value.len()));
    }

    if !try_compression(value) {
        return Ok(reddb_file::encode_btree_inline_raw(value));
    }

    let (codec_flag, codec_bytes) = value_codec::encode(value);

    if codec_bytes.len() <= OVERFLOW_THRESHOLD {
        return Ok(match codec_flag {
            value_codec::ValueFlag::Raw => reddb_file::encode_btree_inline_raw(&codec_bytes),
            value_codec::ValueFlag::Lz4 => reddb_file::encode_btree_inline_compressed(&codec_bytes),
        });
    }

    let is_compressed = codec_flag == value_codec::ValueFlag::Lz4;
    let chain = OverflowChain::new(pager);
    let (head, total_len) = chain.store(&codec_bytes)?;

    Ok(reddb_file::encode_btree_pointer(
        head,
        total_len,
        is_compressed,
    ))
}

#[derive(Debug)]
pub struct PrewrittenOverflowBatch {
    pub cells: Vec<(usize, Vec<u8>)>,
    pub overflow_proofs: Vec<(u32, [u8; 32])>,
    pub first_oversize: Option<usize>,
}

impl PrewrittenOverflowBatch {
    pub fn overflow_page_ids(&self) -> Vec<u32> {
        self.overflow_proofs.iter().map(|&(id, _)| id).collect()
    }
}

enum PreparedCodecItem {
    Inline(Vec<u8>),
    Overflow { bytes: Vec<u8>, is_compressed: bool },
    Oversize(usize),
}

fn prepare_value_codec(value: &[u8]) -> PreparedCodecItem {
    if value.len() > MAX_VALUE_SIZE {
        return PreparedCodecItem::Oversize(value.len());
    }
    if !try_compression(value) {
        return PreparedCodecItem::Inline(reddb_file::encode_btree_inline_raw(value));
    }
    let (codec_flag, codec_bytes) = value_codec::encode(value);
    if codec_bytes.len() <= OVERFLOW_THRESHOLD {
        let cell = match codec_flag {
            value_codec::ValueFlag::Raw => reddb_file::encode_btree_inline_raw(&codec_bytes),
            value_codec::ValueFlag::Lz4 => reddb_file::encode_btree_inline_compressed(&codec_bytes),
        };
        return PreparedCodecItem::Inline(cell);
    }
    PreparedCodecItem::Overflow {
        bytes: codec_bytes,
        is_compressed: codec_flag == value_codec::ValueFlag::Lz4,
    }
}

pub fn encode_batch<P: PageStore>(
    pager: &P,
    values: &[&[u8]],
) -> Result<(Vec<(usize, Vec<u8>)>, Option<usize>), ValueLayoutError> {
    let batch = encode_batch_inner(pager, values, false)?;
    Ok((batch.cells, batch.first_oversize))
}

pub fn prewrite_overflow_batch<P: PageStore>(
    pager: &P,
    values: &[&[u8]],
) -> Result<PrewrittenOverflowBatch, ValueLayoutError> {
    encode_batch_inner(pager, values, true)
}

fn encode_batch_inner<P: PageStore>(
    pager: &P,
    values: &[&[u8]],
    collect_digests: bool,
) -> Result<PrewrittenOverflowBatch, ValueLayoutError> {
    let prepared: Vec<PreparedCodecItem> = {
        #[cfg(all(feature = "full", not(target_arch = "wasm32")))]
        {
            if values.len() >= 64 {
                use rayon::prelude::*;
                values.par_iter().map(|v| prepare_value_codec(v)).collect()
            } else {
                values.iter().map(|v| prepare_value_codec(v)).collect()
            }
        }
        #[cfg(not(all(feature = "full", not(target_arch = "wasm32"))))]
        {
            values.iter().map(|v| prepare_value_codec(v)).collect()
        }
    };

    let mut first_oversize: Option<usize> = None;
    let mut overflow_indices: Vec<(usize, bool)> = Vec::new();
    let mut overflow_payloads: Vec<&[u8]> = Vec::new();
    for (idx, item) in prepared.iter().enumerate() {
        match item {
            PreparedCodecItem::Inline(_) => {}
            PreparedCodecItem::Overflow {
                bytes,
                is_compressed,
            } => {
                overflow_indices.push((idx, *is_compressed));
                overflow_payloads.push(bytes.as_slice());
            }
            PreparedCodecItem::Oversize(n) => {
                if first_oversize.is_none() {
                    first_oversize = Some(*n);
                }
            }
        }
    }

    let (overflow_heads, overflow_proofs) = if overflow_payloads.is_empty() {
        (Vec::new(), Vec::new())
    } else {
        let chain = OverflowChain::new(pager);
        chain.store_batch_with_digests(&overflow_payloads, collect_digests)?
    };

    let mut cells: Vec<(usize, Vec<u8>)> = Vec::with_capacity(values.len());
    let mut ov_iter = overflow_indices.into_iter().zip(overflow_heads);
    let mut next_ov = ov_iter.next();
    for (idx, item) in prepared.into_iter().enumerate() {
        match item {
            PreparedCodecItem::Inline(cell) => cells.push((idx, cell)),
            PreparedCodecItem::Overflow { .. } => {
                let ((ov_idx, is_compressed), (head, total_len)) =
                    next_ov.expect("overflow result aligned with prepared item");
                debug_assert_eq!(ov_idx, idx);
                cells.push((
                    idx,
                    reddb_file::encode_btree_pointer(head, total_len, is_compressed),
                ));
                next_ov = ov_iter.next();
            }
            PreparedCodecItem::Oversize(_) => {}
        }
    }

    Ok(PrewrittenOverflowBatch {
        cells,
        overflow_proofs,
        first_oversize,
    })
}

pub fn decode<P: PageStore>(pager: &P, stored: &[u8]) -> Result<Vec<u8>, ValueLayoutError> {
    decode_with_budget(pager, stored, usize::MAX)
}

pub fn decode_with_budget<P: PageStore>(
    pager: &P,
    stored: &[u8],
    limit_bytes: usize,
) -> Result<Vec<u8>, ValueLayoutError> {
    match reddb_file::decode_btree_value_cell(stored)? {
        BTreeValueCell::Pointer {
            is_compressed,
            head_page_id,
            total_len,
        } => {
            let encoded_bytes = usize::try_from(total_len)
                .map_err(|_| ValueLayoutError::ValueTooLarge(usize::MAX))?;
            check_read_budget(encoded_bytes, limit_bytes)?;
            let chain = OverflowChain::new(pager);
            let chain_bytes = chain.read(head_page_id, total_len)?;
            if is_compressed {
                let decoded_bytes = compressed_output_bytes(&chain_bytes)?;
                check_read_budget(encoded_bytes.saturating_add(decoded_bytes), limit_bytes)?;
                Ok(value_codec::decode(
                    value_codec::ValueFlag::Lz4,
                    &chain_bytes,
                )?)
            } else {
                Ok(chain_bytes)
            }
        }
        BTreeValueCell::Inline {
            is_compressed,
            payload,
        } => {
            let decoded_bytes = if is_compressed {
                compressed_output_bytes(payload)?
            } else {
                payload.len()
            };
            check_read_budget(decoded_bytes, limit_bytes)?;
            Ok(reddb_file::decode_btree_inline_payload(
                is_compressed,
                payload,
            )?)
        }
    }
}

pub(super) fn borrow_inline_value<'a>(
    is_compressed: bool,
    payload: &'a [u8],
    limit_bytes: usize,
    scratch: &'a mut Vec<u8>,
) -> Result<&'a [u8], ValueLayoutError> {
    if !is_compressed {
        check_read_budget(payload.len(), limit_bytes)?;
        return Ok(payload);
    }
    let required = compressed_output_bytes(payload)?;
    check_read_budget(required, limit_bytes)?;
    if required > MAX_VALUE_SIZE {
        return Err(ValueLayoutError::ValueTooLarge(required));
    }
    if required > scratch.len() {
        scratch.reserve_exact(required - scratch.len());
        scratch.resize(required, 0);
    }
    Ok(value_codec::decode_lz4_into(payload, scratch)?)
}

fn compressed_output_bytes(bytes: &[u8]) -> Result<usize, ValueLayoutError> {
    value_codec::decoded_length(value_codec::ValueFlag::Lz4, bytes).map_err(ValueLayoutError::Codec)
}

fn check_read_budget(required_bytes: usize, limit_bytes: usize) -> Result<(), ValueLayoutError> {
    if required_bytes > limit_bytes {
        return Err(ValueLayoutError::ReadLimitExceeded {
            required_bytes,
            limit_bytes,
        });
    }
    Ok(())
}

pub fn pointer_head(stored: &[u8]) -> Option<u32> {
    reddb_file::btree_value_pointer_head(stored)
}

#[inline]
#[allow(dead_code)]
pub fn projected_cell_len(input: &[u8]) -> usize {
    if input.len() <= COMPRESSION_THRESHOLD {
        return 1 + if try_compression(input) {
            value_codec::would_encode_to(input)
        } else {
            input.len()
        };
    }
    reddb_file::btree_projected_cell_len(input.len(), value_codec::would_encode_to(input))
}

#[cfg(test)]
mod small_vector_tests {
    use super::*;
    use crate::storage::entity::{EntityId, UnifiedEntity};
    use crate::storage::metadata_codec::serialize_paged_entity_record;
    use reddb_types::Value;

    #[test]
    fn partial_entity_headers_and_non_rows_stay_raw() {
        let magic = reddb_file::native_store::ENTITY_RECORD_MAGIC;
        for raw in [&[][..], magic, b"short key", &[0; COMPRESSION_THRESHOLD]] {
            assert!(!try_compression(raw));
            let cell = encode_inline_without_pages(raw).unwrap().unwrap();
            assert_eq!(cell, reddb_file::encode_btree_inline_raw(raw));
            assert_eq!(cell.len(), projected_cell_len(raw));
        }
    }

    #[test]
    fn only_single_vector_rows_get_the_small_cell_trial() {
        let vector = Value::Vector(vec![0.5; 128]);
        for (columns, compressed) in [
            (vec![vector.clone()], true),
            (vec![Value::text("x".repeat(512))], false),
            (vec![vector, Value::Integer(1)], false),
        ] {
            let row = UnifiedEntity::table_row(EntityId::new(17), "items", 1, columns);
            let bytes = serialize_paged_entity_record(
                &row,
                None,
                reddb_file::native_store::STORE_VERSION_CURRENT,
            );
            assert!(bytes.len() < COMPRESSION_THRESHOLD);
            let cell = encode_inline_without_pages(&bytes)
                .expect("encode")
                .expect("fits inline");
            assert_eq!(cell.len(), projected_cell_len(&bytes));
            let BTreeValueCell::Inline {
                is_compressed,
                payload,
            } = reddb_file::decode_btree_value_cell(&cell).expect("cell")
            else {
                panic!("expected inline")
            };
            assert_eq!(is_compressed, compressed);
            assert_eq!(
                reddb_file::decode_btree_inline_payload(is_compressed, payload).expect("expand"),
                bytes
            );
        }
    }
}
