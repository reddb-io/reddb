//! Checkpoint-only packed scalar records. A leaf owns one compressed stream
//! and its sample selectors. The logical entity codec and WAL stay portable.

use super::{decode_error, deserialize_entity_frame, UnifiedEntity};
use crate::storage::{entity::EntityData, error::StoreError};
use reddb_file::btree_value_layout::{SEALED_SERIES_MAGIC, SEALED_SERIES_VOCABULARY_MAX};
use reddb_file::native_store::encode_native_record_with_names;
use reddb_file::native_value::DecodeBudget;
use reddb_file::vector_value_codec::{self, ValueFlag};
use reddb_file::{decode_native_entity_record_frame, NativeEntityRecordFrame};
use std::ops::Range;

const MAX_SAMPLES: usize = 8;
const MAX_RECORD_BYTES: usize = 512;
const MAX_DECODED_BYTES: usize = MAX_SAMPLES * (2 + MAX_RECORD_BYTES);
const DAY_NS: u64 = 86_400_000_000_000;

#[derive(PartialEq, Eq)]
struct SeriesDay {
    metric: String,
    series_id: Option<u64>,
    labels: Vec<(String, String)>,
    day: u64,
}

pub(super) fn is_sealed(frame: &NativeEntityRecordFrame<'_>) -> bool {
    frame.entity.len() == 1 && frame.reference_names.starts_with(SEALED_SERIES_MAGIC)
}

fn invalid() -> StoreError {
    StoreError::Serialization("invalid packed time-series block".into())
}

pub(super) fn decompress(
    frame: NativeEntityRecordFrame<'_>,
    budget: &mut DecodeBudget,
) -> Result<Vec<u8>, StoreError> {
    if !frame.metadata.is_empty()
        || frame.reference_names.len() > SEALED_SERIES_VOCABULARY_MAX
        || usize::from(frame.entity[0]) >= MAX_SAMPLES
    {
        return Err(invalid());
    }
    let compressed = &frame.reference_names[SEALED_SERIES_MAGIC.len()..];
    let size =
        vector_value_codec::decoded_length(ValueFlag::Lz4, compressed).map_err(|_| invalid())?;
    if size > MAX_DECODED_BYTES {
        return Err(invalid());
    }
    budget.charge(size).map_err(decode_error)?;
    vector_value_codec::decode(ValueFlag::Lz4, compressed).map_err(|_| invalid())
}

pub(super) fn select_record(
    mut block: &[u8],
    index: u8,
) -> Result<NativeEntityRecordFrame<'_>, StoreError> {
    for sample in 0..=index {
        let [low, high, body @ ..] = block else {
            return Err(invalid());
        };
        let size = usize::from(u16::from_le_bytes([*low, *high]));
        let (record, tail) = body.split_at_checked(size).ok_or_else(invalid)?;
        block = tail;
        if sample == index {
            return decode_native_entity_record_frame(record)
                .map_err(decode_error)?
                .filter(|inner| !is_sealed(inner))
                .ok_or_else(invalid);
        }
    }
    Err(invalid())
}

fn scalar_series(entity: UnifiedEntity) -> Option<SeriesDay> {
    let EntityData::TimeSeries(point) = entity.data else {
        return None;
    };
    if !point.fields.is_empty() {
        return None;
    }
    let mut labels: Vec<_> = point.tags.into_iter().collect();
    labels.sort_unstable();
    Some(SeriesDay {
        metric: point.metric,
        series_id: point.series_id,
        labels,
        day: point.timestamp_ns / DAY_NS,
    })
}

/// Pack a bounded checkpoint write batch without changing its keys or entity
/// bytes. An incompressible set keeps the ordinary record representation.
pub fn pack_timeseries_records(
    records: &mut [(Vec<u8>, Vec<u8>)],
    version: u32,
) -> Result<bool, StoreError> {
    let mut groups = Vec::<(SeriesDay, Range<usize>)>::new();
    for (index, (_, bytes)) in records.iter_mut().enumerate() {
        let Some(frame) = decode_native_entity_record_frame(bytes).map_err(decode_error)? else {
            continue;
        };
        // A tree replacement repacks its surviving members so it does not
        // carry payloads of samples removed by retention.
        if is_sealed(&frame) {
            let block = decompress(frame, &mut DecodeBudget::new(MAX_DECODED_BYTES))?;
            let selected = select_record(&block, frame.entity[0])?;
            *bytes = encode_native_record_with_names(
                selected.entity,
                Some(selected.metadata),
                selected.reference_names,
            );
        }
        if bytes.len() > MAX_RECORD_BYTES {
            continue;
        }
        let Some(frame) = decode_native_entity_record_frame(bytes).map_err(decode_error)? else {
            continue;
        };
        // The kind byte follows the variable-length entity ID.
        let Some(id_end) = frame.entity.iter().position(|byte| byte & 0x80 == 0) else {
            continue;
        };
        if frame.entity.get(id_end + 1) != Some(&4) {
            continue;
        }
        let (entity, _) =
            deserialize_entity_frame(frame, version).map_err(StoreError::Serialization)?;
        if let Some(series) = scalar_series(entity) {
            if let Some((_, run)) = groups
                .last_mut()
                .filter(|(previous, run)| *previous == series && run.end == index)
            {
                run.end += 1;
            } else {
                groups.push((series, index..index + 1));
            }
        }
    }
    let mut packed = false;
    for (_, run) in groups {
        for samples in records[run]
            .chunks_mut(MAX_SAMPLES)
            .filter(|samples| samples.len() >= 2)
        {
            let mut raw = Vec::new();
            for (_, bytes) in samples.iter() {
                let size = u16::try_from(bytes.len()).expect("bounded packed record");
                raw.extend_from_slice(&size.to_le_bytes());
                raw.extend_from_slice(bytes);
            }
            let (flag, body) = vector_value_codec::encode(&raw);
            let block_size = SEALED_SERIES_MAGIC.len() + body.len();
            if flag != ValueFlag::Lz4
                || block_size > SEALED_SERIES_VOCABULARY_MAX
                // Charge both copies if a consecutive run crosses a leaf boundary.
                // A selector cell holds a three-byte pointer and nine-byte frame.
                || 2 * (block_size + 4) + 12 * samples.len() >= raw.len() - samples.len()
            {
                continue;
            }
            let mut block = Vec::with_capacity(block_size);
            block.extend_from_slice(SEALED_SERIES_MAGIC);
            block.extend_from_slice(&body);
            for (selector, (_, record)) in samples.iter_mut().enumerate() {
                let selector = u8::try_from(selector).expect("bounded block selector");
                *record = encode_native_record_with_names(&[selector], None, &block);
            }
            packed = true;
        }
    }
    Ok(packed)
}
