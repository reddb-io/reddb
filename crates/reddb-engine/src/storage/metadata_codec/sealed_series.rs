//! Packed checkpoint records. A leaf owns one compressed stream and its
//! record selectors. The logical entity codec and WAL stay portable.

use super::{decode_error, deserialize_entity_frame, UnifiedEntity};
use crate::storage::{entity::EntityData, error::StoreError};
use reddb_file::btree_value_layout::{SEALED_SERIES_MAGIC, SEALED_SERIES_VOCABULARY_MAX};
use reddb_file::file_format::{FILE_CAPABILITY_SEALED_SERIES, FILE_CAPABILITY_SEALED_TIME_BOUNDS};
use reddb_file::native_store::encode_native_record_with_names;
use reddb_file::native_value::DecodeBudget;
use reddb_file::vector_value_codec::{self, ValueFlag};
use reddb_file::{decode_native_entity_record_frame, NativeEntityRecordFrame};
use reddb_types::Value;
use std::num::NonZeroU64;
use std::ops::Range;

const MAX_SAMPLES: usize = 8;
const MAX_RECORD_BYTES: usize = 512;
const MAX_DECODED_BYTES: usize = MAX_SAMPLES * (2 + MAX_RECORD_BYTES);
const DAY_NS: u64 = 86_400_000_000_000;
const SCRAPE_SCOPE: [&str; 7] = [
    "__tenant_id",
    "__namespace",
    "organization_id",
    "database_id",
    "environment",
    "park",
    "instance",
];
// Legacy selectors are 0..MAX_SAMPLES. The high bit signals a bounded block,
// with [column_len, min_ns:u64 LE, max_ns:u64 LE, column, LZ4 stream].
const TIMED_SELECTOR: u8 = 0x80;
const TIME_HEADER_BYTES: usize = 17;

/// A conservative, inclusive window on the record's declared time axis.
/// None is the native sample timestamp and Some names an SQL time column.
#[derive(Clone, Copy)]
pub struct SealedTimeFilter<'a> {
    pub column: Option<&'a str>,
    pub start_ns: u64,
    pub end_ns: u64,
}

struct TimeHeader<'a> {
    column: Option<&'a str>,
    min_ns: u64,
    max_ns: u64,
}

#[derive(PartialEq, Eq)]
struct SeriesDay {
    metric: String,
    series_id: Option<u64>,
    labels: Vec<(String, String)>,
    day: u64,
}

/// Physical grouping for an append-only SQL collection. These bounds leave
/// the table's access policy and logical row format with its existing readers.
pub struct AppendOnlyBlockPolicy {
    pub tenant_column: Option<String>,
    pub time_partition: Option<(String, NonZeroU64)>,
}

#[derive(PartialEq, Eq)]
enum BlockGroup {
    Series(SeriesDay),
    Scrape {
        scope: [String; SCRAPE_SCOPE.len()],
        day: u64,
    },
    Rows {
        tenant: Option<String>,
        partition: Option<u64>,
    },
}

impl AppendOnlyBlockPolicy {
    fn group(&self, entity: &UnifiedEntity) -> Option<(BlockGroup, Option<u64>)> {
        let row = entity.data.as_row()?;
        let tenant = match &self.tenant_column {
            Some(column) => Some(row.get_field(column)?.as_text()?.to_owned()),
            None => None,
        };
        let (partition, timestamp) = match &self.time_partition {
            Some((column, width)) => {
                // Use the same integer nanoseconds accepted by hypertable INSERT routing.
                let timestamp = match row.get_field(column)? {
                    Value::Integer(ts) | Value::BigInt(ts) => u64::try_from(*ts).ok()?,
                    Value::UnsignedInteger(ts) => *ts,
                    _ => return None,
                };
                (Some(timestamp / width.get()), Some(timestamp))
            }
            None => (None, None),
        };
        Some((BlockGroup::Rows { tenant, partition }, timestamp))
    }
}

pub(super) fn is_sealed(frame: &NativeEntityRecordFrame<'_>) -> bool {
    frame.entity.len() == 1 && frame.reference_names.starts_with(SEALED_SERIES_MAGIC)
}

fn invalid() -> StoreError {
    StoreError::Serialization("invalid packed checkpoint block".into())
}

pub(super) fn record_selector(frame: &NativeEntityRecordFrame<'_>) -> u8 {
    frame.entity[0] & !TIMED_SELECTOR
}

fn block_parts<'a>(
    frame: &NativeEntityRecordFrame<'a>,
) -> Result<(Option<TimeHeader<'a>>, &'a [u8]), StoreError> {
    if !frame.metadata.is_empty()
        || frame.reference_names.len() > SEALED_SERIES_VOCABULARY_MAX
        || usize::from(record_selector(frame)) >= MAX_SAMPLES
    {
        return Err(invalid());
    }
    let payload = &frame.reference_names[SEALED_SERIES_MAGIC.len()..];
    if frame.entity[0] & TIMED_SELECTOR == 0 {
        return Ok((None, payload));
    }
    let (header, rest) = payload
        .split_at_checked(TIME_HEADER_BYTES)
        .ok_or_else(invalid)?;
    let (column, stream) = rest
        .split_at_checked(usize::from(header[0]))
        .ok_or_else(invalid)?;
    let column = if column.is_empty() {
        None
    } else {
        Some(std::str::from_utf8(column).map_err(|_| invalid())?)
    };
    let min_ns = u64::from_le_bytes(header[1..9].try_into().expect("minimum timestamp"));
    let max_ns = u64::from_le_bytes(header[9..17].try_into().expect("maximum timestamp"));
    if min_ns > max_ns {
        return Err(invalid());
    }
    Ok((
        Some(TimeHeader {
            column,
            min_ns,
            max_ns,
        }),
        stream,
    ))
}

/// Only the authenticated page's stored bounds can exclude a packed record.
/// Older blocks and ordinary rows must reach the exact predicate.
pub fn sealed_record_outside_time_range(
    record: &[u8],
    filter: SealedTimeFilter<'_>,
) -> Result<bool, StoreError> {
    let Some(frame) = decode_native_entity_record_frame(record).map_err(decode_error)? else {
        return Ok(false);
    };
    if !is_sealed(&frame) {
        return Ok(false);
    }
    let (bounds, _) = block_parts(&frame)?;
    Ok(bounds.is_some_and(|bounds| {
        bounds.column == filter.column
            && (filter.start_ns > filter.end_ns
                || bounds.max_ns < filter.start_ns
                || filter.end_ns < bounds.min_ns)
    }))
}

pub(super) fn decompress(
    frame: NativeEntityRecordFrame<'_>,
    budget: &mut DecodeBudget,
) -> Result<Vec<u8>, StoreError> {
    let (_, compressed) = block_parts(&frame)?;
    admit_stream(compressed, budget)?;
    decompress_stream(compressed)
}

fn admit_stream(compressed: &[u8], budget: &mut DecodeBudget) -> Result<(), StoreError> {
    let size =
        vector_value_codec::decoded_length(ValueFlag::Lz4, compressed).map_err(|_| invalid())?;
    if size > MAX_DECODED_BYTES {
        return Err(invalid());
    }
    budget.charge(size).map_err(decode_error)
}

fn decompress_stream(compressed: &[u8]) -> Result<Vec<u8>, StoreError> {
    crate::storage::scan_metrics::record(|metrics| metrics.sealed_block_decompressions += 1);
    vector_value_codec::decode(ValueFlag::Lz4, compressed).map_err(|_| invalid())
}

/// One bounded decompressed payload per scan. Selectors share the stream
/// but still identify distinct records with their own visibility metadata.
#[derive(Default)]
pub(in crate::storage) struct SealedBlockCache {
    compressed_hash: u64,
    compressed: Vec<u8>,
    decoded: Vec<u8>,
}

#[inline]
fn fast_compressed_fingerprint(bytes: &[u8]) -> u64 {
    // Sample length + head/mid/tail bytes for O(1) mismatch rejection before
    // verifying exact slice equality.
    let len = bytes.len();
    let mut h = (len as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15);
    if len >= 8 {
        h ^= u64::from_le_bytes(bytes[..8].try_into().expect("len >= 8"));
        h = h.rotate_left(13).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        h ^= u64::from_le_bytes(bytes[len - 8..].try_into().expect("len >= 8"));
        let mid = len / 2;
        if mid + 8 <= len {
            h = h.rotate_left(17).wrapping_mul(0x94d0_49bb_1331_11eb);
            h ^= u64::from_le_bytes(bytes[mid..mid + 8].try_into().expect("mid + 8 <= len"));
        }
    } else {
        for &b in bytes {
            h = h.wrapping_mul(0x100_0000_01b3) ^ u64::from(b);
        }
    }
    h
}

impl SealedBlockCache {
    pub(super) fn decode(
        &mut self,
        frame: NativeEntityRecordFrame<'_>,
        budget: &mut DecodeBudget,
    ) -> Result<&[u8], StoreError> {
        let (_, compressed) = block_parts(&frame)?;
        // A hit must satisfy the same per-record read limit as a miss.
        admit_stream(compressed, budget)?;
        let fp = fast_compressed_fingerprint(compressed);
        let hit = !self.decoded.is_empty()
            && self.compressed_hash == fp
            && self.compressed.as_slice() == compressed;
        if !hit {
            self.decoded = Vec::new();
            self.decoded = decompress_stream(compressed)?;
            self.compressed_hash = fp;
            self.compressed.clear();
            self.compressed.extend_from_slice(compressed);
        }
        Ok(&self.decoded)
    }
}

pub(super) fn select_record(
    block: &[u8],
    index: u8,
) -> Result<NativeEntityRecordFrame<'_>, StoreError> {
    decode_native_entity_record_frame(record_bytes(block, index)?)
        .map_err(decode_error)?
        .filter(|inner| !is_sealed(inner))
        .ok_or_else(invalid)
}

/// The record as it was before it was packed.
fn record_bytes(mut block: &[u8], index: u8) -> Result<&[u8], StoreError> {
    for sample in 0..=index {
        let [low, high, body @ ..] = block else {
            return Err(invalid());
        };
        let size = usize::from(u16::from_le_bytes([*low, *high]));
        let (record, tail) = body.split_at_checked(size).ok_or_else(invalid)?;
        block = tail;
        if sample == index {
            return Ok(record);
        }
    }
    Err(invalid())
}

fn scalar_series(entity: UnifiedEntity) -> Option<(BlockGroup, Option<u64>)> {
    let EntityData::TimeSeries(mut point) = entity.data else {
        return None;
    };
    if !point.fields.is_empty() {
        return None;
    }
    let day = point.timestamp_ns / DAY_NS;
    // Consecutive remote_write samples often differ in metric or histogram bucket.
    // Only the compression key is shared. Each frame retains its full label set.
    if point.series_id.is_none()
        && point.tags.contains_key("__reddb_kind")
        && SCRAPE_SCOPE
            .iter()
            .all(|key| point.tags.get(*key).is_some_and(|value| !value.is_empty()))
    {
        let scope = SCRAPE_SCOPE.map(|key| point.tags.remove(key).expect("checked scope"));
        return Some((BlockGroup::Scrape { scope, day }, Some(point.timestamp_ns)));
    }
    let mut labels: Vec<_> = point.tags.into_iter().collect();
    labels.sort_unstable();
    Some((
        BlockGroup::Series(SeriesDay {
            metric: point.metric,
            series_id: point.series_id,
            labels,
            day,
        }),
        Some(point.timestamp_ns),
    ))
}

fn entity_kind(frame: &NativeEntityRecordFrame<'_>) -> Option<u8> {
    // The kind byte follows the variable-length entity ID.
    let id_end = frame.entity.iter().position(|byte| byte & 0x80 == 0)?;
    // Table rows encode a literal table name (0) or a reference into
    // the RER2 vocabulary (6). Both need the same grouping and recovery rules.
    match frame.entity.get(id_end + 1).copied()? {
        6 => Some(0),
        kind => Some(kind),
    }
}

/// A saved record as it was before it was packed, or as it is if it was not.
pub fn unpacked_record(record: Vec<u8>) -> Result<Vec<u8>, StoreError> {
    let Some(frame) = decode_native_entity_record_frame(&record)
        .map_err(decode_error)?
        .filter(is_sealed)
    else {
        return Ok(record);
    };
    let block = decompress(frame, &mut DecodeBudget::new(MAX_DECODED_BYTES))?;
    let selector = record_selector(&frame);
    select_record(&block, selector)?;
    Ok(record_bytes(&block, selector)?.to_vec())
}

/// Whether this is the record of a time series point, packed or not.
pub fn is_time_series_point(record: &[u8]) -> bool {
    decode_native_entity_record_frame(record)
        .ok()
        .flatten()
        .is_some_and(|frame| entity_kind(&frame) == Some(4))
}

/// Pack a bounded checkpoint write batch without changing its keys or entity
/// bytes. An incompressible set keeps the ordinary record representation.
pub fn pack_checkpoint_records(
    records: &mut [(Vec<u8>, Vec<u8>)],
    version: u32,
    row_policy: Option<&AppendOnlyBlockPolicy>,
) -> Result<u64, StoreError> {
    let mut groups = Vec::<(BlockGroup, Range<usize>)>::new();
    let mut timestamps = Vec::new();
    let mut sealed_cache = SealedBlockCache::default();
    for (index, (_, bytes)) in records.iter_mut().enumerate() {
        let Some(frame) = decode_native_entity_record_frame(bytes).map_err(decode_error)? else {
            continue;
        };
        // A tree replacement repacks its surviving members so it does not
        // carry payloads of samples removed by retention.
        if is_sealed(&frame) {
            let selector = record_selector(&frame);
            let block = sealed_cache.decode(frame, &mut DecodeBudget::new(MAX_DECODED_BYTES))?;
            let selected = select_record(block, selector)?;
            // Early store recovery can copy an existing row block before
            // the runtime has loaded its grouping policy.
            if row_policy.is_none() && entity_kind(&selected) == Some(0) {
                continue;
            }
            *bytes = encode_native_record_with_names(
                selected.entity,
                Some(selected.metadata),
                selected.reference_names,
            );
        }
        if bytes.len() > MAX_DECODED_BYTES - 2 {
            continue;
        }
        let Some(frame) = decode_native_entity_record_frame(bytes).map_err(decode_error)? else {
            continue;
        };
        let entity = || {
            deserialize_entity_frame(frame, version)
                .map(|(entity, _)| entity)
                .map_err(StoreError::Serialization)
        };
        let group = match (entity_kind(&frame), row_policy) {
            (Some(4), _) if bytes.len() <= MAX_RECORD_BYTES => scalar_series(entity()?),
            (Some(0), Some(policy)) => policy.group(&entity()?),
            _ => None,
        };
        if let Some((group, timestamp)) = group {
            timestamps.resize(index + 1, None);
            timestamps[index] = timestamp;
            if let Some((_, run)) = groups
                .last_mut()
                .filter(|(previous, run)| *previous == group && run.end == index)
            {
                run.end += 1;
            } else {
                groups.push((group, index..index + 1));
            }
        }
    }
    let mut capabilities = 0;
    for (group, run) in groups {
        let mut times = &timestamps[run.clone()];
        let mut remaining = &mut records[run];
        while remaining.len() >= 2 {
            let mut raw_size = 0;
            let count = remaining
                .iter()
                .take(MAX_SAMPLES)
                .take_while(|(_, record)| {
                    let next = raw_size + 2 + record.len();
                    if next > MAX_DECODED_BYTES {
                        return false;
                    }
                    raw_size = next;
                    true
                })
                .count();
            assert!(count > 0, "each eligible record fits the block budget");
            let (samples, tail) = remaining.split_at_mut(count);
            remaining = tail;
            let (sample_times, tail_times) = times.split_at(count);
            times = tail_times;
            if samples.len() < 2 {
                continue;
            }
            let mut raw = Vec::with_capacity(raw_size);
            for (_, bytes) in samples.iter() {
                let size = u16::try_from(bytes.len()).expect("bounded packed record");
                raw.extend_from_slice(&size.to_le_bytes());
                raw.extend_from_slice(bytes);
            }
            let (flag, body) = vector_value_codec::encode(&raw);
            let plain_size = SEALED_SERIES_MAGIC.len() + body.len();
            let saves_space = |size| {
                // Charge both copies if the run crosses a leaf boundary.
                size <= SEALED_SERIES_VOCABULARY_MAX
                    && 2 * (size + 4) + 12 * samples.len() < raw.len() - samples.len()
            };
            if flag != ValueFlag::Lz4 || !saves_space(plain_size) {
                continue;
            }
            let column = match &group {
                BlockGroup::Series(_) | BlockGroup::Scrape { .. } => "",
                BlockGroup::Rows { .. } => row_policy
                    .and_then(|policy| policy.time_partition.as_ref())
                    .map_or("", |(column, _)| column.as_str()),
            };
            let bounds = sample_times
                .iter()
                .try_fold((u64::MAX, 0), |(min, max), timestamp| {
                    timestamp.map(|ns| (min.min(ns), max.max(ns)))
                })
                .filter(|_| {
                    u8::try_from(column.len()).is_ok()
                        && saves_space(plain_size + TIME_HEADER_BYTES + column.len())
                });
            let mut block = Vec::with_capacity(plain_size);
            block.extend_from_slice(SEALED_SERIES_MAGIC);
            if let Some((min_ns, max_ns)) = bounds {
                block.push(u8::try_from(column.len()).expect("bounded time column"));
                block.extend_from_slice(&min_ns.to_le_bytes());
                block.extend_from_slice(&max_ns.to_le_bytes());
                block.extend_from_slice(column.as_bytes());
                capabilities |= FILE_CAPABILITY_SEALED_TIME_BOUNDS;
            }
            block.extend_from_slice(&body);
            for (selector, (_, record)) in samples.iter_mut().enumerate() {
                let selector = u8::try_from(selector).expect("bounded block selector")
                    | if bounds.is_some() { TIMED_SELECTOR } else { 0 };
                *record = encode_native_record_with_names(&[selector], None, &block);
            }
            capabilities |= FILE_CAPABILITY_SEALED_SERIES;
        }
    }
    Ok(capabilities)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn checkpoint_packs_literal_and_interned_table_names_without_losing_fields() {
        use crate::storage::entity::{EntityId, RowData};
        use crate::storage::metadata_codec::{
            deserialize_entity_record, serialize_entity_record, serialize_paged_entity_record,
        };

        let policy = AppendOnlyBlockPolicy {
            tenant_column: Some("customer".into()),
            time_partition: Some(("ts".into(), NonZeroU64::new(100).unwrap())),
        };
        let text = Value::text("room temperature reading ".repeat(10));
        let mut records = Vec::new();
        for id in 128..136u64 {
            let mut entity = UnifiedEntity::table_row(EntityId::new(id), "events", id, vec![]);
            entity.data = EntityData::Row(RowData::with_names(
                vec![
                    Value::text("alpha"),
                    Value::UnsignedInteger(id),
                    text.clone(),
                ],
                vec!["customer".into(), "ts".into(), "payload".into()],
            ));
            let bytes = if id % 2 == 0 {
                serialize_entity_record(&entity, None, 14)
            } else {
                serialize_paged_entity_record(&entity, None, 14)
            };
            records.push((id.to_be_bytes().to_vec(), bytes));
        }
        let loose = records.clone();
        assert_ne!(
            pack_checkpoint_records(&mut records, 14, Some(&policy)).unwrap(),
            0
        );
        let packed = records.clone();
        for ((_, loose), (_, packed)) in loose.into_iter().zip(&packed) {
            assert_ne!(&loose, packed);
            assert_eq!(unpacked_record(packed.clone()).unwrap(), loose);
            assert_eq!(unpacked_record(loose.clone()).unwrap(), loose);
        }
        pack_checkpoint_records(&mut records, 14, None).unwrap();
        assert_eq!(records, packed, "early recovery must preserve both formats");
        for (key, bytes) in records {
            let (entity, _) = deserialize_entity_record(&bytes, 14).unwrap();
            assert_eq!(entity.id.raw().to_be_bytes().as_slice(), key.as_slice());
            let row = entity.data.as_row().unwrap();
            assert_eq!(row.get_field("customer"), Some(&Value::text("alpha")));
            assert_eq!(
                row.get_field("ts"),
                Some(&Value::UnsignedInteger(entity.id.raw()))
            );
            assert_eq!(row.get_field("payload"), Some(&text));
        }
    }

    #[test]
    fn scrape_group_respects_source_and_day_boundaries() {
        use crate::storage::entity::{EntityId, EntityKind, TimeSeriesData, TimeSeriesPointKind};

        let mut point = TimeSeriesData {
            metric: "requests_total".into(),
            series_id: None,
            timestamp_ns: DAY_NS - 1,
            value: 42.0,
            tags: SCRAPE_SCOPE
                .map(|key| (key.to_owned(), key.to_owned()))
                .into(),
            fields: Default::default(),
        };
        point.tags.insert("__reddb_kind".into(), "counter".into());
        let group = |point: &TimeSeriesData| {
            let kind = EntityKind::TimeSeriesPoint(Box::new(TimeSeriesPointKind {
                series: "telemetry".into(),
                metric: point.metric.clone(),
            }));
            let data = EntityData::TimeSeries(Box::new(point.clone()));
            scalar_series(UnifiedEntity::new(EntityId::new(1), kind, data))
                .unwrap()
                .0
        };
        let original = group(&point);
        point.metric = "duration_seconds_bucket".into();
        point.tags.insert("le".into(), "0.25".into());
        assert!(original == group(&point));
        for key in SCRAPE_SCOPE {
            let mut other = point.clone();
            other.tags.insert(key.into(), "another-source".into());
            assert!(original != group(&other), "crossed {key}");
            other.tags.remove(key);
            assert!(matches!(group(&other), BlockGroup::Series(_)));
        }
        point.timestamp_ns += 1;
        assert!(original != group(&point));
        point.series_id = Some(1);
        assert!(matches!(group(&point), BlockGroup::Series(_)));
    }

    #[test]
    fn scan_cache_charges_hits_and_replaces_the_previous_stream() {
        let compress = |byte| {
            let (flag, bytes) = vector_value_codec::encode(&[byte; 512]);
            assert_eq!(flag, ValueFlag::Lz4);
            [SEALED_SERIES_MAGIC, bytes.as_slice()].concat()
        };
        let first = compress(1);
        let next = compress(2);
        let mut cache = SealedBlockCache::default();
        let first = NativeEntityRecordFrame {
            reference_names: &first,
            entity: &[0],
            metadata: &[],
        };
        assert_eq!(
            cache.decode(first, &mut DecodeBudget::new(512)).unwrap(),
            &[1; 512]
        );
        let second_selector = NativeEntityRecordFrame {
            entity: &[1],
            ..first
        };
        assert!(matches!(
            cache.decode(second_selector, &mut DecodeBudget::new(511)),
            Err(StoreError::ReadLimitExceeded { .. })
        ));
        assert_eq!(
            cache
                .decode(second_selector, &mut DecodeBudget::new(512))
                .unwrap(),
            &[1; 512]
        );
        let next = NativeEntityRecordFrame {
            reference_names: &next,
            ..first
        };
        assert_eq!(
            cache.decode(next, &mut DecodeBudget::new(512)).unwrap(),
            &[2; 512]
        );
    }
}
