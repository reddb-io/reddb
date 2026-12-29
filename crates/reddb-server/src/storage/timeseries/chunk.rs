use std::collections::HashMap;
use std::ops::Range;
use std::sync::atomic::{AtomicU64, AtomicU8, Ordering};
use std::sync::OnceLock;

use super::compression::{
    delta_decode_timestamps, delta_encode_timestamps, xor_decode_values, xor_encode_values,
};
use crate::catalog::AnalyticalStorageConfig;
use crate::storage::index::{BloomSegment, HasBloom, ZoneDecision, ZoneMap, ZonePredicate};
use crate::storage::unified::column_block::{
    read_column_block, read_column_block_frame_filtered, write_column_block_with_gauge_encoding,
    ColumnBlockError, ColumnInput, GaugeEncoding,
};
use crate::storage::unified::segment_codec::{
    decode_bytes, numeric_residuals, ColumnCodec, ColumnSemantics,
};
use reddb_types::types::DataType;

pub const COLUMNAR_TS_COLUMN_ID: u32 = 0;
pub const COLUMNAR_VALUE_COLUMN_ID: u32 = 1;
pub const DEFAULT_GRANULE_SIZE: u32 = 8192;

#[derive(Debug, Clone, PartialEq)]
pub struct TimeSeriesPoint {
    pub timestamp_ns: u64,
    pub value: f64,
}

pub struct TimeSeriesChunk {
    pub metric: String,
    pub tags: HashMap<String, String>,
    timestamps: Vec<u64>,
    values: Vec<f64>,
    max_points: usize,
    sealed: bool,
    compressed_timestamps: Option<Vec<i64>>,
    compressed_values: Option<Vec<u64>>,
    bloom: BloomSegment,
    timestamp_zone: ZoneMap,
    value_zone: ZoneMap,
}

impl HasBloom for TimeSeriesChunk {
    fn bloom_segment(&self) -> Option<&BloomSegment> {
        Some(&self.bloom)
    }
}

impl TimeSeriesChunk {
    pub fn new(metric: impl Into<String>, tags: HashMap<String, String>) -> Self {
        Self {
            metric: metric.into(),
            tags,
            timestamps: Vec::new(),
            values: Vec::new(),
            max_points: 1024,
            sealed: false,
            compressed_timestamps: None,
            compressed_values: None,
            bloom: BloomSegment::with_capacity(1024),
            timestamp_zone: ZoneMap::with_capacity(1024),
            value_zone: ZoneMap::with_capacity(1024),
        }
    }

    pub fn with_max_points(
        metric: impl Into<String>,
        tags: HashMap<String, String>,
        max_points: usize,
    ) -> Self {
        let mut chunk = Self::new(metric, tags);
        chunk.max_points = max_points;
        chunk.timestamp_zone = ZoneMap::with_capacity(max_points);
        chunk
    }

    pub fn append(&mut self, timestamp_ns: u64, value: f64) -> bool {
        if self.sealed || self.timestamps.len() >= self.max_points {
            return false;
        }
        self.bloom.insert(&timestamp_ns.to_le_bytes());
        self.timestamp_zone.observe(&timestamp_ns.to_be_bytes());
        self.value_zone.observe(&value.to_le_bytes());
        self.timestamps.push(timestamp_ns);
        self.values.push(value);
        true
    }

    pub fn may_contain_timestamp(&self, timestamp_ns: u64) -> bool {
        !self.bloom.definitely_absent(&timestamp_ns.to_le_bytes())
    }

    pub fn timestamp_range_skip(&self, start_ns: u64, end_ns: u64) -> bool {
        let start_b = start_ns.to_be_bytes();
        let end_b = end_ns.to_be_bytes();
        matches!(
            self.timestamp_zone.block_skip(&ZonePredicate::Range {
                start: Some(&start_b),
                end: Some(&end_b),
            }),
            ZoneDecision::Skip
        )
    }

    pub fn value_range_skip(&self, lo: f64, hi: f64) -> bool {
        let lo_b = lo.to_le_bytes();
        let hi_b = hi.to_le_bytes();
        matches!(
            self.value_zone.block_skip(&ZonePredicate::Range {
                start: Some(&lo_b),
                end: Some(&hi_b),
            }),
            ZoneDecision::Skip
        )
    }

    pub fn distinct_value_estimate(&self) -> u64 {
        self.value_zone.distinct_estimate()
    }

    pub fn len(&self) -> usize {
        self.timestamps.len()
    }

    pub fn is_empty(&self) -> bool {
        self.timestamps.is_empty()
    }

    pub fn is_full(&self) -> bool {
        self.timestamps.len() >= self.max_points
    }

    pub fn is_sealed(&self) -> bool {
        self.sealed
    }

    pub fn min_timestamp(&self) -> Option<u64> {
        self.timestamps.first().copied()
    }

    pub fn max_timestamp(&self) -> Option<u64> {
        self.timestamps.last().copied()
    }

    pub(crate) fn sorted_timestamps(&self) -> Option<&[u64]> {
        self.sealed.then_some(self.timestamps.as_slice())
    }

    pub fn seal(&mut self) {
        if self.sealed {
            return;
        }
        if !self.timestamps.windows(2).all(|w| w[0] <= w[1]) {
            let mut indices: Vec<usize> = (0..self.timestamps.len()).collect();
            indices.sort_by_key(|&i| self.timestamps[i]);
            let sorted_ts: Vec<u64> = indices.iter().map(|&i| self.timestamps[i]).collect();
            let sorted_vals: Vec<f64> = indices.iter().map(|&i| self.values[i]).collect();
            self.timestamps = sorted_ts;
            self.values = sorted_vals;
        }
        self.compressed_timestamps = Some(delta_encode_timestamps(&self.timestamps));
        self.compressed_values = Some(xor_encode_values(&self.values));
        self.sealed = true;
    }

    pub fn seal_columnar(
        &mut self,
        chunk_id: u64,
        schema_ref: u64,
    ) -> Result<Vec<u8>, ColumnBlockError> {
        self.seal_columnar_with_granule_size(chunk_id, schema_ref, DEFAULT_GRANULE_SIZE)
    }

    pub fn seal_columnar_with_granule_size(
        &mut self,
        chunk_id: u64,
        schema_ref: u64,
        granule_size: u32,
    ) -> Result<Vec<u8>, ColumnBlockError> {
        self.seal_columnar_with_encoding(
            chunk_id,
            schema_ref,
            granule_size,
            GaugeEncoding::Adaptive,
        )
    }

    pub(crate) fn matches_columnar(
        &mut self,
        chunk_id: u64,
        schema_ref: u64,
        bytes: &[u8],
    ) -> Result<bool, ColumnBlockError> {
        let frame = reddb_file::decode_column_block_frame(bytes)?;
        let encoding = if frame.columns.iter().any(|column| {
            column.column_id == COLUMNAR_VALUE_COLUMN_ID
                && column.codec_tag == ColumnCodec::Xor.tag()
        }) {
            GaugeEncoding::Xor
        } else {
            GaugeEncoding::Adaptive
        };
        Ok(self.seal_columnar_with_encoding(
            chunk_id,
            schema_ref,
            DEFAULT_GRANULE_SIZE,
            encoding,
        )? == bytes)
    }

    fn seal_columnar_with_encoding(
        &mut self,
        chunk_id: u64,
        schema_ref: u64,
        granule_size: u32,
        encoding: GaugeEncoding,
    ) -> Result<Vec<u8>, ColumnBlockError> {
        if !self.sealed {
            self.seal();
        }
        let ts_bytes: Vec<u8> = self
            .timestamps
            .iter()
            .flat_map(|t| t.to_le_bytes())
            .collect();
        let val_bytes: Vec<u8> = self.values.iter().flat_map(|v| v.to_le_bytes()).collect();
        write_column_block_with_gauge_encoding(
            chunk_id,
            schema_ref,
            self.timestamps.len() as u64,
            (
                self.min_timestamp().unwrap_or(0),
                self.max_timestamp().unwrap_or(0),
            ),
            granule_size,
            &[
                ColumnInput {
                    column_id: COLUMNAR_TS_COLUMN_ID,
                    logical_type: DataType::UnsignedInteger.to_byte(),
                    semantics: ColumnSemantics::Timestamp,
                    data: &ts_bytes,
                },
                ColumnInput {
                    column_id: COLUMNAR_VALUE_COLUMN_ID,
                    logical_type: DataType::Float.to_byte(),
                    semantics: ColumnSemantics::Gauge,
                    data: &val_bytes,
                },
            ],
            encoding,
        )
    }

    pub fn query_range(&self, start_ns: u64, end_ns: u64) -> Vec<TimeSeriesPoint> {
        if self.timestamp_range_skip(start_ns, end_ns) {
            return Vec::new();
        }
        if self.sealed {
            let start_idx = self.timestamps.partition_point(|&ts| ts < start_ns);
            self.timestamps[start_idx..]
                .iter()
                .zip(self.values[start_idx..].iter())
                .take_while(|(&ts, _)| ts <= end_ns)
                .map(|(&ts, &val)| TimeSeriesPoint {
                    timestamp_ns: ts,
                    value: val,
                })
                .collect()
        } else {
            self.timestamps
                .iter()
                .zip(self.values.iter())
                .filter(|(&ts, _)| ts >= start_ns && ts <= end_ns)
                .map(|(&ts, &val)| TimeSeriesPoint {
                    timestamp_ns: ts,
                    value: val,
                })
                .collect()
        }
    }

    pub fn points(&self) -> Vec<TimeSeriesPoint> {
        self.timestamps
            .iter()
            .zip(self.values.iter())
            .map(|(&ts, &val)| TimeSeriesPoint {
                timestamp_ns: ts,
                value: val,
            })
            .collect()
    }

    pub fn memory_bytes(&self) -> usize {
        let mut size = std::mem::size_of::<Self>();
        size += self.timestamps.len() * 8;
        size += self.values.len() * 8;
        if let Some(ref ct) = self.compressed_timestamps {
            size += ct.len() * 8;
        }
        if let Some(ref cv) = self.compressed_values {
            size += cv.len() * 8;
        }
        for (k, v) in &self.tags {
            size += k.len() + v.len();
        }
        size += self.metric.len();
        size
    }

    pub fn compression_ratio(&self) -> Option<f64> {
        if !self.sealed {
            return None;
        }
        let raw = (self.timestamps.len() * 8 + self.values.len() * 8) as f64;
        let compressed = self
            .compressed_timestamps
            .as_ref()
            .map_or(0, |v| v.len() * 8) as f64
            + self.compressed_values.as_ref().map_or(0, |v| v.len() * 8) as f64;
        if raw > 0.0 {
            Some(compressed / raw)
        } else {
            None
        }
    }

    pub fn verify(&self) -> bool {
        if !self.sealed {
            return true;
        }
        if let (Some(ct), Some(cv)) = (&self.compressed_timestamps, &self.compressed_values) {
            let decoded_ts = delta_decode_timestamps(ct);
            let decoded_vals = xor_decode_values(cv);
            decoded_ts == self.timestamps && decoded_vals == self.values
        } else {
            false
        }
    }
}

#[derive(Debug)]
pub enum SealedChunkStorage {
    Columnar(Vec<u8>),
    Row,
}

pub fn seal_chunk_with_config(
    chunk: &mut TimeSeriesChunk,
    config: Option<&AnalyticalStorageConfig>,
    chunk_id: u64,
    schema_ref: u64,
) -> Result<SealedChunkStorage, ColumnBlockError> {
    if config.map(|c| c.columnar).unwrap_or(false) {
        Ok(SealedChunkStorage::Columnar(
            chunk.seal_columnar(chunk_id, schema_ref)?,
        ))
    } else {
        chunk.seal();
        Ok(SealedChunkStorage::Row)
    }
}

pub fn points_from_column_block(bytes: &[u8]) -> Result<Vec<TimeSeriesPoint>, ColumnBlockError> {
    let block = read_column_block(bytes)?;
    let ts_col = block
        .columns
        .iter()
        .find(|c| c.column_id == COLUMNAR_TS_COLUMN_ID)
        .ok_or(ColumnBlockError::BadDirectory)?;
    let val_col = block
        .columns
        .iter()
        .find(|c| c.column_id == COLUMNAR_VALUE_COLUMN_ID)
        .ok_or(ColumnBlockError::BadDirectory)?;
    if ts_col.data.len() % 8 != 0 || val_col.data.len() % 8 != 0 {
        return Err(ColumnBlockError::BadDirectory);
    }
    let points = ts_col
        .data
        .chunks_exact(8)
        .zip(val_col.data.chunks_exact(8))
        .map(|(t, v)| TimeSeriesPoint {
            timestamp_ns: u64::from_le_bytes(t.try_into().unwrap()),
            value: f64::from_le_bytes(v.try_into().unwrap()),
        })
        .collect();
    Ok(points)
}

#[derive(Debug, Clone, PartialEq)]
pub struct PrunedColumnScan {
    pub points: Vec<TimeSeriesPoint>,
    pub granules_total: usize,
    pub granules_scanned: usize,
}

pub fn query_column_block_range(
    bytes: &[u8],
    start_ns: u64,
    end_ns: u64,
) -> Result<PrunedColumnScan, ColumnBlockError> {
    let frame = reddb_file::decode_column_block_frame(bytes)?;
    if let Some(granules_total) = range_without_matching_granules(&frame, start_ns, end_ns) {
        return Ok(PrunedColumnScan {
            points: Vec::new(),
            granules_total,
            granules_scanned: 0,
        });
    }
    let block = read_column_block_frame_filtered(&frame, None)?;
    let ts_col = block
        .columns
        .iter()
        .find(|c| c.column_id == COLUMNAR_TS_COLUMN_ID)
        .ok_or(ColumnBlockError::BadDirectory)?;
    let val_col = block
        .columns
        .iter()
        .find(|c| c.column_id == COLUMNAR_VALUE_COLUMN_ID)
        .ok_or(ColumnBlockError::BadDirectory)?;
    if !ts_col.data.len().is_multiple_of(8) || !val_col.data.len().is_multiple_of(8) {
        return Err(ColumnBlockError::BadDirectory);
    }
    let n = ts_col.data.len() / 8;
    if val_col.data.len() / 8 != n {
        return Err(ColumnBlockError::BadDirectory);
    }

    let ts_at =
        |i: usize| -> u64 { u64::from_le_bytes(ts_col.data[i * 8..i * 8 + 8].try_into().unwrap()) };
    let val_at = |i: usize| -> f64 {
        f64::from_le_bytes(val_col.data[i * 8..i * 8 + 8].try_into().unwrap())
    };
    let take_row = |i: usize, out: &mut Vec<TimeSeriesPoint>| {
        let ts = ts_at(i);
        if ts >= start_ns && ts <= end_ns {
            out.push(TimeSeriesPoint {
                timestamp_ns: ts,
                value: val_at(i),
            });
        }
    };

    let mut points = Vec::new();
    let (granules_total, granules_scanned) = match &ts_col.granule_index {
        Some(gi) if gi.granule_count() > 0 => {
            let survivors = gi.surviving_granules(|min, max| {
                if min.len() < 8 || max.len() < 8 {
                    return true;
                }
                let gmin = u64::from_le_bytes(min[..8].try_into().unwrap());
                let gmax = u64::from_le_bytes(max[..8].try_into().unwrap());
                gmin <= end_ns && gmax >= start_ns
            });
            for &g in &survivors {
                let (s, e) = gi.row_range(g, n);
                for i in s..e {
                    take_row(i, &mut points);
                }
            }
            (gi.granule_count(), survivors.len())
        }
        _ => {
            for i in 0..n {
                take_row(i, &mut points);
            }
            (1, 1)
        }
    };

    Ok(PrunedColumnScan {
        points,
        granules_total,
        granules_scanned,
    })
}

pub const DISABLE_TS_CLOCK_COUNT_ENV: &str = "REDDB_DISABLE_TS_CLOCK_COUNT";

static TS_CLOCK_COUNT_ENV_ENABLED: OnceLock<bool> = OnceLock::new();
static TS_CLOCK_COUNT_OVERRIDE: AtomicU8 = AtomicU8::new(0);
static TS_CLOCK_COUNT_RESOLVED_TOTAL: AtomicU64 = AtomicU64::new(0);
static TS_CLOCK_COUNT_FALLBACK_TOTAL: AtomicU64 = AtomicU64::new(0);
static TS_CLOCK_PROOFS_BUILT_TOTAL: AtomicU64 = AtomicU64::new(0);
static TS_CLOCK_PROOFS_EVICTED_TOTAL: AtomicU64 = AtomicU64::new(0);

#[inline]
pub fn ts_clock_count_enabled() -> bool {
    match TS_CLOCK_COUNT_OVERRIDE.load(Ordering::Relaxed) {
        1 => return false,
        2 => return true,
        _ => {}
    }
    *TS_CLOCK_COUNT_ENV_ENABLED.get_or_init(|| {
        !std::env::var(DISABLE_TS_CLOCK_COUNT_ENV)
            .ok()
            .is_some_and(|raw| {
                matches!(
                    raw.trim().to_ascii_lowercase().as_str(),
                    "1" | "true" | "yes" | "on"
                )
            })
    })
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TsClockCountStatsSnapshot {
    pub enabled: bool,
    pub resolved_total: u64,
    pub fallback_total: u64,
    pub proofs_built_total: u64,
    pub proofs_evicted_total: u64,
}

pub fn ts_clock_count_stats_snapshot() -> TsClockCountStatsSnapshot {
    TsClockCountStatsSnapshot {
        enabled: ts_clock_count_enabled(),
        resolved_total: TS_CLOCK_COUNT_RESOLVED_TOTAL.load(Ordering::Relaxed),
        fallback_total: TS_CLOCK_COUNT_FALLBACK_TOTAL.load(Ordering::Relaxed),
        proofs_built_total: TS_CLOCK_PROOFS_BUILT_TOTAL.load(Ordering::Relaxed),
        proofs_evicted_total: TS_CLOCK_PROOFS_EVICTED_TOTAL.load(Ordering::Relaxed),
    }
}

#[inline]
pub(crate) fn record_ts_clock_count_batch(resolved: u64, fallback: u64) {
    if resolved > 0 {
        TS_CLOCK_COUNT_RESOLVED_TOTAL.fetch_add(resolved, Ordering::Relaxed);
    }
    if fallback > 0 {
        TS_CLOCK_COUNT_FALLBACK_TOTAL.fetch_add(fallback, Ordering::Relaxed);
    }
}

#[inline]
pub(crate) fn record_ts_clock_proof_built() {
    TS_CLOCK_PROOFS_BUILT_TOTAL.fetch_add(1, Ordering::Relaxed);
}

#[inline]
pub(crate) fn record_ts_clock_proof_evicted(count: u64) {
    if count > 0 {
        TS_CLOCK_PROOFS_EVICTED_TOTAL.fetch_add(count, Ordering::Relaxed);
    }
}

#[cfg(test)]
pub(crate) fn ts_clock_count_override_lock() -> std::sync::MutexGuard<'static, ()> {
    static LOCK: OnceLock<std::sync::Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| std::sync::Mutex::new(()))
        .lock()
        .unwrap_or_else(|p| p.into_inner())
}

#[cfg(test)]
pub(crate) struct ScopedTsClockCountOverride {
    prev: u8,
}

#[cfg(test)]
impl ScopedTsClockCountOverride {
    pub(crate) fn force(enabled: bool) -> Self {
        let prev = TS_CLOCK_COUNT_OVERRIDE.swap(if enabled { 2 } else { 1 }, Ordering::AcqRel);
        Self { prev }
    }
}

#[cfg(test)]
impl Drop for ScopedTsClockCountOverride {
    fn drop(&mut self) {
        TS_CLOCK_COUNT_OVERRIDE.store(self.prev, Ordering::Release);
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClockScheduleProof {
    origin: u64,
    period: u64,
    max_error: u64,
    tick_count: usize,
    multiplicity: usize,
    early_bits: Box<[u64]>,
}

impl ClockScheduleProof {
    pub fn build_with_schedule(ts: &[u64], origin: u64, period: u64) -> Option<Self> {
        Self::build_with_multiplicity(ts, 1, origin, period)
    }

    fn build_with_multiplicity(
        distinct_ts: &[u64],
        multiplicity: usize,
        origin: u64,
        period: u64,
    ) -> Option<Self> {
        if period == 0
            || multiplicity == 0
            || distinct_ts.is_empty()
            || distinct_ts.len().checked_mul(multiplicity).is_none()
            || !distinct_ts.windows(2).all(|w| w[0] <= w[1])
        {
            return None;
        }
        let max_allowed_exclusive = period / 2 + period % 2;
        let mut max_error = 0u64;
        let mut early = vec![0u64; distinct_ts.len().div_ceil(64)];
        for (i, &x) in distinct_ts.iter().enumerate() {
            let tick = origin.checked_add(period.checked_mul(i as u64)?)?;
            let err = x.abs_diff(tick);
            if err >= max_allowed_exclusive {
                return None;
            }
            if err > max_error {
                max_error = err;
            }
            if x < tick {
                early[i / 64] |= 1u64 << (i % 64);
            }
        }
        let early_bits = if max_error == 0 {
            Box::new([])
        } else {
            early.into_boxed_slice()
        };
        Some(Self {
            origin,
            period,
            max_error,
            tick_count: distinct_ts.len(),
            multiplicity,
            early_bits,
        })
    }

    pub fn infer_from_sorted(ts: &[u64]) -> Option<Self> {
        let len = ts.len();
        if len == 0 {
            return None;
        }
        let first = ts[0];
        let k = ts.iter().take_while(|&&x| x == first).count();
        if k == 1 {
            return Self::infer_from_sorted_strict(ts, 1);
        }
        if !len.is_multiple_of(k) {
            return None;
        }
        let tick_count = len / k;
        let mut distinct = Vec::with_capacity(tick_count);
        for g in 0..tick_count {
            let base = g * k;
            let tick_ts = ts[base];
            if g > 0 && tick_ts <= ts[base - 1] {
                return None;
            }
            if !ts[base + 1..base + k].iter().all(|&x| x == tick_ts) {
                return None;
            }
            distinct.push(tick_ts);
        }
        Self::infer_from_sorted_strict(&distinct, k)
    }

    fn infer_from_sorted_strict(ts: &[u64], multiplicity: usize) -> Option<Self> {
        let len = ts.len();
        if len == 0 {
            return None;
        }
        if len == 1 {
            return Self::build_with_multiplicity(ts, multiplicity, ts[0], 1);
        }
        if !ts.windows(2).all(|w| w[0] < w[1]) {
            return None;
        }

        let steps = (len - 1) as u128;
        let span = (ts[len - 1] as u128) - (ts[0] as u128);
        let span_period_u128 = (span + steps / 2) / steps;
        let span_period = u64::try_from(span_period_u128).ok().filter(|&p| p > 0);

        let ols_period = (|| -> Option<u64> {
            let n = len as i128;
            let base = ts[0];
            let mut num: i128 = 0;
            for (idx, &x) in ts.iter().enumerate() {
                let weight = 2 * (idx as i128) - (n - 1);
                let rel = (x - base) as i128;
                num = num.checked_add(weight.checked_mul(rel)?)?;
            }
            if num <= 0 {
                return None;
            }
            let den = n.checked_mul(n - 1)?.checked_mul(n + 1)? / 6;
            let rounded = (num + den / 2) / den;
            u64::try_from(rounded).ok().filter(|&p| p > 0)
        })();

        let mut candidates = [0u64; 2];
        let mut candidate_count = 0usize;
        if let Some(p) = ols_period {
            candidates[candidate_count] = p;
            candidate_count += 1;
        }
        if let Some(p) = span_period {
            if candidate_count == 0 || candidates[0] != p {
                candidates[candidate_count] = p;
                candidate_count += 1;
            }
        }

        let mut best: Option<Self> = None;
        for &period in &candidates[..candidate_count] {
            if let Some(origin) = Self::infer_origin_for_period(ts, period) {
                if let Some(proof) = Self::build_with_multiplicity(ts, multiplicity, origin, period)
                {
                    best = Some(proof);
                    break;
                }
            }
        }
        if let Some(ref raw) = best {
            if raw.max_error > 0 {
                let slack = (raw.max_error / 4).max(4);
                let max_allowed = raw.max_error.saturating_add(slack);
                for unit in [
                    1_000_000_000u64,
                    100_000_000,
                    10_000_000,
                    1_000_000,
                    100_000,
                    10_000,
                    1_000,
                ] {
                    if raw.period < unit {
                        continue;
                    }
                    let snapped = ((raw.period as u128 + (unit as u128) / 2) / (unit as u128))
                        * (unit as u128);
                    let Ok(snapped_u64) = u64::try_from(snapped) else {
                        continue;
                    };
                    if snapped_u64 == 0
                        || snapped_u64 == raw.period
                        || snapped_u64.abs_diff(raw.period) > raw.period / 1_000
                    {
                        continue;
                    }
                    if let Some(origin) = Self::infer_origin_for_period(ts, snapped_u64) {
                        if let Some(proof) =
                            Self::build_with_multiplicity(ts, multiplicity, origin, snapped_u64)
                        {
                            if proof.max_error <= max_allowed {
                                return Some(proof);
                            }
                        }
                    }
                }
            }
        }
        best
    }

    fn infer_origin_for_period(ts: &[u64], period: u64) -> Option<u64> {
        let p = period as i128;
        let half_ceil = (period / 2 + period % 2) as i128;
        let max_span = (half_ceil - 1).saturating_mul(2);
        let mut min_r = i128::MAX;
        let mut max_r = i128::MIN;
        for (i, &x) in ts.iter().enumerate() {
            let r = (x as i128) - (i as i128).checked_mul(p)?;
            if r < min_r {
                min_r = r;
            }
            if r > max_r {
                max_r = r;
            }
            if max_r - min_r > max_span {
                return None;
            }
        }
        let mut best_origin = (min_r + max_r).div_euclid(2).max(0);
        let best_err = (max_r - best_origin).max(best_origin - min_r);
        if best_err >= half_ceil {
            return None;
        }
        if best_err > 0 {
            let aligned = ((best_origin + p / 2).div_euclid(p)) * p;
            if aligned >= 0 && aligned <= u64::MAX as i128 {
                let aligned_err = (max_r - aligned).max(aligned - min_r);
                let slack = (best_err / 4).max(4);
                if aligned_err < half_ceil && aligned_err <= best_err + slack {
                    best_origin = aligned;
                }
            }
        }
        u64::try_from(best_origin).ok()
    }

    #[inline]
    pub fn origin(&self) -> u64 {
        self.origin
    }

    #[inline]
    pub fn period(&self) -> u64 {
        self.period
    }

    #[inline]
    pub fn max_error(&self) -> u64 {
        self.max_error
    }

    #[inline]
    pub fn row_count(&self) -> usize {
        self.tick_count * self.multiplicity
    }

    #[inline]
    pub fn multiplicity(&self) -> usize {
        self.multiplicity
    }

    #[inline]
    pub fn early_bits_bytes(&self) -> usize {
        self.early_bits.len() * std::mem::size_of::<u64>()
    }

    #[inline]
    pub fn memory_bytes(&self) -> usize {
        std::mem::size_of::<Self>() + self.early_bits_bytes()
    }

    #[inline]
    fn tick_rank(&self, q: i128) -> Option<usize> {
        let d = self.period as i128;
        let t = q - self.origin as i128;
        let i = (t + d / 2).div_euclid(d);
        if i < 0 {
            return Some(0);
        }
        if i >= self.tick_count as i128 {
            return Some(self.tick_count);
        }
        let offset = t - i * d;
        let e = self.max_error as i128;
        let i = i as usize;
        if offset <= -e {
            return Some(i);
        }
        if offset > e {
            return Some(i + 1);
        }
        let early = (self.early_bits[i / 64] >> (i % 64)) & 1 == 1;
        if early && offset >= 0 {
            return Some(i + 1);
        }
        if !early && offset <= 0 {
            return Some(i);
        }
        None
    }

    #[inline]
    pub fn rank(&self, q: i128) -> Option<usize> {
        self.tick_rank(q).map(|ticks| ticks * self.multiplicity)
    }

    #[inline]
    pub fn count_inclusive(&self, start_ns: u64, end_ns: u64) -> Option<usize> {
        if start_ns > end_ns {
            return Some(0);
        }
        let hi = self.rank(end_ns as i128 + 1)?;
        let lo = self.rank(start_ns as i128)?;
        Some(hi - lo)
    }
}

pub(crate) enum ClockCountOutcome {
    GranulePruned,
    ResolvedByClockProof,
    FallbackAmbiguous,
    FallbackNoProof,
    LearnedFallback(Option<ClockScheduleProof>),
}

pub(crate) fn count_column_block_range_with_clock_eval(
    bytes: &[u8],
    start_ns: u64,
    end_ns: u64,
    try_learn: bool,
    eval_proof: impl FnOnce(usize) -> Option<Option<usize>>,
) -> Result<(usize, ClockCountOutcome), ColumnBlockError> {
    let frame = reddb_file::decode_column_block_frame(bytes)?;
    if start_ns > end_ns || range_without_matching_granules(&frame, start_ns, end_ns).is_some() {
        return Ok((0, ClockCountOutcome::GranulePruned));
    }
    let timestamps = frame
        .columns
        .iter()
        .find(|col| {
            col.column_id == COLUMNAR_TS_COLUMN_ID
                && col.logical_type == DataType::UnsignedInteger.to_byte()
        })
        .ok_or(ColumnBlockError::BadDirectory)?;
    let _values = frame
        .columns
        .iter()
        .find(|col| {
            col.column_id == COLUMNAR_VALUE_COLUMN_ID
                && col.logical_type == DataType::Float.to_byte()
        })
        .ok_or(ColumnBlockError::BadDirectory)?;

    let count = usize::try_from(frame.row_count).map_err(|_| ColumnBlockError::BadDirectory)?;
    if ts_clock_count_enabled() {
        if let Some(eval) = eval_proof(count) {
            if let Some(matched) = eval {
                return Ok((matched, ClockCountOutcome::ResolvedByClockProof));
            }
            let rows = timestamp_rows(timestamps.stream, count, start_ns, end_ns)?;
            return Ok((rows.len(), ClockCountOutcome::FallbackAmbiguous));
        }
        if try_learn {
            let (rows, learned) =
                timestamp_rows_and_learn_clock(timestamps.stream, count, start_ns, end_ns)?;
            return Ok((rows.len(), ClockCountOutcome::LearnedFallback(learned)));
        }
    }
    let rows = timestamp_rows(timestamps.stream, count, start_ns, end_ns)?;
    Ok((rows.len(), ClockCountOutcome::FallbackNoProof))
}

pub fn count_column_block_range(
    bytes: &[u8],
    start_ns: u64,
    end_ns: u64,
) -> Result<usize, ColumnBlockError> {
    Ok(aggregate_column_block_range(bytes, start_ns, end_ns, false)?.0)
}

pub fn sum_column_block_range(
    bytes: &[u8],
    start_ns: u64,
    end_ns: u64,
) -> Result<Option<f64>, ColumnBlockError> {
    Ok(aggregate_column_block_range(bytes, start_ns, end_ns, true)?.1)
}

pub(crate) fn aggregate_column_block_range(
    bytes: &[u8],
    start_ns: u64,
    end_ns: u64,
    need_sum: bool,
) -> Result<(usize, Option<f64>), ColumnBlockError> {
    let frame = reddb_file::decode_column_block_frame(bytes)?;
    if start_ns > end_ns || range_without_matching_granules(&frame, start_ns, end_ns).is_some() {
        return Ok((0, None));
    }
    let timestamps = frame
        .columns
        .iter()
        .find(|col| {
            col.column_id == COLUMNAR_TS_COLUMN_ID
                && col.logical_type == DataType::UnsignedInteger.to_byte()
        })
        .ok_or(ColumnBlockError::BadDirectory)?;
    let values = frame
        .columns
        .iter()
        .find(|col| {
            col.column_id == COLUMNAR_VALUE_COLUMN_ID
                && col.logical_type == DataType::Float.to_byte()
        })
        .ok_or(ColumnBlockError::BadDirectory)?;

    let count = usize::try_from(frame.row_count).map_err(|_| ColumnBlockError::BadDirectory)?;
    let rows = timestamp_rows(timestamps.stream, count, start_ns, end_ns)?;
    if rows.is_empty() || !need_sum {
        return Ok((rows.len(), None));
    }
    let sum = if let Some(payload) = numeric_residuals(values.stream, ColumnCodec::Xor, count)? {
        let mut bits = 0;
        payload[4..].as_chunks::<8>().0[..rows.end]
            .iter()
            .map(|&word| {
                bits ^= u64::from_le_bytes(word);
                f64::from_bits(bits)
            })
            .skip(rows.start)
            .sum()
    } else {
        let data = decode_bytes(values.stream)?;
        let (words, remainder) = data.as_chunks::<8>();
        if !remainder.is_empty() || words.len() != count {
            return Err(ColumnBlockError::BadDirectory);
        }
        words[rows.clone()]
            .iter()
            .map(|&word| f64::from_le_bytes(word))
            .sum()
    };
    Ok((rows.len(), Some(sum)))
}

fn timestamp_rows(
    stream: &[u8],
    count: usize,
    start_ns: u64,
    end_ns: u64,
) -> Result<Range<usize>, ColumnBlockError> {
    if let Some(payload) = numeric_residuals(stream, ColumnCodec::DoubleDelta, count)? {
        let mut timestamp = 0u64;
        let mut delta = 0u64;
        let mut start = 0;
        let mut end = 0;
        for (index, &word) in payload[4..].as_chunks::<8>().0.iter().enumerate() {
            let value = u64::from_le_bytes(word);
            if index == 0 {
                timestamp = value;
            } else {
                delta = delta.wrapping_add(value);
                timestamp = timestamp.wrapping_add(delta);
            }
            if timestamp > end_ns {
                break;
            }
            start += usize::from(timestamp < start_ns);
            end += 1;
        }
        return Ok(start..end);
    }
    let data = decode_bytes(stream)?;
    let (timestamps, remainder) = data.as_chunks::<8>();
    if !remainder.is_empty() || timestamps.len() != count {
        return Err(ColumnBlockError::BadDirectory);
    }
    let start = timestamps.partition_point(|&bytes| u64::from_le_bytes(bytes) < start_ns);
    let end = timestamps.partition_point(|&bytes| u64::from_le_bytes(bytes) <= end_ns);
    Ok(start..end)
}

fn timestamp_rows_and_learn_clock(
    stream: &[u8],
    count: usize,
    start_ns: u64,
    end_ns: u64,
) -> Result<(Range<usize>, Option<ClockScheduleProof>), ColumnBlockError> {
    if let Some(payload) = numeric_residuals(stream, ColumnCodec::DoubleDelta, count)? {
        let mut timestamp = 0u64;
        let mut delta = 0u64;
        let mut start = 0usize;
        let mut end = 0usize;
        let mut past_end = false;
        let mut all_ts = Vec::with_capacity(count);
        for (index, &word) in payload[4..].as_chunks::<8>().0.iter().enumerate() {
            let value = u64::from_le_bytes(word);
            if index == 0 {
                timestamp = value;
            } else {
                delta = delta.wrapping_add(value);
                timestamp = timestamp.wrapping_add(delta);
            }
            all_ts.push(timestamp);
            if !past_end {
                if timestamp > end_ns {
                    past_end = true;
                } else {
                    start += usize::from(timestamp < start_ns);
                    end += 1;
                }
            }
        }
        let proof = (all_ts.len() == count)
            .then(|| ClockScheduleProof::infer_from_sorted(&all_ts))
            .flatten();
        return Ok((start..end, proof));
    }
    let data = decode_bytes(stream)?;
    let (timestamps, remainder) = data.as_chunks::<8>();
    if !remainder.is_empty() || timestamps.len() != count {
        return Err(ColumnBlockError::BadDirectory);
    }
    let all_ts: Vec<u64> = timestamps
        .iter()
        .map(|&bytes| u64::from_le_bytes(bytes))
        .collect();
    let start = all_ts.partition_point(|&ts| ts < start_ns);
    let end = all_ts.partition_point(|&ts| ts <= end_ns);
    let proof = ClockScheduleProof::infer_from_sorted(&all_ts);
    Ok((start..end, proof))
}

fn range_without_matching_granules(
    frame: &reddb_file::ColumnBlockFrame<'_>,
    start_ns: u64,
    end_ns: u64,
) -> Option<usize> {
    if frame.columns.len() != 2 {
        return None;
    }
    let timestamps = frame.columns.iter().find(|column| {
        column.column_id == COLUMNAR_TS_COLUMN_ID
            && column.logical_type == DataType::UnsignedInteger.to_byte()
    })?;
    frame.columns.iter().find(|column| {
        column.column_id == COLUMNAR_VALUE_COLUMN_ID
            && column.logical_type == DataType::Float.to_byte()
    })?;
    let index =
        reddb_file::decode_column_block_granule_index_view(timestamps.granule_index?).ok()?;
    let rows = usize::try_from(frame.row_count).ok()?;
    let granule_size = index.granule_size() as usize;
    if rows == 0
        || granule_size == 0
        || index.value_width() != 8
        || index.granule_count() != rows.div_ceil(granule_size)
    {
        return None;
    }
    for (min, max) in index.granules() {
        let min = u64::from_le_bytes(min.try_into().ok()?);
        let max = u64::from_le_bytes(max.try_into().ok()?);
        if min > max || (min <= end_ns && max >= start_ns) {
            return None;
        }
    }
    Some(index.granule_count())
}

pub fn query_column_block_value_eq(
    bytes: &[u8],
    target: f64,
) -> Result<PrunedColumnScan, ColumnBlockError> {
    let block = read_column_block(bytes)?;
    let ts_col = block
        .columns
        .iter()
        .find(|c| c.column_id == COLUMNAR_TS_COLUMN_ID)
        .ok_or(ColumnBlockError::BadDirectory)?;
    let val_col = block
        .columns
        .iter()
        .find(|c| c.column_id == COLUMNAR_VALUE_COLUMN_ID)
        .ok_or(ColumnBlockError::BadDirectory)?;
    if !ts_col.data.len().is_multiple_of(8) || !val_col.data.len().is_multiple_of(8) {
        return Err(ColumnBlockError::BadDirectory);
    }
    let n = val_col.data.len() / 8;
    if ts_col.data.len() / 8 != n {
        return Err(ColumnBlockError::BadDirectory);
    }

    let ts_at =
        |i: usize| -> u64 { u64::from_le_bytes(ts_col.data[i * 8..i * 8 + 8].try_into().unwrap()) };
    let val_bytes = |i: usize| -> [u8; 8] { val_col.data[i * 8..i * 8 + 8].try_into().unwrap() };
    let target_bytes = target.to_le_bytes();
    let take_row = |i: usize, out: &mut Vec<TimeSeriesPoint>| {
        if val_bytes(i) == target_bytes {
            out.push(TimeSeriesPoint {
                timestamp_ns: ts_at(i),
                value: target,
            });
        }
    };

    let mut points = Vec::new();
    let (granules_total, granules_scanned) = match &val_col.granule_bloom {
        Some(gb) if gb.granule_count() > 0 => {
            let survivors = gb.surviving_granules(&target_bytes);
            for &g in &survivors {
                let (s, e) = gb.row_range(g, n);
                for i in s..e {
                    take_row(i, &mut points);
                }
            }
            (gb.granule_count(), survivors.len())
        }
        _ => {
            for i in 0..n {
                take_row(i, &mut points);
            }
            (1, 1)
        }
    };

    Ok(PrunedColumnScan {
        points,
        granules_total,
        granules_scanned,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn make_tags(host: &str) -> HashMap<String, String> {
        let mut tags = HashMap::new();
        tags.insert("host".to_string(), host.to_string());
        tags
    }

    #[test]
    fn test_chunk_basic() {
        let mut chunk = TimeSeriesChunk::new("cpu.idle", make_tags("srv1"));
        assert!(chunk.append(1000, 95.2));
        assert!(chunk.append(2000, 94.8));
        assert!(chunk.append(3000, 96.1));

        assert_eq!(chunk.len(), 3);
        assert_eq!(chunk.min_timestamp(), Some(1000));
        assert_eq!(chunk.max_timestamp(), Some(3000));
    }

    #[test]
    fn test_chunk_range_query() {
        let mut chunk = TimeSeriesChunk::new("cpu.idle", make_tags("srv1"));
        for i in 0..10 {
            chunk.append(i * 1000, 90.0 + i as f64);
        }

        let results = chunk.query_range(3000, 6000);
        assert_eq!(results.len(), 4);
        assert_eq!(results[0].timestamp_ns, 3000);
        assert_eq!(results[3].timestamp_ns, 6000);
    }

    #[test]
    fn test_chunk_seal_and_verify() {
        let mut chunk = TimeSeriesChunk::new("mem.used", make_tags("srv1"));
        for i in 0..100 {
            chunk.append(1_000_000 + i * 60_000, 72.5 + (i as f64) * 0.1);
        }

        assert!(!chunk.is_sealed());
        chunk.seal();
        assert!(chunk.is_sealed());
        assert!(chunk.verify());

        assert!(!chunk.append(9_999_999, 99.0));
    }

    #[test]
    fn test_chunk_max_points() {
        let mut chunk = TimeSeriesChunk::with_max_points("test", HashMap::new(), 5);
        for i in 0..5 {
            assert!(chunk.append(i, i as f64));
        }
        assert!(chunk.is_full());
        assert!(!chunk.append(5, 5.0));
    }

    #[test]
    fn test_chunk_bloom_point_lookup() {
        let mut chunk = TimeSeriesChunk::new("cpu.idle", make_tags("srv1"));
        for ts in [1000u64, 2000, 3000, 4000] {
            chunk.append(ts, 1.0);
        }
        assert!(chunk.may_contain_timestamp(1000));
        assert!(chunk.may_contain_timestamp(4000));
        let _ = chunk.may_contain_timestamp(9999);
        assert!(chunk.query_range(9999, 9999).is_empty());
    }

    #[test]
    fn seal_columnar_round_trips_points_value_for_value() {
        let mut chunk = TimeSeriesChunk::new("cpu.idle", make_tags("srv1"));
        let expected: Vec<TimeSeriesPoint> = (0..200)
            .map(|i| TimeSeriesPoint {
                timestamp_ns: 1_700_000_000_000 + i * 1_000_000,
                value: 95.0 + (i % 11) as f64 * 0.125,
            })
            .collect();
        for p in &expected {
            assert!(chunk.append(p.timestamp_ns, p.value));
        }

        let block = chunk.seal_columnar(7, 42).expect("seal columnar");
        assert!(chunk.is_sealed());

        let decoded = points_from_column_block(&block).expect("decode block");
        assert_eq!(decoded.len(), expected.len());
        assert_eq!(decoded, expected, "lossless value-for-value round-trip");
    }

    #[test]
    fn gauge_blocks_preserve_bits_and_projection_identity() -> Result<(), ColumnBlockError> {
        use crate::storage::unified::column_block::{
            read_column_block_projected_typed, ProjectedColumnData,
        };

        let mut state = 0x62b7_daf8_57a0_4297u64;
        let mut random = || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        let mut bits: Vec<u64> = (0..512).map(|_| random()).collect();
        bits[0] = 0;
        bits[1] = (-0.0f64).to_bits();
        bits[111] = f64::INFINITY.to_bits();
        bits[222] = f64::NEG_INFINITY.to_bits();
        bits[333] = 0x7ff8_0000_0000_0001;
        bits[444] = 0xfff8_0000_0000_0002;
        let irregular = (0..512)
            .map(|_| (15.0 + (random() % 100_000) as f64 / 1000.0).to_bits())
            .collect();
        let regular = (0..512)
            .map(|i| (95.0 + f64::from(i % 7) * 0.25).to_bits())
            .collect();
        for (words, codec) in [
            (vec![42.5f64.to_bits(); 512], ColumnCodec::Xor),
            (regular, ColumnCodec::Xor),
            (bits, ColumnCodec::None),
            (irregular, ColumnCodec::Lz4),
        ] {
            let mut chunk = TimeSeriesChunk::new("m", HashMap::new());
            let mut changed = TimeSeriesChunk::new("m", HashMap::new());
            for (i, &word) in words.iter().enumerate() {
                assert!(chunk.append(i as u64, f64::from_bits(word)));
                let other = if i == 0 { word ^ 1 } else { word };
                assert!(changed.append(i as u64, f64::from_bits(other)));
            }
            let previous = chunk.seal_columnar_with_encoding(
                1,
                0,
                DEFAULT_GRANULE_SIZE,
                GaugeEncoding::Xor,
            )?;
            let block = chunk.seal_columnar(1, 0)?;
            if codec == ColumnCodec::Xor {
                assert_eq!(block, previous);
            } else {
                assert!(block.len() < previous.len());
            }
            let frame = reddb_file::decode_column_block_frame(&block)?;
            assert_eq!(frame.columns[0].codec_tag, ColumnCodec::DoubleDelta.tag());
            assert_eq!(frame.columns[1].codec_tag, codec.tag());
            assert_eq!(frame.columns[1].stream[2], codec.tag());
            assert!(chunk.matches_columnar(1, 0, &previous)?);
            assert!(chunk.matches_columnar(1, 0, &block)?);
            assert!(!chunk.matches_columnar(2, 0, &block)?);
            let mut projected =
                read_column_block_projected_typed(&block, &[COLUMNAR_VALUE_COLUMN_ID])?;
            match projected.remove(0).data {
                ProjectedColumnData::Words(values) => assert_eq!(values, words),
                ProjectedColumnData::Bytes(bytes) => {
                    let raw: Vec<_> = words.iter().flat_map(|word| word.to_le_bytes()).collect();
                    assert_eq!(bytes, raw);
                }
            }
            for bytes in [&previous, &block] {
                let points = points_from_column_block(bytes)?;
                assert_eq!(
                    points.iter().map(|p| p.value.to_bits()).collect::<Vec<_>>(),
                    words
                );
                let scan = query_column_block_range(bytes, 20, 80)?;
                assert_eq!(scan.points, points[20..=80]);
                assert_eq!(count_column_block_range(bytes, 20, 80)?, 61);
                let sum = points[20..=80].iter().map(|p| p.value).sum::<f64>();
                assert_eq!(
                    sum_column_block_range(bytes, 20, 80)?.map(f64::to_bits),
                    Some(sum.to_bits())
                );
                assert!(!query_column_block_value_eq(bytes, points[1].value)?
                    .points
                    .is_empty());
            }
            assert!(!changed.matches_columnar(1, 0, &previous)?);
            assert!(!changed.matches_columnar(1, 0, &block)?);
        }
        Ok(())
    }

    #[test]
    fn seal_chunk_with_config_routes_columnar_vs_row() {
        let mut columnar = TimeSeriesChunk::new("m", HashMap::new());
        for i in 0..50 {
            columnar.append(i * 1000, i as f64);
        }
        let cfg = AnalyticalStorageConfig {
            columnar: true,
            time_key: "ts".to_string(),
            order_by_key: None,
        };
        let routed = seal_chunk_with_config(&mut columnar, Some(&cfg), 1, 0).unwrap();
        match routed {
            SealedChunkStorage::Columnar(bytes) => {
                assert_eq!(points_from_column_block(&bytes).unwrap().len(), 50);
            }
            SealedChunkStorage::Row => panic!("columnar flag must route to ColumnBlock writer"),
        }

        let mut row = TimeSeriesChunk::new("m", HashMap::new());
        for i in 0..50 {
            row.append(i * 1000, i as f64);
        }
        assert!(matches!(
            seal_chunk_with_config(&mut row, None, 1, 0).unwrap(),
            SealedChunkStorage::Row
        ));
        assert!(row.is_sealed());

        let mut row_off = TimeSeriesChunk::new("m", HashMap::new());
        row_off.append(1, 1.0);
        let off = AnalyticalStorageConfig {
            columnar: false,
            time_key: "ts".to_string(),
            order_by_key: None,
        };
        assert!(matches!(
            seal_chunk_with_config(&mut row_off, Some(&off), 1, 0).unwrap(),
            SealedChunkStorage::Row
        ));
    }

    #[test]
    fn columnar_chunk_round_trips_through_durable_column_block_page() {
        use crate::storage::engine::{PageLocation, PageType, Pager};

        let mut chunk = TimeSeriesChunk::new("mem.used", make_tags("srv1"));
        for i in 0..200u64 {
            chunk.append(1_000_000 + i * 60_000, 72.5 + (i as f64) * 0.1);
        }
        let block = chunk.seal_columnar(99, 3).expect("seal columnar");

        let path = std::env::temp_dir().join(format!(
            "reddb-columnblock-{}-{}.rdb",
            std::process::id(),
            crate::utils::now_unix_nanos()
        ));
        let pager = Pager::open_default(&path).expect("open pager");
        let mut page = pager
            .allocate_page(PageType::ColumnBlock)
            .expect("allocate column block page");
        assert_eq!(page.page_type().unwrap(), PageType::ColumnBlock);
        let page_id = page.page_id();
        page.content_mut()[..block.len()].copy_from_slice(&block);
        pager.write_page(page_id, page).expect("write page");

        let loc = PageLocation::new(page_id, 0, block.len() as u32);

        let read = pager.read_page(loc.page_id).expect("read page");
        assert_eq!(read.page_type().unwrap(), PageType::ColumnBlock);
        let start = loc.offset as usize;
        let stored = &read.content()[start..start + loc.length as usize];
        let points = points_from_column_block(stored).expect("decode page block");

        assert_eq!(points, chunk.points());
        let reconstructed = {
            let mut c = TimeSeriesChunk::new("mem.used", make_tags("srv1"));
            for p in &points {
                c.append(p.timestamp_ns, p.value);
            }
            c.seal();
            c
        };
        assert_eq!(
            reconstructed.query_range(1_000_000, 1_000_000 + 50 * 60_000),
            chunk.query_range(1_000_000, 1_000_000 + 50 * 60_000)
        );

        drop(pager);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn sealed_columnar_chunk_carries_granule_index_in_footer() {
        let mut chunk = TimeSeriesChunk::with_max_points("cpu.idle", make_tags("srv1"), 1000);
        for i in 0..1000u64 {
            chunk.append(1_000 + i, 50.0 + (i % 7) as f64);
        }
        let block = chunk
            .seal_columnar_with_granule_size(1, 0, 100)
            .expect("seal columnar");

        let decoded = read_column_block(&block).expect("decode");
        for col in &decoded.columns {
            let gi = col
                .granule_index
                .as_ref()
                .expect("both numeric columns carry a granule index");
            assert_eq!(gi.granule_size, 100);
            assert_eq!(gi.granule_count(), 10);
            assert_eq!(gi.granules.len(), 10);
            assert!(gi
                .granules
                .iter()
                .all(|g| g.min.len() == 8 && g.max.len() == 8));
        }
    }

    #[test]
    fn range_query_prunes_non_matching_granules() {
        let mut chunk = TimeSeriesChunk::with_max_points("mem.used", make_tags("srv1"), 1000);
        for i in 0..1000u64 {
            chunk.append(i * 10, i as f64);
        }
        let block = chunk
            .seal_columnar_with_granule_size(1, 0, 100)
            .expect("seal columnar");

        let scan = query_column_block_range(&block, 2_050, 2_150).expect("scan");
        assert_eq!(scan.granules_total, 10);
        assert!(
            scan.granules_scanned < scan.granules_total,
            "pruning must skip granules: scanned {} of {}",
            scan.granules_scanned,
            scan.granules_total
        );
        assert_eq!(scan.granules_scanned, 1);
        assert_eq!(scan.points.len(), 11);
        assert!(scan
            .points
            .iter()
            .all(|p| p.timestamp_ns >= 2_050 && p.timestamp_ns <= 2_150));
        assert!(scan
            .points
            .windows(2)
            .all(|w| w[0].timestamp_ns <= w[1].timestamp_ns));

        let empty = query_column_block_range(&block, 100_000, 200_000).expect("scan");
        assert_eq!(empty.granules_scanned, 0);
        assert!(empty.points.is_empty());
    }

    #[test]
    fn range_query_skips_decoding_when_all_granules_are_outside_window() {
        let mut chunk = TimeSeriesChunk::with_max_points("m", HashMap::new(), 200);
        for i in 0..100u64 {
            chunk.append(i, i as f64);
            chunk.append(10_000 + i, i as f64);
        }
        let original = chunk
            .seal_columnar_with_granule_size(1, 0, 100)
            .expect("seal columnar");
        let frame = reddb_file::decode_column_block_frame(&original).expect("valid frame");
        let parts: Vec<_> = frame
            .columns
            .iter()
            .map(|col| reddb_file::ColumnBlockPart {
                column_id: col.column_id,
                logical_type: col.logical_type,
                codec_tag: col.codec_tag,
                stream: if col.column_id == COLUMNAR_VALUE_COLUMN_ID {
                    &[0u8][..]
                } else {
                    col.stream
                },
                granule_index: col.granule_index.unwrap_or_default(),
                granule_bloom: col.granule_bloom.unwrap_or_default(),
            })
            .collect();
        let block = reddb_file::encode_column_block_frame(
            frame.chunk_id,
            frame.schema_ref,
            frame.row_count,
            frame.min_ts_ns,
            frame.max_ts_ns,
            &parts,
        );
        assert!(read_column_block(&block).is_err());
        let scan = query_column_block_range(&block, 1_000, 9_000).expect("skip empty range");
        assert!(scan.points.is_empty());
        assert_eq!((scan.granules_scanned, scan.granules_total), (0, 2));
        assert!(query_column_block_range(&block, 0, 10).is_err());
        assert_eq!(count_column_block_range(&block, 0, 10).unwrap(), 11);
        assert!(sum_column_block_range(&block, 0, 10).is_err());
        assert_eq!(sum_column_block_range(&block, 1_000, 9_000).unwrap(), None);

        let incomplete = reddb_file::encode_column_block_frame(
            frame.chunk_id,
            frame.schema_ref,
            frame.row_count + 1,
            frame.min_ts_ns,
            frame.max_ts_ns,
            &parts,
        );
        assert!(query_column_block_range(&incomplete, 1_000, 9_000).is_err());

        let mut corrupted = block;
        corrupted[50] ^= 1;
        assert!(matches!(
            query_column_block_range(&corrupted, 1_000, 9_000),
            Err(ColumnBlockError::ChecksumMismatch { .. })
        ));
    }

    #[test]
    fn column_block_aggregates_match_range_scan() {
        for granule_size in [0, 3] {
            let mut chunk = TimeSeriesChunk::with_max_points("m", HashMap::new(), 7);
            for (ts, value) in [
                (30, 9.0),
                (10, 1e16),
                (20, -1e16),
                (20, 1.0),
                (10, 0.0),
                (40, 7.5),
                (30, -9.0),
            ] {
                assert!(chunk.append(ts, value));
            }
            let block = chunk
                .seal_columnar_with_granule_size(1, 0, granule_size)
                .unwrap();

            for (start, end, expected_count) in [
                (0, 9, 0),
                (11, 19, 0),
                (30, 20, 0),
                (20, 20, 2),
                (10, 30, 6),
                (0, u64::MAX, 7),
            ] {
                let scan = query_column_block_range(&block, start, end).unwrap();
                let expected_sum =
                    (!scan.points.is_empty()).then(|| scan.points.iter().map(|p| p.value).sum());
                assert_eq!(scan.points.len(), expected_count);
                assert_eq!(
                    count_column_block_range(&block, start, end).unwrap(),
                    expected_count
                );
                assert_eq!(
                    sum_column_block_range(&block, start, end).unwrap(),
                    expected_sum
                );
            }
        }
    }

    fn sort_points(mut v: Vec<TimeSeriesPoint>) -> Vec<TimeSeriesPoint> {
        v.sort_by(|a, b| {
            a.timestamp_ns
                .cmp(&b.timestamp_ns)
                .then_with(|| a.value.to_bits().cmp(&b.value.to_bits()))
        });
        v
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(256))]

        #[test]
        fn granule_pruning_never_drops_a_matching_row(
            rows in prop::collection::vec(
                (0u64..5_000, prop::num::f64::NORMAL),
                0..400,
            ),
            granule_size in 1u32..50,
            a in 0u64..5_000,
            b in 0u64..5_000,
        ) {
            let (start, end) = (a.min(b), a.max(b));

            let mut chunk = TimeSeriesChunk::with_max_points("m", HashMap::new(), 512);
            for (ts, v) in &rows {
                chunk.append(*ts, *v);
            }
            let block = chunk
                .seal_columnar_with_granule_size(1, 0, granule_size)
                .expect("seal columnar");

            let scan = query_column_block_range(&block, start, end).expect("pruned scan");

            let expected: Vec<TimeSeriesPoint> = points_from_column_block(&block)
                .expect("full decode")
                .into_iter()
                .filter(|p| p.timestamp_ns >= start && p.timestamp_ns <= end)
                .collect();

            prop_assert_eq!(
                sort_points(scan.points.clone()),
                sort_points(expected),
                "granule pruning dropped or invented a row for [{}, {}] @ g={}",
                start, end, granule_size
            );
            prop_assert!(scan.granules_scanned <= scan.granules_total);
        }
    }

    #[test]
    fn value_eq_pruning_skips_granules_via_bloom() {
        let mut chunk = TimeSeriesChunk::with_max_points("m", HashMap::new(), 512);
        for i in 0..300u64 {
            chunk.append(1_000 + i * 10, (i % 4) as f64 * 100.0);
        }
        let block = chunk
            .seal_columnar_with_granule_size(1, 0, 50)
            .expect("seal columnar");

        let hit = query_column_block_value_eq(&block, 300.0).expect("scan");
        assert_eq!(hit.granules_total, 6);
        assert!(hit.points.iter().all(|p| p.value == 300.0));
        assert_eq!(hit.points.len(), 300 / 4);

        let miss = query_column_block_value_eq(&block, 12_345.0).expect("scan");
        assert!(miss.points.is_empty());
        assert!(
            miss.granules_scanned <= miss.granules_total,
            "scanned more granules than exist"
        );
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(256))]

        #[test]
        fn value_eq_pruning_never_drops_a_matching_row(
            rows in prop::collection::vec(
                (0u64..5_000, prop::sample::select(vec![0.0f64, 1.0, 2.0, 3.0, 4.0, 5.0])),
                0..400,
            ),
            granule_size in 1u32..50,
            target in prop::sample::select(vec![0.0f64, 1.0, 2.0, 3.0, 4.0, 5.0, 6.0]),
        ) {
            let mut chunk = TimeSeriesChunk::with_max_points("m", HashMap::new(), 512);
            for (ts, v) in &rows {
                chunk.append(*ts, *v);
            }
            let block = chunk
                .seal_columnar_with_granule_size(1, 0, granule_size)
                .expect("seal columnar");

            let scan = query_column_block_value_eq(&block, target).expect("pruned scan");

            let expected: Vec<TimeSeriesPoint> = points_from_column_block(&block)
                .expect("full decode")
                .into_iter()
                .filter(|p| p.value == target)
                .collect();

            prop_assert_eq!(
                sort_points(scan.points.clone()),
                sort_points(expected),
                "bloom equality pruning dropped or invented a row for value {} @ g={}",
                target, granule_size
            );
            prop_assert!(scan.granules_scanned <= scan.granules_total);
        }
    }

    #[test]
    fn test_chunk_compression_ratio() {
        let mut chunk = TimeSeriesChunk::new("regular", HashMap::new());
        for i in 0..100 {
            chunk.append(
                1_000_000_000 + i * 1_000_000_000,
                95.0 + (i % 3) as f64 * 0.1,
            );
        }
        chunk.seal();

        let ratio = chunk.compression_ratio().unwrap();
        assert!(ratio > 0.0);
        assert!(ratio <= 1.0);
    }

    #[test]
    fn clock_schedule_proof_exhaustive_small_domain_rank_oracle() {
        let mut checked = 0usize;
        for d in 1..=10u64 {
            let r = (d - 1) / 2;
            for a in 0..=2 * r {
                for b in 0..=2 * r {
                    for c in 0..=2 * r {
                        let ts = [20 + a - r, 20 + d + b - r, 20 + 2 * d + c - r];
                        let proof = ClockScheduleProof::build_with_schedule(&ts, 20, d)
                            .expect("valid jitter within strict half-period bound");
                        if proof.max_error() == 0 {
                            assert_eq!(
                                proof.early_bits_bytes(),
                                0,
                                "perfectly regular schedule must omit bit array"
                            );
                        }
                        for q in 0..=60i128 {
                            if let Some(k) = proof.rank(q) {
                                assert_eq!(
                                    k,
                                    ts.partition_point(|&x| (x as i128) < q),
                                    "rank mismatch for d={d} ts={ts:?} q={q}"
                                );
                            }
                            checked += 1;
                        }
                    }
                }
            }
        }
        assert_eq!(checked, 149_450);
    }

    #[test]
    fn clock_schedule_proof_oracle_fixtures_and_frame_corruption_parity() {
        let mut seed = 65_723u64;
        let mut next_rand = || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed
        };

        for (n, mode) in [
            (1024usize, "aligned"),
            (8192, "aligned"),
            (8192, "random"),
            (8192, "ambiguous"),
            (8192, "missing"),
            (8192, "duplicate"),
            (8192, "regular"),
            (8192, "shifted_origin"),
        ] {
            let origin = if mode == "shifted_origin" {
                10_000_377u64
            } else {
                10_000_000u64
            };
            let period = 1_000u64;
            let mut ts: Vec<u64> = (0..n)
                .map(|i| {
                    let jitter = if mode == "regular" {
                        20
                    } else {
                        next_rand() % 41
                    };
                    origin + period * i as u64 + jitter - 20
                })
                .collect();
            if mode == "missing" {
                for v in &mut ts[n / 2..] {
                    *v += period;
                }
            }
            if mode == "duplicate" {
                ts[n / 2] = ts[n / 2 - 1];
            }

            let mut chunk = TimeSeriesChunk::with_max_points("clock.fixture", HashMap::new(), n);
            for (idx, &t) in ts.iter().enumerate() {
                assert!(chunk.append(t, (idx % 21) as f64 * 0.125));
            }
            let mut block_bytes = chunk
                .seal_columnar_with_granule_size(5, 12, DEFAULT_GRANULE_SIZE)
                .expect("seal columnar fixture");

            let inferred = ClockScheduleProof::infer_from_sorted(&ts);
            match mode {
                "missing" | "duplicate" => {
                    assert!(
                        inferred.is_none(),
                        "{mode} fixture must reject clock proof inference"
                    );
                    assert!(
                        ClockScheduleProof::build_with_schedule(&ts, origin, period).is_none(),
                        "{mode} fixture must reject explicit schedule build"
                    );
                }
                "regular" => {
                    let p = inferred.as_ref().expect("regular fixture must infer proof");
                    assert_eq!(p.max_error(), 0);
                    assert_eq!(p.early_bits_bytes(), 0);
                    assert_eq!(p.origin(), origin);
                    assert_eq!(p.period(), period);
                }
                "shifted_origin" => {
                    let p = inferred
                        .as_ref()
                        .expect("shifted_origin fixture must infer proof");
                    assert_eq!(p.period(), period);
                    assert!(
                        p.max_error() <= 22,
                        "shifted_origin must keep Chebyshev center without distorting error: {}",
                        p.max_error()
                    );
                }
                _ => {
                    let p = inferred
                        .as_ref()
                        .expect("jittered fixture must infer proof");
                    assert_eq!(p.period(), period);
                    assert_eq!(p.origin(), origin);
                    assert_eq!(p.early_bits_bytes(), n.div_ceil(64) * 8);
                }
            }

            let mut queries = vec![
                (0u64, 0u64),
                (0, u64::MAX),
                (u64::MAX, u64::MAX),
                (5, 2),
                (ts[n / 2], ts[n / 2]),
            ];
            for _ in 0..512 {
                let i = next_rand() % (n as u64 - 64);
                let shift = match mode {
                    "random" | "shifted_origin" => next_rand() % period,
                    "ambiguous" => 1,
                    _ => 0,
                };
                let a = origin + i * period + shift;
                queries.push((a, a + period * 63 - 1));
            }

            let mut resolved_by_proof = 0usize;
            for &(a, b) in &queries {
                let expected = if a > b {
                    0
                } else {
                    ts.partition_point(|&t| t <= b) - ts.partition_point(|&t| t < a)
                };
                let stock = count_column_block_range(&block_bytes, a, b).expect("stock count");
                assert_eq!(stock, expected, "stock mismatch on {mode} [{a}, {b}]");

                let (fast, outcome) =
                    count_column_block_range_with_clock_eval(&block_bytes, a, b, false, |rows| {
                        inferred.as_ref().map(|p| {
                            if p.row_count() == rows {
                                p.count_inclusive(a, b)
                            } else {
                                None
                            }
                        })
                    })
                    .expect("fast count");
                assert_eq!(fast, expected, "fast mismatch on {mode} [{a}, {b}]");
                if matches!(outcome, ClockCountOutcome::ResolvedByClockProof) {
                    resolved_by_proof += 1;
                }
            }

            match mode {
                "aligned" => assert!(
                    resolved_by_proof >= 510,
                    "{mode} n={n} expected >= 510 proof resolutions, got {resolved_by_proof}"
                ),
                "regular" => assert!(
                    resolved_by_proof >= 512,
                    "regular expected >= 512 proof resolutions, got {resolved_by_proof}"
                ),
                "random" | "shifted_origin" => assert!(
                    resolved_by_proof >= 480,
                    "{mode} expected >= 480 proof resolutions, got {resolved_by_proof}"
                ),
                "ambiguous" => assert!(
                    resolved_by_proof >= 100 && resolved_by_proof < queries.len(),
                    "ambiguous expected partial resolution + fallback, got {resolved_by_proof}"
                ),
                "missing" | "duplicate" => assert_eq!(resolved_by_proof, 0),
                _ => {}
            }

            let mid = block_bytes.len() / 2;
            block_bytes[mid] ^= 1;
            assert!(matches!(
                count_column_block_range(&block_bytes, 0, u64::MAX),
                Err(ColumnBlockError::ChecksumMismatch { .. })
            ));
            assert!(matches!(
                count_column_block_range_with_clock_eval(
                    &block_bytes,
                    0,
                    u64::MAX,
                    false,
                    |rows| inferred.as_ref().map(|p| (p.row_count() == rows)
                        .then(|| p.count_inclusive(0, u64::MAX))
                        .flatten())
                ),
                Err(ColumnBlockError::ChecksumMismatch { .. })
            ));
        }
    }

    #[test]
    fn clock_schedule_proof_extreme_edges_and_sparse_rejection() {
        assert!(ClockScheduleProof::infer_from_sorted(&[]).is_none());
        assert!(ClockScheduleProof::infer_from_sorted(&[20, 10, 30]).is_none());

        let p0 = ClockScheduleProof::infer_from_sorted(&[0]).expect("single 0");
        assert_eq!(p0.early_bits_bytes(), 0);
        assert_eq!(p0.count_inclusive(0, 0), Some(1));
        assert_eq!(p0.count_inclusive(1, u64::MAX), Some(0));

        let pmax = ClockScheduleProof::infer_from_sorted(&[u64::MAX]).expect("single max");
        assert_eq!(pmax.count_inclusive(u64::MAX, u64::MAX), Some(1));
        assert_eq!(pmax.count_inclusive(0, u64::MAX - 1), Some(0));
        assert_eq!(pmax.count_inclusive(0, u64::MAX), Some(1));

        let near_max = [u64::MAX - 2000, u64::MAX - 1000, u64::MAX];
        let p_near = ClockScheduleProof::infer_from_sorted(&near_max).expect("near max");
        assert_eq!(p_near.count_inclusive(u64::MAX - 1000, u64::MAX), Some(2));
        assert_eq!(p_near.count_inclusive(u64::MAX, u64::MAX - 1), Some(0));

        let sparse = [1u64, 10, 100, 1_000, 10_000, 100_000];
        assert!(ClockScheduleProof::infer_from_sorted(&sparse).is_none());
    }

    #[test]
    fn clock_schedule_proof_multi_device_constant_multiplicity_and_irregular_rejection() {
        let origin = 1_700_000_000_000_000_000u64;
        let period = 100_000_000u64;
        let ticks = 100usize;
        let devices = 10usize;

        for (mode, jitter_max) in [("regular_multi", 0i64), ("jittered_multi", 120_000i64)] {
            let mut state = 0x51a7_c0de_1234_9876u64;
            let mut next_rand = || {
                state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
                state >> 16
            };

            let mut ts = Vec::with_capacity(ticks * devices);
            for i in 0..ticks {
                let tick = origin + (i as u64) * period;
                let sample = if jitter_max == 0 {
                    tick
                } else {
                    let span = (2 * jitter_max + 1) as u64;
                    let delta = (next_rand() % span) as i64 - jitter_max;
                    (tick as i128 + delta as i128) as u64
                };
                for _ in 0..devices {
                    ts.push(sample);
                }
            }

            let mut chunk =
                TimeSeriesChunk::with_max_points("clock.multi", HashMap::new(), ts.len());
            for (idx, &t) in ts.iter().enumerate() {
                assert!(chunk.append(t, (idx % 17) as f64));
            }
            let mut block_bytes = chunk
                .seal_columnar_with_granule_size(9, 0, DEFAULT_GRANULE_SIZE)
                .expect("seal columnar multi-device");

            let proof =
                ClockScheduleProof::infer_from_sorted(&ts).expect("infer multi-device proof");
            assert_eq!(proof.multiplicity(), devices);
            assert_eq!(proof.row_count(), ticks * devices);
            if jitter_max == 0 {
                assert_eq!(proof.period(), period);
                assert_eq!(proof.early_bits_bytes(), 0);
            } else {
                assert!(
                    proof.period().abs_diff(period) <= 5_000,
                    "expected inferred period near {period}, got {}",
                    proof.period()
                );
                assert_eq!(proof.early_bits_bytes(), ticks.div_ceil(64) * 8);
            }

            let mut resolved = 0usize;
            for i in 0..80u64 {
                let lo = origin + i * period;
                let hi = origin + (i + 15) * period - 1;
                let expected = ts.partition_point(|&t| t <= hi) - ts.partition_point(|&t| t < lo);
                let (fast, outcome) =
                    count_column_block_range_with_clock_eval(&block_bytes, lo, hi, false, |rows| {
                        (proof.row_count() == rows).then(|| proof.count_inclusive(lo, hi))
                    })
                    .expect("count multi-device");
                assert_eq!(fast, expected, "{mode} mismatch [{lo}, {hi}]");
                if matches!(outcome, ClockCountOutcome::ResolvedByClockProof) {
                    resolved += 1;
                }
            }
            assert!(
                resolved >= 78,
                "{mode} expected >= 78 proof resolutions, got {resolved}"
            );

            let mid = block_bytes.len() / 2;
            block_bytes[mid] ^= 1;
            assert!(matches!(
                count_column_block_range_with_clock_eval(
                    &block_bytes,
                    0,
                    u64::MAX,
                    false,
                    |rows| (proof.row_count() == rows).then(|| proof.count_inclusive(0, u64::MAX))
                ),
                Err(ColumnBlockError::ChecksumMismatch { .. })
            ));
        }

        let single_tick = vec![origin; 16];
        let p_single =
            ClockScheduleProof::infer_from_sorted(&single_tick).expect("single-tick multi");
        assert_eq!(p_single.multiplicity(), 16);
        assert_eq!(p_single.row_count(), 16);
        assert_eq!(p_single.count_inclusive(origin, origin), Some(16));
        assert_eq!(p_single.count_inclusive(0, origin - 1), Some(0));

        let mut irregular = Vec::new();
        for i in 0..10u64 {
            let count = if i == 5 { 9 } else { 10 };
            for _ in 0..count {
                irregular.push(origin + i * period);
            }
        }
        assert!(ClockScheduleProof::infer_from_sorted(&irregular).is_none());

        let mut uneven = Vec::new();
        for i in 0..6u64 {
            let count = match i {
                2 => 9,
                3 => 11,
                _ => 10,
            };
            for _ in 0..count {
                uneven.push(origin + i * period);
            }
        }
        assert!(ClockScheduleProof::infer_from_sorted(&uneven).is_none());
    }
}
