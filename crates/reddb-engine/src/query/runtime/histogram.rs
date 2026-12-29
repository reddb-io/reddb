//! Compatible mergeable explicit-bucket histograms and fleet telemetry aggregation (ADR 0089).
//!
//! Matches Prometheus classic `le` and OpenTelemetry explicit-bucket semantics:
//! - Finite upper bounds `le_0 < le_1 < ... < le_{k-1}` with an implicit `+Inf` overflow bucket.
//! - Non-cumulative per-bucket counts for exact associative, commutative merging.
//! - Fail-closed schema verification on merge and bounded `RHB1` binary encoding/decoding.
//! - Explicit missing-region tracking in [`RegionalAggregateMerge`] so disconnected regions are
//!   never synthesized as zero counts or zero means.
#![deny(
    clippy::unwrap_used,
    clippy::too_many_lines,
    clippy::cast_possible_truncation
)]

use std::error::Error;
use std::fmt;

/// Magic header identifying deterministic RedDB explicit-bucket histogram blobs.
pub const HISTOGRAM_BINARY_MAGIC: &[u8; 4] = b"RHB1";

/// Wire version for `RHB1` histogram payloads.
pub const HISTOGRAM_BINARY_VERSION: u8 = 1;

/// Maximum number of explicit finite upper bounds permitted per histogram (`STYLE.md` §7).
pub const HISTOGRAM_BUCKETS_MAX: usize = 512;

const HISTOGRAM_BINARY_HEADER_BYTES: usize = 42;
const FLAG_HAS_MIN_MAX: u8 = 0x01;

const _: () = assert!(HISTOGRAM_BUCKETS_MAX > 0 && HISTOGRAM_BUCKETS_MAX <= 65_535);

/// Typed error surface for explicit-bucket histogram construction, merging, querying, and decoding.
#[derive(Debug, Clone, PartialEq)]
pub enum HistogramError {
    EmptyBounds,
    TooManyBuckets {
        count: usize,
        max_buckets: usize,
    },
    NonFiniteBound {
        index: usize,
    },
    UnsortedOrDuplicateBound {
        index: usize,
    },
    NonFiniteObservation,
    NonFiniteSum,
    IncompatibleSchema {
        left_len: usize,
        right_len: usize,
        mismatch_index: Option<usize>,
    },
    CountOverflow,
    InvalidQuantile {
        quantile: f64,
    },
    TruncatedBinary,
    TrailingBinaryBytes,
    InvalidMagic,
    UnsupportedVersion,
    CorruptCounts,
    CorruptSummary,
    DuplicateRegion {
        region_id: String,
    },
}

impl fmt::Display for HistogramError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyBounds => write!(f, "histogram requires at least one finite bucket bound"),
            Self::TooManyBuckets { count, max_buckets } => {
                write!(
                    f,
                    "histogram bound count {count} exceeds maximum {max_buckets}"
                )
            }
            Self::NonFiniteBound { index } => {
                write!(f, "histogram bucket bound at index {index} is not finite")
            }
            Self::UnsortedOrDuplicateBound { index } => write!(
                f,
                "histogram bucket bound at index {index} is not strictly ascending"
            ),
            Self::NonFiniteObservation => write!(f, "histogram observation must be finite"),
            Self::NonFiniteSum => write!(f, "histogram running sum overflowed to non-finite"),
            Self::IncompatibleSchema {
                left_len,
                right_len,
                mismatch_index: Some(index),
            } => write!(
                f,
                "incompatible histogram bound {index} (left={left_len}, right={right_len})"
            ),
            Self::IncompatibleSchema {
                left_len,
                right_len,
                mismatch_index: None,
            } => write!(
                f,
                "incompatible histogram bound count (left_len={left_len}, right_len={right_len})"
            ),
            Self::CountOverflow => write!(f, "histogram observation count overflowed u64"),
            Self::InvalidQuantile { quantile } => {
                write!(
                    f,
                    "histogram quantile {quantile} must be finite and within 0.0..=1.0"
                )
            }
            Self::TruncatedBinary => write!(f, "truncated RHB1 histogram binary payload"),
            Self::TrailingBinaryBytes => write!(f, "trailing bytes in RHB1 histogram payload"),
            Self::InvalidMagic => write!(f, "invalid RHB1 histogram binary magic"),
            Self::UnsupportedVersion => write!(f, "unsupported RHB1 histogram binary version"),
            Self::CorruptCounts => {
                write!(
                    f,
                    "corrupt RHB1 histogram bucket counts do not sum to total_count"
                )
            }
            Self::CorruptSummary => write!(f, "corrupt RHB1 histogram summary metadata"),
            Self::DuplicateRegion { region_id } => {
                write!(
                    f,
                    "duplicate region '{region_id}' in regional telemetry merge"
                )
            }
        }
    }
}

impl Error for HistogramError {}

/// Explicit-bucket mergeable histogram with Prometheus `le` inclusive upper-bound semantics.
#[derive(Debug, Clone, PartialEq)]
pub struct ExplicitBucketHistogram {
    bounds: Vec<f64>,
    bucket_counts: Vec<u64>,
    total_count: u64,
    sum: f64,
    min: Option<f64>,
    max: Option<f64>,
}

impl ExplicitBucketHistogram {
    /// Construct an empty histogram with validated, strictly ascending finite upper bounds.
    pub fn new(bounds: Vec<f64>) -> Result<Self, HistogramError> {
        let normalized = validate_and_normalize_bounds(bounds)?;
        let bucket_counts = vec![0u64; normalized.len() + 1];
        let histogram = Self {
            bounds: normalized,
            bucket_counts,
            total_count: 0,
            sum: 0.0,
            min: None,
            max: None,
        };
        histogram.assert_invariants();
        Ok(histogram)
    }

    pub fn bounds(&self) -> &[f64] {
        &self.bounds
    }

    pub fn bucket_counts(&self) -> &[u64] {
        &self.bucket_counts
    }

    pub fn total_count(&self) -> u64 {
        self.total_count
    }

    pub fn is_empty(&self) -> bool {
        self.total_count == 0
    }

    pub fn sum(&self) -> f64 {
        self.sum
    }

    pub fn min(&self) -> Option<f64> {
        self.min
    }

    pub fn max(&self) -> Option<f64> {
        self.max
    }

    /// Record a finite observation into the first bucket where `value <= bound`, or `+Inf`.
    pub fn observe(&mut self, value: f64) -> Result<(), HistogramError> {
        if !value.is_finite() {
            return Err(HistogramError::NonFiniteObservation);
        }
        let value = normalize_zero(value);
        let bucket_index = self.bounds.partition_point(|&bound| bound < value);
        assert!(
            bucket_index < self.bucket_counts.len(),
            "invariant: partition_point index is always within bounds.len() + 1"
        );
        let next_bucket = self.bucket_counts[bucket_index]
            .checked_add(1)
            .ok_or(HistogramError::CountOverflow)?;
        let next_total = self
            .total_count
            .checked_add(1)
            .ok_or(HistogramError::CountOverflow)?;
        let next_sum = normalize_zero(self.sum + value);
        if !next_sum.is_finite() {
            return Err(HistogramError::NonFiniteSum);
        }

        self.bucket_counts[bucket_index] = next_bucket;
        self.total_count = next_total;
        self.sum = next_sum;
        self.min = Some(self.min.map_or(value, |current| current.min(value)));
        self.max = Some(self.max.map_or(value, |current| current.max(value)));
        assert_eq!(
            self.bucket_counts.len(),
            self.bounds.len() + 1,
            "invariant: bucket count array length matches finite bounds plus +Inf"
        );
        assert!(
            self.sum.is_finite(),
            "invariant: running sum remains finite after observe"
        );
        Ok(())
    }

    /// Fail-closed associative merge of another histogram with identical bucket boundaries.
    pub fn merge(&mut self, other: &Self) -> Result<(), HistogramError> {
        check_bounds_compatible(&self.bounds, &other.bounds)?;
        assert_eq!(
            self.bucket_counts.len(),
            self.bounds.len() + 1,
            "invariant: left bucket_counts matches bounds + 1"
        );
        assert_eq!(
            other.bucket_counts.len(),
            other.bounds.len() + 1,
            "invariant: right bucket_counts matches bounds + 1"
        );
        if other.total_count == 0 {
            return Ok(());
        }

        let next_total = self
            .total_count
            .checked_add(other.total_count)
            .ok_or(HistogramError::CountOverflow)?;
        let next_sum = normalize_zero(self.sum + other.sum);
        if !next_sum.is_finite() {
            return Err(HistogramError::NonFiniteSum);
        }

        let mut merged_counts = Vec::with_capacity(self.bucket_counts.len());
        for (&lhs, &rhs) in self.bucket_counts.iter().zip(other.bucket_counts.iter()) {
            let combined = lhs.checked_add(rhs).ok_or(HistogramError::CountOverflow)?;
            merged_counts.push(combined);
        }

        let next_min = match (self.min, other.min) {
            (Some(lhs), Some(rhs)) => Some(lhs.min(rhs)),
            (Some(lhs), None) => Some(lhs),
            (None, Some(rhs)) => Some(rhs),
            (None, None) => None,
        };
        let next_max = match (self.max, other.max) {
            (Some(lhs), Some(rhs)) => Some(lhs.max(rhs)),
            (Some(lhs), None) => Some(lhs),
            (None, Some(rhs)) => Some(rhs),
            (None, None) => None,
        };

        self.bucket_counts = merged_counts;
        self.total_count = next_total;
        self.sum = next_sum;
        self.min = next_min;
        self.max = next_max;
        self.assert_invariants();
        Ok(())
    }

    /// Exact sample mean (`None` when empty so missing or empty windows never synthesize `0.0`).
    pub fn mean(&self) -> Option<f64> {
        if self.total_count == 0 {
            return None;
        }
        Some(normalize_zero(self.sum / (self.total_count as f64)))
    }

    /// Estimate quantile `q` in `0.0..=1.0` via Prometheus `histogram_quantile` interpolation.
    pub fn quantile(&self, q: f64) -> Result<Option<f64>, HistogramError> {
        if !q.is_finite() || !(0.0..=1.0).contains(&q) {
            return Err(HistogramError::InvalidQuantile { quantile: q });
        }
        if self.total_count == 0 {
            return Ok(None);
        }

        let rank = q * (self.total_count as f64);
        let mut cumulative = 0u64;
        let mut last_non_empty: Option<(usize, u64, u64)> = None;
        for (index, &count) in self.bucket_counts.iter().enumerate() {
            let prev_cumulative = cumulative;
            cumulative = cumulative
                .checked_add(count)
                .expect("invariant: bucket counts sum equals total_count without overflow");
            if count == 0 {
                continue;
            }
            last_non_empty = Some((index, prev_cumulative, count));
            if q == 0.0 || (cumulative as f64) >= rank {
                return Ok(Some(self.interpolate_bucket(
                    index,
                    prev_cumulative,
                    count,
                    rank,
                )));
            }
        }

        let (index, prev_cumulative, count) = last_non_empty
            .expect("invariant: non-empty histogram must have at least one non-empty bucket");
        Ok(Some(self.interpolate_bucket(
            index,
            prev_cumulative,
            count,
            rank,
        )))
    }

    /// Cumulative `(le, count)` view including `(f64::INFINITY, total_count)`.
    pub fn cumulative_buckets(&self) -> Vec<(f64, u64)> {
        let mut out = Vec::with_capacity(self.bucket_counts.len());
        let mut running = 0u64;
        for (index, &count) in self.bucket_counts.iter().enumerate() {
            running = running
                .checked_add(count)
                .expect("invariant: bucket counts sum equals total_count without overflow");
            let upper = self.bounds.get(index).copied().unwrap_or(f64::INFINITY);
            out.push((upper, running));
        }
        assert_eq!(
            running, self.total_count,
            "invariant: cumulative +Inf bucket count must equal total_count"
        );
        out
    }

    /// Deterministically encode histogram state into the little-endian `RHB1` binary format.
    pub fn encode_binary(&self) -> Vec<u8> {
        self.assert_invariants();
        let bounds_count_u32 = u32::try_from(self.bounds.len())
            .expect("invariant: bounds length bounded by HISTOGRAM_BUCKETS_MAX");
        let total_bytes =
            HISTOGRAM_BINARY_HEADER_BYTES + (self.bounds.len() + self.bucket_counts.len()) * 8;
        let mut out = Vec::with_capacity(total_bytes);

        let flags = if self.total_count > 0 {
            FLAG_HAS_MIN_MAX
        } else {
            0u8
        };
        let min_value = self.min.unwrap_or(0.0);
        let max_value = self.max.unwrap_or(0.0);

        out.extend_from_slice(HISTOGRAM_BINARY_MAGIC);
        out.push(HISTOGRAM_BINARY_VERSION);
        out.push(flags);
        out.extend_from_slice(&bounds_count_u32.to_le_bytes());
        out.extend_from_slice(&self.total_count.to_le_bytes());
        out.extend_from_slice(&self.sum.to_le_bytes());
        out.extend_from_slice(&min_value.to_le_bytes());
        out.extend_from_slice(&max_value.to_le_bytes());
        for &bound in &self.bounds {
            out.extend_from_slice(&bound.to_le_bytes());
        }
        for &count in &self.bucket_counts {
            out.extend_from_slice(&count.to_le_bytes());
        }
        assert_eq!(
            out.len(),
            total_bytes,
            "invariant: encoded RHB1 byte length matches precomputed size"
        );
        out
    }

    /// Decode and validate a deterministic `RHB1` binary histogram payload.
    pub fn decode_binary(bytes: &[u8]) -> Result<Self, HistogramError> {
        let (bounds_count, has_min_max) = decode_binary_header(bytes)?;
        let bucket_counts_len = bounds_count + 1;
        let total_count = read_u64_le(bytes, 10)?;
        let raw_sum = read_f64_le(bytes, 18)?;
        let raw_min = read_f64_le(bytes, 26)?;
        let raw_max = read_f64_le(bytes, 34)?;
        let (sum, min, max) =
            validate_decoded_summary(total_count, has_min_max, raw_sum, raw_min, raw_max)?;

        let mut offset = HISTOGRAM_BINARY_HEADER_BYTES;
        let mut raw_bounds = Vec::with_capacity(bounds_count);
        for _ in 0..bounds_count {
            raw_bounds.push(read_f64_le(bytes, offset)?);
            offset += 8;
        }
        let bounds = validate_and_normalize_bounds(raw_bounds)?;

        let mut bucket_counts = Vec::with_capacity(bucket_counts_len);
        let mut summed_count = 0u64;
        for _ in 0..bucket_counts_len {
            let count = read_u64_le(bytes, offset)?;
            offset += 8;
            summed_count = summed_count
                .checked_add(count)
                .ok_or(HistogramError::CorruptCounts)?;
            bucket_counts.push(count);
        }
        if summed_count != total_count {
            return Err(HistogramError::CorruptCounts);
        }
        validate_min_max_against_buckets(&bounds, &bucket_counts, min, max)?;

        let histogram = Self {
            bounds,
            bucket_counts,
            total_count,
            sum,
            min,
            max,
        };
        histogram.assert_invariants();
        Ok(histogram)
    }

    fn interpolate_bucket(
        &self,
        bucket_index: usize,
        prev_cumulative: u64,
        bucket_count: u64,
        rank: f64,
    ) -> f64 {
        assert!(
            bucket_count > 0,
            "invariant: quantile interpolation requires a non-empty bucket"
        );
        if bucket_index == self.bounds.len() {
            return *self
                .bounds
                .last()
                .expect("invariant: histogram bounds are non-empty");
        }
        let bucket_end = self.bounds[bucket_index];
        if bucket_index == 0 && bucket_end <= 0.0 {
            return bucket_end;
        }
        let bucket_start = if bucket_index == 0 {
            0.0
        } else {
            self.bounds[bucket_index - 1]
        };
        let fraction = ((rank - (prev_cumulative as f64)) / (bucket_count as f64)).clamp(0.0, 1.0);
        let span = bucket_end - bucket_start;
        let interpolated = if span.is_finite() {
            bucket_start + span * fraction
        } else {
            bucket_start * (1.0 - fraction) + bucket_end * fraction
        };
        normalize_zero(interpolated)
    }

    fn assert_invariants(&self) {
        assert!(
            !self.bounds.is_empty() && self.bounds.len() <= HISTOGRAM_BUCKETS_MAX,
            "invariant: bounds count must be in 1..=HISTOGRAM_BUCKETS_MAX"
        );
        assert_eq!(
            self.bucket_counts.len(),
            self.bounds.len() + 1,
            "invariant: bucket_counts must equal bounds.len() + 1"
        );
        assert!(
            self.sum.is_finite(),
            "invariant: histogram sum must be finite"
        );
        for window in self.bounds.windows(2) {
            assert!(
                window[0].is_finite() && window[1].is_finite() && window[0] < window[1],
                "invariant: histogram bounds must be finite and strictly ascending"
            );
        }
        let summed = self
            .bucket_counts
            .iter()
            .try_fold(0u64, |acc, &count| acc.checked_add(count));
        assert_eq!(
            summed,
            Some(self.total_count),
            "invariant: bucket counts must sum to total_count"
        );
        if self.total_count == 0 {
            assert!(
                self.min.is_none() && self.max.is_none(),
                "invariant: empty histogram cannot carry min/max"
            );
        } else {
            let min = self
                .min
                .expect("invariant: non-empty histogram must have min");
            let max = self
                .max
                .expect("invariant: non-empty histogram must have max");
            assert!(
                min.is_finite() && max.is_finite() && min <= max,
                "invariant: non-empty histogram min/max must be finite and ordered"
            );
        }
    }
}

/// Per-region telemetry contribution status for fleet aggregation (ADR 0089).
#[derive(Debug, Clone, PartialEq)]
pub enum RegionalTelemetryStatus {
    Present(ExplicitBucketHistogram),
    Missing { reason: String },
}

/// Recorded per-region telemetry entry preserving explicit present vs. missing status.
#[derive(Debug, Clone, PartialEq)]
pub struct RegionalTelemetryEntry {
    pub region_id: String,
    pub status: RegionalTelemetryStatus,
}

/// Explicit report of a missing region excluded from fleet telemetry totals.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MissingRegion {
    pub region_id: String,
    pub reason: String,
}

/// Fleet telemetry merger that aggregates only present regions and reports missing regions.
///
/// Missing regions are never synthesized as zero counts or zero means. When zero regions are
/// present, fleet count, mean, and quantiles all return `None`.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct RegionalAggregateMerge {
    expected_bounds: Option<Vec<f64>>,
    entries: Vec<RegionalTelemetryEntry>,
    present_regions: Vec<String>,
    missing_regions: Vec<MissingRegion>,
    merged: Option<ExplicitBucketHistogram>,
}

impl RegionalAggregateMerge {
    /// Create an empty regional fleet merge whose schema is set by the first present region.
    pub fn new() -> Self {
        Self::default()
    }

    /// Create an empty regional fleet merge pinned to an explicit histogram bucket schema.
    pub fn with_bounds(bounds: Vec<f64>) -> Result<Self, HistogramError> {
        let normalized = validate_and_normalize_bounds(bounds)?;
        Ok(Self {
            expected_bounds: Some(normalized),
            ..Self::default()
        })
    }

    /// Record a region's status (`Present` or `Missing`), failing closed on duplicate region or
    /// incompatible bucket schema.
    pub fn add_region(
        &mut self,
        region_id: impl Into<String>,
        status: RegionalTelemetryStatus,
    ) -> Result<(), HistogramError> {
        let region_id = region_id.into();
        if self
            .entries
            .iter()
            .any(|entry| entry.region_id == region_id)
        {
            return Err(HistogramError::DuplicateRegion { region_id });
        }

        match status {
            RegionalTelemetryStatus::Present(histogram) => {
                if let Some(expected) = &self.expected_bounds {
                    check_bounds_compatible(expected, histogram.bounds())?;
                }
                if let Some(accumulator) = &mut self.merged {
                    accumulator.merge(&histogram)?;
                } else {
                    self.merged = Some(histogram.clone());
                }
                self.present_regions.push(region_id.clone());
                self.entries.push(RegionalTelemetryEntry {
                    region_id,
                    status: RegionalTelemetryStatus::Present(histogram),
                });
            }
            RegionalTelemetryStatus::Missing { reason } => {
                self.missing_regions.push(MissingRegion {
                    region_id: region_id.clone(),
                    reason: reason.clone(),
                });
                self.entries.push(RegionalTelemetryEntry {
                    region_id,
                    status: RegionalTelemetryStatus::Missing { reason },
                });
            }
        }
        Ok(())
    }

    /// Record a present region histogram.
    pub fn add_present(
        &mut self,
        region_id: impl Into<String>,
        histogram: ExplicitBucketHistogram,
    ) -> Result<(), HistogramError> {
        self.add_region(region_id, RegionalTelemetryStatus::Present(histogram))
    }

    /// Record a missing region with an explicit reason without synthesizing zero data.
    pub fn add_missing(
        &mut self,
        region_id: impl Into<String>,
        reason: impl Into<String>,
    ) -> Result<(), HistogramError> {
        self.add_region(
            region_id,
            RegionalTelemetryStatus::Missing {
                reason: reason.into(),
            },
        )
    }

    pub fn entries(&self) -> &[RegionalTelemetryEntry] {
        &self.entries
    }

    pub fn present_regions(&self) -> &[String] {
        &self.present_regions
    }

    pub fn missing_regions(&self) -> &[MissingRegion] {
        &self.missing_regions
    }

    /// True only when at least one region reported and zero regions are missing.
    pub fn is_complete(&self) -> bool {
        !self.present_regions.is_empty() && self.missing_regions.is_empty()
    }

    /// Merged histogram across present regions (`None` if zero regions reported).
    pub fn merged_histogram(&self) -> Option<&ExplicitBucketHistogram> {
        self.merged.as_ref()
    }

    /// Total sample count across present regions (`None` if zero regions reported).
    pub fn fleet_total_count(&self) -> Option<u64> {
        self.merged
            .as_ref()
            .map(ExplicitBucketHistogram::total_count)
    }

    /// Fleet mean across present regions (`None` when no regions reported or all are empty).
    pub fn fleet_mean(&self) -> Option<f64> {
        self.merged.as_ref().and_then(ExplicitBucketHistogram::mean)
    }

    /// Fleet quantile across present regions (`Ok(None)` if zero regions reported or empty).
    pub fn fleet_quantile(&self, q: f64) -> Result<Option<f64>, HistogramError> {
        if !q.is_finite() || !(0.0..=1.0).contains(&q) {
            return Err(HistogramError::InvalidQuantile { quantile: q });
        }
        match &self.merged {
            Some(histogram) => histogram.quantile(q),
            None => Ok(None),
        }
    }
}

fn normalize_zero(value: f64) -> f64 {
    if value == 0.0 {
        0.0
    } else {
        value
    }
}

fn validate_and_normalize_bounds(bounds: Vec<f64>) -> Result<Vec<f64>, HistogramError> {
    if bounds.is_empty() {
        return Err(HistogramError::EmptyBounds);
    }
    if bounds.len() > HISTOGRAM_BUCKETS_MAX {
        return Err(HistogramError::TooManyBuckets {
            count: bounds.len(),
            max_buckets: HISTOGRAM_BUCKETS_MAX,
        });
    }
    let mut normalized = Vec::with_capacity(bounds.len());
    for (index, bound) in bounds.into_iter().enumerate() {
        if !bound.is_finite() {
            return Err(HistogramError::NonFiniteBound { index });
        }
        let clean = normalize_zero(bound);
        if normalized.last().is_some_and(|&prev| clean <= prev) {
            return Err(HistogramError::UnsortedOrDuplicateBound { index });
        }
        normalized.push(clean);
    }
    Ok(normalized)
}

fn check_bounds_compatible(left: &[f64], right: &[f64]) -> Result<(), HistogramError> {
    if left.len() != right.len() {
        return Err(HistogramError::IncompatibleSchema {
            left_len: left.len(),
            right_len: right.len(),
            mismatch_index: None,
        });
    }
    for (index, (&lhs, &rhs)) in left.iter().zip(right.iter()).enumerate() {
        if lhs.to_bits() != rhs.to_bits() {
            return Err(HistogramError::IncompatibleSchema {
                left_len: left.len(),
                right_len: right.len(),
                mismatch_index: Some(index),
            });
        }
    }
    Ok(())
}

fn decode_binary_header(bytes: &[u8]) -> Result<(usize, bool), HistogramError> {
    if bytes.len() < 4 {
        return Err(HistogramError::TruncatedBinary);
    }
    if &bytes[0..4] != HISTOGRAM_BINARY_MAGIC {
        return Err(HistogramError::InvalidMagic);
    }
    if bytes.len() < 5 {
        return Err(HistogramError::TruncatedBinary);
    }
    if bytes[4] != HISTOGRAM_BINARY_VERSION {
        return Err(HistogramError::UnsupportedVersion);
    }
    if bytes.len() < HISTOGRAM_BINARY_HEADER_BYTES {
        return Err(HistogramError::TruncatedBinary);
    }

    let flags = bytes[5];
    if (flags & !FLAG_HAS_MIN_MAX) != 0 {
        return Err(HistogramError::CorruptSummary);
    }
    let has_min_max = (flags & FLAG_HAS_MIN_MAX) != 0;

    let bounds_count_u32 = read_u32_le(bytes, 6)?;
    let bounds_count =
        usize::try_from(bounds_count_u32).map_err(|_| HistogramError::TooManyBuckets {
            count: usize::MAX,
            max_buckets: HISTOGRAM_BUCKETS_MAX,
        })?;
    if bounds_count == 0 {
        return Err(HistogramError::EmptyBounds);
    }
    if bounds_count > HISTOGRAM_BUCKETS_MAX {
        return Err(HistogramError::TooManyBuckets {
            count: bounds_count,
            max_buckets: HISTOGRAM_BUCKETS_MAX,
        });
    }

    let expected_len = HISTOGRAM_BINARY_HEADER_BYTES
        .checked_add((bounds_count + bounds_count + 1) * 8)
        .ok_or(HistogramError::TruncatedBinary)?;
    if bytes.len() < expected_len {
        return Err(HistogramError::TruncatedBinary);
    }
    if bytes.len() > expected_len {
        return Err(HistogramError::TrailingBinaryBytes);
    }
    Ok((bounds_count, has_min_max))
}

fn validate_decoded_summary(
    total_count: u64,
    has_min_max: bool,
    raw_sum: f64,
    raw_min: f64,
    raw_max: f64,
) -> Result<(f64, Option<f64>, Option<f64>), HistogramError> {
    if !raw_sum.is_finite() {
        return Err(HistogramError::CorruptSummary);
    }
    let sum = normalize_zero(raw_sum);
    if total_count == 0 {
        if has_min_max
            || sum != 0.0
            || !raw_min.is_finite()
            || raw_min != 0.0
            || !raw_max.is_finite()
            || raw_max != 0.0
        {
            return Err(HistogramError::CorruptSummary);
        }
        return Ok((0.0, None, None));
    }
    if !has_min_max || !raw_min.is_finite() || !raw_max.is_finite() || raw_min > raw_max {
        return Err(HistogramError::CorruptSummary);
    }
    Ok((
        sum,
        Some(normalize_zero(raw_min)),
        Some(normalize_zero(raw_max)),
    ))
}

fn validate_min_max_against_buckets(
    bounds: &[f64],
    bucket_counts: &[u64],
    min: Option<f64>,
    max: Option<f64>,
) -> Result<(), HistogramError> {
    let (Some(min_value), Some(max_value)) = (min, max) else {
        return Ok(());
    };
    let first_non_empty = bucket_counts
        .iter()
        .position(|&count| count > 0)
        .ok_or(HistogramError::CorruptCounts)?;
    let last_non_empty = bucket_counts
        .iter()
        .rposition(|&count| count > 0)
        .ok_or(HistogramError::CorruptCounts)?;

    if first_non_empty < bounds.len() && min_value > bounds[first_non_empty] {
        return Err(HistogramError::CorruptSummary);
    }
    if first_non_empty > 0 && min_value <= bounds[first_non_empty - 1] {
        return Err(HistogramError::CorruptSummary);
    }
    if last_non_empty > 0 && max_value <= bounds[last_non_empty - 1] {
        return Err(HistogramError::CorruptSummary);
    }
    if last_non_empty < bounds.len() && max_value > bounds[last_non_empty] {
        return Err(HistogramError::CorruptSummary);
    }
    Ok(())
}

fn read_u32_le(bytes: &[u8], offset: usize) -> Result<u32, HistogramError> {
    let slice = bytes
        .get(offset..offset + 4)
        .ok_or(HistogramError::TruncatedBinary)?;
    let array: [u8; 4] = slice
        .try_into()
        .map_err(|_| HistogramError::TruncatedBinary)?;
    Ok(u32::from_le_bytes(array))
}

fn read_u64_le(bytes: &[u8], offset: usize) -> Result<u64, HistogramError> {
    let slice = bytes
        .get(offset..offset + 8)
        .ok_or(HistogramError::TruncatedBinary)?;
    let array: [u8; 8] = slice
        .try_into()
        .map_err(|_| HistogramError::TruncatedBinary)?;
    Ok(u64::from_le_bytes(array))
}

fn read_f64_le(bytes: &[u8], offset: usize) -> Result<f64, HistogramError> {
    let slice = bytes
        .get(offset..offset + 8)
        .ok_or(HistogramError::TruncatedBinary)?;
    let array: [u8; 8] = slice
        .try_into()
        .map_err(|_| HistogramError::TruncatedBinary)?;
    Ok(f64::from_le_bytes(array))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn latency_bounds() -> Vec<f64> {
        vec![10.0, 50.0, 100.0, 500.0]
    }

    #[test]
    fn constructor_validates_bounds_and_normalizes_negative_zero() {
        assert_eq!(
            ExplicitBucketHistogram::new(Vec::new()),
            Err(HistogramError::EmptyBounds)
        );
        assert_eq!(
            ExplicitBucketHistogram::new(vec![1.0, f64::NAN, 3.0]),
            Err(HistogramError::NonFiniteBound { index: 1 })
        );
        assert_eq!(
            ExplicitBucketHistogram::new(vec![1.0, f64::INFINITY]),
            Err(HistogramError::NonFiniteBound { index: 1 })
        );
        assert_eq!(
            ExplicitBucketHistogram::new(vec![1.0, 5.0, 5.0]),
            Err(HistogramError::UnsortedOrDuplicateBound { index: 2 })
        );
        assert_eq!(
            ExplicitBucketHistogram::new(vec![1.0, 5.0, 3.0]),
            Err(HistogramError::UnsortedOrDuplicateBound { index: 2 })
        );

        let too_many: Vec<f64> = (1..=HISTOGRAM_BUCKETS_MAX + 1)
            .map(|n| f64::from(u32::try_from(n).expect("invariant: bound index fits u32")))
            .collect();
        assert_eq!(
            ExplicitBucketHistogram::new(too_many),
            Err(HistogramError::TooManyBuckets {
                count: HISTOGRAM_BUCKETS_MAX + 1,
                max_buckets: HISTOGRAM_BUCKETS_MAX,
            })
        );

        let neg_zero = ExplicitBucketHistogram::new(vec![-0.0, 1.0])
            .expect("invariant: -0.0 and 1.0 are valid ascending bounds");
        let pos_zero = ExplicitBucketHistogram::new(vec![0.0, 1.0])
            .expect("invariant: 0.0 and 1.0 are valid ascending bounds");
        assert_eq!(neg_zero.bounds()[0].to_bits(), 0.0f64.to_bits());
        assert_eq!(neg_zero, pos_zero);
    }

    #[test]
    fn observe_uses_inclusive_le_semantics_overflow_and_rejects_non_finite() {
        let mut hist =
            ExplicitBucketHistogram::new(vec![0.0, 10.0, 50.0]).expect("invariant: valid bounds");

        assert_eq!(
            hist.observe(f64::NAN),
            Err(HistogramError::NonFiniteObservation)
        );
        assert_eq!(
            hist.observe(f64::INFINITY),
            Err(HistogramError::NonFiniteObservation)
        );
        assert_eq!(
            hist.observe(f64::NEG_INFINITY),
            Err(HistogramError::NonFiniteObservation)
        );
        assert!(hist.is_empty());
        assert_eq!(hist.mean(), None);

        for value in [-5.0, -0.0, 10.0, 10.5, 50.0, 50.1, 250.0] {
            hist.observe(value)
                .expect("invariant: finite observation succeeds");
        }

        // Buckets: (<=0.0): [-5.0, 0.0] = 2, (<=10.0): [10.0] = 1,
        //          (<=50.0): [10.5, 50.0] = 2, (+Inf): [50.1, 250.0] = 2.
        assert_eq!(hist.bucket_counts(), &[2, 1, 2, 2]);
        assert_eq!(hist.total_count(), 7);
        assert_eq!(hist.min(), Some(-5.0));
        assert_eq!(hist.max(), Some(250.0));
        assert!((hist.sum() - 365.6).abs() < 1e-12);
        assert_eq!(
            hist.cumulative_buckets(),
            vec![(0.0, 2), (10.0, 3), (50.0, 5), (f64::INFINITY, 7)]
        );
    }

    #[test]
    fn merge_matches_unpartitioned_reference_and_is_commutative_and_associative() {
        let bounds = latency_bounds();
        let region_a_samples = [4.0, 8.0, 10.0, 25.0];
        let region_b_samples = [12.0, 45.0, 50.0, 75.0, 99.0, 100.0, 150.0, 420.0, 600.0];
        let region_c_samples = [1.0, 500.0];

        let mut reference =
            ExplicitBucketHistogram::new(bounds.clone()).expect("invariant: valid bounds");
        let mut a = ExplicitBucketHistogram::new(bounds.clone()).expect("invariant: valid bounds");
        let mut b = ExplicitBucketHistogram::new(bounds.clone()).expect("invariant: valid bounds");
        let mut c = ExplicitBucketHistogram::new(bounds).expect("invariant: valid bounds");

        for v in region_a_samples {
            a.observe(v).expect("invariant: finite sample");
            reference.observe(v).expect("invariant: finite sample");
        }
        for v in region_b_samples {
            b.observe(v).expect("invariant: finite sample");
            reference.observe(v).expect("invariant: finite sample");
        }
        for v in region_c_samples {
            c.observe(v).expect("invariant: finite sample");
            reference.observe(v).expect("invariant: finite sample");
        }

        // Commutativity: merge(a, b) == merge(b, a)
        let mut ab = a.clone();
        ab.merge(&b).expect("invariant: compatible schemas");
        let mut ba = b.clone();
        ba.merge(&a).expect("invariant: compatible schemas");
        assert_eq!(ab, ba);

        // Associativity: merge(merge(a, b), c) == merge(a, merge(b, c)) == reference
        let mut ab_c = ab.clone();
        ab_c.merge(&c).expect("invariant: compatible schemas");

        let mut bc = b.clone();
        bc.merge(&c).expect("invariant: compatible schemas");
        let mut a_bc = a.clone();
        a_bc.merge(&bc).expect("invariant: compatible schemas");

        assert_eq!(ab_c, a_bc);
        assert_eq!(ab_c, reference);
        assert_eq!(ab_c.mean(), reference.mean());
        for q in [0.0, 0.5, 0.95, 0.99, 1.0] {
            assert_eq!(
                ab_c.quantile(q).expect("invariant: valid quantile"),
                reference.quantile(q).expect("invariant: valid quantile")
            );
        }

        // Merging with an empty histogram preserves min/max and counts in either direction.
        let empty =
            ExplicitBucketHistogram::new(latency_bounds()).expect("invariant: valid bounds");
        let mut empty_plus_a = empty.clone();
        empty_plus_a
            .merge(&a)
            .expect("invariant: compatible empty merge");
        assert_eq!(empty_plus_a, a);

        let mut a_plus_empty = a.clone();
        a_plus_empty
            .merge(&empty)
            .expect("invariant: compatible empty merge");
        assert_eq!(a_plus_empty, a);
    }

    #[test]
    fn merge_fails_closed_on_incompatible_schemas() {
        let mut left =
            ExplicitBucketHistogram::new(vec![10.0, 50.0, 100.0]).expect("invariant: valid bounds");
        left.observe(25.0).expect("invariant: finite sample");
        let snapshot = left.clone();

        let wrong_len =
            ExplicitBucketHistogram::new(vec![10.0, 50.0]).expect("invariant: valid bounds");
        assert_eq!(
            left.merge(&wrong_len),
            Err(HistogramError::IncompatibleSchema {
                left_len: 3,
                right_len: 2,
                mismatch_index: None,
            })
        );
        assert_eq!(left, snapshot);

        let mut shifted_edge =
            ExplicitBucketHistogram::new(vec![10.0, 55.0, 100.0]).expect("invariant: valid bounds");
        shifted_edge
            .observe(25.0)
            .expect("invariant: finite sample");
        assert_eq!(
            left.merge(&shifted_edge),
            Err(HistogramError::IncompatibleSchema {
                left_len: 3,
                right_len: 3,
                mismatch_index: Some(1),
            })
        );
        assert_eq!(left, snapshot);
    }

    #[test]
    fn quantile_accuracy_empty_and_invalid_inputs() {
        let empty =
            ExplicitBucketHistogram::new(latency_bounds()).expect("invariant: valid bounds");
        assert_eq!(empty.quantile(0.5), Ok(None));
        assert!(matches!(
            empty.quantile(f64::NAN),
            Err(HistogramError::InvalidQuantile { .. })
        ));
        assert_eq!(
            empty.quantile(-0.01),
            Err(HistogramError::InvalidQuantile { quantile: -0.01 })
        );
        assert_eq!(
            empty.quantile(1.01),
            Err(HistogramError::InvalidQuantile { quantile: 1.01 })
        );

        let mut hist =
            ExplicitBucketHistogram::new(latency_bounds()).expect("invariant: valid bounds");
        // 25 samples in each of the 4 finite buckets -> 100 total samples.
        for _ in 0..25 {
            hist.observe(5.0).expect("invariant: finite sample");
            hist.observe(30.0).expect("invariant: finite sample");
            hist.observe(75.0).expect("invariant: finite sample");
            hist.observe(300.0).expect("invariant: finite sample");
        }

        let p50 = hist
            .quantile(0.50)
            .expect("invariant: valid quantile")
            .expect("invariant: non-empty histogram yields p50");
        let p95 = hist
            .quantile(0.95)
            .expect("invariant: valid quantile")
            .expect("invariant: non-empty histogram yields p95");
        let p99 = hist
            .quantile(0.99)
            .expect("invariant: valid quantile")
            .expect("invariant: non-empty histogram yields p99");

        assert!((p50 - 50.0).abs() < 1e-12, "expected p50=50.0, got {p50}");
        assert!((p95 - 420.0).abs() < 1e-12, "expected p95=420.0, got {p95}");
        assert!((p99 - 484.0).abs() < 1e-12, "expected p99=484.0, got {p99}");

        // Overflow-only histogram returns the highest finite bound (Prometheus parity).
        let mut overflow_only =
            ExplicitBucketHistogram::new(vec![10.0, 50.0]).expect("invariant: valid bounds");
        overflow_only
            .observe(100.0)
            .expect("invariant: finite sample");
        assert_eq!(overflow_only.quantile(0.5), Ok(Some(50.0)));
    }

    #[test]
    fn binary_rhb1_roundtrip_and_negative_decode_cases() {
        let empty =
            ExplicitBucketHistogram::new(latency_bounds()).expect("invariant: valid bounds");
        let decoded_empty = ExplicitBucketHistogram::decode_binary(&empty.encode_binary())
            .expect("invariant: empty RHB1 round-trips");
        assert_eq!(decoded_empty, empty);

        let mut hist =
            ExplicitBucketHistogram::new(latency_bounds()).expect("invariant: valid bounds");
        for value in [2.5, 10.0, 49.0, 120.0, 900.0] {
            hist.observe(value).expect("invariant: finite sample");
        }
        let encoded = hist.encode_binary();
        let decoded = ExplicitBucketHistogram::decode_binary(&encoded)
            .expect("invariant: populated RHB1 round-trips");
        assert_eq!(decoded, hist);

        let mut bad_magic = encoded.clone();
        bad_magic[0] = b'X';
        assert_eq!(
            ExplicitBucketHistogram::decode_binary(&bad_magic),
            Err(HistogramError::InvalidMagic)
        );

        let mut bad_version = encoded.clone();
        bad_version[4] = HISTOGRAM_BINARY_VERSION + 1;
        assert_eq!(
            ExplicitBucketHistogram::decode_binary(&bad_version),
            Err(HistogramError::UnsupportedVersion)
        );

        assert_eq!(
            ExplicitBucketHistogram::decode_binary(&[]),
            Err(HistogramError::TruncatedBinary)
        );
        assert_eq!(
            ExplicitBucketHistogram::decode_binary(&encoded[..20]),
            Err(HistogramError::TruncatedBinary)
        );
        assert_eq!(
            ExplicitBucketHistogram::decode_binary(&encoded[..encoded.len() - 4]),
            Err(HistogramError::TruncatedBinary)
        );

        let mut trailing = encoded.clone();
        trailing.push(0xAA);
        assert_eq!(
            ExplicitBucketHistogram::decode_binary(&trailing),
            Err(HistogramError::TrailingBinaryBytes)
        );

        let mut unsorted = encoded.clone();
        let first_bound_offset = HISTOGRAM_BINARY_HEADER_BYTES;
        unsorted[first_bound_offset..first_bound_offset + 8]
            .copy_from_slice(&60.0f64.to_le_bytes());
        assert_eq!(
            ExplicitBucketHistogram::decode_binary(&unsorted),
            Err(HistogramError::UnsortedOrDuplicateBound { index: 1 })
        );

        let mut bad_total = encoded.clone();
        bad_total[10..18].copy_from_slice(&999u64.to_le_bytes());
        assert_eq!(
            ExplicitBucketHistogram::decode_binary(&bad_total),
            Err(HistogramError::CorruptCounts)
        );

        let mut bad_flags = encoded.clone();
        bad_flags[5] = 0x80;
        assert_eq!(
            ExplicitBucketHistogram::decode_binary(&bad_flags),
            Err(HistogramError::CorruptSummary)
        );

        let mut too_many = encoded;
        let over_limit = u32::try_from(HISTOGRAM_BUCKETS_MAX + 1)
            .expect("invariant: HISTOGRAM_BUCKETS_MAX + 1 fits u32");
        too_many[6..10].copy_from_slice(&over_limit.to_le_bytes());
        assert_eq!(
            ExplicitBucketHistogram::decode_binary(&too_many),
            Err(HistogramError::TooManyBuckets {
                count: HISTOGRAM_BUCKETS_MAX + 1,
                max_buckets: HISTOGRAM_BUCKETS_MAX,
            })
        );
    }

    #[test]
    fn regional_aggregate_merge_all_missing_returns_none_never_zero() {
        let mut all_missing =
            RegionalAggregateMerge::with_bounds(latency_bounds()).expect("invariant: valid bounds");
        all_missing
            .add_missing("us-east-1", "wan partition")
            .expect("invariant: unique region");
        all_missing
            .add_missing("eu-west-1", "region timeout")
            .expect("invariant: unique region");

        assert!(!all_missing.is_complete());
        assert!(all_missing.present_regions().is_empty());
        assert_eq!(
            all_missing.missing_regions(),
            &[
                MissingRegion {
                    region_id: "us-east-1".to_string(),
                    reason: "wan partition".to_string(),
                },
                MissingRegion {
                    region_id: "eu-west-1".to_string(),
                    reason: "region timeout".to_string(),
                },
            ]
        );
        assert_eq!(all_missing.merged_histogram(), None);
        assert_eq!(all_missing.fleet_total_count(), None);
        assert_eq!(all_missing.fleet_mean(), None);
        assert_eq!(all_missing.fleet_quantile(0.5), Ok(None));
        assert_eq!(
            all_missing.fleet_quantile(1.5),
            Err(HistogramError::InvalidQuantile { quantile: 1.5 })
        );
    }

    #[test]
    fn regional_aggregate_merge_combines_present_and_reports_missing() {
        let bounds = latency_bounds();
        let mut us = ExplicitBucketHistogram::new(bounds.clone()).expect("invariant: valid bounds");
        us.observe(100.0).expect("invariant: finite sample");

        let mut eu = ExplicitBucketHistogram::new(bounds.clone()).expect("invariant: valid bounds");
        for _ in 0..9 {
            eu.observe(10.0).expect("invariant: finite sample");
        }

        let mut fleet = RegionalAggregateMerge::new();
        fleet
            .add_present("us-east-1", us)
            .expect("invariant: first present region sets schema");
        fleet
            .add_missing("ap-south-1", "disconnected")
            .expect("invariant: missing region recorded");
        fleet
            .add_present("eu-west-1", eu)
            .expect("invariant: compatible region merged");

        assert!(!fleet.is_complete());
        assert_eq!(fleet.present_regions(), &["us-east-1", "eu-west-1"]);
        assert_eq!(
            fleet.missing_regions(),
            &[MissingRegion {
                region_id: "ap-south-1".to_string(),
                reason: "disconnected".to_string(),
            }]
        );
        assert_eq!(fleet.entries().len(), 3);
        assert_eq!(fleet.fleet_total_count(), Some(10));

        // Weighted mean: (100.0 + 9 * 10.0) / 10 = 19.0 (missing region is NOT counted as 0).
        let mean = fleet
            .fleet_mean()
            .expect("invariant: present non-empty regions yield fleet mean");
        assert!((mean - 19.0).abs() < 1e-12, "expected 19.0, got {mean}");

        // 9 of 10 samples in <=10.0 bucket -> p50 = 10.0 * (5/9).
        let expected_p50 = 50.0 / 9.0;
        let p50 = fleet
            .fleet_quantile(0.5)
            .expect("invariant: valid quantile")
            .expect("invariant: non-empty fleet yields p50");
        assert!(
            (p50 - expected_p50).abs() < 1e-12,
            "expected p50={expected_p50}, got {p50}"
        );

        let dup_hist = ExplicitBucketHistogram::new(bounds).expect("invariant: valid bounds");
        assert_eq!(
            fleet.add_present("us-east-1", dup_hist),
            Err(HistogramError::DuplicateRegion {
                region_id: "us-east-1".to_string(),
            })
        );
        let incompatible =
            ExplicitBucketHistogram::new(vec![10.0, 20.0]).expect("invariant: valid bounds");
        assert_eq!(
            fleet.add_present("sa-east-1", incompatible),
            Err(HistogramError::IncompatibleSchema {
                left_len: 4,
                right_len: 2,
                mismatch_index: None,
            })
        );
    }
}
