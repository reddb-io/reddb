//! Composite logical partitioning (`LIST -> RANGE -> HASH`), point routing,
//! query pruning, late-arrival handling, and co-location verification (ADR 0089).
//!
//! Logical partition identity ([`LogicalPartitionId`]) is explicitly separate
//! from physical ownership ranges (`RangeId` / [`PhysicalRangeBinding`]) and
//! local time-series hypertable chunks. Hashing uses the canonical BLAKE3 slot
//! map ([`reddb_wire::routing::hash_shard_key_to_slot`] over `0..16_384`).
//!
//! This module is pure (no filesystem, clock, or network I/O).

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use reddb_wire::routing::{hash_shard_key_to_slot, HASH_SLOT_COUNT};
use serde::{Deserialize, Serialize};

use super::ownership::{RangeBound, RangeBounds, RangeBoundsError};
use super::placement_policy::EffectivePlacementPolicy;
use super::slot::PRODUCTION_HASH_SLOT_COUNT;

/// Canonical group name for unmapped `LIST` values when `allow_default` is true.
pub const DEFAULT_LIST_GROUP: &str = "__default__";

const MAX_PARTITION_LEVELS: usize = 3;

const _: () = assert!(HASH_SLOT_COUNT == PRODUCTION_HASH_SLOT_COUNT);
const _: () = assert!(PRODUCTION_HASH_SLOT_COUNT == 16_384);
const _: () = assert!(MAX_PARTITION_LEVELS == 3);

/// Logical partition identity, distinct from physical `RangeId` and local chunks.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct LogicalPartitionId(pub String);

impl LogicalPartitionId {
    pub fn new(value: impl Into<String>) -> Result<Self, PartitionRouteError> {
        let value = value.into();
        if value.trim().is_empty() {
            return Err(PartitionRouteError::InvalidPartition(
                "logical partition id must not be empty".to_owned(),
            ));
        }
        Ok(Self(value))
    }

    pub fn as_str(&self) -> &str {
        self.0.as_str()
    }
}

impl fmt::Display for LogicalPartitionId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// One level in a [`CompositePartitionScheme`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PartitionLevel {
    List {
        column: String,
        groups: BTreeMap<String, Vec<String>>,
        allow_default: bool,
    },
    TimeRange {
        column: String,
        window_ns: i64,
        retention_cutoff_ns: Option<i64>,
    },
    Hash {
        column: String,
        bucket_count: u16,
    },
}

impl PartitionLevel {
    pub fn column(&self) -> &str {
        match self {
            Self::List { column, .. }
            | Self::TimeRange { column, .. }
            | Self::Hash { column, .. } => column.as_str(),
        }
    }

    fn kind_label(&self) -> &'static str {
        match self {
            Self::List { .. } => "list",
            Self::TimeRange { .. } => "time_range",
            Self::Hash { .. } => "hash",
        }
    }
}

/// Validation failure when constructing a [`CompositePartitionScheme`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PartitionSchemeError {
    InvalidLevelCount(usize),
    DuplicateColumn(String),
    DuplicateLevelKind(&'static str),
    HashMustBeLast(usize),
    InvalidLevelConfig(String),
}

impl fmt::Display for PartitionSchemeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidLevelCount(n) => {
                write!(
                    f,
                    "scheme requires 1..={MAX_PARTITION_LEVELS} levels, got {n}"
                )
            }
            Self::DuplicateColumn(col) => write!(f, "duplicate partition column {col:?}"),
            Self::DuplicateLevelKind(kind) => write!(f, "duplicate partition level {kind:?}"),
            Self::HashMustBeLast(pos) => write!(f, "hash level at {pos} must be last"),
            Self::InvalidLevelConfig(msg) => write!(f, "invalid partition level: {msg}"),
        }
    }
}

impl std::error::Error for PartitionSchemeError {}

/// Ordered 1..=3 level composite partition scheme (e.g.
/// `LIST(source_region) -> RANGE(observed_at) -> HASH(resource_id)`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompositePartitionScheme {
    levels: Vec<PartitionLevel>,
}

impl CompositePartitionScheme {
    pub fn new(levels: Vec<PartitionLevel>) -> Result<Self, PartitionSchemeError> {
        if levels.is_empty() || levels.len() > MAX_PARTITION_LEVELS {
            return Err(PartitionSchemeError::InvalidLevelCount(levels.len()));
        }
        let mut seen_cols: BTreeSet<&str> = BTreeSet::new();
        let mut seen_kinds: BTreeSet<&str> = BTreeSet::new();
        let last_index = levels.len() - 1;
        for (index, level) in levels.iter().enumerate() {
            let col = level.column().trim();
            if col.is_empty() {
                return Err(PartitionSchemeError::InvalidLevelConfig(format!(
                    "level {index} has empty column name"
                )));
            }
            if !seen_cols.insert(col) {
                return Err(PartitionSchemeError::DuplicateColumn(col.to_owned()));
            }
            let kind = level.kind_label();
            if !seen_kinds.insert(kind) {
                return Err(PartitionSchemeError::DuplicateLevelKind(kind));
            }
            if matches!(level, PartitionLevel::Hash { .. }) && index != last_index {
                return Err(PartitionSchemeError::HashMustBeLast(index));
            }
            validate_partition_level(level)?;
        }
        Ok(Self { levels })
    }

    pub fn levels(&self) -> &[PartitionLevel] {
        &self.levels
    }

    pub fn list_level(&self) -> Option<(&str, &BTreeMap<String, Vec<String>>, bool)> {
        self.levels.iter().find_map(|l| match l {
            PartitionLevel::List {
                column,
                groups,
                allow_default,
            } => Some((column.as_str(), groups, *allow_default)),
            _ => None,
        })
    }

    pub fn time_range_level(&self) -> Option<(&str, i64, Option<i64>)> {
        self.levels.iter().find_map(|l| match l {
            PartitionLevel::TimeRange {
                column,
                window_ns,
                retention_cutoff_ns,
            } => Some((column.as_str(), *window_ns, *retention_cutoff_ns)),
            _ => None,
        })
    }

    pub fn hash_level(&self) -> Option<(&str, u16)> {
        self.levels.iter().find_map(|l| match l {
            PartitionLevel::Hash {
                column,
                bucket_count,
            } => Some((column.as_str(), *bucket_count)),
            _ => None,
        })
    }
}

/// Typed key value extracted from a write row or point predicate.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum PartitionKeyValue {
    Text(String),
    TimestampNs(i64),
    Bytes(Vec<u8>),
}

/// Half-open `[window_start_ns, window_end_ns)` disposition relative to `now_ns`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum LateArrivalDisposition {
    CurrentWindow {
        window_start_ns: i64,
        window_end_ns: i64,
    },
    HistoricalWindow {
        window_start_ns: i64,
        window_end_ns: i64,
    },
    RejectedPastRetention {
        observed_at_ns: i64,
        cutoff_ns: i64,
    },
}

/// Logical partition coordinate prefix across composite levels.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct CompositeKeyPrefix {
    pub list_group: Option<String>,
    pub window_start_ns: Option<i64>,
    pub window_end_ns: Option<i64>,
    pub hash_slot: Option<u16>,
}

/// Physical ownership range backing `[slot_start, slot_end)` of a partition.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct PhysicalRangeBinding {
    pub range_id: u64,
    pub owner_id: String,
    pub epoch: u64,
    pub slot_start: u16,
    pub slot_end: u16,
}

/// Catalog entry binding a logical partition to prefix, policy, and ranges.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionEntry {
    pub logical_partition_id: LogicalPartitionId,
    pub prefix: CompositeKeyPrefix,
    pub policy: EffectivePlacementPolicy,
    pub ranges: Vec<PhysicalRangeBinding>,
}

/// Resolved write target produced by [`PartitionCatalog::route_point_write`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RoutedPartitionTarget {
    pub logical_partition_id: LogicalPartitionId,
    pub range_id: u64,
    pub owner_id: String,
    pub epoch: u64,
    pub hash_slot: Option<u16>,
    pub hash_bucket: Option<u16>,
    pub encoded_key_prefix: Vec<u8>,
    pub late_arrival: Option<LateArrivalDisposition>,
}

/// Query predicates evaluated by [`PartitionCatalog::prune_for_query`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionPredicates {
    pub list_in: Option<BTreeSet<String>>,
    pub time_min_inclusive_ns: Option<i64>,
    pub time_max_exclusive_ns: Option<i64>,
    pub hash_eq: Option<Vec<u8>>,
}

/// One physical range selected by query pruning.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct PrunedRangeTarget {
    pub logical_partition_id: LogicalPartitionId,
    pub range_id: u64,
    pub owner_id: String,
    pub epoch: u64,
    pub slot_start: u16,
    pub slot_end: u16,
}

/// Deterministic query pruning plan over a [`PartitionCatalog`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PrunedPartitionPlan {
    pub targets: Vec<PrunedRangeTarget>,
    pub touched_logical_partitions: BTreeSet<LogicalPartitionId>,
    pub total_logical_partitions: usize,
    pub total_ranges: usize,
    pub pruned_logical_partitions: usize,
    pub pruned_ranges: usize,
    pub requires_scatter: bool,
}

/// Errors returned during catalog registration, routing, or pruning.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PartitionRouteError {
    InvalidPartition(String),
    InvalidRangeBindings(String),
    InvalidHashCoordinate(String),
    InvalidKey {
        column: String,
        reason: String,
    },
    UnmappedListValue {
        column: String,
        value: String,
    },
    TimestampOverflow {
        observed_at_ns: i64,
        window_ns: i64,
    },
    RejectedPastRetention {
        observed_at_ns: i64,
        cutoff_ns: i64,
    },
    PartitionNotFound {
        list_group: Option<String>,
        window_start_ns: Option<i64>,
    },
    RangeNotFoundForSlot {
        logical_partition_id: LogicalPartitionId,
        slot: u16,
    },
}

impl fmt::Display for PartitionRouteError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidPartition(msg) => write!(f, "invalid partition: {msg}"),
            Self::InvalidRangeBindings(msg) => write!(f, "invalid range bindings: {msg}"),
            Self::InvalidHashCoordinate(msg) => write!(f, "invalid hash coordinate: {msg}"),
            Self::InvalidKey { column, reason } => write!(f, "key {column:?}: {reason}"),
            Self::UnmappedListValue { column, value } => {
                write!(f, "value {value:?} unmapped in {column:?}")
            }
            Self::TimestampOverflow {
                observed_at_ns,
                window_ns,
            } => {
                write!(f, "timestamp {observed_at_ns} overflows window {window_ns}")
            }
            Self::RejectedPastRetention {
                observed_at_ns,
                cutoff_ns,
            } => {
                write!(
                    f,
                    "timestamp {observed_at_ns} past retention cutoff {cutoff_ns}"
                )
            }
            Self::PartitionNotFound {
                list_group,
                window_start_ns,
            } => {
                write!(f, "no partition for ({list_group:?}, {window_start_ns:?})")
            }
            Self::RangeNotFoundForSlot {
                logical_partition_id,
                slot,
            } => {
                write!(f, "no range in {logical_partition_id:?} covers slot {slot}")
            }
        }
    }
}

impl std::error::Error for PartitionRouteError {}

/// Typed mismatch explaining why two collections are not co-location compatible.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ColocationMismatch {
    SchemeMismatch {
        level_index: usize,
        reason: String,
    },
    InvalidRangeTiling {
        side: &'static str,
        reason: String,
    },
    RangeCountMismatch {
        left_count: usize,
        right_count: usize,
    },
    SlotBoundaryMismatch {
        range_index: usize,
        left: (u16, u16),
        right: (u16, u16),
    },
    OwnerMismatch {
        slot_span: (u16, u16),
        left_owner: String,
        right_owner: String,
    },
}

impl fmt::Display for ColocationMismatch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::SchemeMismatch {
                level_index,
                reason,
            } => {
                write!(f, "scheme mismatch at level {level_index}: {reason}")
            }
            Self::InvalidRangeTiling { side, reason } => {
                write!(f, "{side} range tiling invalid: {reason}")
            }
            Self::RangeCountMismatch {
                left_count,
                right_count,
            } => {
                write!(f, "range count mismatch: {left_count} vs {right_count}")
            }
            Self::SlotBoundaryMismatch {
                range_index,
                left,
                right,
            } => write!(
                f,
                "slot boundary mismatch at {range_index}: [{}, {}) vs [{}, {})",
                left.0, left.1, right.0, right.1
            ),
            Self::OwnerMismatch {
                slot_span,
                left_owner,
                right_owner,
            } => write!(
                f,
                "owner mismatch on [{}, {}): {left_owner:?} vs {right_owner:?}",
                slot_span.0, slot_span.1
            ),
        }
    }
}

impl std::error::Error for ColocationMismatch {}

/// Classify a timestamp into half-open `[window_start_ns, window_end_ns)`
/// relative to `now_ns` and optional `retention_cutoff_ns` using `div_euclid`.
pub fn classify_time_window(
    observed_at_ns: i64,
    now_ns: i64,
    window_ns: i64,
    retention_cutoff_ns: Option<i64>,
) -> Result<LateArrivalDisposition, PartitionRouteError> {
    if window_ns <= 0 {
        return Err(PartitionRouteError::TimestampOverflow {
            observed_at_ns,
            window_ns,
        });
    }
    if let Some(cutoff_ns) = retention_cutoff_ns {
        if observed_at_ns < cutoff_ns {
            return Ok(LateArrivalDisposition::RejectedPastRetention {
                observed_at_ns,
                cutoff_ns,
            });
        }
    }
    let (window_start_ns, window_end_ns) = align_time_window(observed_at_ns, window_ns)?;
    let (now_start, _) = align_time_window(now_ns, window_ns)?;
    assert!(window_start_ns <= observed_at_ns && observed_at_ns < window_end_ns);
    if window_start_ns < now_start {
        Ok(LateArrivalDisposition::HistoricalWindow {
            window_start_ns,
            window_end_ns,
        })
    } else {
        Ok(LateArrivalDisposition::CurrentWindow {
            window_start_ns,
            window_end_ns,
        })
    }
}

/// Canonical BLAKE3 hash-slot mapping over `0..16_384`.
pub fn hash_key_to_slot(key: &[u8]) -> u16 {
    let slot = hash_shard_key_to_slot(key);
    assert!(slot < PRODUCTION_HASH_SLOT_COUNT);
    slot
}

/// Deterministically map a canonical `0..16_384` slot to `0..bucket_count`.
pub fn hash_slot_to_bucket(slot: u16, bucket_count: u16) -> Result<u16, PartitionRouteError> {
    if slot >= PRODUCTION_HASH_SLOT_COUNT {
        return Err(PartitionRouteError::InvalidHashCoordinate(format!(
            "slot {slot} outside 0..{PRODUCTION_HASH_SLOT_COUNT}"
        )));
    }
    if bucket_count == 0 || bucket_count > PRODUCTION_HASH_SLOT_COUNT {
        return Err(PartitionRouteError::InvalidHashCoordinate(format!(
            "bucket_count {bucket_count} out of range"
        )));
    }
    let num = (u32::from(slot) + 1) * u32::from(bucket_count) - 1;
    let bucket = u16::try_from(num / u32::from(PRODUCTION_HASH_SLOT_COUNT))
        .expect("invariant: bucket < bucket_count <= u16::MAX");
    let (lo, hi) = hash_bucket_slot_span(bucket, bucket_count)?;
    assert!((lo..hi).contains(&slot), "invariant: slot in bucket span");
    Ok(bucket)
}

/// Compute contiguous half-open `[slot_start, slot_end)` over `0..16_384`.
pub fn hash_bucket_slot_span(
    bucket_index: u16,
    bucket_count: u16,
) -> Result<(u16, u16), PartitionRouteError> {
    if bucket_count == 0
        || bucket_count > PRODUCTION_HASH_SLOT_COUNT
        || bucket_index >= bucket_count
    {
        return Err(PartitionRouteError::InvalidHashCoordinate(format!(
            "invalid bucket {bucket_index} for count {bucket_count}"
        )));
    }
    let (total, buckets) = (
        u32::from(PRODUCTION_HASH_SLOT_COUNT),
        u32::from(bucket_count),
    );
    let lo = u16::try_from((u32::from(bucket_index) * total) / buckets).expect("slot_start");
    let hi = u16::try_from(((u32::from(bucket_index) + 1) * total) / buckets).expect("slot_end");
    assert!(lo < hi && hi <= PRODUCTION_HASH_SLOT_COUNT);
    Ok((lo, hi))
}

/// Build contiguous physical range bindings covering `0..16_384`.
pub fn uniform_slot_bindings(
    bucket_count: u16,
    start_range_id: u64,
    owners: &[String],
    epoch: u64,
) -> Result<Vec<PhysicalRangeBinding>, PartitionRouteError> {
    if owners.is_empty() || owners.iter().any(|o| o.trim().is_empty()) {
        return Err(PartitionRouteError::InvalidRangeBindings(
            "owners empty".to_owned(),
        ));
    }
    if bucket_count == 0 || bucket_count > PRODUCTION_HASH_SLOT_COUNT {
        return Err(PartitionRouteError::InvalidHashCoordinate(
            "bad bucket_count".to_owned(),
        ));
    }
    (0..bucket_count)
        .map(|bucket| {
            let (slot_start, slot_end) = hash_bucket_slot_span(bucket, bucket_count)?;
            let range_id = start_range_id
                .checked_add(u64::from(bucket))
                .ok_or_else(|| {
                    PartitionRouteError::InvalidRangeBindings("range_id overflow".to_owned())
                })?;
            Ok(PhysicalRangeBinding {
                range_id,
                owner_id: owners[usize::from(bucket) % owners.len()].clone(),
                epoch,
                slot_start,
                slot_end,
            })
        })
        .collect()
}

/// Canonical order-preserving byte-prefix encoding:
/// `LIST` (null-escaped UTF-8) -> `RANGE` (sign-flipped BE `i64`) -> `HASH` (BE `u16`).
pub fn encode_partition_key_prefix(
    list_group: Option<&str>,
    window_start_ns: Option<i64>,
    hash_slot: Option<u16>,
) -> Vec<u8> {
    let mut out = Vec::new();
    if let Some(group) = list_group {
        for &byte in group.as_bytes() {
            if byte == 0x00 {
                out.extend_from_slice(&[0x00, 0xFF]);
            } else {
                out.push(byte);
            }
        }
        out.extend_from_slice(&[0x00, 0x00]);
    }
    if let Some(ts_ns) = window_start_ns {
        let ordered = u64::from_be_bytes(ts_ns.to_be_bytes()) ^ (1u64 << 63);
        out.extend_from_slice(&ordered.to_be_bytes());
    }
    if let Some(slot) = hash_slot {
        out.extend_from_slice(&slot.to_be_bytes());
    }
    out
}

/// Order-preserving half-open [`RangeBounds`] for one physical range binding.
pub fn range_bounds_for_binding(
    prefix: &CompositeKeyPrefix,
    binding: &PhysicalRangeBinding,
) -> Result<RangeBounds, RangeBoundsError> {
    let lo = RangeBound::key(encode_partition_key_prefix(
        prefix.list_group.as_deref(),
        prefix.window_start_ns,
        Some(binding.slot_start),
    ));
    let hi = RangeBound::key(encode_partition_key_prefix(
        prefix.list_group.as_deref(),
        prefix.window_start_ns,
        Some(binding.slot_end),
    ));
    RangeBounds::new(lo, hi)
}

/// Catalog mapping logical partitions to prefix, placement policy, and ranges.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionCatalog {
    scheme: CompositePartitionScheme,
    partitions: BTreeMap<LogicalPartitionId, PartitionEntry>,
    by_prefix: BTreeMap<(Option<String>, Option<i64>), LogicalPartitionId>,
    used_range_ids: BTreeSet<u64>,
}

impl PartitionCatalog {
    pub fn new(scheme: CompositePartitionScheme) -> Self {
        Self {
            scheme,
            partitions: BTreeMap::new(),
            by_prefix: BTreeMap::new(),
            used_range_ids: BTreeSet::new(),
        }
    }

    pub fn scheme(&self) -> &CompositePartitionScheme {
        &self.scheme
    }

    pub fn len(&self) -> usize {
        self.partitions.len()
    }

    pub fn is_empty(&self) -> bool {
        self.partitions.is_empty()
    }

    pub fn get(&self, id: &LogicalPartitionId) -> Option<&PartitionEntry> {
        self.partitions.get(id)
    }

    pub fn partitions(&self) -> impl Iterator<Item = &PartitionEntry> {
        self.partitions.values()
    }

    /// Register one logical partition and its contiguous `[0, 16_384)` ranges.
    pub fn register_partition(
        &mut self,
        logical_partition_id: LogicalPartitionId,
        prefix: CompositeKeyPrefix,
        policy: EffectivePlacementPolicy,
        mut ranges: Vec<PhysicalRangeBinding>,
    ) -> Result<(), PartitionRouteError> {
        if logical_partition_id.as_str().trim().is_empty() {
            return Err(PartitionRouteError::InvalidPartition(
                "empty logical partition id".to_owned(),
            ));
        }
        if self.partitions.contains_key(&logical_partition_id) {
            return Err(PartitionRouteError::InvalidPartition(format!(
                "duplicate partition {logical_partition_id:?}"
            )));
        }
        validate_prefix_against_scheme(&self.scheme, &prefix)?;
        let key = (prefix.list_group.clone(), prefix.window_start_ns);
        if let Some(existing) = self.by_prefix.get(&key) {
            return Err(PartitionRouteError::InvalidPartition(format!(
                "{logical_partition_id:?} duplicates prefix of {existing:?}"
            )));
        }
        ranges.sort_by_key(|b| (b.slot_start, b.slot_end));
        validate_contiguous_range_tiling(&ranges)?;
        for b in &ranges {
            if self.used_range_ids.contains(&b.range_id) {
                return Err(PartitionRouteError::InvalidRangeBindings(format!(
                    "duplicate range_id {}",
                    b.range_id
                )));
            }
            range_bounds_for_binding(&prefix, b).map_err(|_| {
                PartitionRouteError::InvalidRangeBindings(format!("bad bounds on {}", b.range_id))
            })?;
        }
        self.used_range_ids
            .extend(ranges.iter().map(|b| b.range_id));
        self.by_prefix.insert(key, logical_partition_id.clone());
        self.partitions.insert(
            logical_partition_id.clone(),
            PartitionEntry {
                logical_partition_id,
                prefix,
                policy,
                ranges,
            },
        );
        Ok(())
    }

    /// Route a point write to its exact logical partition and physical range.
    pub fn route_point_write(
        &self,
        key_values: &BTreeMap<String, PartitionKeyValue>,
        now_ns: i64,
    ) -> Result<RoutedPartitionTarget, PartitionRouteError> {
        let coords = extract_write_coordinates(&self.scheme, key_values, now_ns)?;
        let key = (coords.list_group.clone(), coords.window_start_ns);
        let Some(pid) = self.by_prefix.get(&key) else {
            return Err(PartitionRouteError::PartitionNotFound {
                list_group: coords.list_group,
                window_start_ns: coords.window_start_ns,
            });
        };
        let entry = self
            .partitions
            .get(pid)
            .expect("invariant: by_prefix references registered partition");
        let slot = coords.hash_slot.unwrap_or(0);
        let Some(binding) = entry
            .ranges
            .iter()
            .find(|r| (r.slot_start..r.slot_end).contains(&slot))
        else {
            return Err(PartitionRouteError::RangeNotFoundForSlot {
                logical_partition_id: pid.clone(),
                slot,
            });
        };
        let bounds = range_bounds_for_binding(&entry.prefix, binding)
            .expect("invariant: registered binding has valid RangeBounds");
        let probe = encode_partition_key_prefix(
            coords.list_group.as_deref(),
            coords.window_start_ns,
            Some(slot),
        );
        assert!(
            bounds.contains(&probe),
            "invariant: key inside range bounds"
        );
        Ok(RoutedPartitionTarget {
            logical_partition_id: entry.logical_partition_id.clone(),
            range_id: binding.range_id,
            owner_id: binding.owner_id.clone(),
            epoch: binding.epoch,
            hash_slot: coords.hash_slot,
            hash_bucket: coords.hash_bucket,
            encoded_key_prefix: encode_partition_key_prefix(
                coords.list_group.as_deref(),
                coords.window_start_ns,
                coords.hash_slot,
            ),
            late_arrival: coords.late_arrival,
        })
    }

    /// Prune logical partitions and physical ranges for query predicates.
    pub fn prune_for_query(
        &self,
        predicates: &PartitionPredicates,
    ) -> Result<PrunedPartitionPlan, PartitionRouteError> {
        let total_logical_partitions = self.partitions.len();
        let total_ranges: usize = self.partitions.values().map(|e| e.ranges.len()).sum();
        let (allowed_groups, list_pruned) = resolve_query_list_groups(&self.scheme, predicates);
        let time_pruned = self.scheme.time_range_level().is_some()
            && (predicates.time_min_inclusive_ns.is_some()
                || predicates.time_max_exclusive_ns.is_some());
        let (target_slot, hash_pruned) = match (self.scheme.hash_level(), &predicates.hash_eq) {
            (Some(_), Some(bytes)) => (Some(hash_key_to_slot(bytes)), true),
            _ => (None, false),
        };
        let has_predicate = list_pruned || time_pruned || hash_pruned;

        let empty_time_window = matches!(
            (predicates.time_min_inclusive_ns, predicates.time_max_exclusive_ns),
            (Some(lo), Some(hi)) if lo >= hi
        );
        let mut targets = Vec::new();
        let mut touched = BTreeSet::new();
        if !empty_time_window {
            for entry in self.partitions.values() {
                if !entry_matches_predicates(entry, allowed_groups.as_ref(), predicates) {
                    continue;
                }
                for b in &entry.ranges {
                    if target_slot.is_some_and(|s| !(b.slot_start..b.slot_end).contains(&s)) {
                        continue;
                    }
                    touched.insert(entry.logical_partition_id.clone());
                    targets.push(PrunedRangeTarget {
                        logical_partition_id: entry.logical_partition_id.clone(),
                        range_id: b.range_id,
                        owner_id: b.owner_id.clone(),
                        epoch: b.epoch,
                        slot_start: b.slot_start,
                        slot_end: b.slot_end,
                    });
                }
            }
        }

        let pruned_logical_partitions = total_logical_partitions.saturating_sub(touched.len());
        let pruned_ranges = total_ranges.saturating_sub(targets.len());
        Ok(PrunedPartitionPlan {
            requires_scatter: targets.len() > 1 && !has_predicate,
            targets,
            touched_logical_partitions: touched,
            total_logical_partitions,
            total_ranges,
            pruned_logical_partitions,
            pruned_ranges,
        })
    }
}

/// Verify two collections (e.g. `orders` and `payments`) share compatible
/// partition structure, slot boundaries, and identical owner placement per range.
pub fn verify_colocation_compatible(
    left: &CompositePartitionScheme,
    right: &CompositePartitionScheme,
    left_ranges: &[PhysicalRangeBinding],
    right_ranges: &[PhysicalRangeBinding],
) -> Result<(), ColocationMismatch> {
    if left.levels.len() != right.levels.len() {
        return Err(ColocationMismatch::SchemeMismatch {
            level_index: 0,
            reason: format!(
                "level count {} != {}",
                left.levels.len(),
                right.levels.len()
            ),
        });
    }
    for (level_index, (l, r)) in left.levels.iter().zip(right.levels.iter()).enumerate() {
        let mismatch = match (l, r) {
            (
                PartitionLevel::List {
                    groups: lg,
                    allow_default: ld,
                    ..
                },
                PartitionLevel::List {
                    groups: rg,
                    allow_default: rd,
                    ..
                },
            ) => (lg != rg || ld != rd).then(|| "list groups differ".to_owned()),
            (
                PartitionLevel::TimeRange { window_ns: lw, .. },
                PartitionLevel::TimeRange { window_ns: rw, .. },
            ) => (lw != rw).then(|| format!("window_ns {lw} != {rw}")),
            (
                PartitionLevel::Hash {
                    bucket_count: lb, ..
                },
                PartitionLevel::Hash {
                    bucket_count: rb, ..
                },
            ) => (lb != rb).then(|| format!("bucket_count {lb} != {rb}")),
            _ => Some(format!("{} != {}", l.kind_label(), r.kind_label())),
        };
        if let Some(reason) = mismatch {
            return Err(ColocationMismatch::SchemeMismatch {
                level_index,
                reason,
            });
        }
    }
    verify_bindings_colocation(left_ranges, right_ranges)
}

#[derive(Default)]
struct WriteCoordinates {
    list_group: Option<String>,
    window_start_ns: Option<i64>,
    hash_slot: Option<u16>,
    hash_bucket: Option<u16>,
    late_arrival: Option<LateArrivalDisposition>,
}

fn extract_write_coordinates(
    scheme: &CompositePartitionScheme,
    key_values: &BTreeMap<String, PartitionKeyValue>,
    now_ns: i64,
) -> Result<WriteCoordinates, PartitionRouteError> {
    let mut coords = WriteCoordinates::default();
    for level in scheme.levels() {
        let col = level.column();
        let bad_key = |reason: &str| PartitionRouteError::InvalidKey {
            column: col.to_owned(),
            reason: reason.to_owned(),
        };
        let val = key_values
            .get(col)
            .ok_or_else(|| bad_key("missing partition key"))?;
        match level {
            PartitionLevel::List {
                groups,
                allow_default,
                ..
            } => {
                let PartitionKeyValue::Text(raw) = val else {
                    return Err(bad_key("expected text"));
                };
                coords.list_group =
                    Some(find_list_group(raw, groups, *allow_default).ok_or_else(|| {
                        PartitionRouteError::UnmappedListValue {
                            column: col.to_owned(),
                            value: raw.clone(),
                        }
                    })?);
            }
            PartitionLevel::TimeRange {
                window_ns,
                retention_cutoff_ns,
                ..
            } => {
                let PartitionKeyValue::TimestampNs(obs) = val else {
                    return Err(bad_key("expected timestamp_ns"));
                };
                let disp = classify_time_window(*obs, now_ns, *window_ns, *retention_cutoff_ns)?;
                match disp {
                    LateArrivalDisposition::RejectedPastRetention {
                        observed_at_ns,
                        cutoff_ns,
                    } => {
                        return Err(PartitionRouteError::RejectedPastRetention {
                            observed_at_ns,
                            cutoff_ns,
                        });
                    }
                    LateArrivalDisposition::CurrentWindow {
                        window_start_ns, ..
                    }
                    | LateArrivalDisposition::HistoricalWindow {
                        window_start_ns, ..
                    } => {
                        coords.window_start_ns = Some(window_start_ns);
                        coords.late_arrival = Some(disp);
                    }
                }
            }
            PartitionLevel::Hash { bucket_count, .. } => {
                let slot = match val {
                    PartitionKeyValue::Bytes(b) => hash_key_to_slot(b),
                    PartitionKeyValue::Text(t) => hash_key_to_slot(t.as_bytes()),
                    PartitionKeyValue::TimestampNs(ts) => hash_key_to_slot(&ts.to_be_bytes()),
                };
                coords.hash_slot = Some(slot);
                coords.hash_bucket = Some(hash_slot_to_bucket(slot, *bucket_count)?);
            }
        }
    }
    Ok(coords)
}

fn verify_bindings_colocation(
    left_ranges: &[PhysicalRangeBinding],
    right_ranges: &[PhysicalRangeBinding],
) -> Result<(), ColocationMismatch> {
    let sort_and_check = |ranges: &[PhysicalRangeBinding], side: &'static str| {
        let mut sorted = ranges.to_vec();
        sorted.sort_by_key(|b| (b.slot_start, b.slot_end));
        validate_contiguous_range_tiling(&sorted)
            .map(|()| sorted)
            .map_err(|e| ColocationMismatch::InvalidRangeTiling {
                side,
                reason: e.to_string(),
            })
    };
    let left_sorted = sort_and_check(left_ranges, "left")?;
    let right_sorted = sort_and_check(right_ranges, "right")?;
    if left_sorted.len() != right_sorted.len() {
        return Err(ColocationMismatch::RangeCountMismatch {
            left_count: left_sorted.len(),
            right_count: right_sorted.len(),
        });
    }
    for (range_index, (l, r)) in left_sorted.iter().zip(right_sorted.iter()).enumerate() {
        if (l.slot_start, l.slot_end) != (r.slot_start, r.slot_end) {
            return Err(ColocationMismatch::SlotBoundaryMismatch {
                range_index,
                left: (l.slot_start, l.slot_end),
                right: (r.slot_start, r.slot_end),
            });
        }
        if l.owner_id != r.owner_id {
            return Err(ColocationMismatch::OwnerMismatch {
                slot_span: (l.slot_start, l.slot_end),
                left_owner: l.owner_id.clone(),
                right_owner: r.owner_id.clone(),
            });
        }
    }
    Ok(())
}

fn validate_partition_level(level: &PartitionLevel) -> Result<(), PartitionSchemeError> {
    let cfg_err = PartitionSchemeError::InvalidLevelConfig;
    match level {
        PartitionLevel::List {
            column,
            groups,
            allow_default,
        } => {
            if groups.is_empty() && !allow_default {
                return Err(cfg_err(format!(
                    "list {column:?} needs >= 1 group or allow_default"
                )));
            }
            let mut seen: BTreeMap<&str, &str> = BTreeMap::new();
            for (group, values) in groups {
                if group.trim().is_empty() || group == DEFAULT_LIST_GROUP {
                    return Err(cfg_err(format!("list {column:?} invalid group {group:?}")));
                }
                for value in values {
                    if let Some(prev) = seen.insert(value.as_str(), group.as_str()) {
                        return Err(cfg_err(format!(
                            "list {column:?} value {value:?} in {prev:?} and {group:?}"
                        )));
                    }
                }
            }
            Ok(())
        }
        PartitionLevel::TimeRange {
            column, window_ns, ..
        } if *window_ns <= 0 => Err(cfg_err(format!(
            "time range {column:?} window_ns must be > 0, got {window_ns}"
        ))),
        PartitionLevel::Hash {
            column,
            bucket_count,
        } if *bucket_count == 0 || *bucket_count > PRODUCTION_HASH_SLOT_COUNT => Err(cfg_err(
            format!("hash {column:?} bucket_count {bucket_count} out of range"),
        )),
        _ => Ok(()),
    }
}

fn align_time_window(ts: i64, window_ns: i64) -> Result<(i64, i64), PartitionRouteError> {
    let overflow = PartitionRouteError::TimestampOverflow {
        observed_at_ns: ts,
        window_ns,
    };
    let start = ts
        .div_euclid(window_ns)
        .checked_mul(window_ns)
        .ok_or_else(|| overflow.clone())?;
    let end = start.checked_add(window_ns).ok_or(overflow)?;
    Ok((start, end))
}

fn validate_prefix_against_scheme(
    scheme: &CompositePartitionScheme,
    prefix: &CompositeKeyPrefix,
) -> Result<(), PartitionRouteError> {
    let bad = PartitionRouteError::InvalidPartition;
    match (scheme.list_level(), prefix.list_group.as_deref()) {
        (Some((_, groups, allow_default)), Some(g))
            if groups.contains_key(g) || (allow_default && g == DEFAULT_LIST_GROUP) => {}
        (Some(_), Some(g)) => return Err(bad(format!("unknown list group {g:?}"))),
        (Some(_), None) => return Err(bad("LIST scheme requires list_group".to_owned())),
        (None, Some(g)) => return Err(bad(format!("unexpected list_group {g:?}"))),
        (None, None) => {}
    }
    match (
        scheme.time_range_level(),
        prefix.window_start_ns,
        prefix.window_end_ns,
    ) {
        (Some((_, win_ns, _)), Some(lo), Some(hi)) => {
            if align_time_window(lo, win_ns)? != (lo, hi) {
                return Err(bad(format!("window [{lo}, {hi}) unaligned to {win_ns}")));
            }
        }
        (Some(_), _, _) => return Err(bad("TimeRange scheme requires window bounds".to_owned())),
        (None, Some(_), _) | (None, _, Some(_)) => {
            return Err(bad(
                "unexpected time bounds without TimeRange level".to_owned()
            ));
        }
        (None, None, None) => {}
    }
    Ok(())
}

fn validate_contiguous_range_tiling(
    sorted_ranges: &[PhysicalRangeBinding],
) -> Result<(), PartitionRouteError> {
    let bad = PartitionRouteError::InvalidRangeBindings;
    if sorted_ranges.is_empty() {
        return Err(bad("partition requires >= 1 physical range".to_owned()));
    }
    let mut expected_start: u16 = 0;
    let mut seen_ids = BTreeSet::new();
    for b in sorted_ranges {
        if b.owner_id.trim().is_empty() {
            return Err(bad(format!("range {} has empty owner_id", b.range_id)));
        }
        if !seen_ids.insert(b.range_id) {
            return Err(bad(format!("duplicate range_id {}", b.range_id)));
        }
        if b.slot_start >= b.slot_end || b.slot_end > PRODUCTION_HASH_SLOT_COUNT {
            return Err(bad(format!(
                "range {} invalid span [{}, {})",
                b.range_id, b.slot_start, b.slot_end
            )));
        }
        if b.slot_start != expected_start {
            return Err(bad(format!(
                "expected slot_start {expected_start}, got {} on {}",
                b.slot_start, b.range_id
            )));
        }
        expected_start = b.slot_end;
    }
    if expected_start != PRODUCTION_HASH_SLOT_COUNT {
        return Err(bad(format!(
            "tiling ends at {expected_start}, expected {PRODUCTION_HASH_SLOT_COUNT}"
        )));
    }
    Ok(())
}

fn find_list_group(
    value: &str,
    groups: &BTreeMap<String, Vec<String>>,
    allow_default: bool,
) -> Option<String> {
    groups
        .iter()
        .find(|(_, members)| members.iter().any(|c| c == value))
        .map(|(name, _)| name.clone())
        .or_else(|| allow_default.then(|| DEFAULT_LIST_GROUP.to_owned()))
}

fn resolve_query_list_groups(
    scheme: &CompositePartitionScheme,
    predicates: &PartitionPredicates,
) -> (Option<BTreeSet<String>>, bool) {
    let (Some((_, groups, allow_default)), Some(values)) =
        (scheme.list_level(), predicates.list_in.as_ref())
    else {
        return (None, false);
    };
    let matched = values
        .iter()
        .filter_map(|raw| find_list_group(raw, groups, allow_default))
        .collect();
    (Some(matched), true)
}

fn entry_matches_predicates(
    entry: &PartitionEntry,
    allowed_groups: Option<&BTreeSet<String>>,
    predicates: &PartitionPredicates,
) -> bool {
    if let Some(allowed) = allowed_groups {
        if !entry
            .prefix
            .list_group
            .as_ref()
            .is_some_and(|g| allowed.contains(g))
        {
            return false;
        }
    }
    let (Some(lo), Some(hi)) = (entry.prefix.window_start_ns, entry.prefix.window_end_ns) else {
        return true;
    };
    predicates.time_min_inclusive_ns.is_none_or(|m| hi > m)
        && predicates.time_max_exclusive_ns.is_none_or(|m| lo < m)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::placement_policy::{
        resolve_effective_policy, DurabilityFloor, PlacementPolicyLayer,
    };
    use crate::cluster::range_trace::{QueryRangeTrace, RangeTouch, RangeTouchKind};
    use reddb_wire::routing::HASH_SLOT_GOLDEN_VECTORS;

    const HOUR_NS: i64 = 3_600_000_000_000;

    #[derive(Debug, Clone, PartialEq, Eq)]
    struct MetricRow {
        source_region: String,
        observed_at: i64,
        resource_id: String,
        value: i64,
    }

    fn region_groups() -> BTreeMap<String, Vec<String>> {
        BTreeMap::from([
            (
                "eu".to_owned(),
                vec!["eu-west-1".to_owned(), "eu-central-1".to_owned()],
            ),
            (
                "us".to_owned(),
                vec!["us-east-1".to_owned(), "us-west-2".to_owned()],
            ),
        ])
    }

    fn region_policy(region: &str) -> EffectivePlacementPolicy {
        resolve_effective_policy(
            &PlacementPolicyLayer {
                owner_regions: Some(BTreeSet::from([region.to_owned()])),
                replica_regions: Some(BTreeSet::from([region.to_owned()])),
                min_durability: Some(DurabilityFloor::RegionalQuorum),
                min_replicas: Some(3),
                ..PlacementPolicyLayer::default()
            },
            None,
            None,
        )
        .expect("invariant: test policy resolves")
    }

    fn row_keys(region: &str, ts: i64, resource: &str) -> BTreeMap<String, PartitionKeyValue> {
        BTreeMap::from([
            (
                "source_region".to_owned(),
                PartitionKeyValue::Text(region.to_owned()),
            ),
            ("observed_at".to_owned(), PartitionKeyValue::TimestampNs(ts)),
            (
                "resource_id".to_owned(),
                PartitionKeyValue::Text(resource.to_owned()),
            ),
        ])
    }

    fn pred(
        list: Option<&[&str]>,
        lo: Option<i64>,
        hi: Option<i64>,
        hash: Option<&[u8]>,
    ) -> PartitionPredicates {
        PartitionPredicates {
            list_in: list.map(|v| v.iter().map(|s| (*s).to_owned()).collect()),
            time_min_inclusive_ns: lo,
            time_max_exclusive_ns: hi,
            hash_eq: hash.map(ToOwned::to_owned),
        }
    }

    fn build_metrics_catalog(retention_cutoff_ns: Option<i64>) -> PartitionCatalog {
        let scheme = CompositePartitionScheme::new(vec![
            PartitionLevel::List {
                column: "source_region".to_owned(),
                groups: region_groups(),
                allow_default: false,
            },
            PartitionLevel::TimeRange {
                column: "observed_at".to_owned(),
                window_ns: HOUR_NS,
                retention_cutoff_ns,
            },
            PartitionLevel::Hash {
                column: "resource_id".to_owned(),
                bucket_count: 4,
            },
        ])
        .expect("invariant: valid ADR 0089 scheme");
        let mut catalog = PartitionCatalog::new(scheme);
        let mut next_id = 1_000u64;
        for (group, reg, owners) in [
            ("eu", "eu-west-1", ["eu-1".to_owned(), "eu-2".to_owned()]),
            ("us", "us-east-1", ["us-1".to_owned(), "us-2".to_owned()]),
        ] {
            for hour in 0..3i64 {
                let pid = LogicalPartitionId::new(format!("{group}:h{hour}")).expect("pid");
                let bindings = uniform_slot_bindings(4, next_id, &owners, 5).expect("bindings");
                next_id += 4;
                let prefix = CompositeKeyPrefix {
                    list_group: Some(group.to_owned()),
                    window_start_ns: Some(hour * HOUR_NS),
                    window_end_ns: Some((hour + 1) * HOUR_NS),
                    hash_slot: None,
                };
                catalog
                    .register_partition(pid, prefix, region_policy(reg), bindings)
                    .expect("reg");
            }
        }
        catalog
    }

    fn run_pruned_query(
        plan: &PrunedPartitionPlan,
        shards: &BTreeMap<u64, BTreeMap<String, MetricRow>>,
        oracle: &BTreeMap<String, MetricRow>,
        filter: impl Fn(&MetricRow) -> bool,
    ) -> (BTreeMap<String, MetricRow>, QueryRangeTrace) {
        let mut got = BTreeMap::new();
        let mut trace = QueryRangeTrace::new();
        let kind = if plan.requires_scatter {
            RangeTouchKind::ScatterRead
        } else {
            RangeTouchKind::PrunedScan
        };
        for t in &plan.targets {
            trace.record(RangeTouch {
                collection: "metrics".to_owned(),
                logical_partition_id: Some(t.logical_partition_id.as_str().to_owned()),
                range_id: t.range_id,
                owner_id: t.owner_id.clone(),
                ownership_epoch: t.epoch,
                kind,
            });
            if let Some(shard) = shards.get(&t.range_id) {
                for (k, row) in shard {
                    if filter(row) {
                        got.insert(k.clone(), row.clone());
                    }
                }
            }
        }
        let expected: BTreeMap<_, _> = oracle
            .iter()
            .filter(|(_, r)| filter(r))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        assert_eq!(got, expected);
        (got, trace)
    }

    #[test]
    fn scheme_validation_enforces_levels_ordering_and_bounds() {
        let list = |c: &str| PartitionLevel::List {
            column: c.to_owned(),
            groups: region_groups(),
            allow_default: false,
        };
        let range = |c: &str, w: i64| PartitionLevel::TimeRange {
            column: c.to_owned(),
            window_ns: w,
            retention_cutoff_ns: None,
        };
        let hash = |c: &str, n: u16| PartitionLevel::Hash {
            column: c.to_owned(),
            bucket_count: n,
        };

        assert_eq!(
            CompositePartitionScheme::new(Vec::new()),
            Err(PartitionSchemeError::InvalidLevelCount(0))
        );
        assert!(CompositePartitionScheme::new(vec![list("r")]).is_ok());
        assert!(CompositePartitionScheme::new(vec![range("ts", HOUR_NS)]).is_ok());
        assert!(CompositePartitionScheme::new(vec![hash("id", 16)]).is_ok());
        assert_eq!(
            CompositePartitionScheme::new(vec![hash("id", 4), list("r")]),
            Err(PartitionSchemeError::HashMustBeLast(0))
        );
        assert_eq!(
            CompositePartitionScheme::new(vec![list("k"), hash("k", 4)]),
            Err(PartitionSchemeError::DuplicateColumn("k".to_owned()))
        );
        assert!(CompositePartitionScheme::new(vec![range("ts", 0)]).is_err());
        assert!(CompositePartitionScheme::new(vec![hash("id", 0)]).is_err());
        assert!(
            CompositePartitionScheme::new(vec![hash("id", PRODUCTION_HASH_SLOT_COUNT + 1)])
                .is_err()
        );
        let dup = BTreeMap::from([
            ("g1".to_owned(), vec!["eu-west-1".to_owned()]),
            ("g2".to_owned(), vec!["eu-west-1".to_owned()]),
        ]);
        assert!(CompositePartitionScheme::new(vec![PartitionLevel::List {
            column: "r".to_owned(),
            groups: dup,
            allow_default: false,
        }])
        .is_err());
    }

    #[test]
    fn canonical_blake3_hash_slot_matches_wire_golden_vectors_and_bucket_tiling() {
        for &(key, expected_slot) in HASH_SLOT_GOLDEN_VECTORS {
            assert_eq!(hash_key_to_slot(key), expected_slot);
        }
        for bucket_count in [1u16, 3, 4, 7, 16, 64] {
            let mut covered = 0u16;
            for bucket in 0..bucket_count {
                let (lo, hi) = hash_bucket_slot_span(bucket, bucket_count).expect("span");
                assert_eq!(lo, covered);
                assert_eq!(hash_slot_to_bucket(lo, bucket_count).expect("lo"), bucket);
                assert_eq!(
                    hash_slot_to_bucket(hi - 1, bucket_count).expect("hi"),
                    bucket
                );
                covered = hi;
            }
            assert_eq!(covered, PRODUCTION_HASH_SLOT_COUNT);
        }
    }

    #[test]
    fn prefix_encoding_preserves_order_and_integrates_with_range_bounds() {
        let enc = encode_partition_key_prefix;
        let keys = [
            enc(Some("eu"), Some(-HOUR_NS), Some(0)),
            enc(Some("eu"), Some(-1), Some(0)),
            enc(Some("eu"), Some(0), Some(0)),
            enc(Some("eu"), Some(0), Some(255)),
            enc(Some("eu"), Some(0), Some(256)),
            enc(Some("eu"), Some(0), Some(16_383)),
            enc(Some("eu"), Some(HOUR_NS), Some(0)),
            enc(Some("eu-extended"), Some(-HOUR_NS), Some(0)),
            enc(Some("us"), Some(-HOUR_NS), Some(0)),
        ];
        for pair in keys.windows(2) {
            assert!(pair[0] < pair[1], "expected {:?} < {:?}", pair[0], pair[1]);
        }
        let prefix = CompositeKeyPrefix {
            list_group: Some("eu".to_owned()),
            window_start_ns: Some(0),
            window_end_ns: Some(HOUR_NS),
            hash_slot: None,
        };
        let bindings = uniform_slot_bindings(4, 100, &["eu-1".to_owned()], 1).expect("bindings");
        let bounds: Vec<RangeBounds> = bindings
            .iter()
            .map(|b| range_bounds_for_binding(&prefix, b).expect("bounds"))
            .collect();
        for i in 0..bounds.len() {
            for j in (i + 1)..bounds.len() {
                assert!(!bounds[i].overlaps(&bounds[j]));
            }
        }
        assert!(bounds[0].contains(&enc(Some("eu"), Some(0), Some(4_095))));
        assert!(!bounds[0].contains(&enc(Some("eu"), Some(0), Some(4_096))));
        assert!(bounds[1].contains(&enc(Some("eu"), Some(0), Some(4_096))));
    }

    #[test]
    fn late_arrival_negative_epoch_boundaries_and_retention_cutoff() {
        let now = 2 * HOUR_NS + 123;
        let cur = |lo, hi| LateArrivalDisposition::CurrentWindow {
            window_start_ns: lo,
            window_end_ns: hi,
        };
        let hist = |lo, hi| LateArrivalDisposition::HistoricalWindow {
            window_start_ns: lo,
            window_end_ns: hi,
        };
        let rej = |obs, cut| LateArrivalDisposition::RejectedPastRetention {
            observed_at_ns: obs,
            cutoff_ns: cut,
        };
        for (obs, now_ns, cutoff, expected) in [
            (2 * HOUR_NS, now, Some(0), cur(2 * HOUR_NS, 3 * HOUR_NS)),
            (2 * HOUR_NS - 1, now, Some(0), hist(HOUR_NS, 2 * HOUR_NS)),
            (0, now, Some(0), hist(0, HOUR_NS)),
            (-1, now, Some(0), rej(-1, 0)),
            (-1, 0, None, hist(-HOUR_NS, 0)),
            (-HOUR_NS, 0, None, hist(-HOUR_NS, 0)),
            (-HOUR_NS - 1, 0, None, hist(-2 * HOUR_NS, -HOUR_NS)),
        ] {
            assert_eq!(
                classify_time_window(obs, now_ns, HOUR_NS, cutoff),
                Ok(expected)
            );
        }
    }

    #[test]
    fn composite_list_range_hash_routing_and_pruning_match_unpartitioned_oracle() {
        let catalog = build_metrics_catalog(Some(0));
        let now_ns = 2 * HOUR_NS + 500;
        let mut oracle: BTreeMap<String, MetricRow> = BTreeMap::new();
        let mut shards: BTreeMap<u64, BTreeMap<String, MetricRow>> = BTreeMap::new();

        for (key, region, ts, resource, value) in [
            ("k1", "eu-west-1", 0, "res-alpha", 10),
            ("k2", "eu-central-1", HOUR_NS - 1, "res-beta", 20),
            ("k3", "eu-west-1", HOUR_NS, "res-alpha", 30),
            ("k4", "eu-west-1", 2 * HOUR_NS - 1, "res-gamma", 40),
            ("k5", "eu-west-1", 2 * HOUR_NS, "res-alpha", 50),
            ("k6", "us-east-1", 0, "res-alpha", 60),
            ("k7", "us-west-2", HOUR_NS + 42, "res-delta", 70),
            ("k8", "us-east-1", 2 * HOUR_NS + 99, "res-alpha", 80),
            ("k1", "eu-west-1", 0, "res-alpha", 110),
        ] {
            let routed = catalog
                .route_point_write(&row_keys(region, ts, resource), now_ns)
                .expect("write routes");
            let is_hist = matches!(
                routed.late_arrival,
                Some(LateArrivalDisposition::HistoricalWindow { .. })
            );
            assert_eq!(is_hist, ts < 2 * HOUR_NS);
            let row = MetricRow {
                source_region: region.to_owned(),
                observed_at: ts,
                resource_id: resource.to_owned(),
                value,
            };
            oracle.insert(key.to_owned(), row.clone());
            shards
                .entry(routed.range_id)
                .or_default()
                .insert(key.to_owned(), row);
        }
        assert_eq!(
            catalog.route_point_write(&row_keys("eu-west-1", -1, "res-alpha"), now_ns),
            Err(PartitionRouteError::RejectedPastRetention {
                observed_at_ns: -1,
                cutoff_ns: 0,
            })
        );

        let p_h1 = catalog
            .prune_for_query(&pred(
                Some(&["eu-west-1"]),
                Some(HOUR_NS),
                Some(2 * HOUR_NS),
                None,
            ))
            .expect("h1 prune");
        assert!(!p_h1.requires_scatter);
        let (_, tr_h1) = run_pruned_query(&p_h1, &shards, &oracle, |r| {
            r.source_region == "eu-west-1" && (HOUR_NS..(2 * HOUR_NS)).contains(&r.observed_at)
        });
        assert!(tr_h1.touches_exact_ranges(&[1_004, 1_005, 1_006, 1_007]));

        let p_alpha = catalog
            .prune_for_query(&pred(
                Some(&["eu-west-1"]),
                Some(0),
                Some(3 * HOUR_NS),
                Some(b"res-alpha"),
            ))
            .expect("alpha prune");
        assert!(!p_alpha.requires_scatter && p_alpha.targets.len() == 3);
        let (got_alpha, _) = run_pruned_query(&p_alpha, &shards, &oracle, |r| {
            r.source_region == "eu-west-1" && r.resource_id == "res-alpha"
        });
        assert_eq!(got_alpha["k1"].value, 110);

        let p_pt = catalog
            .prune_for_query(&pred(
                Some(&["eu-west-1"]),
                Some(2 * HOUR_NS),
                Some(2 * HOUR_NS + 1),
                Some(b"res-alpha"),
            ))
            .expect("point prune");
        assert_eq!(p_pt.targets.len(), 1);
        assert!(!p_pt.requires_scatter);

        let p_scatter = catalog
            .prune_for_query(&pred(None, None, None, None))
            .expect("scatter");
        assert!(p_scatter.requires_scatter && p_scatter.targets.len() == 24);
        let (_, tr_scatter) = run_pruned_query(&p_scatter, &shards, &oracle, |r| r.value >= 50);
        assert!(tr_scatter.has_scatter());
    }

    #[test]
    fn colocation_verification_accepts_matching_orders_and_payments_and_rejects_drift() {
        let make = |col: &str, buckets: u16| {
            CompositePartitionScheme::new(vec![
                PartitionLevel::List {
                    column: col.to_owned(),
                    groups: region_groups(),
                    allow_default: false,
                },
                PartitionLevel::Hash {
                    column: "tenant_id".to_owned(),
                    bucket_count: buckets,
                },
            ])
            .expect("scheme")
        };
        let (orders, payments) = (make("order_region", 4), make("payment_region", 4));
        let owners = ["n1".to_owned(), "n2".to_owned()];
        let o_ranges = uniform_slot_bindings(4, 100, &owners, 3).expect("orders");
        let p_ranges = uniform_slot_bindings(4, 500, &owners, 9).expect("payments");

        assert_eq!(
            verify_colocation_compatible(&orders, &payments, &o_ranges, &p_ranges),
            Ok(())
        );
        assert!(matches!(
            verify_colocation_compatible(&orders, &make("p", 8), &o_ranges, &p_ranges),
            Err(ColocationMismatch::SchemeMismatch { level_index: 1, .. })
        ));

        let mut shifted_bounds = p_ranges.clone();
        shifted_bounds[0].slot_end = 4_000;
        shifted_bounds[1].slot_start = 4_000;
        assert_eq!(
            verify_colocation_compatible(&orders, &payments, &o_ranges, &shifted_bounds),
            Err(ColocationMismatch::SlotBoundaryMismatch {
                range_index: 0,
                left: (0, 4_096),
                right: (0, 4_000),
            })
        );

        let mut shifted_owner = p_ranges.clone();
        shifted_owner[2].owner_id = "n3".to_owned();
        assert_eq!(
            verify_colocation_compatible(&orders, &payments, &o_ranges, &shifted_owner),
            Err(ColocationMismatch::OwnerMismatch {
                slot_span: (8_192, 12_288),
                left_owner: "n1".to_owned(),
                right_owner: "n3".to_owned(),
            })
        );
    }
}
