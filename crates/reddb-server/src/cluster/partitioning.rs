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
use super::range_trace::{QueryRangeTrace, RangeTouch, RangeTouchKind};
use super::slot::PRODUCTION_HASH_SLOT_COUNT;

/// Canonical group name for unmapped `LIST` values when `allow_default` is true.
pub const DEFAULT_LIST_GROUP: &str = "__default__";

/// Wire envelope prefix for `LEG_CUT_V2` pruned/ordered scatter leg cuts (ADR 0089 Step 3).
pub const LEG_CUT_V2_PREFIX: &str = "__reddb_leg_cut_v2:";

/// Wire version number for [`LegCutV2`].
pub const LEG_CUT_V2_VERSION: u8 = 2;

/// Maximum recursion depth for untrusted [`ScatterPredicate`] trees (STYLE.md §7).
pub const SCATTER_PREDICATE_MAX_DEPTH: usize = 64;

const MAX_PARTITION_LEVELS: usize = 3;
const NULL_PARTITION_TAG: u8 = 0x00;
const NON_NULL_RANGE_TAG: u8 = 0x01;
const NON_NULL_RANGE_END_TAG: u8 = 0x02;

const _: () = assert!(HASH_SLOT_COUNT == PRODUCTION_HASH_SLOT_COUNT);
const _: () = assert!(PRODUCTION_HASH_SLOT_COUNT == 16_384);
const _: () = assert!(MAX_PARTITION_LEVELS == 3);
const _: () = assert!(LEG_CUT_V2_VERSION == 2);
const _: () = assert!(SCATTER_PREDICATE_MAX_DEPTH == 64);
const _: () = assert!(NULL_PARTITION_TAG < NON_NULL_RANGE_TAG);
const _: () = assert!(NON_NULL_RANGE_TAG < NON_NULL_RANGE_END_TAG);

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

/// Per-collection partitioning specification (`HASH` BLAKE3, `RANGE`, `LIST`, or
/// multi-level `Composite`) managed by [`PartitionCatalog`] (ADR 0089 Step 3).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PartitionSpec {
    Hash {
        column: String,
        bucket_count: u16,
    },
    Range {
        column: String,
        window_ns: Option<i64>,
        retention_cutoff_ns: Option<i64>,
        #[serde(default)]
        has_null_partition: bool,
    },
    List {
        column: String,
        groups: BTreeMap<String, Vec<String>>,
        allow_default: bool,
        #[serde(default)]
        has_null_partition: bool,
    },
    Composite {
        scheme: CompositePartitionScheme,
        #[serde(default)]
        null_partition_columns: BTreeSet<String>,
    },
}

impl PartitionSpec {
    pub fn from_composite(scheme: CompositePartitionScheme) -> Self {
        Self::Composite {
            scheme,
            null_partition_columns: BTreeSet::new(),
        }
    }

    pub fn validate(&self) -> Result<(), PartitionSchemeError> {
        match self {
            Self::Hash {
                column,
                bucket_count,
            } => {
                if column.trim().is_empty() {
                    return Err(PartitionSchemeError::InvalidLevelConfig(
                        "hash column must not be empty".to_owned(),
                    ));
                }
                validate_partition_level(&PartitionLevel::Hash {
                    column: column.clone(),
                    bucket_count: *bucket_count,
                })
            }
            Self::Range {
                column, window_ns, ..
            } => {
                if column.trim().is_empty() {
                    return Err(PartitionSchemeError::InvalidLevelConfig(
                        "range column must not be empty".to_owned(),
                    ));
                }
                if let Some(w) = window_ns {
                    if *w <= 0 {
                        return Err(PartitionSchemeError::InvalidLevelConfig(format!(
                            "range {column:?} window_ns must be > 0, got {w}"
                        )));
                    }
                }
                Ok(())
            }
            Self::List {
                column,
                groups,
                allow_default,
                ..
            } => {
                if column.trim().is_empty() {
                    return Err(PartitionSchemeError::InvalidLevelConfig(
                        "list column must not be empty".to_owned(),
                    ));
                }
                validate_partition_level(&PartitionLevel::List {
                    column: column.clone(),
                    groups: groups.clone(),
                    allow_default: *allow_default,
                })
            }
            Self::Composite { scheme, .. } => {
                CompositePartitionScheme::new(scheme.levels().to_vec()).map(|_| ())
            }
        }
    }

    pub fn has_null_partition_for(&self, column: &str) -> bool {
        match self {
            Self::Hash { .. } => false,
            Self::Range {
                column: c,
                has_null_partition,
                ..
            }
            | Self::List {
                column: c,
                has_null_partition,
                ..
            } => *has_null_partition && c == column,
            Self::Composite {
                null_partition_columns,
                ..
            } => null_partition_columns.contains(column),
        }
    }

    pub fn partition_columns(&self) -> Vec<&str> {
        match self {
            Self::Hash { column, .. } | Self::Range { column, .. } | Self::List { column, .. } => {
                vec![column.as_str()]
            }
            Self::Composite { scheme, .. } => {
                scheme.levels().iter().map(PartitionLevel::column).collect()
            }
        }
    }
}

/// Physical range mapping bound to one collection inside [`PartitionCatalog`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionRangeMapping {
    pub range_id: u64,
    pub logical_partition_id: Option<LogicalPartitionId>,
    pub owner_id: String,
    pub epoch: u64,
    pub range_bounds: RangeBounds,
    pub slot_span: Option<(u16, u16)>,
    pub list_group: Option<String>,
    pub int_range: Option<(Option<i64>, Option<i64>)>,
    pub text_range: Option<(Option<String>, Option<String>)>,
    #[serde(default)]
    pub is_null_partition: bool,
}

impl PartitionRangeMapping {
    /// Construct a `HASH` range mapping from a [`PhysicalRangeBinding`].
    pub fn for_hash_binding(binding: &PhysicalRangeBinding) -> Result<Self, PartitionRouteError> {
        if binding.owner_id.trim().is_empty() || binding.epoch == 0 {
            return Err(PartitionRouteError::InvalidRangeBindings(format!(
                "range {} requires non-empty owner_id and epoch > 0",
                binding.range_id
            )));
        }
        if binding.slot_start >= binding.slot_end || binding.slot_end > PRODUCTION_HASH_SLOT_COUNT {
            return Err(PartitionRouteError::InvalidRangeBindings(format!(
                "range {} invalid slot span [{}, {})",
                binding.range_id, binding.slot_start, binding.slot_end
            )));
        }
        let lower = if binding.slot_start == 0 {
            RangeBound::Min
        } else {
            RangeBound::key(binding.slot_start.to_be_bytes())
        };
        let upper = if binding.slot_end == PRODUCTION_HASH_SLOT_COUNT {
            RangeBound::Max
        } else {
            RangeBound::key(binding.slot_end.to_be_bytes())
        };
        let range_bounds = RangeBounds::new(lower, upper).map_err(|_| {
            PartitionRouteError::InvalidRangeBindings(format!(
                "range {} invalid hash bounds",
                binding.range_id
            ))
        })?;
        Ok(Self {
            range_id: binding.range_id,
            logical_partition_id: None,
            owner_id: binding.owner_id.clone(),
            epoch: binding.epoch,
            range_bounds,
            slot_span: Some((binding.slot_start, binding.slot_end)),
            list_group: None,
            int_range: None,
            text_range: None,
            is_null_partition: false,
        })
    }

    /// Construct an ordered integer/timestamp `RANGE` mapping over
    /// `[lower_inclusive, upper_exclusive)`.
    pub fn for_int_range(
        range_id: u64,
        logical_partition_id: Option<LogicalPartitionId>,
        owner_id: impl Into<String>,
        epoch: u64,
        lower_inclusive: Option<i64>,
        upper_exclusive: Option<i64>,
    ) -> Result<Self, PartitionRouteError> {
        let owner_id = validate_mapping_owner(range_id, owner_id.into(), epoch)?;
        if let (Some(lo), Some(hi)) = (lower_inclusive, upper_exclusive) {
            if lo >= hi {
                return Err(PartitionRouteError::InvalidRangeBindings(format!(
                    "range {range_id} inverted int bounds [{lo}, {hi})"
                )));
            }
        }
        let lower = match lower_inclusive {
            Some(v) => RangeBound::key(tagged_ordered_i64(v)),
            None => RangeBound::key([NON_NULL_RANGE_TAG]),
        };
        let upper = match upper_exclusive {
            Some(v) => RangeBound::key(tagged_ordered_i64(v)),
            None => RangeBound::key([NON_NULL_RANGE_END_TAG]),
        };
        let range_bounds = RangeBounds::new(lower, upper).map_err(|_| {
            PartitionRouteError::InvalidRangeBindings(format!(
                "range {range_id} invalid ordered byte bounds"
            ))
        })?;
        Ok(Self {
            range_id,
            logical_partition_id,
            owner_id,
            epoch,
            range_bounds,
            slot_span: None,
            list_group: None,
            int_range: Some((lower_inclusive, upper_exclusive)),
            text_range: None,
            is_null_partition: false,
        })
    }

    /// Construct an ordered UTF-8 text `RANGE` mapping over `[lower_inclusive, upper_exclusive)`.
    pub fn for_text_range(
        range_id: u64,
        logical_partition_id: Option<LogicalPartitionId>,
        owner_id: impl Into<String>,
        epoch: u64,
        lower_inclusive: Option<String>,
        upper_exclusive: Option<String>,
    ) -> Result<Self, PartitionRouteError> {
        let owner_id = validate_mapping_owner(range_id, owner_id.into(), epoch)?;
        if let (Some(lo), Some(hi)) = (lower_inclusive.as_deref(), upper_exclusive.as_deref()) {
            if lo >= hi {
                return Err(PartitionRouteError::InvalidRangeBindings(format!(
                    "range {range_id} inverted text bounds [{lo:?}, {hi:?})"
                )));
            }
        }
        let lower = match lower_inclusive.as_deref() {
            Some(s) => RangeBound::key(tagged_bytes(s.as_bytes())),
            None => RangeBound::key([NON_NULL_RANGE_TAG]),
        };
        let upper = match upper_exclusive.as_deref() {
            Some(s) => RangeBound::key(tagged_bytes(s.as_bytes())),
            None => RangeBound::key([NON_NULL_RANGE_END_TAG]),
        };
        let range_bounds = RangeBounds::new(lower, upper).map_err(|_| {
            PartitionRouteError::InvalidRangeBindings(format!(
                "range {range_id} invalid text byte bounds"
            ))
        })?;
        Ok(Self {
            range_id,
            logical_partition_id,
            owner_id,
            epoch,
            range_bounds,
            slot_span: None,
            list_group: None,
            int_range: None,
            text_range: Some((lower_inclusive, upper_exclusive)),
            is_null_partition: false,
        })
    }

    /// Construct a `LIST` group range mapping (optionally sub-divided by hash slots).
    pub fn for_list_group(
        range_id: u64,
        logical_partition_id: LogicalPartitionId,
        owner_id: impl Into<String>,
        epoch: u64,
        list_group: impl Into<String>,
        slot_span: Option<(u16, u16)>,
    ) -> Result<Self, PartitionRouteError> {
        let owner_id = validate_mapping_owner(range_id, owner_id.into(), epoch)?;
        let group = list_group.into();
        if group.trim().is_empty() {
            return Err(PartitionRouteError::InvalidPartition(
                "list_group must not be empty".to_owned(),
            ));
        }
        let (lo_slot, hi_slot) = slot_span.unwrap_or((0, PRODUCTION_HASH_SLOT_COUNT));
        if lo_slot >= hi_slot || hi_slot > PRODUCTION_HASH_SLOT_COUNT {
            return Err(PartitionRouteError::InvalidRangeBindings(format!(
                "range {range_id} invalid slot span [{lo_slot}, {hi_slot})"
            )));
        }
        let lower = RangeBound::key(tagged_bytes(&encode_partition_key_prefix(
            Some(&group),
            None,
            Some(lo_slot),
        )));
        let upper = RangeBound::key(tagged_bytes(&encode_partition_key_prefix(
            Some(&group),
            None,
            Some(hi_slot),
        )));
        let range_bounds = RangeBounds::new(lower, upper).map_err(|_| {
            PartitionRouteError::InvalidRangeBindings(format!(
                "range {range_id} invalid list byte bounds"
            ))
        })?;
        Ok(Self {
            range_id,
            logical_partition_id: Some(logical_partition_id),
            owner_id,
            epoch,
            range_bounds,
            slot_span,
            list_group: Some(group),
            int_range: None,
            text_range: None,
            is_null_partition: false,
        })
    }

    /// Construct a dedicated `NULL` partition range mapping disjoint from all non-null ranges.
    pub fn for_null_partition(
        range_id: u64,
        logical_partition_id: LogicalPartitionId,
        owner_id: impl Into<String>,
        epoch: u64,
    ) -> Result<Self, PartitionRouteError> {
        let owner_id = validate_mapping_owner(range_id, owner_id.into(), epoch)?;
        let range_bounds = RangeBounds::new(
            RangeBound::key([NULL_PARTITION_TAG]),
            RangeBound::key([NON_NULL_RANGE_TAG]),
        )
        .expect("invariant: 0x00 < 0x01");
        Ok(Self {
            range_id,
            logical_partition_id: Some(logical_partition_id),
            owner_id,
            epoch,
            range_bounds,
            slot_span: None,
            list_group: None,
            int_range: None,
            text_range: None,
            is_null_partition: true,
        })
    }

    /// Construct a composite range mapping from a logical partition entry and physical binding.
    pub fn from_composite_binding(
        logical_partition_id: LogicalPartitionId,
        prefix: &CompositeKeyPrefix,
        binding: &PhysicalRangeBinding,
    ) -> Result<Self, PartitionRouteError> {
        let owner_id =
            validate_mapping_owner(binding.range_id, binding.owner_id.clone(), binding.epoch)?;
        let range_bounds = range_bounds_for_binding(prefix, binding).map_err(|_| {
            PartitionRouteError::InvalidRangeBindings(format!(
                "range {} invalid composite bounds",
                binding.range_id
            ))
        })?;
        let int_range = match (prefix.window_start_ns, prefix.window_end_ns) {
            (Some(lo), Some(hi)) => Some((Some(lo), Some(hi))),
            _ => None,
        };
        Ok(Self {
            range_id: binding.range_id,
            logical_partition_id: Some(logical_partition_id),
            owner_id,
            epoch: binding.epoch,
            range_bounds,
            slot_span: Some((binding.slot_start, binding.slot_end)),
            list_group: prefix.list_group.clone(),
            int_range,
            text_range: None,
            is_null_partition: false,
        })
    }
}

/// Per-collection registration held inside [`PartitionCatalog`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CollectionPartitionRegistration {
    pub spec: PartitionSpec,
    pub ranges: Vec<PartitionRangeMapping>,
}

/// Ordered comparison operator for [`ScatterPredicate::Compare`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RangeCompareOp {
    Gt,
    Ge,
    Lt,
    Le,
}

/// Depth-bounded predicate tree evaluated by [`PartitionCatalog::plan_pruned_scatter`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ScatterPredicate {
    /// Unfiltered scan — matches all ranges (full scatter).
    Unbounded,
    /// Point equality `column = value`.
    Eq {
        column: String,
        value: PartitionKeyValue,
    },
    /// Membership list `column IN (values...)`.
    InList {
        column: String,
        values: Vec<PartitionKeyValue>,
    },
    /// Ordered comparison `column (>|>=|<|<=) value`.
    Compare {
        column: String,
        op: RangeCompareOp,
        value: PartitionKeyValue,
    },
    /// Inclusive bounds `column BETWEEN low AND high`.
    Between {
        column: String,
        low: PartitionKeyValue,
        high: PartitionKeyValue,
    },
    /// Null check `column IS NULL` (prunes only with an explicit null partition).
    IsNull { column: String },
    /// Non-prunable filter (non-partition column, `LIKE`, `NOT`, expression) — safe full scatter.
    NonPrunable { reason: String },
    /// Conjunction (`AND`) — intersects pruned range sets.
    And(Vec<ScatterPredicate>),
    /// Disjunction (`OR`) — unions range sets; any non-prunable branch degrades to scatter.
    Or(Vec<ScatterPredicate>),
}

/// One physical range cut inside a `LEG_CUT_V2` scatter leg.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct LegCutV2Range {
    pub range_id: u64,
    pub logical_partition_id: Option<String>,
    pub bounds: RangeBounds,
    pub ownership_epoch: u64,
}

/// Owner-grouped `LEG_CUT_V2` pruned/ordered scatter leg envelope (ADR 0089 Step 3).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LegCutV2 {
    pub version: u8,
    pub collection: String,
    pub owner_id: String,
    pub pruned: bool,
    pub ranges: Vec<LegCutV2Range>,
}

impl LegCutV2 {
    /// Deterministically encode a validated `LEG_CUT_V2` scatter leg envelope.
    pub fn encode(&self) -> Result<String, PartitionRouteError> {
        self.validate()?;
        let json = ::serde_json::to_string(self).map_err(|err| {
            PartitionRouteError::InvalidRangeBindings(format!("failed to encode LEG_CUT_V2: {err}"))
        })?;
        Ok(format!("{LEG_CUT_V2_PREFIX}{json}"))
    }

    /// Decode and fail-closed validate a `LEG_CUT_V2` scatter leg envelope.
    pub fn decode(encoded: &str) -> Result<Self, PartitionRouteError> {
        let Some(payload) = encoded.strip_prefix(LEG_CUT_V2_PREFIX) else {
            return Err(PartitionRouteError::InvalidRangeBindings(format!(
                "missing LEG_CUT_V2 prefix in {encoded:?}"
            )));
        };
        let cut: Self = ::serde_json::from_str(payload).map_err(|err| {
            PartitionRouteError::InvalidRangeBindings(format!("invalid LEG_CUT_V2 payload: {err}"))
        })?;
        cut.validate()?;
        Ok(cut)
    }

    fn validate(&self) -> Result<(), PartitionRouteError> {
        if self.version != LEG_CUT_V2_VERSION {
            return Err(PartitionRouteError::InvalidRangeBindings(format!(
                "unsupported LEG_CUT_V2 version {} (expected {LEG_CUT_V2_VERSION})",
                self.version
            )));
        }
        if self.collection.trim().is_empty() || self.owner_id.trim().is_empty() {
            return Err(PartitionRouteError::InvalidRangeBindings(
                "LEG_CUT_V2 requires non-empty collection and owner_id".to_owned(),
            ));
        }
        if self.ranges.is_empty() {
            return Err(PartitionRouteError::InvalidRangeBindings(
                "LEG_CUT_V2 requires >= 1 range cut".to_owned(),
            ));
        }
        let mut seen_ids = BTreeSet::new();
        for range in &self.ranges {
            if range.ownership_epoch == 0 {
                return Err(PartitionRouteError::InvalidRangeBindings(format!(
                    "LEG_CUT_V2 range {} has epoch 0",
                    range.range_id
                )));
            }
            if !seen_ids.insert(range.range_id) {
                return Err(PartitionRouteError::InvalidRangeBindings(format!(
                    "LEG_CUT_V2 duplicate range_id {}",
                    range.range_id
                )));
            }
            RangeBounds::new(range.bounds.lower().clone(), range.bounds.upper().clone()).map_err(
                |_| {
                    PartitionRouteError::InvalidRangeBindings(format!(
                        "LEG_CUT_V2 range {} has inverted or empty bounds",
                        range.range_id
                    ))
                },
            )?;
        }
        Ok(())
    }
}

/// Complete `LEG_CUT_V2` pruned scatter execution plan with exact [`QueryRangeTrace`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PrunedScatterPlan {
    pub collection: String,
    pub target_range_ids: Vec<u64>,
    pub targets: Vec<PartitionRangeMapping>,
    pub legs: Vec<LegCutV2>,
    pub trace: QueryRangeTrace,
    pub total_ranges: usize,
    pub pruned_ranges: usize,
    pub is_full_scatter: bool,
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

/// Sign-flipped big-endian encoding of an `i64` that preserves signed numeric
/// ordering under unsigned lexicographical byte comparison.
pub fn encode_ordered_i64(value: i64) -> [u8; 8] {
    let ordered = u64::from_be_bytes(value.to_be_bytes()) ^ (1u64 << 63);
    ordered.to_be_bytes()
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
        out.extend_from_slice(&encode_ordered_i64(ts_ns));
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

/// Catalog mapping logical partitions and per-collection [`PartitionSpec`]s
/// to byte [`RangeBounds`], placement policy, and physical ranges.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionCatalog {
    scheme: CompositePartitionScheme,
    partitions: BTreeMap<LogicalPartitionId, PartitionEntry>,
    by_prefix: BTreeMap<(Option<String>, Option<i64>), LogicalPartitionId>,
    used_range_ids: BTreeSet<u64>,
    collections: BTreeMap<String, CollectionPartitionRegistration>,
}

impl Default for PartitionCatalog {
    fn default() -> Self {
        Self::multi_collection()
    }
}

impl PartitionCatalog {
    pub fn new(scheme: CompositePartitionScheme) -> Self {
        Self {
            scheme,
            partitions: BTreeMap::new(),
            by_prefix: BTreeMap::new(),
            used_range_ids: BTreeSet::new(),
            collections: BTreeMap::new(),
        }
    }

    /// Construct an empty multi-collection partition catalog for registering
    /// per-collection [`PartitionSpec`] (`HASH`, `RANGE`, `LIST`, `Composite`)
    /// and running `LEG_CUT_V2` pruned scatter planning.
    pub fn multi_collection() -> Self {
        let default_scheme = CompositePartitionScheme {
            levels: vec![PartitionLevel::Hash {
                column: "_id".to_owned(),
                bucket_count: 1,
            }],
        };
        Self::new(default_scheme)
    }

    /// Register a collection's [`PartitionSpec`] and physical [`PartitionRangeMapping`]s.
    pub fn register_collection(
        &mut self,
        collection: impl Into<String>,
        spec: PartitionSpec,
        mut ranges: Vec<PartitionRangeMapping>,
    ) -> Result<(), PartitionRouteError> {
        let collection = collection.into();
        let trimmed = collection.trim();
        if trimmed.is_empty() {
            return Err(PartitionRouteError::InvalidPartition(
                "collection name must not be empty".to_owned(),
            ));
        }
        spec.validate()
            .map_err(|err| PartitionRouteError::InvalidPartition(err.to_string()))?;
        ranges.sort_by(|left, right| {
            left.range_bounds
                .cmp(&right.range_bounds)
                .then_with(|| left.range_id.cmp(&right.range_id))
        });
        validate_collection_ranges(&spec, &ranges)?;
        self.collections.insert(
            trimmed.to_owned(),
            CollectionPartitionRegistration { spec, ranges },
        );
        Ok(())
    }

    /// Declared [`PartitionSpec`] for `collection`, if registered.
    pub fn collection_spec(&self, collection: &str) -> Option<&PartitionSpec> {
        self.collections.get(collection).map(|entry| &entry.spec)
    }

    /// Canonically ordered [`PartitionRangeMapping`] entries for `collection`.
    pub fn collection_ranges(&self, collection: &str) -> Option<&[PartitionRangeMapping]> {
        self.collections
            .get(collection)
            .map(|entry| entry.ranges.as_slice())
    }

    /// Route a row write for a registered collection (`HASH`, `RANGE`, `LIST`, or `Composite`),
    /// supporting `None` values for SQL `NULL` routing when a dedicated null partition exists.
    pub fn route_collection_write(
        &self,
        collection: &str,
        key_values: &BTreeMap<String, Option<PartitionKeyValue>>,
        now_ns: i64,
    ) -> Result<&PartitionRangeMapping, PartitionRouteError> {
        let Some(reg) = self.collections.get(collection) else {
            return Err(PartitionRouteError::InvalidPartition(format!(
                "collection {collection:?} is not registered in partition catalog"
            )));
        };
        route_registered_collection_write(reg, key_values, now_ns)
    }

    /// Plan a `LEG_CUT_V2` pruned scatter over `collection` for `predicate`, producing
    /// exact target range IDs, owner-grouped `LEG_CUT_V2` cuts, and a deterministic
    /// [`QueryRangeTrace`]. Falls back safely to full scatter on non-prunable predicates.
    pub fn plan_pruned_scatter(
        &self,
        collection: &str,
        predicate: &ScatterPredicate,
    ) -> Result<PrunedScatterPlan, PartitionRouteError> {
        if let Some(reg) = self.collections.get(collection) {
            return plan_pruned_scatter_for_registration(collection, reg, predicate);
        }
        if !self.partitions.is_empty() {
            let synth = self.synthesize_single_collection_registration()?;
            return plan_pruned_scatter_for_registration(collection, &synth, predicate);
        }
        Err(PartitionRouteError::InvalidPartition(format!(
            "collection {collection:?} is not registered in partition catalog"
        )))
    }

    fn synthesize_single_collection_registration(
        &self,
    ) -> Result<CollectionPartitionRegistration, PartitionRouteError> {
        let mut ranges = Vec::new();
        for entry in self.partitions.values() {
            for binding in &entry.ranges {
                ranges.push(PartitionRangeMapping::from_composite_binding(
                    entry.logical_partition_id.clone(),
                    &entry.prefix,
                    binding,
                )?);
            }
        }
        ranges.sort_by(|left, right| {
            left.range_bounds
                .cmp(&right.range_bounds)
                .then_with(|| left.range_id.cmp(&right.range_id))
        });
        Ok(CollectionPartitionRegistration {
            spec: PartitionSpec::from_composite(self.scheme.clone()),
            ranges,
        })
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

fn validate_mapping_owner(
    range_id: u64,
    owner_id: String,
    epoch: u64,
) -> Result<String, PartitionRouteError> {
    if owner_id.trim().is_empty() || epoch == 0 {
        return Err(PartitionRouteError::InvalidRangeBindings(format!(
            "range {range_id} requires non-empty owner_id and epoch > 0"
        )));
    }
    Ok(owner_id)
}

fn tagged_ordered_i64(value: i64) -> Vec<u8> {
    let mut out = Vec::with_capacity(9);
    out.push(NON_NULL_RANGE_TAG);
    out.extend_from_slice(&encode_ordered_i64(value));
    out
}

fn tagged_bytes(bytes: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(bytes.len() + 1);
    out.push(NON_NULL_RANGE_TAG);
    out.extend_from_slice(bytes);
    out
}

fn next_lex_key(bytes: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(bytes.len() + 1);
    out.extend_from_slice(bytes);
    out.push(0x00);
    out
}

fn hash_partition_key_value(value: &PartitionKeyValue) -> u16 {
    match value {
        PartitionKeyValue::Bytes(b) => hash_key_to_slot(b),
        PartitionKeyValue::Text(t) => hash_key_to_slot(t.as_bytes()),
        PartitionKeyValue::TimestampNs(ts) => hash_key_to_slot(&ts.to_be_bytes()),
    }
}

fn validate_collection_ranges(
    spec: &PartitionSpec,
    sorted_ranges: &[PartitionRangeMapping],
) -> Result<(), PartitionRouteError> {
    let bad = PartitionRouteError::InvalidRangeBindings;
    if sorted_ranges.is_empty() {
        return Err(bad("collection requires >= 1 physical range".to_owned()));
    }
    let mut seen_ids = BTreeSet::new();
    let mut null_count = 0usize;
    for (idx, range) in sorted_ranges.iter().enumerate() {
        validate_mapping_owner(range.range_id, range.owner_id.clone(), range.epoch)?;
        if !seen_ids.insert(range.range_id) {
            return Err(bad(format!("duplicate range_id {}", range.range_id)));
        }
        if idx > 0
            && sorted_ranges[idx - 1]
                .range_bounds
                .overlaps(&range.range_bounds)
        {
            return Err(bad(format!(
                "range {} bounds overlap range {}",
                range.range_id,
                sorted_ranges[idx - 1].range_id
            )));
        }
        if range.is_null_partition {
            null_count += 1;
        }
    }
    match spec {
        PartitionSpec::Hash { .. } => {
            let mut bindings: Vec<PhysicalRangeBinding> = Vec::with_capacity(sorted_ranges.len());
            for range in sorted_ranges {
                let Some((slot_start, slot_end)) = range.slot_span else {
                    return Err(bad(format!(
                        "hash range {} missing slot_span",
                        range.range_id
                    )));
                };
                bindings.push(PhysicalRangeBinding {
                    range_id: range.range_id,
                    owner_id: range.owner_id.clone(),
                    epoch: range.epoch,
                    slot_start,
                    slot_end,
                });
            }
            bindings.sort_by_key(|b| (b.slot_start, b.slot_end));
            validate_contiguous_range_tiling(&bindings)?;
        }
        PartitionSpec::Range {
            has_null_partition, ..
        } => {
            if *has_null_partition && null_count == 0 {
                return Err(bad(
                    "spec declares has_null_partition=true but no null range was registered"
                        .to_owned(),
                ));
            }
        }
        PartitionSpec::List {
            groups,
            allow_default,
            has_null_partition,
            ..
        } => {
            if *has_null_partition && null_count == 0 {
                return Err(bad(
                    "list spec declares has_null_partition=true but no null range was registered"
                        .to_owned(),
                ));
            }
            for range in sorted_ranges.iter().filter(|r| !r.is_null_partition) {
                let Some(group) = range.list_group.as_deref() else {
                    return Err(bad(format!(
                        "list range {} missing list_group",
                        range.range_id
                    )));
                };
                let known =
                    groups.contains_key(group) || (*allow_default && group == DEFAULT_LIST_GROUP);
                if !known {
                    return Err(PartitionRouteError::InvalidPartition(format!(
                        "unknown list group {group:?} on range {}",
                        range.range_id
                    )));
                }
            }
        }
        PartitionSpec::Composite { .. } => {}
    }
    Ok(())
}

fn route_registered_collection_write<'a>(
    reg: &'a CollectionPartitionRegistration,
    key_values: &BTreeMap<String, Option<PartitionKeyValue>>,
    now_ns: i64,
) -> Result<&'a PartitionRangeMapping, PartitionRouteError> {
    match &reg.spec {
        PartitionSpec::Hash { column, .. } => {
            let value = require_non_null_key(key_values, column)?;
            let slot = hash_partition_key_value(value);
            reg.ranges
                .iter()
                .find(|r| {
                    !r.is_null_partition
                        && r.slot_span.is_some_and(|(lo, hi)| (lo..hi).contains(&slot))
                })
                .ok_or_else(|| PartitionRouteError::PartitionNotFound {
                    list_group: None,
                    window_start_ns: None,
                })
        }
        PartitionSpec::Range {
            column,
            window_ns,
            retention_cutoff_ns,
            has_null_partition,
        } => {
            let Some(value) = lookup_optional_key(key_values, column)? else {
                return route_null_range(reg, column, *has_null_partition);
            };
            if let (Some(w), PartitionKeyValue::TimestampNs(ts)) = (window_ns, value) {
                if let LateArrivalDisposition::RejectedPastRetention {
                    observed_at_ns,
                    cutoff_ns,
                } = classify_time_window(*ts, now_ns, *w, *retention_cutoff_ns)?
                {
                    return Err(PartitionRouteError::RejectedPastRetention {
                        observed_at_ns,
                        cutoff_ns,
                    });
                }
            }
            reg.ranges
                .iter()
                .find(|r| !r.is_null_partition && range_mapping_contains_value(r, value))
                .ok_or_else(|| PartitionRouteError::PartitionNotFound {
                    list_group: None,
                    window_start_ns: match value {
                        PartitionKeyValue::TimestampNs(ts) => Some(*ts),
                        _ => None,
                    },
                })
        }
        PartitionSpec::List {
            column,
            groups,
            allow_default,
            has_null_partition,
        } => {
            let Some(value) = lookup_optional_key(key_values, column)? else {
                return route_null_range(reg, column, *has_null_partition);
            };
            let PartitionKeyValue::Text(raw) = value else {
                return Err(PartitionRouteError::InvalidKey {
                    column: column.clone(),
                    reason: "expected text value for LIST partition".to_owned(),
                });
            };
            let group = find_list_group(raw, groups, *allow_default).ok_or_else(|| {
                PartitionRouteError::UnmappedListValue {
                    column: column.clone(),
                    value: raw.clone(),
                }
            })?;
            let slot = hash_key_to_slot(raw.as_bytes());
            reg.ranges
                .iter()
                .find(|r| {
                    !r.is_null_partition
                        && r.list_group.as_deref() == Some(group.as_str())
                        && r.slot_span.is_none_or(|(lo, hi)| (lo..hi).contains(&slot))
                })
                .ok_or_else(|| PartitionRouteError::PartitionNotFound {
                    list_group: Some(group),
                    window_start_ns: None,
                })
        }
        PartitionSpec::Composite {
            scheme,
            null_partition_columns,
        } => {
            let mut non_null = BTreeMap::new();
            for level in scheme.levels() {
                let col = level.column();
                match lookup_optional_key(key_values, col)? {
                    Some(val) => {
                        non_null.insert(col.to_owned(), val.clone());
                    }
                    None => {
                        return route_null_range(reg, col, null_partition_columns.contains(col));
                    }
                }
            }
            let coords = extract_write_coordinates(scheme, &non_null, now_ns)?;
            let slot = coords.hash_slot.unwrap_or(0);
            reg.ranges
                .iter()
                .find(|r| {
                    !r.is_null_partition
                        && r.list_group == coords.list_group
                        && coords.window_start_ns.is_none_or(|ws| {
                            r.int_range.is_some_and(|(lo, hi)| {
                                lo == Some(ws) && hi.is_some_and(|h| h > ws)
                            })
                        })
                        && r.slot_span.is_none_or(|(lo, hi)| (lo..hi).contains(&slot))
                })
                .ok_or_else(|| PartitionRouteError::PartitionNotFound {
                    list_group: coords.list_group,
                    window_start_ns: coords.window_start_ns,
                })
        }
    }
}

fn lookup_optional_key<'a>(
    key_values: &'a BTreeMap<String, Option<PartitionKeyValue>>,
    column: &str,
) -> Result<Option<&'a PartitionKeyValue>, PartitionRouteError> {
    key_values
        .get(column)
        .map(Option::as_ref)
        .ok_or_else(|| PartitionRouteError::InvalidKey {
            column: column.to_owned(),
            reason: "missing partition key".to_owned(),
        })
}

fn require_non_null_key<'a>(
    key_values: &'a BTreeMap<String, Option<PartitionKeyValue>>,
    column: &str,
) -> Result<&'a PartitionKeyValue, PartitionRouteError> {
    lookup_optional_key(key_values, column)?.ok_or_else(|| PartitionRouteError::InvalidKey {
        column: column.to_owned(),
        reason: "null value not permitted for partition column".to_owned(),
    })
}

fn route_null_range<'a>(
    reg: &'a CollectionPartitionRegistration,
    column: &str,
    has_null_partition: bool,
) -> Result<&'a PartitionRangeMapping, PartitionRouteError> {
    if !has_null_partition {
        return Err(PartitionRouteError::InvalidKey {
            column: column.to_owned(),
            reason: "null value rejected without a declared null partition".to_owned(),
        });
    }
    reg.ranges
        .iter()
        .find(|r| r.is_null_partition)
        .ok_or_else(|| PartitionRouteError::PartitionNotFound {
            list_group: None,
            window_start_ns: None,
        })
}

fn range_mapping_contains_value(range: &PartitionRangeMapping, value: &PartitionKeyValue) -> bool {
    match value {
        PartitionKeyValue::TimestampNs(ts) => {
            if let Some((lo, hi)) = range.int_range {
                lo.is_none_or(|l| *ts >= l) && hi.is_none_or(|h| *ts < h)
            } else {
                range.range_bounds.contains(&tagged_ordered_i64(*ts))
            }
        }
        PartitionKeyValue::Text(s) => {
            if let Some((lo, hi)) = range.text_range.as_ref() {
                lo.as_deref().is_none_or(|l| s.as_str() >= l)
                    && hi.as_deref().is_none_or(|h| s.as_str() < h)
            } else {
                range.range_bounds.contains(&tagged_bytes(s.as_bytes()))
            }
        }
        PartitionKeyValue::Bytes(b) => range.range_bounds.contains(b),
    }
}

struct ScatterEvalResult {
    matched: BTreeSet<usize>,
    used_full_scatter: bool,
}

fn all_range_indices(count: usize) -> BTreeSet<usize> {
    (0..count).collect()
}

fn full_scatter_result(count: usize) -> ScatterEvalResult {
    ScatterEvalResult {
        matched: all_range_indices(count),
        used_full_scatter: true,
    }
}

fn plan_pruned_scatter_for_registration(
    collection: &str,
    reg: &CollectionPartitionRegistration,
    predicate: &ScatterPredicate,
) -> Result<PrunedScatterPlan, PartitionRouteError> {
    let eval = eval_scatter_predicate(reg, predicate, 0)?;
    let total_ranges = reg.ranges.len();
    let mut targets = Vec::with_capacity(eval.matched.len());
    for idx in eval.matched {
        targets.push(reg.ranges[idx].clone());
    }
    targets.sort_by(|left, right| {
        left.range_bounds
            .cmp(&right.range_bounds)
            .then_with(|| left.range_id.cmp(&right.range_id))
    });
    let target_range_ids: Vec<u64> = targets.iter().map(|r| r.range_id).collect();
    let pruned_ranges = total_ranges.saturating_sub(targets.len());
    let is_full_scatter = eval.used_full_scatter;

    let touch_kind = if is_full_scatter {
        RangeTouchKind::ScatterRead
    } else if targets.len() == 1 && predicate_is_point_lookup(predicate) {
        RangeTouchKind::PointRead
    } else {
        RangeTouchKind::PrunedScan
    };

    let mut trace = QueryRangeTrace::new();
    for target in &targets {
        trace.record(RangeTouch {
            collection: collection.to_owned(),
            logical_partition_id: target
                .logical_partition_id
                .as_ref()
                .map(|id| id.as_str().to_owned()),
            range_id: target.range_id,
            owner_id: target.owner_id.clone(),
            ownership_epoch: target.epoch,
            kind: touch_kind,
        });
    }
    let legs = build_leg_cuts_v2(collection, !is_full_scatter, &targets);

    assert_eq!(
        targets.len(),
        target_range_ids.len(),
        "invariant: target_range_ids matches targets"
    );
    assert_eq!(
        targets.len() + pruned_ranges,
        total_ranges,
        "invariant: targets + pruned == total_ranges"
    );
    assert!(
        trace.touches_exact_ranges(&target_range_ids),
        "invariant: QueryRangeTrace must match exact planned target range IDs"
    );

    Ok(PrunedScatterPlan {
        collection: collection.to_owned(),
        target_range_ids,
        targets,
        legs,
        trace,
        total_ranges,
        pruned_ranges,
        is_full_scatter,
    })
}

fn predicate_is_point_lookup(predicate: &ScatterPredicate) -> bool {
    match predicate {
        ScatterPredicate::Eq { .. } | ScatterPredicate::IsNull { .. } => true,
        ScatterPredicate::And(children) => {
            !children.is_empty() && children.iter().all(predicate_is_point_lookup)
        }
        _ => false,
    }
}

fn build_leg_cuts_v2(
    collection: &str,
    pruned: bool,
    targets: &[PartitionRangeMapping],
) -> Vec<LegCutV2> {
    let mut by_owner: BTreeMap<&str, Vec<LegCutV2Range>> = BTreeMap::new();
    for target in targets {
        by_owner
            .entry(target.owner_id.as_str())
            .or_default()
            .push(LegCutV2Range {
                range_id: target.range_id,
                logical_partition_id: target
                    .logical_partition_id
                    .as_ref()
                    .map(|id| id.as_str().to_owned()),
                bounds: target.range_bounds.clone(),
                ownership_epoch: target.epoch,
            });
    }
    by_owner
        .into_iter()
        .map(|(owner_id, mut ranges)| {
            ranges.sort();
            LegCutV2 {
                version: LEG_CUT_V2_VERSION,
                collection: collection.to_owned(),
                owner_id: owner_id.to_owned(),
                pruned,
                ranges,
            }
        })
        .collect()
}

fn eval_scatter_predicate(
    reg: &CollectionPartitionRegistration,
    predicate: &ScatterPredicate,
    depth: usize,
) -> Result<ScatterEvalResult, PartitionRouteError> {
    if depth > SCATTER_PREDICATE_MAX_DEPTH {
        return Err(PartitionRouteError::InvalidPartition(format!(
            "scatter predicate exceeds max depth {SCATTER_PREDICATE_MAX_DEPTH}"
        )));
    }
    let count = reg.ranges.len();
    match predicate {
        ScatterPredicate::Unbounded | ScatterPredicate::NonPrunable { .. } => {
            Ok(full_scatter_result(count))
        }
        ScatterPredicate::Eq { column, value } => Ok(eval_eq_predicate(reg, column, value)),
        ScatterPredicate::InList { column, values } => eval_in_list_predicate(reg, column, values),
        ScatterPredicate::Compare { column, op, value } => {
            Ok(eval_compare_predicate(reg, column, *op, value))
        }
        ScatterPredicate::Between { column, low, high } => {
            Ok(eval_between_predicate(reg, column, low, high))
        }
        ScatterPredicate::IsNull { column } => Ok(eval_is_null_predicate(reg, column)),
        ScatterPredicate::And(children) => {
            if children.is_empty() {
                return Ok(full_scatter_result(count));
            }
            let mut acc = all_range_indices(count);
            let mut any_pruned = false;
            for child in children {
                let res = eval_scatter_predicate(reg, child, depth + 1)?;
                acc = acc.intersection(&res.matched).copied().collect();
                if !res.used_full_scatter {
                    any_pruned = true;
                }
            }
            Ok(ScatterEvalResult {
                matched: acc,
                used_full_scatter: !any_pruned,
            })
        }
        ScatterPredicate::Or(children) => {
            if children.is_empty() {
                return Ok(ScatterEvalResult {
                    matched: BTreeSet::new(),
                    used_full_scatter: false,
                });
            }
            let mut acc = BTreeSet::new();
            let mut any_full_scatter = false;
            for child in children {
                let res = eval_scatter_predicate(reg, child, depth + 1)?;
                acc.extend(res.matched);
                if res.used_full_scatter {
                    any_full_scatter = true;
                }
            }
            Ok(ScatterEvalResult {
                matched: acc,
                used_full_scatter: any_full_scatter,
            })
        }
    }
}

fn eval_eq_predicate(
    reg: &CollectionPartitionRegistration,
    column: &str,
    value: &PartitionKeyValue,
) -> ScatterEvalResult {
    let count = reg.ranges.len();
    if let Some((list_col, groups, allow_default)) = spec_list_axis(&reg.spec) {
        if list_col == column {
            let PartitionKeyValue::Text(raw) = value else {
                return full_scatter_result(count);
            };
            let Some(group) = find_list_group(raw, groups, allow_default) else {
                return ScatterEvalResult {
                    matched: BTreeSet::new(),
                    used_full_scatter: false,
                };
            };
            let matched = reg
                .ranges
                .iter()
                .enumerate()
                .filter(|(_, r)| {
                    !r.is_null_partition && r.list_group.as_deref() == Some(group.as_str())
                })
                .map(|(i, _)| i)
                .collect();
            return ScatterEvalResult {
                matched,
                used_full_scatter: false,
            };
        }
    }
    if let Some(range_col) = spec_range_axis(&reg.spec) {
        if range_col == column {
            let matched = reg
                .ranges
                .iter()
                .enumerate()
                .filter(|(_, r)| !r.is_null_partition && range_mapping_contains_value(r, value))
                .map(|(i, _)| i)
                .collect();
            return ScatterEvalResult {
                matched,
                used_full_scatter: false,
            };
        }
    }
    if let Some(hash_col) = spec_hash_axis(&reg.spec) {
        if hash_col == column {
            let slot = hash_partition_key_value(value);
            let matched = reg
                .ranges
                .iter()
                .enumerate()
                .filter(|(_, r)| {
                    !r.is_null_partition
                        && r.slot_span.is_some_and(|(lo, hi)| (lo..hi).contains(&slot))
                })
                .map(|(i, _)| i)
                .collect();
            return ScatterEvalResult {
                matched,
                used_full_scatter: false,
            };
        }
    }
    full_scatter_result(count)
}

fn eval_in_list_predicate(
    reg: &CollectionPartitionRegistration,
    column: &str,
    values: &[PartitionKeyValue],
) -> Result<ScatterEvalResult, PartitionRouteError> {
    let count = reg.ranges.len();
    if !reg.spec.partition_columns().contains(&column) {
        return Ok(full_scatter_result(count));
    }
    if values.is_empty() {
        return Ok(ScatterEvalResult {
            matched: BTreeSet::new(),
            used_full_scatter: false,
        });
    }
    let mut acc = BTreeSet::new();
    let mut any_full_scatter = false;
    for value in values {
        let res = eval_eq_predicate(reg, column, value);
        acc.extend(res.matched);
        if res.used_full_scatter {
            any_full_scatter = true;
        }
    }
    Ok(ScatterEvalResult {
        matched: acc,
        used_full_scatter: any_full_scatter,
    })
}

fn eval_compare_predicate(
    reg: &CollectionPartitionRegistration,
    column: &str,
    op: RangeCompareOp,
    value: &PartitionKeyValue,
) -> ScatterEvalResult {
    let count = reg.ranges.len();
    if spec_range_axis(&reg.spec) != Some(column) {
        return full_scatter_result(count);
    }
    let matched = reg
        .ranges
        .iter()
        .enumerate()
        .filter(|(_, r)| !r.is_null_partition && range_matches_compare(r, op, value))
        .map(|(i, _)| i)
        .collect();
    ScatterEvalResult {
        matched,
        used_full_scatter: false,
    }
}

fn eval_between_predicate(
    reg: &CollectionPartitionRegistration,
    column: &str,
    low: &PartitionKeyValue,
    high: &PartitionKeyValue,
) -> ScatterEvalResult {
    let count = reg.ranges.len();
    if spec_range_axis(&reg.spec) != Some(column) {
        return full_scatter_result(count);
    }
    let same_kind = matches!(
        (low, high),
        (
            PartitionKeyValue::TimestampNs(_),
            PartitionKeyValue::TimestampNs(_)
        ) | (PartitionKeyValue::Text(_), PartitionKeyValue::Text(_))
            | (PartitionKeyValue::Bytes(_), PartitionKeyValue::Bytes(_))
    );
    if !same_kind {
        return full_scatter_result(count);
    }
    if low > high {
        return ScatterEvalResult {
            matched: BTreeSet::new(),
            used_full_scatter: false,
        };
    }
    let ge = eval_compare_predicate(reg, column, RangeCompareOp::Ge, low);
    let le = eval_compare_predicate(reg, column, RangeCompareOp::Le, high);
    ScatterEvalResult {
        matched: ge.matched.intersection(&le.matched).copied().collect(),
        used_full_scatter: false,
    }
}

fn eval_is_null_predicate(
    reg: &CollectionPartitionRegistration,
    column: &str,
) -> ScatterEvalResult {
    if !reg.spec.has_null_partition_for(column) {
        return full_scatter_result(reg.ranges.len());
    }
    let matched: BTreeSet<usize> = reg
        .ranges
        .iter()
        .enumerate()
        .filter(|(_, r)| r.is_null_partition)
        .map(|(i, _)| i)
        .collect();
    if matched.is_empty() {
        return full_scatter_result(reg.ranges.len());
    }
    ScatterEvalResult {
        matched,
        used_full_scatter: false,
    }
}

fn range_matches_compare(
    range: &PartitionRangeMapping,
    op: RangeCompareOp,
    value: &PartitionKeyValue,
) -> bool {
    match value {
        PartitionKeyValue::TimestampNs(v) => {
            if let Some((lo, hi)) = range.int_range {
                match op {
                    RangeCompareOp::Ge => hi.is_none_or(|h| h > *v),
                    RangeCompareOp::Gt => v
                        .checked_add(1)
                        .is_some_and(|next| hi.is_none_or(|h| h > next)),
                    RangeCompareOp::Lt => lo.is_none_or(|l| l < *v),
                    RangeCompareOp::Le => match v.checked_add(1) {
                        Some(next) => lo.is_none_or(|l| l < next),
                        None => true,
                    },
                }
            } else {
                let encoded = tagged_ordered_i64(*v);
                bytes_range_matches_compare(&range.range_bounds, op, &encoded)
            }
        }
        PartitionKeyValue::Text(s) => {
            if let Some((lo, hi)) = range.text_range.as_ref() {
                match op {
                    RangeCompareOp::Ge => hi.as_deref().is_none_or(|h| h > s.as_str()),
                    RangeCompareOp::Gt => {
                        let succ = next_lex_key(s.as_bytes());
                        hi.as_deref().is_none_or(|h| h.as_bytes() > succ.as_slice())
                    }
                    RangeCompareOp::Lt => lo.as_deref().is_none_or(|l| l < s.as_str()),
                    RangeCompareOp::Le => lo.as_deref().is_none_or(|l| l <= s.as_str()),
                }
            } else {
                let encoded = tagged_bytes(s.as_bytes());
                bytes_range_matches_compare(&range.range_bounds, op, &encoded)
            }
        }
        PartitionKeyValue::Bytes(b) => bytes_range_matches_compare(&range.range_bounds, op, b),
    }
}

fn bytes_range_matches_compare(bounds: &RangeBounds, op: RangeCompareOp, key: &[u8]) -> bool {
    let query = match op {
        RangeCompareOp::Ge => RangeBounds::new(RangeBound::key(key.to_vec()), RangeBound::Max),
        RangeCompareOp::Gt => RangeBounds::new(RangeBound::key(next_lex_key(key)), RangeBound::Max),
        RangeCompareOp::Lt => RangeBounds::new(RangeBound::Min, RangeBound::key(key.to_vec())),
        RangeCompareOp::Le => RangeBounds::new(RangeBound::Min, RangeBound::key(next_lex_key(key))),
    };
    query.is_ok_and(|q| bounds.overlaps(&q))
}

fn spec_list_axis(spec: &PartitionSpec) -> Option<(&str, &BTreeMap<String, Vec<String>>, bool)> {
    match spec {
        PartitionSpec::List {
            column,
            groups,
            allow_default,
            ..
        } => Some((column.as_str(), groups, *allow_default)),
        PartitionSpec::Composite { scheme, .. } => scheme.list_level(),
        _ => None,
    }
}

fn spec_range_axis(spec: &PartitionSpec) -> Option<&str> {
    match spec {
        PartitionSpec::Range { column, .. } => Some(column.as_str()),
        PartitionSpec::Composite { scheme, .. } => {
            scheme.time_range_level().map(|(column, _, _)| column)
        }
        _ => None,
    }
}

fn spec_hash_axis(spec: &PartitionSpec) -> Option<&str> {
    match spec {
        PartitionSpec::Hash { column, .. } => Some(column.as_str()),
        PartitionSpec::Composite { scheme, .. } => scheme.hash_level().map(|(column, _)| column),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::placement_policy::{
        resolve_effective_policy, DurabilityFloor, PlacementPolicyLayer,
    };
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

    #[derive(Debug, Clone, PartialEq, Eq)]
    struct OracleRow {
        row_id: u64,
        tenant: Option<String>,
        region: Option<String>,
        ts: Option<i64>,
        score: i64,
    }

    fn execute_plan_against_shards(
        plan: &PrunedScatterPlan,
        shards: &BTreeMap<u64, Vec<OracleRow>>,
        oracle: &[OracleRow],
        filter: impl Fn(&OracleRow) -> bool,
    ) {
        let mut seen_ids = BTreeSet::new();
        let mut got: BTreeMap<u64, OracleRow> = BTreeMap::new();
        for &range_id in &plan.target_range_ids {
            if let Some(rows) = shards.get(&range_id) {
                for row in rows {
                    if filter(row) {
                        assert!(
                            seen_ids.insert(row.row_id),
                            "duplicate row_id {} returned across ranges in {}",
                            row.row_id,
                            plan.collection
                        );
                        got.insert(row.row_id, row.clone());
                    }
                }
            }
        }
        let expected: BTreeMap<u64, OracleRow> = oracle
            .iter()
            .filter(|row| filter(row))
            .map(|row| (row.row_id, row.clone()))
            .collect();
        assert_eq!(
            got, expected,
            "pruned scatter diverged from unpartitioned full-scan oracle for {}",
            plan.collection
        );
        // Verify every emitted LEG_CUT_V2 round-trips deterministically.
        for leg in &plan.legs {
            let encoded = leg.encode().expect("invariant: valid LEG_CUT_V2 encodes");
            let decoded = LegCutV2::decode(&encoded).expect("invariant: LEG_CUT_V2 decodes");
            assert_eq!(&decoded, leg);
        }
    }

    struct OracleDataset {
        oracle: Vec<OracleRow>,
        shards: BTreeMap<u64, Vec<OracleRow>>,
    }

    impl OracleDataset {
        fn new() -> Self {
            Self {
                oracle: Vec::new(),
                shards: BTreeMap::new(),
            }
        }

        fn insert(&mut self, range_id: u64, row: OracleRow) {
            self.oracle.push(row.clone());
            self.shards.entry(range_id).or_default().push(row);
        }
    }

    fn build_oracle_catalog() -> PartitionCatalog {
        let mut catalog = PartitionCatalog::multi_collection();

        // 1. HASH (BLAKE3) table: 4 contiguous buckets across 2 owners.
        let hash_bindings = uniform_slot_bindings(4, 100, &["n1".to_owned(), "n2".to_owned()], 3)
            .expect("invariant: hash bindings");
        let hash_ranges: Vec<PartitionRangeMapping> = hash_bindings
            .iter()
            .map(|b| PartitionRangeMapping::for_hash_binding(b).expect("invariant: hash map"))
            .collect();
        catalog
            .register_collection(
                "hash_accounts",
                PartitionSpec::Hash {
                    column: "tenant".to_owned(),
                    bucket_count: 4,
                },
                hash_ranges,
            )
            .expect("invariant: register hash_accounts");

        // 2. RANGE tables: without null partition and with explicit null partition.
        let range_no_null = vec![
            PartitionRangeMapping::for_int_range(
                200,
                Some(LogicalPartitionId::new("r_neg").expect("pid")),
                "r1",
                2,
                None,
                Some(100),
            )
            .expect("r200"),
            PartitionRangeMapping::for_int_range(
                201,
                Some(LogicalPartitionId::new("r_mid").expect("pid")),
                "r2",
                2,
                Some(100),
                Some(200),
            )
            .expect("r201"),
            PartitionRangeMapping::for_int_range(
                202,
                Some(LogicalPartitionId::new("r_hi").expect("pid")),
                "r3",
                2,
                Some(200),
                None,
            )
            .expect("r202"),
        ];
        catalog
            .register_collection(
                "range_events",
                PartitionSpec::Range {
                    column: "ts".to_owned(),
                    window_ns: None,
                    retention_cutoff_ns: None,
                    has_null_partition: false,
                },
                range_no_null.clone(),
            )
            .expect("invariant: register range_events");

        let mut range_with_null = range_no_null;
        range_with_null.push(
            PartitionRangeMapping::for_null_partition(
                209,
                LogicalPartitionId::new("r_null").expect("pid"),
                "r1",
                2,
            )
            .expect("r209"),
        );
        catalog
            .register_collection(
                "range_events_nullable",
                PartitionSpec::Range {
                    column: "ts".to_owned(),
                    window_ns: None,
                    retention_cutoff_ns: None,
                    has_null_partition: true,
                },
                range_with_null,
            )
            .expect("invariant: register range_events_nullable");

        // 3. LIST table with EU, US, and default groups.
        let list_ranges = vec![
            PartitionRangeMapping::for_list_group(
                300,
                LogicalPartitionId::new("list_eu").expect("pid"),
                "eu-1",
                4,
                "eu",
                None,
            )
            .expect("l300"),
            PartitionRangeMapping::for_list_group(
                301,
                LogicalPartitionId::new("list_us").expect("pid"),
                "us-1",
                4,
                "us",
                None,
            )
            .expect("l301"),
            PartitionRangeMapping::for_list_group(
                302,
                LogicalPartitionId::new("list_def").expect("pid"),
                "ap-1",
                4,
                DEFAULT_LIST_GROUP,
                None,
            )
            .expect("l302"),
        ];
        catalog
            .register_collection(
                "list_customers",
                PartitionSpec::List {
                    column: "region".to_owned(),
                    groups: region_groups(),
                    allow_default: true,
                    has_null_partition: false,
                },
                list_ranges,
            )
            .expect("invariant: register list_customers");

        // 4. Composite LIST(region) -> RANGE(ts) -> HASH(tenant) table.
        let comp_scheme = CompositePartitionScheme::new(vec![
            PartitionLevel::List {
                column: "region".to_owned(),
                groups: region_groups(),
                allow_default: false,
            },
            PartitionLevel::TimeRange {
                column: "ts".to_owned(),
                window_ns: 100,
                retention_cutoff_ns: None,
            },
            PartitionLevel::Hash {
                column: "tenant".to_owned(),
                bucket_count: 2,
            },
        ])
        .expect("invariant: valid composite scheme");
        let mut comp_ranges = Vec::new();
        let mut next_comp_id = 400u64;
        for (group, owner) in [("eu", "eu-1"), ("us", "us-1")] {
            for win_idx in 0..3i64 {
                let prefix = CompositeKeyPrefix {
                    list_group: Some(group.to_owned()),
                    window_start_ns: Some(win_idx * 100),
                    window_end_ns: Some((win_idx + 1) * 100),
                    hash_slot: None,
                };
                let bindings = uniform_slot_bindings(2, next_comp_id, &[owner.to_owned()], 6)
                    .expect("invariant: composite bindings");
                next_comp_id += 2;
                let pid = LogicalPartitionId::new(format!("{group}:w{win_idx}")).expect("pid");
                for b in &bindings {
                    comp_ranges.push(
                        PartitionRangeMapping::from_composite_binding(pid.clone(), &prefix, b)
                            .expect("invariant: composite mapping"),
                    );
                }
            }
        }
        catalog
            .register_collection(
                "composite_metrics",
                PartitionSpec::from_composite(comp_scheme),
                comp_ranges,
            )
            .expect("invariant: register composite_metrics");
        catalog
    }

    fn populate_oracle_datasets(
        catalog: &PartitionCatalog,
    ) -> (
        OracleDataset,
        OracleDataset,
        OracleDataset,
        OracleDataset,
        OracleDataset,
    ) {
        let mut hash_ds = OracleDataset::new();
        let mut range_ds = OracleDataset::new();
        let mut range_null_ds = OracleDataset::new();
        let mut list_ds = OracleDataset::new();
        let mut comp_ds = OracleDataset::new();

        let tenants = ["acme", "beta", "gamma", "delta", "omega"];
        let regions_all = [
            "eu-west-1",
            "eu-central-1",
            "us-east-1",
            "us-west-2",
            "ap-south-1",
        ];
        let timestamps = [0i64, 50, 99, 100, 150, 199, 200, 250, 299];
        let mut row_id = 1u64;
        for (ti, &tenant) in tenants.iter().enumerate() {
            for (ri, &region) in regions_all.iter().enumerate() {
                for (tsi, &ts) in timestamps.iter().enumerate() {
                    let score = i64::try_from((ti * 17 + ri * 31 + tsi * 7) % 100)
                        .expect("invariant: small score");
                    let row = OracleRow {
                        row_id,
                        tenant: Some(tenant.to_owned()),
                        region: Some(region.to_owned()),
                        ts: Some(ts),
                        score,
                    };
                    row_id += 1;

                    let h_keys = BTreeMap::from([(
                        "tenant".to_owned(),
                        Some(PartitionKeyValue::Text(tenant.to_owned())),
                    )]);
                    let h_r = catalog
                        .route_collection_write("hash_accounts", &h_keys, 300)
                        .expect("hash route");
                    hash_ds.insert(h_r.range_id, row.clone());

                    let r_keys = BTreeMap::from([(
                        "ts".to_owned(),
                        Some(PartitionKeyValue::TimestampNs(ts)),
                    )]);
                    let r_r = catalog
                        .route_collection_write("range_events", &r_keys, 300)
                        .expect("range route");
                    range_ds.insert(r_r.range_id, row.clone());

                    let rn_r = catalog
                        .route_collection_write("range_events_nullable", &r_keys, 300)
                        .expect("range null route");
                    range_null_ds.insert(rn_r.range_id, row.clone());

                    let l_keys = BTreeMap::from([(
                        "region".to_owned(),
                        Some(PartitionKeyValue::Text(region.to_owned())),
                    )]);
                    let l_r = catalog
                        .route_collection_write("list_customers", &l_keys, 300)
                        .expect("list route");
                    list_ds.insert(l_r.range_id, row.clone());

                    if region != "ap-south-1" {
                        let c_keys = BTreeMap::from([
                            (
                                "region".to_owned(),
                                Some(PartitionKeyValue::Text(region.to_owned())),
                            ),
                            ("ts".to_owned(), Some(PartitionKeyValue::TimestampNs(ts))),
                            (
                                "tenant".to_owned(),
                                Some(PartitionKeyValue::Text(tenant.to_owned())),
                            ),
                        ]);
                        let c_r = catalog
                            .route_collection_write("composite_metrics", &c_keys, 300)
                            .expect("composite route");
                        comp_ds.insert(c_r.range_id, row);
                    }
                }
            }
        }
        let null_row = OracleRow {
            row_id,
            tenant: Some("null_tenant".to_owned()),
            region: None,
            ts: None,
            score: 99,
        };
        let null_keys = BTreeMap::from([("ts".to_owned(), None)]);
        let null_r = catalog
            .route_collection_write("range_events_nullable", &null_keys, 300)
            .expect("null row routes to null partition");
        assert_eq!(null_r.range_id, 209);
        range_null_ds.insert(209, null_row);
        (hash_ds, range_ds, range_null_ds, list_ds, comp_ds)
    }

    fn verify_hash_oracle_queries(catalog: &PartitionCatalog, ds: &OracleDataset) {
        let h_point = catalog
            .plan_pruned_scatter(
                "hash_accounts",
                &ScatterPredicate::Eq {
                    column: "tenant".to_owned(),
                    value: PartitionKeyValue::Text("acme".to_owned()),
                },
            )
            .expect("hash point");
        assert_eq!(h_point.target_range_ids.len(), 1);
        assert!(!h_point.is_full_scatter && !h_point.trace.has_scatter());
        assert!(h_point
            .trace
            .touches_exact_ranges(&h_point.target_range_ids));
        execute_plan_against_shards(&h_point, &ds.shards, &ds.oracle, |r| {
            r.tenant.as_deref() == Some("acme")
        });

        let h_in = catalog
            .plan_pruned_scatter(
                "hash_accounts",
                &ScatterPredicate::InList {
                    column: "tenant".to_owned(),
                    values: vec![
                        PartitionKeyValue::Text("acme".to_owned()),
                        PartitionKeyValue::Text("beta".to_owned()),
                    ],
                },
            )
            .expect("hash in");
        assert!(!h_in.is_full_scatter && h_in.target_range_ids.len() <= 2);
        execute_plan_against_shards(&h_in, &ds.shards, &ds.oracle, |r| {
            matches!(r.tenant.as_deref(), Some("acme" | "beta"))
        });

        let h_cmp = catalog
            .plan_pruned_scatter(
                "hash_accounts",
                &ScatterPredicate::Compare {
                    column: "tenant".to_owned(),
                    op: RangeCompareOp::Ge,
                    value: PartitionKeyValue::Text("delta".to_owned()),
                },
            )
            .expect("hash cmp");
        assert!(h_cmp.is_full_scatter && h_cmp.target_range_ids == vec![100, 101, 102, 103]);
        assert!(h_cmp.trace.has_scatter());
        execute_plan_against_shards(&h_cmp, &ds.shards, &ds.oracle, |r| {
            r.tenant.as_deref().is_some_and(|t| t >= "delta")
        });
    }

    fn verify_range_oracle_queries(
        catalog: &PartitionCatalog,
        ds: &OracleDataset,
        null_ds: &OracleDataset,
    ) {
        let cases: [(RangeCompareOp, i64, Vec<u64>, fn(i64) -> bool); 4] = [
            (RangeCompareOp::Ge, 200, vec![202], |t| t >= 200),
            (RangeCompareOp::Gt, 199, vec![202], |t| t > 199),
            (RangeCompareOp::Lt, 100, vec![200], |t| t < 100),
            (RangeCompareOp::Le, 100, vec![200, 201], |t| t <= 100),
        ];
        for (op, bound, expected_ids, pred_fn) in cases {
            let plan = catalog
                .plan_pruned_scatter(
                    "range_events",
                    &ScatterPredicate::Compare {
                        column: "ts".to_owned(),
                        op,
                        value: PartitionKeyValue::TimestampNs(bound),
                    },
                )
                .expect("range compare");
            assert!(!plan.is_full_scatter && plan.target_range_ids == expected_ids);
            assert!(plan.trace.touches_exact_ranges(&expected_ids));
            execute_plan_against_shards(&plan, &ds.shards, &ds.oracle, |r| {
                r.ts.is_some_and(pred_fn)
            });
        }

        let r_between = catalog
            .plan_pruned_scatter(
                "range_events",
                &ScatterPredicate::Between {
                    column: "ts".to_owned(),
                    low: PartitionKeyValue::TimestampNs(100),
                    high: PartitionKeyValue::TimestampNs(199),
                },
            )
            .expect("between 100..=199");
        assert_eq!(r_between.target_range_ids, vec![201]);
        assert!(r_between.trace.touches_exact_ranges(&[201]));
        execute_plan_against_shards(&r_between, &ds.shards, &ds.oracle, |r| {
            r.ts.is_some_and(|t| (100..=199).contains(&t))
        });

        let r_null_fallback = catalog
            .plan_pruned_scatter(
                "range_events",
                &ScatterPredicate::IsNull {
                    column: "ts".to_owned(),
                },
            )
            .expect("is null fallback");
        assert!(r_null_fallback.is_full_scatter && r_null_fallback.trace.has_scatter());
        assert_eq!(r_null_fallback.target_range_ids, vec![200, 201, 202]);
        execute_plan_against_shards(&r_null_fallback, &ds.shards, &ds.oracle, |r| r.ts.is_none());

        let r_null_pruned = catalog
            .plan_pruned_scatter(
                "range_events_nullable",
                &ScatterPredicate::IsNull {
                    column: "ts".to_owned(),
                },
            )
            .expect("is null pruned");
        assert!(!r_null_pruned.is_full_scatter && r_null_pruned.target_range_ids == vec![209]);
        assert!(r_null_pruned.trace.touches_exact_ranges(&[209]));
        execute_plan_against_shards(&r_null_pruned, &null_ds.shards, &null_ds.oracle, |r| {
            r.ts.is_none()
        });
    }

    fn verify_list_and_composite_oracle_queries(
        catalog: &PartitionCatalog,
        list_ds: &OracleDataset,
        comp_ds: &OracleDataset,
    ) {
        let l_in = catalog
            .plan_pruned_scatter(
                "list_customers",
                &ScatterPredicate::InList {
                    column: "region".to_owned(),
                    values: vec![
                        PartitionKeyValue::Text("eu-west-1".to_owned()),
                        PartitionKeyValue::Text("ap-south-1".to_owned()),
                    ],
                },
            )
            .expect("list in");
        assert!(!l_in.is_full_scatter && l_in.target_range_ids == vec![302, 300]);
        assert!(l_in.trace.touches_exact_ranges(&[300, 302]));
        execute_plan_against_shards(&l_in, &list_ds.shards, &list_ds.oracle, |r| {
            matches!(r.region.as_deref(), Some("eu-west-1" | "ap-south-1"))
        });

        let l_or_non_part = catalog
            .plan_pruned_scatter(
                "list_customers",
                &ScatterPredicate::Or(vec![
                    ScatterPredicate::Eq {
                        column: "region".to_owned(),
                        value: PartitionKeyValue::Text("eu-west-1".to_owned()),
                    },
                    ScatterPredicate::NonPrunable {
                        reason: "score > 70".to_owned(),
                    },
                ]),
            )
            .expect("list or non-partition");
        assert!(l_or_non_part.is_full_scatter && l_or_non_part.trace.has_scatter());
        assert!(l_or_non_part.trace.touches_exact_ranges(&[300, 301, 302]));
        execute_plan_against_shards(&l_or_non_part, &list_ds.shards, &list_ds.oracle, |r| {
            r.region.as_deref() == Some("eu-west-1") || r.score > 70
        });

        let c_region_ts = catalog
            .plan_pruned_scatter(
                "composite_metrics",
                &ScatterPredicate::And(vec![
                    ScatterPredicate::Eq {
                        column: "region".to_owned(),
                        value: PartitionKeyValue::Text("eu-west-1".to_owned()),
                    },
                    ScatterPredicate::Between {
                        column: "ts".to_owned(),
                        low: PartitionKeyValue::TimestampNs(100),
                        high: PartitionKeyValue::TimestampNs(199),
                    },
                ]),
            )
            .expect("composite (region, ts)");
        assert!(!c_region_ts.is_full_scatter && c_region_ts.target_range_ids == vec![402, 403]);
        assert!(c_region_ts.trace.touches_exact_ranges(&[402, 403]));
        execute_plan_against_shards(&c_region_ts, &comp_ds.shards, &comp_ds.oracle, |r| {
            r.region.as_deref() == Some("eu-west-1")
                && r.ts.is_some_and(|t| (100..=199).contains(&t))
        });

        let c_point = catalog
            .plan_pruned_scatter(
                "composite_metrics",
                &ScatterPredicate::And(vec![
                    ScatterPredicate::Eq {
                        column: "region".to_owned(),
                        value: PartitionKeyValue::Text("us-east-1".to_owned()),
                    },
                    ScatterPredicate::Eq {
                        column: "ts".to_owned(),
                        value: PartitionKeyValue::TimestampNs(250),
                    },
                    ScatterPredicate::Eq {
                        column: "tenant".to_owned(),
                        value: PartitionKeyValue::Text("acme".to_owned()),
                    },
                ]),
            )
            .expect("composite point");
        assert!(!c_point.is_full_scatter && c_point.target_range_ids.len() == 1);
        assert!(c_point.trace.touches_only_ranges(&[410, 411]));
        assert_eq!(c_point.trace.touches()[0].kind, RangeTouchKind::PointRead);
        execute_plan_against_shards(&c_point, &comp_ds.shards, &comp_ds.oracle, |r| {
            r.region.as_deref() == Some("us-east-1")
                && r.ts == Some(250)
                && r.tenant.as_deref() == Some("acme")
        });

        let c_or_fallback = catalog
            .plan_pruned_scatter(
                "composite_metrics",
                &ScatterPredicate::Or(vec![
                    ScatterPredicate::Eq {
                        column: "region".to_owned(),
                        value: PartitionKeyValue::Text("eu-west-1".to_owned()),
                    },
                    ScatterPredicate::Eq {
                        column: "score".to_owned(),
                        value: PartitionKeyValue::TimestampNs(42),
                    },
                ]),
            )
            .expect("composite or fallback");
        assert!(c_or_fallback.is_full_scatter && c_or_fallback.target_range_ids.len() == 12);
        assert!(c_or_fallback.trace.has_scatter());
        execute_plan_against_shards(&c_or_fallback, &comp_ds.shards, &comp_ds.oracle, |r| {
            r.region.as_deref() == Some("eu-west-1") || r.score == 42
        });
    }

    #[test]
    fn differential_oracle_pruned_scatter_across_hash_range_list_and_composite() {
        let catalog = build_oracle_catalog();
        assert!(catalog.collection_spec("hash_accounts").is_some());
        assert_eq!(
            catalog
                .collection_ranges("composite_metrics")
                .expect("invariant: registered")
                .len(),
            12
        );
        let (hash_ds, range_ds, range_null_ds, list_ds, comp_ds) =
            populate_oracle_datasets(&catalog);
        verify_hash_oracle_queries(&catalog, &hash_ds);
        verify_range_oracle_queries(&catalog, &range_ds, &range_null_ds);
        verify_list_and_composite_oracle_queries(&catalog, &list_ds, &comp_ds);
    }

    #[test]
    fn text_range_pruning_handles_strict_bounds_between_and_contradictions() {
        let mut catalog = PartitionCatalog::default();
        let ranges = vec![
            PartitionRangeMapping::for_text_range(
                500,
                Some(LogicalPartitionId::new("a_m").expect("pid")),
                "n1",
                1,
                None,
                Some("m".to_owned()),
            )
            .expect("r500"),
            PartitionRangeMapping::for_text_range(
                501,
                Some(LogicalPartitionId::new("m_z").expect("pid")),
                "n2",
                1,
                Some("m".to_owned()),
                None,
            )
            .expect("r501"),
        ];
        catalog
            .register_collection(
                "text_directory",
                PartitionSpec::Range {
                    column: "slug".to_owned(),
                    window_ns: None,
                    retention_cutoff_ns: None,
                    has_null_partition: false,
                },
                ranges,
            )
            .expect("register text_directory");

        let gt_m = catalog
            .plan_pruned_scatter(
                "text_directory",
                &ScatterPredicate::Compare {
                    column: "slug".to_owned(),
                    op: RangeCompareOp::Gt,
                    value: PartitionKeyValue::Text("m".to_owned()),
                },
            )
            .expect("gt m");
        assert_eq!(gt_m.target_range_ids, vec![501]);

        let le_m = catalog
            .plan_pruned_scatter(
                "text_directory",
                &ScatterPredicate::Compare {
                    column: "slug".to_owned(),
                    op: RangeCompareOp::Le,
                    value: PartitionKeyValue::Text("m".to_owned()),
                },
            )
            .expect("le m");
        assert_eq!(le_m.target_range_ids, vec![500, 501]);

        let empty_between = catalog
            .plan_pruned_scatter(
                "text_directory",
                &ScatterPredicate::Between {
                    column: "slug".to_owned(),
                    low: PartitionKeyValue::Text("z".to_owned()),
                    high: PartitionKeyValue::Text("a".to_owned()),
                },
            )
            .expect("inverted between");
        assert!(!empty_between.is_full_scatter && empty_between.target_range_ids.is_empty());
        assert!(empty_between.trace.is_empty());
    }

    #[test]
    fn leg_cut_v2_rejects_malformed_envelopes_and_excessive_predicate_depth() {
        assert!(LegCutV2::decode("wrong_prefix:{}").is_err());
        let bad_version = LegCutV2 {
            version: 1,
            collection: "orders".to_owned(),
            owner_id: "n1".to_owned(),
            pruned: true,
            ranges: vec![LegCutV2Range {
                range_id: 1,
                logical_partition_id: None,
                bounds: RangeBounds::full(),
                ownership_epoch: 1,
            }],
        };
        assert!(bad_version.encode().is_err());

        let zero_epoch = LegCutV2 {
            version: LEG_CUT_V2_VERSION,
            collection: "orders".to_owned(),
            owner_id: "n1".to_owned(),
            pruned: true,
            ranges: vec![LegCutV2Range {
                range_id: 1,
                logical_partition_id: None,
                bounds: RangeBounds::full(),
                ownership_epoch: 0,
            }],
        };
        assert!(zero_epoch.encode().is_err());

        // Single-collection PartitionCatalog also supports plan_pruned_scatter directly.
        let single_catalog = build_metrics_catalog(Some(0));
        let mut deep = ScatterPredicate::Unbounded;
        for _ in 0..=SCATTER_PREDICATE_MAX_DEPTH {
            deep = ScatterPredicate::And(vec![deep]);
        }
        assert!(single_catalog
            .plan_pruned_scatter("metrics", &deep)
            .is_err());

        let single_pruned = single_catalog
            .plan_pruned_scatter(
                "metrics",
                &ScatterPredicate::And(vec![
                    ScatterPredicate::Eq {
                        column: "source_region".to_owned(),
                        value: PartitionKeyValue::Text("eu-west-1".to_owned()),
                    },
                    ScatterPredicate::Compare {
                        column: "observed_at".to_owned(),
                        op: RangeCompareOp::Ge,
                        value: PartitionKeyValue::TimestampNs(HOUR_NS),
                    },
                    ScatterPredicate::Compare {
                        column: "observed_at".to_owned(),
                        op: RangeCompareOp::Lt,
                        value: PartitionKeyValue::TimestampNs(2 * HOUR_NS),
                    },
                ]),
            )
            .expect("single-collection catalog prunes via LEG_CUT_V2");
        assert!(!single_pruned.is_full_scatter);
        assert!(single_pruned
            .trace
            .touches_exact_ranges(&[1_004, 1_005, 1_006, 1_007]));
    }
}
