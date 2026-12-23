//! Exact Top-K Block Occlusion Culling (`M-17` Pillar 3).
//!
//! Skips entire [`SOA_L2_CHUNK_ROWS`] (`2,048`-row) columnar chunks — and whole
//! sealed `RDCC` blocks — whose min/max zone-map mathematically proves no row
//! inside the chunk can enter the current bounded Top-K heap.
//!
//! ## Exactness Guarantees
//!
//! - **Strict inequality for occlusion:** a chunk is culled only when its
//!   optimistic best bound on the leading `ORDER BY` column is *strictly worse*
//!   than the worst row currently in the full Top-K heap (`zone.min > worst`
//!   for `ASC`, `zone.max < worst` for `DESC`). Boundary ties are always
//!   scanned so secondary `ORDER BY` keys and deterministic `(batch_idx, row_idx)`
//!   tie-breaking match a full sort bit-for-bit.
//! - **Exact `NULLS FIRST` / `NULLS LAST`:** chunks containing `NULL`s are never
//!   occluded under `NullsFirst` (and `NULL`s are safely ignored under
//!   `NullsLast` once the heap boundary is non-null; all-`NULL` chunks are
//!   occluded immediately once the heap boundary is non-null under `NullsLast`,
//!   and non-null chunks are occluded immediately once the heap boundary is
//!   `NULL` under `NullsFirst`).
//! - **NaN safety:** any floating-point chunk with `has_nan == true` (or a `NaN`
//!   heap boundary) disables occlusion for that check and scans normally.

use std::cmp::Ordering;
use std::collections::BinaryHeap;
use std::ops::Range;
use std::sync::Arc;

use reddb_types::types::DataType;

use super::super::column_batch::{
    ColumnBatch, ColumnKind, ColumnVector, Schema, ValueRef, BATCH_SIZE,
};
use super::filter::{evaluate_selection_vector, Predicate};

/// L2-resident chunk width (`2,048` rows) used for zone-map block occlusion.
pub const SOA_L2_CHUNK_ROWS: usize = BATCH_SIZE;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SortDirection {
    Asc,
    Desc,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NullsOrder {
    NullsFirst,
    NullsLast,
}

impl NullsOrder {
    /// Standard PostgreSQL default: `ASC` -> `NULLS LAST`, `DESC` -> `NULLS FIRST`.
    #[inline]
    pub const fn default_for(direction: SortDirection) -> Self {
        match direction {
            SortDirection::Asc => Self::NullsLast,
            SortDirection::Desc => Self::NullsFirst,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SortKeySpec {
    pub column: usize,
    pub direction: SortDirection,
    pub nulls: NullsOrder,
}

impl SortKeySpec {
    #[inline]
    pub const fn asc(column: usize) -> Self {
        Self {
            column,
            direction: SortDirection::Asc,
            nulls: NullsOrder::NullsLast,
        }
    }

    #[inline]
    pub const fn desc(column: usize) -> Self {
        Self {
            column,
            direction: SortDirection::Desc,
            nulls: NullsOrder::NullsFirst,
        }
    }

    #[inline]
    pub const fn with_nulls(mut self, nulls: NullsOrder) -> Self {
        self.nulls = nulls;
        self
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopKSpec {
    pub order_by: Vec<SortKeySpec>,
    pub limit: usize,
    pub offset: usize,
}

impl TopKSpec {
    pub fn new(order_by: Vec<SortKeySpec>, limit: usize) -> Self {
        Self {
            order_by,
            limit,
            offset: 0,
        }
    }

    pub fn with_offset(mut self, offset: usize) -> Self {
        self.offset = offset;
        self
    }

    #[inline]
    pub fn heap_capacity(&self) -> usize {
        self.limit.saturating_add(self.offset)
    }
}

/// Telemetry proving exact Top-K block occlusion savings.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TopKStats {
    pub chunks_total: usize,
    pub chunks_scanned: usize,
    pub chunks_occluded: usize,
    pub rows_examined: usize,
    pub rows_emitted: usize,
}

/// Non-null min/max bounds for one column slice inside a `2,048`-row chunk.
#[derive(Debug, Clone, PartialEq)]
pub enum ZoneBound {
    Int64 { min: i64, max: i64 },
    Float64 { min: f64, max: f64, has_nan: bool },
    Bool { min: bool, max: bool },
    Text { min: String, max: String },
}

/// Min/max/null zone-map summarizing a single [`SOA_L2_CHUNK_ROWS`] chunk or
/// `RDCC` columnar block on the leading `ORDER BY` column.
#[derive(Debug, Clone, PartialEq)]
pub struct ChunkZoneMap {
    /// `None` iff every row in the chunk is `NULL` (or `row_count == 0`).
    pub bound: Option<ZoneBound>,
    pub null_count: usize,
    pub row_count: usize,
}

impl ChunkZoneMap {
    /// Compute exact min/max/null bounds over `range` of `col`.
    pub fn from_column_range(col: &ColumnVector, range: Range<usize>) -> Self {
        let start = range.start.min(col.len());
        let end = range.end.min(col.len());
        let row_count = end.saturating_sub(start);
        if row_count == 0 {
            return Self {
                bound: None,
                null_count: 0,
                row_count: 0,
            };
        }
        let mut null_count = 0usize;
        match col {
            ColumnVector::Int64 { data, validity } => {
                let mut min_v = i64::MAX;
                let mut max_v = i64::MIN;
                let mut any = false;
                for (row, &v) in data[..end].iter().enumerate().skip(start) {
                    let valid = validity
                        .as_ref()
                        .and_then(|v| v.get(row).copied())
                        .unwrap_or(true);
                    if !valid {
                        null_count += 1;
                        continue;
                    }
                    if !any {
                        min_v = v;
                        max_v = v;
                        any = true;
                    } else {
                        if v < min_v {
                            min_v = v;
                        }
                        if v > max_v {
                            max_v = v;
                        }
                    }
                }
                Self {
                    bound: any.then_some(ZoneBound::Int64 {
                        min: min_v,
                        max: max_v,
                    }),
                    null_count,
                    row_count,
                }
            }
            ColumnVector::Float64 { data, validity } => {
                let mut min_v = f64::INFINITY;
                let mut max_v = f64::NEG_INFINITY;
                let mut has_nan = false;
                let mut any = false;
                for (row, &v) in data[..end].iter().enumerate().skip(start) {
                    let valid = validity
                        .as_ref()
                        .and_then(|v| v.get(row).copied())
                        .unwrap_or(true);
                    if !valid {
                        null_count += 1;
                        continue;
                    }
                    if v.is_nan() {
                        has_nan = true;
                        any = true;
                        continue;
                    }
                    if !any
                        || min_v.is_infinite()
                            && min_v.is_sign_positive()
                            && max_v.is_infinite()
                            && max_v.is_sign_negative()
                    {
                        min_v = v;
                        max_v = v;
                        any = true;
                    } else {
                        if v < min_v {
                            min_v = v;
                        }
                        if v > max_v {
                            max_v = v;
                        }
                    }
                }
                Self {
                    bound: any.then_some(ZoneBound::Float64 {
                        min: min_v,
                        max: max_v,
                        has_nan,
                    }),
                    null_count,
                    row_count,
                }
            }
            ColumnVector::Bool { data, validity } => {
                let mut min_v = true;
                let mut max_v = false;
                let mut any = false;
                for (row, &v) in data[..end].iter().enumerate().skip(start) {
                    let valid = validity
                        .as_ref()
                        .and_then(|v| v.get(row).copied())
                        .unwrap_or(true);
                    if !valid {
                        null_count += 1;
                        continue;
                    }
                    if !any {
                        min_v = v;
                        max_v = v;
                        any = true;
                    } else {
                        min_v &= v;
                        max_v |= v;
                    }
                }
                Self {
                    bound: any.then_some(ZoneBound::Bool {
                        min: min_v,
                        max: max_v,
                    }),
                    null_count,
                    row_count,
                }
            }
            ColumnVector::Text { data, validity } => {
                let mut min_s: Option<&str> = None;
                let mut max_s: Option<&str> = None;
                for (row, value) in data[..end].iter().enumerate().skip(start) {
                    let valid = validity
                        .as_ref()
                        .and_then(|v| v.get(row).copied())
                        .unwrap_or(true);
                    if !valid {
                        null_count += 1;
                        continue;
                    }
                    let s = value.as_str();
                    min_s = Some(match min_s {
                        Some(cur) if cur <= s => cur,
                        _ => s,
                    });
                    max_s = Some(match max_s {
                        Some(cur) if cur >= s => cur,
                        _ => s,
                    });
                }
                Self {
                    bound: min_s.zip(max_s).map(|(mn, mx)| ZoneBound::Text {
                        min: mn.to_string(),
                        max: mx.to_string(),
                    }),
                    null_count,
                    row_count,
                }
            }
        }
    }

    /// Build a chunk zone-map directly from an `RDCC` `GranuleIndex` blob
    /// without decompressing the column stream.
    ///
    /// Note: `RDCC` numeric columns are non-nullable (`null_count = 0`).
    /// For `UnsignedInteger` / `Timestamp` / `Duration`, the batch layer
    /// reinterprets raw `u64` bytes as `i64`; if any granule crosses the
    /// `i64::MAX` sign boundary (`raw > i64::MAX as u64`), returns `None` to
    /// conservatively disable occlusion rather than mis-compare signed vs
    /// unsigned order.
    pub fn from_rdcc_granule_index(
        logical_type: u8,
        row_count: usize,
        gi: &reddb_file::ColumnBlockGranuleIndex,
    ) -> Option<Self> {
        if row_count == 0 {
            return Some(Self {
                bound: None,
                null_count: 0,
                row_count: 0,
            });
        }
        if gi.value_width != 8 || gi.granules.is_empty() {
            return None;
        }
        let dt = DataType::from_byte(logical_type)?;
        match dt {
            DataType::Integer => {
                let mut min_v = i64::MAX;
                let mut max_v = i64::MIN;
                for g in &gi.granules {
                    let g_min = i64::from_le_bytes(g.min.as_slice().try_into().ok()?);
                    let g_max = i64::from_le_bytes(g.max.as_slice().try_into().ok()?);
                    if g_min < min_v {
                        min_v = g_min;
                    }
                    if g_max > max_v {
                        max_v = g_max;
                    }
                }
                Some(Self {
                    bound: Some(ZoneBound::Int64 {
                        min: min_v,
                        max: max_v,
                    }),
                    null_count: 0,
                    row_count,
                })
            }
            DataType::UnsignedInteger | DataType::Timestamp | DataType::Duration => {
                let mut min_u = u64::MAX;
                let mut max_u = 0u64;
                for g in &gi.granules {
                    let g_min = u64::from_le_bytes(g.min.as_slice().try_into().ok()?);
                    let g_max = u64::from_le_bytes(g.max.as_slice().try_into().ok()?);
                    if g_min < min_u {
                        min_u = g_min;
                    }
                    if g_max > max_u {
                        max_u = g_max;
                    }
                }
                if max_u > i64::MAX as u64 {
                    return None;
                }
                Some(Self {
                    bound: Some(ZoneBound::Int64 {
                        min: min_u as i64,
                        max: max_u as i64,
                    }),
                    null_count: 0,
                    row_count,
                })
            }
            DataType::Float => {
                let mut min_v = f64::INFINITY;
                let mut max_v = f64::NEG_INFINITY;
                let mut has_nan = false;
                for g in &gi.granules {
                    let g_min = f64::from_le_bytes(g.min.as_slice().try_into().ok()?);
                    let g_max = f64::from_le_bytes(g.max.as_slice().try_into().ok()?);
                    if g_min.is_nan() || g_max.is_nan() {
                        has_nan = true;
                        continue;
                    }
                    if g_min < min_v {
                        min_v = g_min;
                    }
                    if g_max > max_v {
                        max_v = g_max;
                    }
                }
                Some(Self {
                    bound: Some(ZoneBound::Float64 {
                        min: min_v,
                        max: max_v,
                        has_nan,
                    }),
                    null_count: 0,
                    row_count,
                })
            }
            _ => None,
        }
    }
}

/// Owned scalar value used for Top-K heap entries & occlusion threshold comparisons.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum SortCell {
    Int64(i64),
    Float64(f64),
    Bool(bool),
    Text(String),
    Null,
}

impl SortCell {
    fn from_value_ref(v: ValueRef<'_>) -> Self {
        match v {
            ValueRef::Int64(x) => Self::Int64(x),
            ValueRef::Float64(x) => Self::Float64(x),
            ValueRef::Bool(x) => Self::Bool(x),
            ValueRef::Text(x) => Self::Text(x.to_string()),
            ValueRef::Null => Self::Null,
        }
    }

    #[inline]
    fn is_null(&self) -> bool {
        matches!(self, Self::Null)
    }

    #[inline]
    fn is_nan(&self) -> bool {
        matches!(self, Self::Float64(v) if v.is_nan())
    }
}

/// SQL comparison of two non-null `SortCell`s in ascending order.
/// Follows PostgreSQL IEEE-754 total ordering (`-inf < finite < +inf < NaN`,
/// `-0.0 == +0.0` so ties on zero behave identically to SQL `=`).
fn cmp_non_null_asc(a: &SortCell, b: &SortCell) -> Ordering {
    match (a, b) {
        (SortCell::Int64(x), SortCell::Int64(y)) => x.cmp(y),
        (SortCell::Float64(x), SortCell::Float64(y)) => cmp_f64_sql_asc(*x, *y),
        (SortCell::Bool(x), SortCell::Bool(y)) => x.cmp(y),
        (SortCell::Text(x), SortCell::Text(y)) => x.cmp(y),
        _ => Ordering::Equal,
    }
}

#[inline]
fn cmp_f64_sql_asc(a: f64, b: f64) -> Ordering {
    match (a.is_nan(), b.is_nan()) {
        (true, true) => Ordering::Equal,
        (true, false) => Ordering::Greater,
        (false, true) => Ordering::Less,
        (false, false) => a.partial_cmp(&b).unwrap_or(Ordering::Equal),
    }
}

/// Compare two cells under `(direction, nulls)`: returns `Ordering::Less` when
/// `a` should appear BEFORE (is better than) `b` in the final Top-K result.
fn cmp_cell_sql(a: &SortCell, b: &SortCell, spec: &SortKeySpec) -> Ordering {
    match (a.is_null(), b.is_null()) {
        (true, true) => Ordering::Equal,
        (true, false) => match spec.nulls {
            NullsOrder::NullsFirst => Ordering::Less,
            NullsOrder::NullsLast => Ordering::Greater,
        },
        (false, true) => match spec.nulls {
            NullsOrder::NullsFirst => Ordering::Greater,
            NullsOrder::NullsLast => Ordering::Less,
        },
        (false, false) => {
            let base = cmp_non_null_asc(a, b);
            match spec.direction {
                SortDirection::Asc => base,
                SortDirection::Desc => base.reverse(),
            }
        }
    }
}

/// Exact zone-map occlusion predicate: returns `true` ONLY when every row in
/// `zone` is mathematically guaranteed to sort *strictly after* `worst_lead`
/// under `lead_key` (never dropping a better row or a boundary tie).
pub(crate) fn can_occlude_chunk(
    zone: &ChunkZoneMap,
    worst_lead: &SortCell,
    lead_key: &SortKeySpec,
) -> bool {
    if zone.row_count == 0 {
        return true;
    }
    if worst_lead.is_nan() {
        return false;
    }
    if matches!(zone.bound, Some(ZoneBound::Float64 { has_nan: true, .. })) {
        return false;
    }

    match lead_key.nulls {
        NullsOrder::NullsFirst => {
            if zone.null_count > 0 {
                // Chunk contains NULLs: under NullsFirst they either beat a
                // non-null boundary or tie a NULL boundary on secondary keys.
                return false;
            }
            if worst_lead.is_null() {
                // Heap's worst entry is NULL, and chunk has zero NULLs -> every
                // row in chunk sorts strictly after NULL.
                return true;
            }
        }
        NullsOrder::NullsLast => {
            if worst_lead.is_null() {
                // Heap's worst entry is NULL: non-nulls beat it, and NULLs tie
                // it on secondary keys -> cannot safely occlude.
                return false;
            }
            if zone.bound.is_none() {
                // Chunk is all-NULL while heap boundary is non-null -> every
                // row in chunk sorts strictly after the heap boundary.
                return true;
            }
        }
    }

    let Some(bound) = &zone.bound else {
        return false;
    };

    // Strict inequality on the leading column: ties are NEVER occluded so
    // secondary ORDER BY columns & stable row tie-breaking stay 100% exact.
    match (bound, worst_lead) {
        (ZoneBound::Int64 { min, max }, SortCell::Int64(w)) => match lead_key.direction {
            SortDirection::Asc => *min > *w,
            SortDirection::Desc => *max < *w,
        },
        (ZoneBound::Float64 { min, max, .. }, SortCell::Float64(w)) => match lead_key.direction {
            SortDirection::Asc => *min > *w,
            SortDirection::Desc => *max < *w,
        },
        (ZoneBound::Bool { min, max }, SortCell::Bool(w)) => match lead_key.direction {
            SortDirection::Asc => *min && !*w,
            SortDirection::Desc => !*max && *w,
        },
        (ZoneBound::Text { min, max }, SortCell::Text(w)) => match lead_key.direction {
            SortDirection::Asc => min.as_str() > w.as_str(),
            SortDirection::Desc => max.as_str() < w.as_str(),
        },
        _ => false,
    }
}

/// Optimistic best-first ranking key so the chunk most likely to establish a
/// tight Top-K boundary is scanned first, maximizing occlusion of later chunks.
fn cmp_zones_best_first(
    a: Option<&ChunkZoneMap>,
    b: Option<&ChunkZoneMap>,
    lead_key: &SortKeySpec,
) -> Ordering {
    let (Some(za), Some(zb)) = (a, b) else {
        // Unknown zone-maps scan early so they don't delay boundary tightening.
        return match (a.is_some(), b.is_some()) {
            (false, true) => Ordering::Less,
            (true, false) => Ordering::Greater,
            _ => Ordering::Equal,
        };
    };

    let best_cell = |z: &ChunkZoneMap| -> SortCell {
        if lead_key.nulls == NullsOrder::NullsFirst && z.null_count > 0 {
            return SortCell::Null;
        }
        match &z.bound {
            None => SortCell::Null,
            Some(ZoneBound::Int64 { min, max }) => match lead_key.direction {
                SortDirection::Asc => SortCell::Int64(*min),
                SortDirection::Desc => SortCell::Int64(*max),
            },
            Some(ZoneBound::Float64 { min, max, has_nan }) => {
                if *has_nan {
                    SortCell::Float64(f64::NAN)
                } else {
                    match lead_key.direction {
                        SortDirection::Asc => SortCell::Float64(*min),
                        SortDirection::Desc => SortCell::Float64(*max),
                    }
                }
            }
            Some(ZoneBound::Bool { min, max }) => match lead_key.direction {
                SortDirection::Asc => SortCell::Bool(*min),
                SortDirection::Desc => SortCell::Bool(*max),
            },
            Some(ZoneBound::Text { min, max }) => match lead_key.direction {
                SortDirection::Asc => SortCell::Text(min.clone()),
                SortDirection::Desc => SortCell::Text(max.clone()),
            },
        }
    };

    cmp_cell_sql(&best_cell(za), &best_cell(zb), lead_key)
}

#[derive(Debug, Clone)]
struct TopKEntry {
    sort_keys: Vec<SortCell>,
    row_values: Vec<SortCell>,
    batch_idx: usize,
    row_idx: usize,
    order_by: Arc<[SortKeySpec]>,
}

impl TopKEntry {
    /// Total SQL order: `Less` means `self` appears BEFORE `other` in output.
    fn cmp_sql(&self, other: &Self) -> Ordering {
        for ((a, b), spec) in self
            .sort_keys
            .iter()
            .zip(other.sort_keys.iter())
            .zip(self.order_by.iter())
        {
            let ord = cmp_cell_sql(a, b, spec);
            if ord != Ordering::Equal {
                return ord;
            }
        }
        self.batch_idx
            .cmp(&other.batch_idx)
            .then_with(|| self.row_idx.cmp(&other.row_idx))
    }
}

impl PartialEq for TopKEntry {
    fn eq(&self, other: &Self) -> bool {
        self.cmp_sql(other) == Ordering::Equal
    }
}

impl Eq for TopKEntry {}

impl PartialOrd for TopKEntry {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// `BinaryHeap` pops the `Greater` element, so `Ord` matches `cmp_sql`:
/// the WORST element in the current Top-K set sits at `heap.peek()`.
impl Ord for TopKEntry {
    fn cmp(&self, other: &Self) -> Ordering {
        self.cmp_sql(other)
    }
}

/// Reusable bounded Top-K heap with zone-map block occlusion culling.
pub(crate) struct TopKHeap {
    spec: TopKSpec,
    order_by_arc: Arc<[SortKeySpec]>,
    heap: BinaryHeap<TopKEntry>,
    stats: TopKStats,
}

impl TopKHeap {
    pub(crate) fn new(spec: &TopKSpec) -> Self {
        let cap = spec.heap_capacity();
        Self {
            spec: spec.clone(),
            order_by_arc: Arc::from(spec.order_by.as_slice()),
            heap: BinaryHeap::with_capacity(cap.min(4096)),
            stats: TopKStats::default(),
        }
    }

    #[inline]
    pub(crate) fn is_full(&self) -> bool {
        self.heap.len() >= self.spec.heap_capacity()
    }

    #[inline]
    pub(crate) fn can_occlude(&self, zone: &ChunkZoneMap) -> bool {
        let Some(lead_key) = self.spec.order_by.first() else {
            return false;
        };
        if self.spec.heap_capacity() == 0 {
            return true;
        }
        if !self.is_full() {
            return false;
        }
        let Some(worst) = self.heap.peek() else {
            return false;
        };
        can_occlude_chunk(zone, &worst.sort_keys[0], lead_key)
    }

    #[inline]
    pub(crate) fn record_occluded(&mut self) {
        self.stats.chunks_total += 1;
        self.stats.chunks_occluded += 1;
    }

    /// Scan `range` of `batch` (filtering by `predicate` if provided) and fold
    /// surviving rows into the bounded Top-K heap.
    pub(crate) fn push_chunk(
        &mut self,
        batch: &ColumnBatch,
        batch_idx: usize,
        range: Range<usize>,
        predicate: Option<&Predicate>,
    ) {
        self.stats.chunks_total += 1;
        self.stats.chunks_scanned += 1;
        let cap = self.spec.heap_capacity();
        if cap == 0 || self.spec.order_by.is_empty() {
            return;
        }
        let start = range.start.min(batch.len());
        let end = range.end.min(batch.len());
        if start >= end {
            return;
        }

        if let Some(pred) = predicate {
            let sel = evaluate_selection_vector(batch, start..end, pred);
            self.stats.rows_examined += end - start;
            for &row_u32 in sel.as_slice() {
                self.observe_row(batch, batch_idx, row_u32 as usize, cap);
            }
        } else {
            self.stats.rows_examined += end - start;
            for row in start..end {
                self.observe_row(batch, batch_idx, row, cap);
            }
        }
    }

    #[inline]
    fn observe_row(&mut self, batch: &ColumnBatch, batch_idx: usize, row: usize, cap: usize) {
        let lead_spec = &self.spec.order_by[0];
        let lead_cell = SortCell::from_value_ref(batch.value(row, lead_spec.column));

        // Fast reject on leading sort key without materializing the full row
        // whenever the heap is full and the row is strictly worse than worst.
        if self.heap.len() >= cap {
            if let Some(worst) = self.heap.peek() {
                let lead_ord = cmp_cell_sql(&lead_cell, &worst.sort_keys[0], lead_spec);
                if lead_ord == Ordering::Greater {
                    return;
                }
            }
        }

        let mut sort_keys = Vec::with_capacity(self.spec.order_by.len());
        sort_keys.push(lead_cell);
        for key_spec in &self.spec.order_by[1..] {
            sort_keys.push(SortCell::from_value_ref(batch.value(row, key_spec.column)));
        }

        // Check full key + tie-breaker before materializing payload columns.
        if self.heap.len() >= cap {
            if let Some(worst) = self.heap.peek() {
                let mut ord = Ordering::Equal;
                for ((a, b), spec) in sort_keys
                    .iter()
                    .zip(worst.sort_keys.iter())
                    .zip(self.spec.order_by.iter())
                {
                    ord = cmp_cell_sql(a, b, spec);
                    if ord != Ordering::Equal {
                        break;
                    }
                }
                if ord == Ordering::Equal {
                    ord = batch_idx
                        .cmp(&worst.batch_idx)
                        .then_with(|| row.cmp(&worst.row_idx));
                }
                if ord != Ordering::Less {
                    return;
                }
            }
        }

        let mut row_values = Vec::with_capacity(batch.columns.len());
        for col_idx in 0..batch.columns.len() {
            row_values.push(SortCell::from_value_ref(batch.value(row, col_idx)));
        }
        let entry = TopKEntry {
            sort_keys,
            row_values,
            batch_idx,
            row_idx: row,
            order_by: Arc::clone(&self.order_by_arc),
        };
        if self.heap.len() < cap {
            self.heap.push(entry);
        } else {
            let _ = self.heap.pop();
            self.heap.push(entry);
        }
    }

    /// Drain the bounded heap in exact SQL `ORDER BY` order, apply `offset`/`limit`,
    /// and assemble the final compact [`ColumnBatch`].
    pub(crate) fn finish(mut self, schema: Arc<Schema>) -> (ColumnBatch, TopKStats) {
        let mut entries: Vec<TopKEntry> = self.heap.into_vec();
        entries.sort_by(TopKEntry::cmp_sql);
        let kept: Vec<TopKEntry> = entries
            .into_iter()
            .skip(self.spec.offset)
            .take(self.spec.limit)
            .collect();
        self.stats.rows_emitted = kept.len();
        let batch = materialize_entries(schema, &kept);
        (batch, self.stats)
    }
}

fn materialize_entries(schema: Arc<Schema>, entries: &[TopKEntry]) -> ColumnBatch {
    let n = entries.len();
    let mut columns = Vec::with_capacity(schema.len());
    for (col_idx, field) in schema.fields().iter().enumerate() {
        let has_null = entries.iter().any(|e| e.row_values[col_idx].is_null());
        let validity = if has_null || field.nullable {
            Some(
                entries
                    .iter()
                    .map(|e| !e.row_values[col_idx].is_null())
                    .collect::<Vec<bool>>(),
            )
        } else {
            None
        };
        let vec = match field.kind {
            ColumnKind::Int64 => {
                let mut data = Vec::with_capacity(n);
                for e in entries {
                    data.push(match e.row_values[col_idx] {
                        SortCell::Int64(v) => v,
                        _ => 0,
                    });
                }
                ColumnVector::Int64 { data, validity }
            }
            ColumnKind::Float64 => {
                let mut data = Vec::with_capacity(n);
                for e in entries {
                    data.push(match e.row_values[col_idx] {
                        SortCell::Float64(v) => v,
                        _ => 0.0,
                    });
                }
                ColumnVector::Float64 { data, validity }
            }
            ColumnKind::Bool => {
                let mut data = Vec::with_capacity(n);
                for e in entries {
                    data.push(match e.row_values[col_idx] {
                        SortCell::Bool(v) => v,
                        _ => false,
                    });
                }
                ColumnVector::Bool { data, validity }
            }
            ColumnKind::Text => {
                let mut data = Vec::with_capacity(n);
                for e in entries {
                    data.push(match &e.row_values[col_idx] {
                        SortCell::Text(s) => s.clone(),
                        _ => String::new(),
                    });
                }
                ColumnVector::Text { data, validity }
            }
        };
        columns.push(vec);
    }
    ColumnBatch::new(schema, columns)
}

/// Precompute [`ChunkZoneMap`]s for every [`SOA_L2_CHUNK_ROWS`] (`2,048`-row)
/// slice across `batches` on `lead_column`.
pub fn build_chunk_zone_maps(batches: &[ColumnBatch], lead_column: usize) -> Vec<ChunkZoneMap> {
    let mut zones = Vec::new();
    for batch in batches {
        let Some(col) = batch.columns.get(lead_column) else {
            continue;
        };
        let mut start = 0usize;
        while start < batch.len() {
            let end = (start + SOA_L2_CHUNK_ROWS).min(batch.len());
            zones.push(ChunkZoneMap::from_column_range(col, start..end));
            start = end;
        }
    }
    zones
}

/// Execute exact Top-K (`ORDER BY ... LIMIT [OFFSET]`) over one or more
/// [`ColumnBatch`]es partitioned into [`SOA_L2_CHUNK_ROWS`] (`2,048`-row) chunks,
/// skipping whole chunks whose zone-map proves no row can enter the Top-K heap.
///
/// When `precomputed_zones` is `Some`, its length must match the number of
/// `2,048`-row chunks across `batches` (as returned by [`build_chunk_zone_maps`]);
/// when `None`, chunk zone-maps are built automatically on the leading sort column.
pub fn batch_top_k_with_zones(
    batches: &[ColumnBatch],
    precomputed_zones: Option<&[ChunkZoneMap]>,
    predicate: Option<&Predicate>,
    spec: &TopKSpec,
) -> (ColumnBatch, TopKStats) {
    let Some(first_batch) = batches.first() else {
        return (
            ColumnBatch::empty(Arc::new(Schema::new(Vec::new()))),
            TopKStats::default(),
        );
    };
    let schema = Arc::clone(&first_batch.schema);
    if spec.limit == 0 || spec.order_by.is_empty() {
        return (ColumnBatch::empty(schema), TopKStats::default());
    }

    let lead_key = spec.order_by[0];
    let mut chunks: Vec<(usize, Range<usize>, Option<ChunkZoneMap>)> = Vec::new();
    let mut zone_cursor = 0usize;
    for (batch_idx, batch) in batches.iter().enumerate() {
        let mut start = 0usize;
        while start < batch.len() {
            let end = (start + SOA_L2_CHUNK_ROWS).min(batch.len());
            let zone = if let Some(zones) = precomputed_zones {
                let z = zones.get(zone_cursor).cloned();
                zone_cursor += 1;
                z
            } else {
                batch
                    .columns
                    .get(lead_key.column)
                    .map(|col| ChunkZoneMap::from_column_range(col, start..end))
            };
            chunks.push((batch_idx, start..end, zone));
            start = end;
        }
    }

    // Best-first ordering establishes the global boundary immediately so
    // dominated chunks are occluded before scanning a single row.
    let mut order: Vec<usize> = (0..chunks.len()).collect();
    order.sort_by(|&ia, &ib| {
        cmp_zones_best_first(chunks[ia].2.as_ref(), chunks[ib].2.as_ref(), &lead_key)
            .then_with(|| ia.cmp(&ib))
    });

    let mut heap = TopKHeap::new(spec);
    for idx in order {
        let (batch_idx, ref range, ref zone) = chunks[idx];
        if let Some(z) = zone {
            if heap.can_occlude(z) {
                heap.record_occluded();
                continue;
            }
        }
        heap.push_chunk(&batches[batch_idx], batch_idx, range.clone(), predicate);
    }

    heap.finish(schema)
}

/// Rank block indices best-first using their optional [`ChunkZoneMap`]s so
/// `columnar_top_k_blocks` decompresses the most promising `RDCC` blocks first
/// and occludes dominated blocks without decompressing them.
pub(crate) fn best_first_block_order(
    zones: &[Option<ChunkZoneMap>],
    lead_key: &SortKeySpec,
) -> Vec<usize> {
    let mut order: Vec<usize> = (0..zones.len()).collect();
    order.sort_by(|&ia, &ib| {
        cmp_zones_best_first(zones[ia].as_ref(), zones[ib].as_ref(), lead_key)
            .then_with(|| ia.cmp(&ib))
    });
    order
}

#[cfg(test)]
mod tests {
    use super::super::super::column_batch::Field;
    use super::super::filter::Literal;
    use super::*;

    fn naive_top_k(
        batches: &[ColumnBatch],
        predicate: Option<&Predicate>,
        spec: &TopKSpec,
    ) -> ColumnBatch {
        let schema = Arc::clone(&batches[0].schema);
        let order_by: Arc<[SortKeySpec]> = Arc::from(spec.order_by.as_slice());
        let mut all = Vec::new();
        for (batch_idx, batch) in batches.iter().enumerate() {
            let rows: Vec<usize> = if let Some(pred) = predicate {
                evaluate_selection_vector(batch, 0..batch.len(), pred).to_usize_indices()
            } else {
                (0..batch.len()).collect()
            };
            for row in rows {
                let sort_keys = spec
                    .order_by
                    .iter()
                    .map(|k| SortCell::from_value_ref(batch.value(row, k.column)))
                    .collect();
                let row_values = (0..batch.columns.len())
                    .map(|c| SortCell::from_value_ref(batch.value(row, c)))
                    .collect();
                all.push(TopKEntry {
                    sort_keys,
                    row_values,
                    batch_idx,
                    row_idx: row,
                    order_by: Arc::clone(&order_by),
                });
            }
        }
        all.sort_by(TopKEntry::cmp_sql);
        let kept: Vec<TopKEntry> = all.into_iter().skip(spec.offset).take(spec.limit).collect();
        materialize_entries(schema, &kept)
    }

    fn assert_batches_identical(expected: &ColumnBatch, actual: &ColumnBatch) {
        assert_eq!(expected.len(), actual.len(), "row count mismatch");
        assert_eq!(expected.columns.len(), actual.columns.len());
        for r in 0..expected.len() {
            for c in 0..expected.columns.len() {
                let e = SortCell::from_value_ref(expected.value(r, c));
                let a = SortCell::from_value_ref(actual.value(r, c));
                match (&e, &a) {
                    (SortCell::Float64(ef), SortCell::Float64(af)) => {
                        if ef.is_nan() {
                            assert!(af.is_nan(), "row {r} col {c} expected NaN got {af}");
                        } else {
                            assert_eq!(ef.to_bits(), af.to_bits(), "row {r} col {c}");
                        }
                    }
                    _ => assert_eq!(e, a, "row {r} col {c}"),
                }
            }
        }
    }

    #[test]
    fn top_k_occludes_dominated_2048_row_chunks_with_exact_parity() {
        // 16 chunks × 2,048 rows = 32,768 rows with disjoint monotonic score
        // bands in scrambled chunk order (tests best-first + occlusion!).
        let schema = Arc::new(Schema::new(vec![
            Field {
                name: "score".into(),
                kind: ColumnKind::Int64,
                nullable: false,
            },
            Field {
                name: "id".into(),
                kind: ColumnKind::Int64,
                nullable: false,
            },
        ]));
        let chunk_bands: [i64; 16] = [
            500, 1200, 100, 900, 0, 1500, 300, 800, 1100, 200, 1400, 600, 400, 1300, 700, 1000,
        ];
        let mut scores = Vec::with_capacity(16 * SOA_L2_CHUNK_ROWS);
        let mut ids = Vec::with_capacity(16 * SOA_L2_CHUNK_ROWS);
        for (c_idx, &band) in chunk_bands.iter().enumerate() {
            for r in 0..SOA_L2_CHUNK_ROWS {
                let global_row = c_idx * SOA_L2_CHUNK_ROWS + r;
                scores.push(band * 10_000 + (r as i64));
                ids.push(global_row as i64);
            }
        }
        let batch = ColumnBatch::new(
            schema,
            vec![
                ColumnVector::Int64 {
                    data: scores,
                    validity: None,
                },
                ColumnVector::Int64 {
                    data: ids,
                    validity: None,
                },
            ],
        );
        let zones = build_chunk_zone_maps(std::slice::from_ref(&batch), 0);
        assert_eq!(zones.len(), 16);

        // Top-10 ASC: chunk band 0 holds all top-10 -> 15 of 16 chunks occluded!
        let asc_spec = TopKSpec::new(vec![SortKeySpec::asc(0)], 10);
        let (asc_actual, asc_stats) =
            batch_top_k_with_zones(std::slice::from_ref(&batch), Some(&zones), None, &asc_spec);
        let asc_expected = naive_top_k(std::slice::from_ref(&batch), None, &asc_spec);
        assert_batches_identical(&asc_expected, &asc_actual);
        assert_eq!(asc_stats.chunks_total, 16);
        assert_eq!(asc_stats.chunks_occluded, 15);
        assert_eq!(asc_stats.chunks_scanned, 1);

        // Top-10 DESC: chunk band 1500 holds all top-10 -> 15 of 16 chunks occluded!
        let desc_spec = TopKSpec::new(vec![SortKeySpec::desc(0)], 10);
        let (desc_actual, desc_stats) =
            batch_top_k_with_zones(std::slice::from_ref(&batch), Some(&zones), None, &desc_spec);
        let desc_expected = naive_top_k(std::slice::from_ref(&batch), None, &desc_spec);
        assert_batches_identical(&desc_expected, &desc_actual);
        assert_eq!(desc_stats.chunks_total, 16);
        assert_eq!(desc_stats.chunks_occluded, 15);
        assert_eq!(desc_stats.chunks_scanned, 1);
    }

    #[test]
    fn top_k_preserves_exact_sql_tie_breaking_and_nulls_first_last() {
        let schema = Arc::new(Schema::new(vec![
            Field {
                name: "k1".into(),
                kind: ColumnKind::Int64,
                nullable: true,
            },
            Field {
                name: "k2".into(),
                kind: ColumnKind::Int64,
                nullable: true,
            },
            Field {
                name: "tag".into(),
                kind: ColumnKind::Text,
                nullable: false,
            },
        ]));

        // 4 chunks × 2,048 rows with deliberate boundary ties across chunks AND
        // NULLs on both k1 and k2 (including an all-NULL chunk and mixed chunks).
        let total = 4 * SOA_L2_CHUNK_ROWS;
        let mut k1 = Vec::with_capacity(total);
        let mut k1_v = Vec::with_capacity(total);
        let mut k2 = Vec::with_capacity(total);
        let mut k2_v = Vec::with_capacity(total);
        let mut tag = Vec::with_capacity(total);

        for chunk in 0..4usize {
            for r in 0..SOA_L2_CHUNK_ROWS {
                let gid = chunk * SOA_L2_CHUNK_ROWS + r;
                match chunk {
                    0 => {
                        // Chunk 0: high values (100..200) plus boundary tie value 50!
                        let v = if r < 5 { 50 } else { 100 + (r as i64 % 100) };
                        k1.push(v);
                        k1_v.push(true);
                        k2.push(1000 - r as i64);
                        k2_v.push(true);
                    }
                    1 => {
                        // Chunk 1: all NULL on k1!
                        k1.push(0);
                        k1_v.push(false);
                        k2.push((r % 37) as i64);
                        k2_v.push(r % 5 != 0);
                    }
                    2 => {
                        // Chunk 2: boundary tie value 50 with BETTER k2 (lower k2)!
                        let v = if r < 5 { 50 } else { 500 + r as i64 };
                        k1.push(v);
                        k1_v.push(true);
                        k2.push(r as i64);
                        k2_v.push(true);
                    }
                    _ => {
                        // Chunk 3: mixed NULLs + values 50..60.
                        if r % 500 == 0 {
                            k1.push(0);
                            k1_v.push(false);
                        } else {
                            k1.push(50 + (r as i64 % 10));
                            k1_v.push(true);
                        }
                        k2.push((r % 11) as i64);
                        k2_v.push(true);
                    }
                }
                tag.push(format!("row_{gid}"));
            }
        }

        let batch = ColumnBatch::new(
            schema,
            vec![
                ColumnVector::Int64 {
                    data: k1,
                    validity: Some(k1_v),
                },
                ColumnVector::Int64 {
                    data: k2,
                    validity: Some(k2_v),
                },
                ColumnVector::Text {
                    data: tag,
                    validity: None,
                },
            ],
        );

        for dir1 in [SortDirection::Asc, SortDirection::Desc] {
            for nulls1 in [NullsOrder::NullsFirst, NullsOrder::NullsLast] {
                for dir2 in [SortDirection::Asc, SortDirection::Desc] {
                    for nulls2 in [NullsOrder::NullsFirst, NullsOrder::NullsLast] {
                        for (limit, offset) in [(8, 0), (12, 3)] {
                            let spec = TopKSpec::new(
                                vec![
                                    SortKeySpec {
                                        column: 0,
                                        direction: dir1,
                                        nulls: nulls1,
                                    },
                                    SortKeySpec {
                                        column: 1,
                                        direction: dir2,
                                        nulls: nulls2,
                                    },
                                ],
                                limit,
                            )
                            .with_offset(offset);
                            let (actual, stats) = batch_top_k_with_zones(
                                std::slice::from_ref(&batch),
                                None,
                                None,
                                &spec,
                            );
                            let expected = naive_top_k(std::slice::from_ref(&batch), None, &spec);
                            assert_batches_identical(&expected, &actual);
                            assert_eq!(stats.rows_emitted, expected.len());
                        }
                    }
                }
            }
        }

        // Verify all-NULL chunk 1 IS occluded under ASC NULLS LAST once chunk 0/2/3 fill heap!
        let asc_nulls_last = TopKSpec::new(
            vec![
                SortKeySpec::asc(0).with_nulls(NullsOrder::NullsLast),
                SortKeySpec::asc(1),
            ],
            8,
        );
        let (actual, stats) =
            batch_top_k_with_zones(std::slice::from_ref(&batch), None, None, &asc_nulls_last);
        let expected = naive_top_k(std::slice::from_ref(&batch), None, &asc_nulls_last);
        assert_batches_identical(&expected, &actual);
        assert!(
            stats.chunks_occluded >= 1,
            "all-NULL chunk must be occluded under ASC NULLS LAST when boundary is non-null"
        );

        // Verify non-null chunks (0 and 2) ARE occluded under NULLS FIRST once 8 NULLs fill heap!
        let asc_nulls_first = TopKSpec::new(
            vec![
                SortKeySpec::asc(0).with_nulls(NullsOrder::NullsFirst),
                SortKeySpec::asc(1),
            ],
            8,
        );
        let (nf_actual, nf_stats) =
            batch_top_k_with_zones(std::slice::from_ref(&batch), None, None, &asc_nulls_first);
        let nf_expected = naive_top_k(std::slice::from_ref(&batch), None, &asc_nulls_first);
        assert_batches_identical(&nf_expected, &nf_actual);
        assert_eq!(
            nf_stats.chunks_occluded, 2,
            "both zero-NULL chunks (0 and 2) must be occluded under NULLS FIRST"
        );
    }

    #[test]
    fn top_k_handles_predicate_filter_and_float_nan_safely() {
        let schema = Arc::new(Schema::new(vec![
            Field {
                name: "val".into(),
                kind: ColumnKind::Float64,
                nullable: false,
            },
            Field {
                name: "flag".into(),
                kind: ColumnKind::Int64,
                nullable: false,
            },
        ]));
        let total = 3 * SOA_L2_CHUNK_ROWS;
        let mut vals = Vec::with_capacity(total);
        let mut flags = Vec::with_capacity(total);
        for i in 0..total {
            if i == SOA_L2_CHUNK_ROWS + 7 {
                vals.push(f64::NAN);
            } else {
                vals.push((i as f64) * 0.5);
            }
            flags.push((i % 2) as i64);
        }
        let batch = ColumnBatch::new(
            schema,
            vec![
                ColumnVector::Float64 {
                    data: vals,
                    validity: None,
                },
                ColumnVector::Int64 {
                    data: flags,
                    validity: None,
                },
            ],
        );
        let pred = Predicate::Eq {
            column: 1,
            value: Literal::Int64(1),
        };
        for dir in [SortDirection::Asc, SortDirection::Desc] {
            let spec = TopKSpec::new(
                vec![SortKeySpec {
                    column: 0,
                    direction: dir,
                    nulls: NullsOrder::default_for(dir),
                }],
                16,
            );
            let (actual, _) =
                batch_top_k_with_zones(std::slice::from_ref(&batch), None, Some(&pred), &spec);
            let expected = naive_top_k(std::slice::from_ref(&batch), Some(&pred), &spec);
            assert_batches_identical(&expected, &actual);
        }
    }
}
