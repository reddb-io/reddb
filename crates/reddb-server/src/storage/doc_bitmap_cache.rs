//! Frozen RDOC / Document Bitmap-Cache Pilot.
//!
//! Accelerates repeated filtered scans over immutable paged V14 Document
//! collections (and their live resident / `FrozenOverlay` mutations) using a
//! three-tier, memory-budgeted side index bound to an immutable published
//! `PagedCollection` generation (`Weak<dyn CollectionRead>` + cryptographic
//! `sealed_primary_image()` + `backing_revision` + `total_entities`):
//!
//! - **Level 3 (`BitSlice`)**: Page-OR bloom unions + exact 64-row field
//!   presence/non-null bitmaps + 8-bitplane numeric bit-slices (`0..=255` +
//!   `valid` mask) for integer range/equality comparisons.
//! - **Level 2 (`ExactMask`)**: Page-OR bloom unions + exact 64-row field
//!   presence/non-null bitmaps (eliminates Bloom collisions and disjoint-field
//!   false positives).
//! - **Level 1 (`PageOr`)**: 24-byte per-leaf Bloom union summary (skips whole
//!   leaves for absent fields even when the exact field set differs).
//! - **Level 0 (`Dropped`)**: Shed cleanly under tight memory limits.
//!
//! Safety invariants:
//! - Every scan candidate and every overlay row is rechecked by the
//!   authoritative RDOC filter, MVCC snapshot visibility, RLS/policy, and TTL.
//! - Corrupt touched leaves still fail integrity verification cleanly; a
//!   skipped leaf is never substituted for integrity scrubbing.
//! - Passive repeat/churn admission avoids learning overhead on one-off queries
//!   or churning generations, and dense predicates (`>= 75%` surviving rows)
//!   fall back to sequential scans unless a complete count is proven.
//! - Charged into `MemoryPool::IndexMemory`, sheds gracefully (`Level 3 -> 2 ->
//!   1 -> 0`) under memory pressure, and can be disabled independently via
//!   `REDDB_DISABLE_DOC_BITMAP_CACHE=1`.

use std::collections::HashMap;
use std::mem::size_of;
use std::sync::atomic::{AtomicU64, AtomicU8, Ordering};
use std::sync::{Arc, OnceLock, Weak};

use parking_lot::Mutex;
#[cfg(test)]
use reddb_engine::storage::collection_read::FrozenOverlay;
use reddb_engine::storage::collection_read::{CollectionCursor, CollectionRead};
use reddb_engine::storage::entity::{
    field_name_bloom, EntityData, EntityId, EntityKind, UnifiedEntity,
};
use reddb_engine::storage::error::{StorageIntegrityError, StoreError};
use reddb_engine::storage::manager::PinnedBackingView;
use reddb_engine::storage::scan_metrics::CountScan;
use reddb_rql::ast::{CompareOp, Expr, FieldRef, Filter};
use reddb_types::Value;

use crate::storage::geo_envelope::{
    geo_envelope_enabled, record_envelope_probe, record_envelopes_built, record_h3_reuse,
    record_hollow_fallback, GeoPageEnvelope, GeoQueryRegion, H3CellLeafBloom,
};

/// Environment variable disabling the Frozen RDOC Document Bitmap-Cache pilot
/// (`1` / `true` / `yes` / `on` forces stock row scans on all Document queries).
pub const DISABLE_DOC_BITMAP_CACHE_ENV: &str = "REDDB_DISABLE_DOC_BITMAP_CACHE";

/// Minimum physical base row count required before caching a document bitmap
/// index (keeps tiny collections at zero cache overhead).
pub const MIN_DOC_BITMAP_ROWS: u64 = 64;

/// Maximum distinct top-level document field names indexed per cached query.
const MAX_BITMAP_FIELDS: usize = 8;

/// Maximum top-level document field name length eligible for bitmap indexing.
const MAX_FIELD_NAME_BYTES: usize = 256;

/// Short gap threshold (in empty leaves) below which `skip_record()` beats a
/// fresh B-tree root seek (`cursor_from_id`), matching `bitmap-lab/src/scan.rs`.
const SHORT_EMPTY_LEAF_GAP: usize = 3;

/// Default hard ceiling for global retained document bitmap payload when a
/// runtime memory budget is not explicitly narrowed (16 MiB).
const DEFAULT_GLOBAL_BUDGET_BYTES: usize = 16 * 1024 * 1024;

/// Minimum budget retained for a single collection when global budget allows.
const MIN_COLLECTION_BUDGET_BYTES: usize = 4 * 1024;

static DOC_BITMAP_ENV_ENABLED: OnceLock<bool> = OnceLock::new();
/// Test-only runtime override (`0` = follow env, `1` = force disabled, `2` = force enabled).
static DOC_BITMAP_OVERRIDE: AtomicU8 = AtomicU8::new(0);
static DOC_BITMAP_LEARNS_TOTAL: AtomicU64 = AtomicU64::new(0);
static DOC_BITMAP_HITS_TOTAL: AtomicU64 = AtomicU64::new(0);
static DOC_BITMAP_DENSE_FALLBACKS_TOTAL: AtomicU64 = AtomicU64::new(0);
static DOC_BITMAP_PAGES_SKIPPED_TOTAL: AtomicU64 = AtomicU64::new(0);
static DOC_BITMAP_ROWS_SKIPPED_TOTAL: AtomicU64 = AtomicU64::new(0);
static DOC_BITMAP_EVICTIONS_TOTAL: AtomicU64 = AtomicU64::new(0);

/// Returns whether the Frozen RDOC Document Bitmap-Cache pilot is enabled
/// (defaults to `true`; set `REDDB_DISABLE_DOC_BITMAP_CACHE=1` to roll back).
#[inline]
pub fn doc_bitmap_cache_enabled() -> bool {
    match DOC_BITMAP_OVERRIDE.load(Ordering::Relaxed) {
        1 => return false,
        2 => return true,
        _ => {}
    }
    *DOC_BITMAP_ENV_ENABLED.get_or_init(|| {
        !std::env::var(DISABLE_DOC_BITMAP_CACHE_ENV)
            .ok()
            .is_some_and(|raw| {
                matches!(
                    raw.trim().to_ascii_lowercase().as_str(),
                    "1" | "true" | "yes" | "on"
                )
            })
    })
}

/// Cumulative telemetry snapshot for the Frozen RDOC Document Bitmap-Cache
/// exported on `GET /metrics`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DocBitmapCacheStatsSnapshot {
    pub enabled: bool,
    pub learns_total: u64,
    pub hits_total: u64,
    pub dense_fallbacks_total: u64,
    pub pages_skipped_total: u64,
    pub rows_skipped_total: u64,
    pub evictions_total: u64,
}

/// Read cumulative Frozen RDOC Document Bitmap-Cache process counters.
pub fn doc_bitmap_cache_stats_snapshot() -> DocBitmapCacheStatsSnapshot {
    DocBitmapCacheStatsSnapshot {
        enabled: doc_bitmap_cache_enabled(),
        learns_total: DOC_BITMAP_LEARNS_TOTAL.load(Ordering::Relaxed),
        hits_total: DOC_BITMAP_HITS_TOTAL.load(Ordering::Relaxed),
        dense_fallbacks_total: DOC_BITMAP_DENSE_FALLBACKS_TOTAL.load(Ordering::Relaxed),
        pages_skipped_total: DOC_BITMAP_PAGES_SKIPPED_TOTAL.load(Ordering::Relaxed),
        rows_skipped_total: DOC_BITMAP_ROWS_SKIPPED_TOTAL.load(Ordering::Relaxed),
        evictions_total: DOC_BITMAP_EVICTIONS_TOTAL.load(Ordering::Relaxed),
    }
}

#[inline]
fn record_query_hit(pages_skipped: u64, rows_skipped: u64) {
    DOC_BITMAP_HITS_TOTAL.fetch_add(1, Ordering::Relaxed);
    if pages_skipped > 0 {
        DOC_BITMAP_PAGES_SKIPPED_TOTAL.fetch_add(pages_skipped, Ordering::Relaxed);
    }
    if rows_skipped > 0 {
        DOC_BITMAP_ROWS_SKIPPED_TOTAL.fetch_add(rows_skipped, Ordering::Relaxed);
    }
}

#[cfg(test)]
pub(crate) fn doc_bitmap_override_lock() -> std::sync::MutexGuard<'static, ()> {
    static LOCK: OnceLock<std::sync::Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| std::sync::Mutex::new(()))
        .lock()
        .unwrap_or_else(|p| p.into_inner())
}

#[cfg(test)]
pub(crate) struct ScopedDocBitmapCacheOverride {
    prev: u8,
}

#[cfg(test)]
impl ScopedDocBitmapCacheOverride {
    pub(crate) fn force(enabled: bool) -> Self {
        let prev = DOC_BITMAP_OVERRIDE.swap(if enabled { 2 } else { 1 }, Ordering::AcqRel);
        Self { prev }
    }
}

#[cfg(test)]
impl Drop for ScopedDocBitmapCacheOverride {
    fn drop(&mut self) {
        DOC_BITMAP_OVERRIDE.store(self.prev, Ordering::Release);
    }
}

const SYSTEM_OR_RESERVED_FIELDS: &[&str] = &[
    "id",
    "body",
    "rid",
    "entity_id",
    "rcreated_at",
    "created_at",
    "rupdated_at",
    "updated_at",
    "red_sequence_id",
    "rcollection",
    "red_collection",
    "rkind",
    "red_kind",
    "row_id",
    "label",
    "node_type",
    "from_node",
    "to_node",
    "from_rid",
    "to_rid",
];

fn is_indexable_doc_field_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= MAX_FIELD_NAME_BYTES
        && !name.contains('.')
        && !SYSTEM_OR_RESERVED_FIELDS.contains(&name)
}

fn value_as_exact_i64(value: &Value) -> Option<i64> {
    match value {
        Value::Integer(v) | Value::BigInt(v) => Some(*v),
        Value::UnsignedInteger(v) => i64::try_from(*v).ok(),
        _ => None,
    }
}

fn value_as_valid_h3_cell(value: &Value) -> Option<u64> {
    let raw = match value {
        Value::UnsignedInteger(v) => *v,
        Value::Integer(v) | Value::BigInt(v) if *v > 0 => *v as u64,
        _ => return None,
    };
    crate::geo::h3::is_valid_cell(raw).then_some(raw)
}

pub(crate) fn literal_expr_f64(expr: &Expr) -> Option<f64> {
    match expr {
        Expr::Literal {
            value: Value::Float(v),
            ..
        } => Some(*v),
        Expr::Literal {
            value: Value::Integer(v),
            ..
        } => Some(*v as f64),
        Expr::Literal {
            value: Value::UnsignedInteger(v),
            ..
        } => Some(*v as f64),
        Expr::UnaryOp {
            op: reddb_rql::ast::UnaryOp::Neg,
            operand,
            ..
        } => literal_expr_f64(operand).map(|v| -v),
        _ => None,
    }
}

pub(crate) fn flip_compare_op(op: CompareOp) -> CompareOp {
    match op {
        CompareOp::Eq => CompareOp::Eq,
        CompareOp::Ne => CompareOp::Ne,
        CompareOp::Lt => CompareOp::Gt,
        CompareOp::Le => CompareOp::Ge,
        CompareOp::Gt => CompareOp::Lt,
        CompareOp::Ge => CompareOp::Le,
    }
}

struct ParsedGeoExpr<'a> {
    table: &'a str,
    column: &'a str,
    region: GeoQueryRegion,
}

fn parse_geo_compare_expr<'a>(
    lhs: &'a Expr,
    op: CompareOp,
    rhs: &'a Expr,
) -> Option<ParsedGeoExpr<'a>> {
    parse_geo_compare_expr_ordered(lhs, op, rhs)
        .or_else(|| parse_geo_compare_expr_ordered(rhs, flip_compare_op(op), lhs))
}

fn parse_geo_compare_expr_ordered<'a>(
    lhs: &'a Expr,
    op: CompareOp,
    rhs: &'a Expr,
) -> Option<ParsedGeoExpr<'a>> {
    // 1. `GEO_WITHIN(col, POLYGON(...)) = TRUE`
    if let Some(pred) = reddb_rql::ast::geo_predicate::geo_within_truth_test(lhs, op, rhs) {
        let table = match lhs {
            Expr::FunctionCall { args, .. } => match args.first() {
                Some(Expr::Column {
                    field: FieldRef::TableColumn { table, .. },
                    ..
                }) => table.as_str(),
                _ => return None,
            },
            _ => return None,
        };
        let region = GeoQueryRegion::from_polygon(&pred.vertices)?;
        return Some(ParsedGeoExpr {
            table,
            column: pred.column,
            region,
        });
    }

    // 2. `GEO_DISTANCE(col, lat, lon) < r` / `<= r` or `HAVERSINE(col, lat, lon) < r` / `<= r`
    if !matches!(op, CompareOp::Lt | CompareOp::Le) {
        return None;
    }
    let radius_km = literal_expr_f64(rhs)?;
    if radius_km.partial_cmp(&0.0) != Some(std::cmp::Ordering::Greater) {
        return None;
    }
    let Expr::FunctionCall { name, args, .. } = lhs else {
        return None;
    };
    if !(name.eq_ignore_ascii_case("GEO_DISTANCE") || name.eq_ignore_ascii_case("HAVERSINE")) {
        return None;
    }
    let [Expr::Column { field, .. }, lat_expr, lon_expr] = args.as_slice() else {
        return None;
    };
    let FieldRef::TableColumn { table, column } = field else {
        return None;
    };
    let center_lat = literal_expr_f64(lat_expr)?;
    let center_lon = literal_expr_f64(lon_expr)?;
    let region = GeoQueryRegion::from_radius_km(center_lat, center_lon, radius_km)?;
    Some(ParsedGeoExpr {
        table: table.as_str(),
        column: column.as_str(),
        region,
    })
}

/// Two-sided conservative bitmask over a 64-row word.
///
/// A row bit may be set in both `yes` and `no` when the index cannot decide
/// that row (e.g., an unindexed predicate, Bloom collision, or numeric value
/// outside `0..=255`). Negation swaps `yes` and `no` so an uncertain row
/// always survives to authoritative RDOC evaluation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct MaybeMask {
    pub yes: u64,
    pub no: u64,
}

/// Exact per-field presence and non-null 64-row word masks.
#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
pub(crate) struct FieldBits {
    pub present: u64,
    pub nonnull: u64,
}

/// 8-bitplane bit-slice over `0..=255` integer values in one 64-row word.
///
/// For invalid bytes only, plane 7 marks integers known to be at least 256.
/// Negative and non-integer values carry neither flag. No extra plane is stored.
#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
pub(crate) struct NumericPlanes {
    pub valid: u64,
    pub bits: [u64; 8],
}

impl NumericPlanes {
    #[inline]
    pub(crate) fn add(&mut self, value: &Value, bit: u64) {
        // Each bit is populated once in a zeroed word of an immutable image.
        // The high plane is free when the value is outside the byte domain.
        let byte = match value {
            Value::Integer(256..) | Value::BigInt(256..) | Value::UnsignedInteger(256..) => {
                self.bits[7] |= bit;
                return;
            }
            Value::Integer(x) | Value::BigInt(x) => u8::try_from(*x).ok(),
            Value::UnsignedInteger(x) => u8::try_from(*x).ok(),
            _ => None,
        };
        if let Some(x) = byte {
            self.valid |= bit;
            for (i, plane) in self.bits.iter_mut().enumerate() {
                if (x & (1u8 << i)) != 0 {
                    *plane |= bit;
                }
            }
        }
    }

    #[inline]
    pub(crate) fn lt(&self, limit: i64) -> u64 {
        if limit <= 0 {
            return 0;
        }
        if limit > 255 {
            return self.valid;
        }
        let mut eq = self.valid;
        let mut lt = 0u64;
        for i in (0..8).rev() {
            if (limit & (1i64 << i)) != 0 {
                lt |= eq & !self.bits[i];
                eq &= self.bits[i];
            } else {
                eq &= !self.bits[i];
            }
        }
        lt
    }

    #[inline]
    pub(crate) fn le(&self, limit: i64) -> u64 {
        if limit < 0 {
            return 0;
        }
        if limit >= 255 {
            return self.valid;
        }
        self.lt(limit + 1)
    }

    #[inline]
    pub(crate) fn eq_int(&self, target: i64) -> u64 {
        if !(0..=255).contains(&target) {
            return 0;
        }
        let mut eq = self.valid;
        for i in 0..8 {
            if (target & (1i64 << i)) != 0 {
                eq &= self.bits[i];
            } else {
                eq &= !self.bits[i];
            }
        }
        eq
    }

    #[inline]
    pub(crate) fn gt(&self, limit: i64) -> u64 {
        self.valid & !self.le(limit)
    }

    #[inline]
    pub(crate) fn ge(&self, limit: i64) -> u64 {
        self.valid & !self.lt(limit)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum BitmapExpr {
    /// SQL `field IS NULL` (true when missing OR explicit `Value::Null`).
    IsNull(usize),
    /// SQL `field IS NOT NULL` (true when present AND `!= Value::Null`).
    IsNotNull(usize),
    /// Exact explicit `Value::Null` equality (`field = NULL` under RedDB runtime equality).
    EqNull(usize),
    /// Integer comparison (`Eq`, `Ne`, `Lt`, `Le`, `Gt`, `Ge`) against an exact `i64` bound.
    CompareInt {
        field: usize,
        op: CompareOp,
        bound: i64,
    },
    /// Integer `BETWEEN low AND high` (inclusive).
    BetweenInt {
        field: usize,
        low: i64,
        high: i64,
    },
    /// Predicate that can only match when `field` exists with a non-null value
    /// (e.g. non-integer `=`, `<`, `LIKE`, `IN` without `NULL`).
    RequiresNonNull(usize),
    /// Predicate that can only match when `field` exists (including explicit `Value::Null`,
    /// e.g. non-integer `!=` or `IN` containing `NULL`).
    RequiresPresent(usize),
    /// Spatial predicate (`GEO_WITHIN` / `GEO_DISTANCE` / `HAVERSINE` / `SEARCH SPATIAL`)
    /// pruned conservatively by a 32-byte 8-sided convex `GeoPageEnvelope`.
    GeoWithinRegion {
        field: usize,
        region: GeoQueryRegion,
    },
    /// Equality / `IN` over already-stored H3 cell IDs pruned conservatively by a
    /// 32-byte 256-bit `H3CellLeafBloom` without re-encoding coordinates.
    H3CellMatch {
        field: usize,
        cells: Vec<u64>,
    },
    /// Provably false predicate (e.g. empty `IN ()`, `x < NULL`).
    AlwaysFalse,
    /// Predicate the bitmap cannot constrain; conservatively survives both
    /// positive and negated evaluation (`yes = live, no = live`).
    Uncertain,
    Not(Box<BitmapExpr>),
    And(Box<BitmapExpr>, Box<BitmapExpr>),
    Or(Box<BitmapExpr>, Box<BitmapExpr>),
}

/// Canonical field + summary-tier signature used by the passive repeat/churn
/// admission gate to match equivalent query shapes across threshold changes,
/// moving spatial query windows, and reordered predicates.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct FieldSignature {
    pub names: Vec<String>,
    pub numeric_flags: Vec<bool>,
    pub geo_flags: Vec<bool>,
    pub h3_flags: Vec<bool>,
}

/// Compiled bitmap-candidate query derived from a SQL `Filter` or spatial search.
#[derive(Debug, Clone)]
pub struct DocBitmapQuery {
    pub(crate) names: Vec<String>,
    pub(crate) anchors: Vec<u64>,
    pub(crate) numeric: Vec<Option<usize>>,
    pub(crate) geo: Vec<Option<usize>>,
    pub(crate) h3: Vec<Option<usize>>,
    pub(crate) expr: BitmapExpr,
    prefer_borrowed: bool,
}

impl DocBitmapQuery {
    /// Compile a direct spatial region query (`SEARCH SPATIAL BBOX / RADIUS /
    /// WITHIN POLYGON`) over a single top-level document geo field.
    pub fn for_geo_region(column: &str, region: GeoQueryRegion) -> Option<Self> {
        if !geo_envelope_enabled() || !is_indexable_doc_field_name(column) {
            return None;
        }
        Some(Self {
            names: vec![column.to_owned()],
            anchors: vec![field_name_bloom(column)],
            numeric: vec![None],
            geo: vec![Some(0)],
            h3: vec![None],
            expr: BitmapExpr::GeoWithinRegion { field: 0, region },
            prefer_borrowed: false,
        })
    }

    /// Compile a SQL `Filter` for a `CollectionModel::Document` table into a
    /// sound candidate-pruning bitmap query. Returns `None` when the filter
    /// contains no prunable top-level document field predicates.
    pub fn compile(filter: &Filter, table_name: &str, table_alias: &str) -> Option<Self> {
        let mut raw_names: Vec<String> = Vec::new();
        let mut raw_numeric: Vec<bool> = Vec::new();
        let mut raw_geo: Vec<bool> = Vec::new();
        let mut raw_h3: Vec<bool> = Vec::new();

        #[allow(clippy::too_many_arguments)]
        fn resolve_field_idx(
            field: &FieldRef,
            table_name: &str,
            table_alias: &str,
            names: &mut Vec<String>,
            numeric: &mut Vec<bool>,
            geo: &mut Vec<bool>,
            h3: &mut Vec<bool>,
            wants_numeric: bool,
            wants_geo: bool,
            wants_h3: bool,
        ) -> Option<usize> {
            let FieldRef::TableColumn { table, column } = field else {
                return None;
            };
            if !table.is_empty() && table != table_name && table != table_alias {
                return None;
            }
            if !is_indexable_doc_field_name(column) {
                return None;
            }
            if let Some(pos) = names.iter().position(|existing| existing == column) {
                if wants_numeric {
                    numeric[pos] = true;
                }
                if wants_geo {
                    geo[pos] = true;
                }
                if wants_h3 {
                    h3[pos] = true;
                }
                return Some(pos);
            }
            if names.len() >= MAX_BITMAP_FIELDS {
                return None;
            }
            names.push(column.clone());
            numeric.push(wants_numeric);
            geo.push(wants_geo);
            h3.push(wants_h3);
            Some(names.len() - 1)
        }

        #[allow(clippy::too_many_arguments)]
        fn compile_expr(
            filter: &Filter,
            depth: usize,
            table_name: &str,
            table_alias: &str,
            names: &mut Vec<String>,
            numeric: &mut Vec<bool>,
            geo: &mut Vec<bool>,
            h3: &mut Vec<bool>,
        ) -> BitmapExpr {
            if depth > 24 {
                return BitmapExpr::Uncertain;
            }
            match filter {
                Filter::And(l, r) => BitmapExpr::And(
                    Box::new(compile_expr(
                        l,
                        depth + 1,
                        table_name,
                        table_alias,
                        names,
                        numeric,
                        geo,
                        h3,
                    )),
                    Box::new(compile_expr(
                        r,
                        depth + 1,
                        table_name,
                        table_alias,
                        names,
                        numeric,
                        geo,
                        h3,
                    )),
                ),
                Filter::Or(l, r) => BitmapExpr::Or(
                    Box::new(compile_expr(
                        l,
                        depth + 1,
                        table_name,
                        table_alias,
                        names,
                        numeric,
                        geo,
                        h3,
                    )),
                    Box::new(compile_expr(
                        r,
                        depth + 1,
                        table_name,
                        table_alias,
                        names,
                        numeric,
                        geo,
                        h3,
                    )),
                ),
                Filter::Not(inner) => BitmapExpr::Not(Box::new(compile_expr(
                    inner,
                    depth + 1,
                    table_name,
                    table_alias,
                    names,
                    numeric,
                    geo,
                    h3,
                ))),
                Filter::IsNull(field) => {
                    match resolve_field_idx(
                        field,
                        table_name,
                        table_alias,
                        names,
                        numeric,
                        geo,
                        h3,
                        false,
                        false,
                        false,
                    ) {
                        Some(idx) => BitmapExpr::IsNull(idx),
                        None => BitmapExpr::Uncertain,
                    }
                }
                Filter::IsNotNull(field) => {
                    match resolve_field_idx(
                        field,
                        table_name,
                        table_alias,
                        names,
                        numeric,
                        geo,
                        h3,
                        false,
                        false,
                        false,
                    ) {
                        Some(idx) => BitmapExpr::IsNotNull(idx),
                        None => BitmapExpr::Uncertain,
                    }
                }
                Filter::Compare { field, op, value } => {
                    if matches!(value, Value::Secret(_)) {
                        return BitmapExpr::Uncertain;
                    }
                    if matches!(value, Value::Null) {
                        return match op {
                            CompareOp::Eq => match resolve_field_idx(
                                field,
                                table_name,
                                table_alias,
                                names,
                                numeric,
                                geo,
                                h3,
                                false,
                                false,
                                false,
                            ) {
                                Some(idx) => BitmapExpr::EqNull(idx),
                                None => BitmapExpr::Uncertain,
                            },
                            CompareOp::Ne => match resolve_field_idx(
                                field,
                                table_name,
                                table_alias,
                                names,
                                numeric,
                                geo,
                                h3,
                                false,
                                false,
                                false,
                            ) {
                                Some(idx) => BitmapExpr::IsNotNull(idx),
                                None => BitmapExpr::Uncertain,
                            },
                            CompareOp::Lt | CompareOp::Le | CompareOp::Gt | CompareOp::Ge => {
                                BitmapExpr::AlwaysFalse
                            }
                        };
                    }
                    if *op == CompareOp::Eq && geo_envelope_enabled() {
                        if let Some(cell) = value_as_valid_h3_cell(value) {
                            return match resolve_field_idx(
                                field,
                                table_name,
                                table_alias,
                                names,
                                numeric,
                                geo,
                                h3,
                                false,
                                false,
                                true,
                            ) {
                                Some(idx) => BitmapExpr::H3CellMatch {
                                    field: idx,
                                    cells: vec![cell],
                                },
                                None => BitmapExpr::Uncertain,
                            };
                        }
                    }
                    if let Some(bound) = value_as_exact_i64(value) {
                        return match resolve_field_idx(
                            field,
                            table_name,
                            table_alias,
                            names,
                            numeric,
                            geo,
                            h3,
                            true,
                            false,
                            false,
                        ) {
                            Some(idx) => BitmapExpr::CompareInt {
                                field: idx,
                                op: *op,
                                bound,
                            },
                            None => BitmapExpr::Uncertain,
                        };
                    }
                    match resolve_field_idx(
                        field,
                        table_name,
                        table_alias,
                        names,
                        numeric,
                        geo,
                        h3,
                        false,
                        false,
                        false,
                    ) {
                        Some(idx) => {
                            if *op == CompareOp::Ne {
                                BitmapExpr::RequiresPresent(idx)
                            } else {
                                BitmapExpr::RequiresNonNull(idx)
                            }
                        }
                        None => BitmapExpr::Uncertain,
                    }
                }
                Filter::Between { field, low, high } => {
                    if matches!(low, Value::Secret(_)) || matches!(high, Value::Secret(_)) {
                        return BitmapExpr::Uncertain;
                    }
                    if matches!(low, Value::Null) || matches!(high, Value::Null) {
                        return BitmapExpr::AlwaysFalse;
                    }
                    if let (Some(lo), Some(hi)) =
                        (value_as_exact_i64(low), value_as_exact_i64(high))
                    {
                        return match resolve_field_idx(
                            field,
                            table_name,
                            table_alias,
                            names,
                            numeric,
                            geo,
                            h3,
                            true,
                            false,
                            false,
                        ) {
                            Some(idx) => BitmapExpr::BetweenInt {
                                field: idx,
                                low: lo,
                                high: hi,
                            },
                            None => BitmapExpr::Uncertain,
                        };
                    }
                    match resolve_field_idx(
                        field,
                        table_name,
                        table_alias,
                        names,
                        numeric,
                        geo,
                        h3,
                        false,
                        false,
                        false,
                    ) {
                        Some(idx) => BitmapExpr::RequiresNonNull(idx),
                        None => BitmapExpr::Uncertain,
                    }
                }
                Filter::In { field, values } => {
                    if values.is_empty() {
                        return BitmapExpr::AlwaysFalse;
                    }
                    if values.iter().any(|v| matches!(v, Value::Secret(_))) {
                        return BitmapExpr::Uncertain;
                    }
                    let has_null = values.iter().any(|v| matches!(v, Value::Null));
                    if !has_null && values.len() <= 512 && geo_envelope_enabled() {
                        let cells: Option<Vec<u64>> =
                            values.iter().map(value_as_valid_h3_cell).collect();
                        if let Some(cells) = cells {
                            return match resolve_field_idx(
                                field,
                                table_name,
                                table_alias,
                                names,
                                numeric,
                                geo,
                                h3,
                                false,
                                false,
                                true,
                            ) {
                                Some(idx) => BitmapExpr::H3CellMatch { field: idx, cells },
                                None => BitmapExpr::Uncertain,
                            };
                        }
                    }
                    match resolve_field_idx(
                        field,
                        table_name,
                        table_alias,
                        names,
                        numeric,
                        geo,
                        h3,
                        false,
                        false,
                        false,
                    ) {
                        Some(idx) => {
                            if has_null {
                                BitmapExpr::RequiresPresent(idx)
                            } else {
                                BitmapExpr::RequiresNonNull(idx)
                            }
                        }
                        None => BitmapExpr::Uncertain,
                    }
                }
                Filter::Like { field, .. }
                | Filter::StartsWith { field, .. }
                | Filter::EndsWith { field, .. }
                | Filter::Contains { field, .. } => {
                    match resolve_field_idx(
                        field,
                        table_name,
                        table_alias,
                        names,
                        numeric,
                        geo,
                        h3,
                        false,
                        false,
                        false,
                    ) {
                        Some(idx) => BitmapExpr::RequiresNonNull(idx),
                        None => BitmapExpr::Uncertain,
                    }
                }
                Filter::CompareExpr { lhs, op, rhs } => {
                    if !geo_envelope_enabled() {
                        return BitmapExpr::Uncertain;
                    }
                    let Some(parsed) = parse_geo_compare_expr(lhs, *op, rhs) else {
                        return BitmapExpr::Uncertain;
                    };
                    let field_ref = FieldRef::TableColumn {
                        table: parsed.table.to_owned(),
                        column: parsed.column.to_owned(),
                    };
                    match resolve_field_idx(
                        &field_ref,
                        table_name,
                        table_alias,
                        names,
                        numeric,
                        geo,
                        h3,
                        false,
                        true,
                        false,
                    ) {
                        Some(idx) => BitmapExpr::GeoWithinRegion {
                            field: idx,
                            region: parsed.region,
                        },
                        None => BitmapExpr::Uncertain,
                    }
                }
                Filter::CompareFields { .. } => BitmapExpr::Uncertain,
            }
        }

        let raw_expr = compile_expr(
            filter,
            0,
            table_name,
            table_alias,
            &mut raw_names,
            &mut raw_numeric,
            &mut raw_geo,
            &mut raw_h3,
        );
        if raw_names.is_empty() || matches!(raw_expr, BitmapExpr::Uncertain) {
            return None;
        }

        // Canonicalize field order alphabetically so reordered predicates
        // (`a = 1 AND b = 2` vs `b = 3 AND a = 4`) share one index and signature.
        let mut order: Vec<usize> = (0..raw_names.len()).collect();
        order.sort_by(|&a, &b| raw_names[a].cmp(&raw_names[b]));
        let mut remap = vec![0usize; raw_names.len()];
        for (new_idx, &old_idx) in order.iter().enumerate() {
            remap[old_idx] = new_idx;
        }
        let names: Vec<String> = order.iter().map(|&old| raw_names[old].clone()).collect();
        let anchors: Vec<u64> = names.iter().map(|n| field_name_bloom(n)).collect();
        let mut next_plane = 0usize;
        let numeric: Vec<Option<usize>> = order
            .iter()
            .map(|&old| {
                if raw_numeric[old] {
                    let slot = next_plane;
                    next_plane += 1;
                    Some(slot)
                } else {
                    None
                }
            })
            .collect();
        let mut next_geo = 0usize;
        let geo: Vec<Option<usize>> = order
            .iter()
            .map(|&old| {
                if raw_geo[old] {
                    let slot = next_geo;
                    next_geo += 1;
                    Some(slot)
                } else {
                    None
                }
            })
            .collect();
        let mut next_h3 = 0usize;
        let h3: Vec<Option<usize>> = order
            .iter()
            .map(|&old| {
                if raw_h3[old] {
                    let slot = next_h3;
                    next_h3 += 1;
                    Some(slot)
                } else {
                    None
                }
            })
            .collect();

        fn remap_expr(expr: BitmapExpr, remap: &[usize]) -> BitmapExpr {
            match expr {
                BitmapExpr::IsNull(i) => BitmapExpr::IsNull(remap[i]),
                BitmapExpr::IsNotNull(i) => BitmapExpr::IsNotNull(remap[i]),
                BitmapExpr::EqNull(i) => BitmapExpr::EqNull(remap[i]),
                BitmapExpr::CompareInt { field, op, bound } => BitmapExpr::CompareInt {
                    field: remap[field],
                    op,
                    bound,
                },
                BitmapExpr::BetweenInt { field, low, high } => BitmapExpr::BetweenInt {
                    field: remap[field],
                    low,
                    high,
                },
                BitmapExpr::RequiresNonNull(i) => BitmapExpr::RequiresNonNull(remap[i]),
                BitmapExpr::RequiresPresent(i) => BitmapExpr::RequiresPresent(remap[i]),
                BitmapExpr::GeoWithinRegion { field, region } => BitmapExpr::GeoWithinRegion {
                    field: remap[field],
                    region,
                },
                BitmapExpr::H3CellMatch { field, cells } => BitmapExpr::H3CellMatch {
                    field: remap[field],
                    cells,
                },
                BitmapExpr::AlwaysFalse => BitmapExpr::AlwaysFalse,
                BitmapExpr::Uncertain => BitmapExpr::Uncertain,
                BitmapExpr::Not(inner) => BitmapExpr::Not(Box::new(remap_expr(*inner, remap))),
                BitmapExpr::And(l, r) => BitmapExpr::And(
                    Box::new(remap_expr(*l, remap)),
                    Box::new(remap_expr(*r, remap)),
                ),
                BitmapExpr::Or(l, r) => BitmapExpr::Or(
                    Box::new(remap_expr(*l, remap)),
                    Box::new(remap_expr(*r, remap)),
                ),
            }
        }

        let expr = remap_expr(raw_expr, &remap);
        Some(Self {
            names,
            anchors,
            numeric,
            geo,
            h3,
            expr,
            prefer_borrowed: false,
        })
    }

    pub(crate) fn signature(&self) -> FieldSignature {
        FieldSignature {
            names: self.names.clone(),
            numeric_flags: self.numeric.iter().map(Option::is_some).collect(),
            geo_flags: self.geo.iter().map(Option::is_some).collect(),
            h3_flags: self.h3.iter().map(Option::is_some).collect(),
        }
    }

    #[inline]
    pub(crate) fn plane_count(&self) -> usize {
        self.numeric.iter().flatten().count()
    }

    #[inline]
    pub(crate) fn geo_count(&self) -> usize {
        self.geo.iter().flatten().count()
    }

    #[inline]
    pub(crate) fn h3_count(&self) -> usize {
        self.h3.iter().flatten().count()
    }
}

struct WordEvalCtx<'a> {
    live: u64,
    union: u64,
    query: &'a DocBitmapQuery,
    /// Present when `level >= 2`: row masks slice for this 64-row word.
    exact_word: Option<&'a [FieldBits]>,
    /// Present when `level >= 3`: numeric planes slice for this 64-row word.
    plane_word: Option<&'a [NumericPlanes]>,
    /// Present when `level >= 2` and `geo_stride > 0`: 32-byte 8-sided envelopes for this leaf.
    geo_leaf: Option<&'a [GeoPageEnvelope]>,
    /// Present when `level >= 2` and `h3_stride > 0`: 32-byte H3 cell Blooms for this leaf.
    h3_leaf: Option<&'a [H3CellLeafBloom]>,
    /// Maps query field index -> index column slot.
    field_slots: [usize; MAX_BITMAP_FIELDS],
    /// Maps query field index -> index plane slot (if present).
    plane_slots: [Option<usize>; MAX_BITMAP_FIELDS],
    /// Maps query field index -> index geo envelope slot (if present).
    geo_slots: [Option<usize>; MAX_BITMAP_FIELDS],
    /// Maps query field index -> index H3 Bloom slot (if present).
    h3_slots: [Option<usize>; MAX_BITMAP_FIELDS],
}

impl WordEvalCtx<'_> {
    #[inline]
    fn certain(&self, truth: u64) -> MaybeMask {
        MaybeMask {
            yes: truth & self.live,
            no: !truth & self.live,
        }
    }

    #[inline]
    fn uncertain(&self) -> MaybeMask {
        MaybeMask {
            yes: self.live,
            no: self.live,
        }
    }

    #[inline]
    fn possible_field_present(&self, q_idx: usize) -> MaybeMask {
        let bit = self.query.anchors[q_idx];
        MaybeMask {
            yes: if bit != 0 && (self.union & bit) == 0 {
                0
            } else {
                self.live
            },
            no: self.live,
        }
    }

    #[inline]
    fn exact_bits(&self, q_idx: usize) -> Option<FieldBits> {
        self.exact_word.map(|word| word[self.field_slots[q_idx]])
    }

    #[inline]
    fn numeric_plane(&self, q_idx: usize) -> Option<&NumericPlanes> {
        let planes = self.plane_word?;
        let slot = self.plane_slots[q_idx]?;
        Some(&planes[slot])
    }

    #[inline]
    fn geo_envelope(&self, q_idx: usize) -> Option<&GeoPageEnvelope> {
        let envs = self.geo_leaf?;
        let slot = self.geo_slots[q_idx]?;
        Some(&envs[slot])
    }

    #[inline]
    fn h3_bloom(&self, q_idx: usize) -> Option<&H3CellLeafBloom> {
        let blooms = self.h3_leaf?;
        let slot = self.h3_slots[q_idx]?;
        Some(&blooms[slot])
    }
}

impl BitmapExpr {
    /// Whether the numeric planes alone decide this condition. A row that they
    /// leave open then holds a number outside `0..=255`.
    fn compares_only_integers(&self) -> bool {
        match self {
            Self::CompareInt { .. } | Self::BetweenInt { .. } => true,
            Self::Not(inner) => inner.compares_only_integers(),
            Self::And(left, right) | Self::Or(left, right) => {
                left.compares_only_integers() && right.compares_only_integers()
            }
            _ => false,
        }
    }

    fn eval_mask(&self, w: &WordEvalCtx<'_>) -> MaybeMask {
        match self {
            Self::Uncertain => w.uncertain(),
            Self::AlwaysFalse => w.certain(0),
            Self::Not(inner) => {
                let m = inner.eval_mask(w);
                MaybeMask {
                    yes: m.no,
                    no: m.yes,
                }
            }
            Self::And(l, r) => {
                let lm = l.eval_mask(w);
                let rm = r.eval_mask(w);
                MaybeMask {
                    yes: lm.yes & rm.yes,
                    no: lm.no | rm.no,
                }
            }
            Self::Or(l, r) => {
                let lm = l.eval_mask(w);
                let rm = r.eval_mask(w);
                MaybeMask {
                    yes: lm.yes | rm.yes,
                    no: lm.no & rm.no,
                }
            }
            Self::IsNull(i) => match w.exact_bits(*i) {
                Some(bits) => w.certain(!bits.nonnull),
                None => w.uncertain(),
            },
            Self::IsNotNull(i) => match w.exact_bits(*i) {
                Some(bits) => w.certain(bits.nonnull),
                None => w.possible_field_present(*i),
            },
            Self::EqNull(i) => match w.exact_bits(*i) {
                Some(bits) => w.certain(bits.present & !bits.nonnull),
                None => w.possible_field_present(*i),
            },
            Self::RequiresNonNull(i) => match w.exact_bits(*i) {
                Some(bits) => MaybeMask {
                    yes: bits.nonnull & w.live,
                    no: w.live,
                },
                None => w.possible_field_present(*i),
            },
            Self::RequiresPresent(i) => match w.exact_bits(*i) {
                Some(bits) => MaybeMask {
                    yes: bits.present & w.live,
                    no: w.live,
                },
                None => w.possible_field_present(*i),
            },
            Self::GeoWithinRegion { field, region } => {
                if geo_envelope_enabled() {
                    if let Some(env) = w.geo_envelope(*field) {
                        if !env.intersects(region) {
                            // Leaf envelope proves zero points intersect the query region;
                            // `no = w.live` guarantees `NOT GEO_WITHIN(...)` stays conservative.
                            return MaybeMask { yes: 0, no: w.live };
                        }
                    }
                }
                match w.exact_bits(*field) {
                    Some(bits) => MaybeMask {
                        yes: bits.nonnull & w.live,
                        no: w.live,
                    },
                    None => w.possible_field_present(*field),
                }
            }
            Self::H3CellMatch { field, cells } => {
                if geo_envelope_enabled() {
                    if let Some(bloom) = w.h3_bloom(*field) {
                        if !bloom.may_contain_any(cells) {
                            return MaybeMask { yes: 0, no: w.live };
                        }
                    }
                }
                match w.exact_bits(*field) {
                    Some(bits) => MaybeMask {
                        yes: bits.nonnull & w.live,
                        no: w.live,
                    },
                    None => w.possible_field_present(*field),
                }
            }
            Self::CompareInt { field, op, bound } => {
                let Some(bits) = w.exact_bits(*field) else {
                    return w.possible_field_present(*field);
                };
                if let Some(p) = w.numeric_plane(*field) {
                    if *op == CompareOp::Ne {
                        let eq_valid = p.eq_int(*bound) & w.live;
                        let uncertain = bits.nonnull & !p.valid & w.live;
                        let yes = (bits.present & !eq_valid) & w.live;
                        let no = (!bits.present | eq_valid | uncertain) & w.live;
                        return MaybeMask { yes, no };
                    }
                    let mut matched = match op {
                        CompareOp::Eq => p.eq_int(*bound),
                        CompareOp::Lt => p.lt(*bound),
                        CompareOp::Le => p.le(*bound),
                        CompareOp::Gt => p.gt(*bound),
                        CompareOp::Ge => p.ge(*bound),
                        CompareOp::Ne => unreachable!(),
                    } & w.live;
                    let mut uncertain = bits.nonnull & !p.valid & w.live;
                    // Outside the byte domain, bit 7 proves an integer >= 256.
                    // Resolve both polarities so negation remains conservative.
                    if *bound <= 256 {
                        let wide = uncertain & p.bits[7];
                        match op {
                            CompareOp::Lt => uncertain &= !wide,
                            CompareOp::Ge => {
                                matched |= wide;
                                uncertain &= !wide;
                            }
                            _ => {}
                        }
                    }
                    return MaybeMask {
                        yes: matched | uncertain,
                        no: !matched & w.live,
                    };
                }
                if *op == CompareOp::Ne {
                    MaybeMask {
                        yes: bits.present & w.live,
                        no: w.live,
                    }
                } else {
                    MaybeMask {
                        yes: bits.nonnull & w.live,
                        no: w.live,
                    }
                }
            }
            Self::BetweenInt { field, low, high } => {
                if low > high {
                    return w.certain(0);
                }
                let Some(bits) = w.exact_bits(*field) else {
                    return w.possible_field_present(*field);
                };
                if let Some(p) = w.numeric_plane(*field) {
                    let match_valid = (p.ge(*low) & p.le(*high)) & w.live;
                    let uncertain = bits.nonnull & !p.valid & w.live;
                    return MaybeMask {
                        yes: (match_valid | uncertain) & w.live,
                        no: (!match_valid) & w.live,
                    };
                }
                MaybeMask {
                    yes: bits.nonnull & w.live,
                    no: w.live,
                }
            }
        }
    }
}

#[derive(Clone, Copy, Debug)]
struct LeafMeta {
    first: u64,
    union: u64,
    slots: usize,
    word_start: usize,
}

#[inline]
fn live_word_mask(remaining_slots: usize) -> u64 {
    let n = remaining_slots.min(64);
    if n == 0 {
        0
    } else {
        u64::MAX >> (64 - n)
    }
}

struct ResolvedQueryPlan {
    level: u8,
    field_slots: [usize; MAX_BITMAP_FIELDS],
    plane_slots: [Option<usize>; MAX_BITMAP_FIELDS],
    geo_slots: [Option<usize>; MAX_BITMAP_FIELDS],
    h3_slots: [Option<usize>; MAX_BITMAP_FIELDS],
    all_geo_present: bool,
    all_h3_present: bool,
}

/// Learned only on a complete, decoded image without superseded, moderated
/// or branch-specific rows. A reader still has to prove every creator visible.
#[derive(Clone, Copy)]
struct CountCoverage {
    writer_range: Option<(u64, u64)>,
    read_limit: usize,
}

/// Immutable, generation-pinned Frozen RDOC Document Bitmap Index.
pub struct DocBitmapIndex {
    source: Weak<dyn CollectionRead + Send + Sync>,
    image: (u32, [u8; 32]),
    backing_revision: u64,
    total_entities: u64,
    count_coverage: Option<CountCoverage>,
    names: Vec<String>,
    numeric: Vec<Option<usize>>,
    geo: Vec<Option<usize>>,
    h3: Vec<Option<usize>>,
    pages: Vec<LeafMeta>,
    masks: Vec<FieldBits>,
    planes: Vec<NumericPlanes>,
    geo_envelopes: Vec<GeoPageEnvelope>,
    h3_blooms: Vec<H3CellLeafBloom>,
    plane_stride: usize,
    geo_stride: usize,
    h3_stride: usize,
    level: u8,
}

impl DocBitmapIndex {
    fn new(
        source: &Arc<dyn CollectionRead + Send + Sync>,
        image: (u32, [u8; 32]),
        backing_revision: u64,
        total_entities: u64,
        query: &DocBitmapQuery,
    ) -> Self {
        let plane_stride = query.plane_count();
        let geo_stride = query.geo_count();
        let h3_stride = query.h3_count();
        let initial_level = if plane_stride > 0 { 3 } else { 2 };
        Self {
            source: Arc::downgrade(source),
            image,
            backing_revision,
            total_entities,
            count_coverage: None,
            names: query.names.clone(),
            numeric: query.numeric.clone(),
            geo: query.geo.clone(),
            h3: query.h3.clone(),
            pages: Vec::new(),
            masks: Vec::new(),
            planes: Vec::new(),
            geo_envelopes: Vec::new(),
            h3_blooms: Vec::new(),
            plane_stride,
            geo_stride,
            h3_stride,
            level: initial_level,
        }
    }

    #[inline]
    pub fn level(&self) -> u8 {
        self.level
    }

    #[inline]
    pub fn page_count(&self) -> usize {
        self.pages.len()
    }

    #[inline]
    pub fn payload_bytes(&self) -> usize {
        self.bytes_at_level(self.level)
    }

    pub fn bytes_at_level(&self, level: u8) -> usize {
        if level == 0 {
            return 0;
        }
        let mut n = self.pages.len() * size_of::<LeafMeta>();
        if level >= 2 {
            n += self.masks.len() * size_of::<FieldBits>()
                + self
                    .names
                    .iter()
                    .map(|s| s.len() + size_of::<String>())
                    .sum::<usize>()
                + self.geo_envelopes.len() * size_of::<GeoPageEnvelope>()
                + self.geo.len() * size_of::<Option<usize>>()
                + self.h3_blooms.len() * size_of::<H3CellLeafBloom>()
                + self.h3.len() * size_of::<Option<usize>>();
        }
        if level >= 3 {
            n += self.planes.len() * size_of::<NumericPlanes>()
                + self.numeric.len() * size_of::<Option<usize>>();
        }
        n
    }

    /// Gracefully shed tiers (`Level 3 -> Level 2 -> Level 1 -> Level 0`) so
    /// retained payload stays within `budget`.
    pub(crate) fn trim_to_budget(&mut self, budget: usize) {
        if self.level >= 3 && (self.plane_stride == 0 || self.bytes_at_level(3) > budget) {
            self.planes.clear();
            self.planes.shrink_to_fit();
            self.numeric.clear();
            self.numeric.shrink_to_fit();
            self.plane_stride = 0;
            self.level = 2;
        }
        if self.level >= 2 && self.bytes_at_level(2) > budget {
            self.masks.clear();
            self.masks.shrink_to_fit();
            self.names.clear();
            self.names.shrink_to_fit();
            self.geo_envelopes.clear();
            self.geo_envelopes.shrink_to_fit();
            self.geo.clear();
            self.geo.shrink_to_fit();
            self.geo_stride = 0;
            self.h3_blooms.clear();
            self.h3_blooms.shrink_to_fit();
            self.h3.clear();
            self.h3.shrink_to_fit();
            self.h3_stride = 0;
            self.level = 1;
        }
        if self.level >= 1 && self.bytes_at_level(1) > budget {
            self.pages.clear();
            self.pages.shrink_to_fit();
            self.level = 0;
        }
    }

    /// Explicitly shed this index down to at most `max_level` (used under
    /// memory pressure: `3 -> 2` drops planes, `2 -> 1` drops masks & leaf envelopes,
    /// `0` drops all).
    fn shed_to_level(&self, max_level: u8) -> Option<Self> {
        if max_level == 0 || self.level == 0 {
            return None;
        }
        let target = self.level.min(max_level);
        if target == self.level {
            return None;
        }
        let (names, masks, geo, geo_envelopes, geo_stride, h3, h3_blooms, h3_stride) =
            if target >= 2 {
                (
                    self.names.clone(),
                    self.masks.clone(),
                    self.geo.clone(),
                    self.geo_envelopes.clone(),
                    self.geo_stride,
                    self.h3.clone(),
                    self.h3_blooms.clone(),
                    self.h3_stride,
                )
            } else {
                (
                    Vec::new(),
                    Vec::new(),
                    Vec::new(),
                    Vec::new(),
                    0,
                    Vec::new(),
                    Vec::new(),
                    0,
                )
            };
        let (numeric, planes, plane_stride) = if target >= 3 {
            (self.numeric.clone(), self.planes.clone(), self.plane_stride)
        } else {
            (Vec::new(), Vec::new(), 0)
        };
        Some(Self {
            source: self.source.clone(),
            image: self.image,
            backing_revision: self.backing_revision,
            total_entities: self.total_entities,
            count_coverage: self.count_coverage,
            names,
            numeric,
            geo,
            h3,
            pages: self.pages.clone(),
            masks,
            planes,
            geo_envelopes,
            h3_blooms,
            plane_stride,
            geo_stride,
            h3_stride,
            level: target,
        })
    }

    fn add_leaf(&mut self, first: u64, slots: usize, budget: usize) {
        if self.level == 0 {
            return;
        }
        let width = self.names.len().max(1);
        let word_start = if self.level >= 2 {
            self.masks.len() / width
        } else {
            0
        };
        self.pages.push(LeafMeta {
            first,
            union: 0,
            slots,
            word_start,
        });
        let words = slots.div_ceil(64);
        if self.level >= 2 {
            self.masks.resize(
                self.masks.len() + words * self.names.len(),
                FieldBits::default(),
            );
            if self.geo_stride > 0 {
                self.geo_envelopes.resize(
                    self.geo_envelopes.len() + self.geo_stride,
                    GeoPageEnvelope::empty(),
                );
            }
            if self.h3_stride > 0 {
                self.h3_blooms.resize(
                    self.h3_blooms.len() + self.h3_stride,
                    H3CellLeafBloom::empty(),
                );
            }
        }
        if self.level >= 3 {
            self.planes.resize(
                self.planes.len() + words * self.plane_stride,
                NumericPlanes::default(),
            );
        }
        self.trim_to_budget(budget);
    }

    fn record_row(&mut self, slot_in_leaf: usize, row_bloom: u64, fields: &[Option<Value>]) {
        if self.level == 0 {
            return;
        }
        let leaf_idx = self.pages.len() - 1;
        let leaf = self
            .pages
            .last_mut()
            .expect("invariant: add_leaf called before record_row");
        leaf.union |= if row_bloom == 0 { u64::MAX } else { row_bloom };
        if self.level < 2 {
            return;
        }
        let word = leaf.word_start + slot_in_leaf / 64;
        let bit = 1u64 << (slot_in_leaf % 64);
        let width = self.names.len();
        for (i, val_opt) in fields.iter().enumerate() {
            if let Some(val) = val_opt {
                let mask = &mut self.masks[word * width + i];
                mask.present |= bit;
                if *val != Value::Null {
                    mask.nonnull |= bit;
                }
                if self.level >= 3 {
                    if let Some(plane_idx) = self.numeric[i] {
                        self.planes[word * self.plane_stride + plane_idx].add(val, bit);
                    }
                }
            }
            if self.geo_stride > 0 {
                if let Some(geo_idx) = self.geo.get(i).copied().flatten() {
                    self.geo_envelopes[leaf_idx * self.geo_stride + geo_idx]
                        .add_value(val_opt.as_ref());
                }
            }
            if self.h3_stride > 0 {
                if let Some(h3_idx) = self.h3.get(i).copied().flatten() {
                    self.h3_blooms[leaf_idx * self.h3_stride + h3_idx].add_value(val_opt.as_ref());
                }
            }
        }
    }

    fn finish_build(&mut self) {
        self.pages.shrink_to_fit();
        self.masks.shrink_to_fit();
        self.planes.shrink_to_fit();
        self.geo_envelopes.shrink_to_fit();
        self.h3_blooms.shrink_to_fit();
    }

    #[inline]
    pub(crate) fn valid_for(
        &self,
        source: &Arc<dyn CollectionRead + Send + Sync>,
        backing_revision: u64,
        total_entities: u64,
    ) -> bool {
        self.level > 0
            && self.backing_revision == backing_revision
            && self.total_entities == total_entities
            && self.source.ptr_eq(&Arc::downgrade(source))
            && source.sealed_primary_image() == Some(self.image)
    }

    fn resolve_query(&self, query: &DocBitmapQuery) -> ResolvedQueryPlan {
        let mut field_slots = [0usize; MAX_BITMAP_FIELDS];
        let mut plane_slots = [None; MAX_BITMAP_FIELDS];
        let mut geo_slots = [None; MAX_BITMAP_FIELDS];
        let mut h3_slots = [None; MAX_BITMAP_FIELDS];
        if self.level < 2 {
            return ResolvedQueryPlan {
                level: self.level.min(1),
                field_slots,
                plane_slots,
                geo_slots,
                h3_slots,
                all_geo_present: query.geo_count() == 0,
                all_h3_present: query.h3_count() == 0,
            };
        }
        let mut all_fields_present = true;
        let mut all_numeric_present = self.level >= 3 && self.plane_stride > 0;
        let mut all_geo_present = true;
        let mut all_h3_present = true;
        for (qi, name) in query.names.iter().enumerate() {
            match self.names.iter().position(|existing| existing == name) {
                Some(idx_col) => {
                    field_slots[qi] = idx_col;
                    if query.numeric[qi].is_some() && all_numeric_present {
                        if let Some(plane_slot) = self.numeric.get(idx_col).copied().flatten() {
                            plane_slots[qi] = Some(plane_slot);
                        } else {
                            all_numeric_present = false;
                        }
                    }
                    if query.geo[qi].is_some() {
                        if let Some(geo_slot) = self.geo.get(idx_col).copied().flatten() {
                            geo_slots[qi] = Some(geo_slot);
                        } else {
                            all_geo_present = false;
                        }
                    }
                    if query.h3[qi].is_some() {
                        if let Some(h3_slot) = self.h3.get(idx_col).copied().flatten() {
                            h3_slots[qi] = Some(h3_slot);
                        } else {
                            all_h3_present = false;
                        }
                    }
                }
                None => {
                    all_fields_present = false;
                    all_geo_present = false;
                    all_h3_present = false;
                    break;
                }
            }
        }
        let level = if !all_fields_present {
            self.level.min(1)
        } else if all_numeric_present && query.plane_count() > 0 {
            3
        } else {
            2
        };
        ResolvedQueryPlan {
            level,
            field_slots,
            plane_slots,
            geo_slots,
            h3_slots,
            all_geo_present,
            all_h3_present,
        }
    }

    /// Returns `true` when this index covers `query` at the richest tier
    /// applicable to `query` (exact masks, plus numeric planes, 8-sided geo
    /// envelopes, and stored H3 leaf Blooms if requested).
    pub(crate) fn covers(&self, query: &DocBitmapQuery) -> bool {
        let plan = self.resolve_query(query);
        let base_ok = if query.plane_count() > 0 {
            plan.level >= 3
        } else {
            plan.level >= 2
        };
        base_ok && plan.all_geo_present && plan.all_h3_present
    }

    fn evaluate_word(
        &self,
        leaf_idx: usize,
        leaf: &LeafMeta,
        slot_offset: usize,
        plan: &ResolvedQueryPlan,
        query: &DocBitmapQuery,
    ) -> MaybeMask {
        let word_idx = leaf.word_start + slot_offset / 64;
        let width = self.names.len();
        let exact_word =
            (plan.level >= 2).then(|| &self.masks[word_idx * width..(word_idx + 1) * width]);
        let plane_word = (plan.level >= 3 && self.plane_stride > 0).then(|| {
            &self.planes[word_idx * self.plane_stride..(word_idx + 1) * self.plane_stride]
        });
        let geo_leaf = (plan.level >= 2 && self.geo_stride > 0).then(|| {
            &self.geo_envelopes[leaf_idx * self.geo_stride..(leaf_idx + 1) * self.geo_stride]
        });
        let h3_leaf = (plan.level >= 2 && self.h3_stride > 0)
            .then(|| &self.h3_blooms[leaf_idx * self.h3_stride..(leaf_idx + 1) * self.h3_stride]);
        let ctx = WordEvalCtx {
            live: live_word_mask(leaf.slots - slot_offset),
            union: leaf.union,
            query,
            exact_word,
            plane_word,
            geo_leaf,
            h3_leaf,
            field_slots: plan.field_slots,
            plane_slots: plan.plane_slots,
            geo_slots: plan.geo_slots,
            h3_slots: plan.h3_slots,
        };
        query.expr.eval_mask(&ctx)
    }

    /// Compute per-leaf candidate word masks and summary counts in one pure
    /// bitwise pass (zero I/O).
    fn compute_candidates(
        &self,
        query: &DocBitmapQuery,
        max_level_override: Option<u8>,
    ) -> CandidatePlan {
        let mut plan = self.resolve_query(query);
        if let Some(cap) = max_level_override {
            plan.level = plan.level.min(cap);
        }
        let mut leaves = Vec::with_capacity(self.pages.len());
        let mut words = Vec::with_capacity(self.pages.len());
        let mut eligible = 0usize;
        let mut unknown = 0usize;
        #[cfg(test)]
        let mut empty_leaves = 0usize;
        for (leaf_idx, leaf) in self.pages.iter().enumerate() {
            let word_start = words.len();
            let mut count = 0usize;
            for off in (0..leaf.slots).step_by(64) {
                let m = self.evaluate_word(leaf_idx, leaf, off, &plan, query);
                count += m.yes.count_ones() as usize;
                if query.prefer_borrowed {
                    unknown += (m.yes & m.no).count_ones() as usize;
                }
                words.push(m.yes);
            }
            leaves.push((word_start, count));
            eligible += count;
            #[cfg(test)]
            if count == 0 {
                empty_leaves += 1;
            }
        }
        CandidatePlan {
            #[cfg(test)]
            level: plan.level,
            leaves,
            words,
            eligible,
            unknown,
            #[cfg(test)]
            empty_leaves,
        }
    }
}

struct CandidatePlan {
    #[cfg(test)]
    level: u8,
    leaves: Vec<(usize, usize)>,
    words: Vec<u64>,
    eligible: usize,
    unknown: usize,
    #[cfg(test)]
    empty_leaves: usize,
}

#[derive(Default)]
struct CollectionSlot {
    index: Option<Arc<DocBitmapIndex>>,
    pending_signature: Option<FieldSignature>,
    pending_hits: u32,
    last_backing_revision: u64,
    churn_strikes: u32,
}

#[derive(Default)]
struct CacheInner {
    slots: HashMap<String, CollectionSlot>,
    pressure_quarters: u8,
}

/// Process-local registry of Frozen RDOC Document Bitmap Indexes attached to
/// a `RedDB` instance, governed by `MemoryPool::IndexMemory` and passive
/// repeat/churn admission.
pub struct DocBitmapCache {
    inner: Mutex<CacheInner>,
    bytes_in_use: AtomicU64,
    entries_count: AtomicU64,
    #[cfg(test)]
    pub(crate) exact_counts: AtomicU64,
}

impl Default for DocBitmapCache {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Debug for DocBitmapCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DocBitmapCache")
            .field("entries", &self.entries_count())
            .field("bytes_in_use", &self.bytes_in_use())
            .finish()
    }
}

impl DocBitmapCache {
    pub fn new() -> Self {
        Self {
            inner: Mutex::new(CacheInner {
                slots: HashMap::new(),
                pressure_quarters: 4,
            }),
            bytes_in_use: AtomicU64::new(0),
            entries_count: AtomicU64::new(0),
            #[cfg(test)]
            exact_counts: AtomicU64::new(0),
        }
    }

    #[inline]
    pub fn bytes_in_use(&self) -> u64 {
        self.bytes_in_use.load(Ordering::Relaxed)
    }

    #[inline]
    pub fn entries_count(&self) -> u64 {
        self.entries_count.load(Ordering::Relaxed)
    }

    /// Current cached index level for a collection (test & diagnostics helper).
    pub fn cached_level(&self, collection: &str) -> Option<u8> {
        let guard = self.inner.lock();
        guard
            .slots
            .get(collection)
            .and_then(|slot| slot.index.as_ref().map(|idx| idx.level()))
    }

    /// Remove and reclaim any cached bitmap index for `collection`.
    pub fn evict_collection(&self, collection: &str) -> usize {
        let mut guard = self.inner.lock();
        let Some(slot) = guard.slots.remove(collection) else {
            return 0;
        };
        let freed = slot.index.as_ref().map_or(0, |idx| idx.payload_bytes());
        if slot.index.is_some() {
            self.recompute_counters_locked(&guard);
            DOC_BITMAP_EVICTIONS_TOTAL.fetch_add(1, Ordering::Relaxed);
        }
        freed
    }

    /// Gracefully shed retained document bitmap structures under memory
    /// pressure (`quarters` in `1..=4`, matching `AllocatorPressure`):
    /// - `4`: normal (no shed)
    /// - `3`: shed Level 3 numeric bitplanes -> Level 2 exact masks
    /// - `2`: shed Level 2 exact masks -> Level 1 Page-OR unions
    /// - `<= 1`: drop all cached document bitmaps (`0 B`)
    ///
    /// Returns total reclaimed payload bytes.
    pub fn shed_under_pressure(&self, quarters: u64) -> usize {
        let q = quarters.min(4) as u8;
        let mut guard = self.inner.lock();
        guard.pressure_quarters = q;
        if q >= 4 {
            return 0;
        }
        let max_level: u8 = match q {
            3 => 2,
            2 => 1,
            _ => 0,
        };
        let before = self.bytes_in_use.load(Ordering::Relaxed) as usize;
        let mut evicted_entries = 0u64;
        for slot in guard.slots.values_mut() {
            let Some(existing) = slot.index.as_ref() else {
                continue;
            };
            if existing.level() <= max_level && max_level > 0 {
                continue;
            }
            if max_level == 0 {
                slot.index = None;
                slot.pending_signature = None;
                slot.pending_hits = 0;
                evicted_entries += 1;
            } else if let Some(shed) = existing.shed_to_level(max_level) {
                slot.index = Some(Arc::new(shed));
                evicted_entries += 1;
            }
        }
        self.recompute_counters_locked(&guard);
        let after = self.bytes_in_use.load(Ordering::Relaxed) as usize;
        if evicted_entries > 0 {
            DOC_BITMAP_EVICTIONS_TOTAL.fetch_add(evicted_entries, Ordering::Relaxed);
        }
        before.saturating_sub(after)
    }

    fn recompute_counters_locked(&self, guard: &CacheInner) {
        let mut bytes = 0u64;
        let mut entries = 0u64;
        for slot in guard.slots.values() {
            if let Some(idx) = slot.index.as_ref() {
                bytes = bytes.saturating_add(idx.payload_bytes() as u64);
                entries += 1;
            }
        }
        self.bytes_in_use.store(bytes, Ordering::Relaxed);
        self.entries_count.store(entries, Ordering::Relaxed);
    }

    /// Decide the execution action for this collection + query under the
    /// passive repeat/churn admission gate.
    fn decide_action(
        &self,
        collection: &str,
        source: &Arc<dyn CollectionRead + Send + Sync>,
        backing_revision: u64,
        total_entities: u64,
        query: &DocBitmapQuery,
        allow_learn: bool,
        global_budget: usize,
    ) -> AdmissionDecision {
        let mut guard = self.inner.lock();
        let pressure_q = guard.pressure_quarters;

        // Check whether existing cached index is stale (root, image, revision,
        // or physical count changed) before borrowing the entry mutably across
        // counter recomputation.
        let mut evicted_stale = false;
        if let Some(slot) = guard.slots.get_mut(collection) {
            if let Some(existing) = slot.index.as_ref() {
                if !existing.valid_for(source, backing_revision, total_entities) {
                    slot.index = None;
                    slot.pending_signature = None;
                    slot.pending_hits = 0;
                    if slot.last_backing_revision != backing_revision {
                        slot.churn_strikes = slot.churn_strikes.saturating_add(1).min(4);
                    }
                    evicted_stale = true;
                }
            }
        }
        if evicted_stale {
            self.recompute_counters_locked(&guard);
            DOC_BITMAP_EVICTIONS_TOTAL.fetch_add(1, Ordering::Relaxed);
        }

        let current_bytes = self.bytes_in_use.load(Ordering::Relaxed) as usize;
        let slot = guard.slots.entry(collection.to_owned()).or_default();

        // If generation changed while pending, reset pending state and record churn.
        if slot.last_backing_revision != backing_revision {
            if slot.pending_hits > 0 {
                slot.churn_strikes = slot.churn_strikes.saturating_add(1).min(4);
            }
            slot.last_backing_revision = backing_revision;
            slot.pending_signature = None;
            slot.pending_hits = 0;
        }

        // Fast path: valid index exists for this exact generation!
        if let Some(existing) = slot.index.as_ref() {
            let sig = query.signature();
            let covered = existing.covers(query);
            let repeat_pending = !covered
                && slot
                    .pending_signature
                    .as_ref()
                    .is_some_and(|pending| pending == &sig)
                && slot.pending_hits >= 1;
            if !covered && repeat_pending && allow_learn && pressure_q >= 2 && global_budget > 0 {
                let reusable = existing.payload_bytes();
                let effective_budget = compute_collection_budget(
                    global_budget,
                    current_bytes.saturating_sub(reusable),
                    pressure_q,
                );
                if effective_budget > 0 {
                    return AdmissionDecision::Learn {
                        budget: effective_budget,
                    };
                }
            }
            return AdmissionDecision::Probe {
                index: Arc::clone(existing),
                covered,
            };
        }

        // No valid index yet: require a repeated query on this stable
        // generation before paying the single-pass learn cost (more repeats
        // required if the collection recently churned).
        if !allow_learn || pressure_q <= 1 || global_budget == 0 {
            return AdmissionDecision::SkipToRowScan;
        }

        let sig = query.signature();
        let required_repeats = 1u32.saturating_add(u32::from(slot.churn_strikes > 0));
        if slot
            .pending_signature
            .as_ref()
            .is_some_and(|pending| pending == &sig)
        {
            slot.pending_hits = slot.pending_hits.saturating_add(1);
            if slot.pending_hits >= required_repeats {
                let effective_budget =
                    compute_collection_budget(global_budget, current_bytes, pressure_q);
                if effective_budget > 0 {
                    slot.churn_strikes = 0;
                    return AdmissionDecision::Learn {
                        budget: effective_budget,
                    };
                }
            }
        } else {
            slot.pending_signature = Some(sig);
            slot.pending_hits = 1;
        }

        AdmissionDecision::SkipToRowScan
    }

    fn note_probe_outcome(
        &self,
        collection: &str,
        backing_revision: u64,
        query: &DocBitmapQuery,
        covered: bool,
        eligible: usize,
    ) {
        let mut guard = self.inner.lock();
        let Some(slot) = guard.slots.get_mut(collection) else {
            return;
        };
        if slot.last_backing_revision != backing_revision {
            return;
        }
        if covered || eligible == 0 {
            // Covered queries and zero-eligible Page-OR hits leave the active
            // field set undisturbed and clear any unrelated pending switch.
            slot.pending_signature = None;
            slot.pending_hits = 0;
        } else {
            let sig = query.signature();
            if slot
                .pending_signature
                .as_ref()
                .is_some_and(|pending| pending == &sig)
            {
                slot.pending_hits = slot.pending_hits.saturating_add(1);
            } else {
                slot.pending_signature = Some(sig);
                slot.pending_hits = 1;
            }
        }
    }

    fn publish_learned(&self, collection: &str, mut index: DocBitmapIndex, global_budget: usize) {
        if index.level() == 0 {
            return;
        }
        let mut guard = self.inner.lock();
        let pressure_q = guard.pressure_quarters;
        if pressure_q <= 1 || global_budget == 0 {
            return;
        }
        // Apply current pressure tier cap before storing.
        let max_level = match pressure_q {
            3 => 2,
            2 => 1,
            _ => 3,
        };
        if index.level() > max_level {
            if let Some(shed) = index.shed_to_level(max_level) {
                index = shed;
            } else {
                return;
            }
        }

        let old_bytes = guard
            .slots
            .get(collection)
            .and_then(|s| s.index.as_ref())
            .map_or(0, |idx| idx.payload_bytes());
        let other_bytes =
            (self.bytes_in_use.load(Ordering::Relaxed) as usize).saturating_sub(old_bytes);
        let avail = global_budget.saturating_sub(other_bytes);
        index.trim_to_budget(avail);
        if index.level() == 0 {
            return;
        }

        let envelopes_built = if index.level() >= 2 && index.geo_stride > 0 {
            (index.pages.len() * index.geo_stride) as u64
        } else {
            0
        };
        let slot = guard.slots.entry(collection.to_owned()).or_default();
        slot.last_backing_revision = index.backing_revision;
        slot.index = Some(Arc::new(index));
        slot.pending_signature = None;
        slot.pending_hits = 0;
        slot.churn_strikes = 0;
        self.recompute_counters_locked(&guard);
        DOC_BITMAP_LEARNS_TOTAL.fetch_add(1, Ordering::Relaxed);
        record_envelopes_built(envelopes_built);
    }
}

fn compute_collection_budget(
    global_budget: usize,
    other_bytes_in_use: usize,
    pressure_quarters: u8,
) -> usize {
    if global_budget == 0 || pressure_quarters <= 1 {
        return 0;
    }
    let scaled_global = match pressure_quarters {
        3 => global_budget / 2,
        2 => global_budget / 4,
        _ => global_budget,
    };
    let remaining = scaled_global.saturating_sub(other_bytes_in_use);
    if remaining < MIN_COLLECTION_BUDGET_BYTES && global_budget >= MIN_COLLECTION_BUDGET_BYTES {
        0
    } else {
        remaining
    }
}

enum AdmissionDecision {
    Probe {
        index: Arc<DocBitmapIndex>,
        covered: bool,
    },
    Learn {
        budget: usize,
    },
    SkipToRowScan,
}

/// Outcome of attempting a Frozen RDOC Document Bitmap-Cache scan.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DocBitmapScanOutcome {
    /// Scan completed using the bitmap cache (learned, probed, or skipped leaves).
    Handled,
    /// Caller should execute the standard stock row scan.
    FallbackToRowScan,
}

/// Extract RDOC binary container bytes plus row bloom and queried field values
/// for one physical base row during `Learn`. Returns `None` if the row is not
/// a clean RDOC document row (e.g., legacy JSON body, non-Row entity, or
/// secret value), causing `Learn` to abort safely without publishing an index.
fn extract_rdoc_row_fields(
    entity: &UnifiedEntity,
    query: &DocBitmapQuery,
) -> Option<(u64, Vec<Option<Value>>)> {
    if !matches!(entity.kind, EntityKind::TableRow { .. }) {
        return None;
    }
    let row = entity.data.as_row()?;
    let body = match row.get_field("body")? {
        Value::Json(bytes) if crate::document_body::is_binary_container(bytes) => bytes.as_slice(),
        _ => return None,
    };
    let row_bloom = if entity.field_bloom != 0 {
        entity.field_bloom
    } else {
        // Reopened schema-restored rows may have `field_bloom == 0`; derive
        // exact RDOC field-name bloom directly from the container keys table.
        let mut bloom = 0u64;
        if let Some(names) = crate::document_body::container_field_names(body) {
            for name in names {
                bloom |= field_name_bloom(&name);
            }
        } else {
            return None;
        }
        if let Some(named) = &row.named {
            for name in named.keys() {
                bloom |= field_name_bloom(name);
            }
        }
        bloom
    };

    // The row evaluator and borrowed scans can resolve duplicate keys
    // differently. Never use an ambiguous or unreadable field as a proof.
    let mut offsets = [None; MAX_BITMAP_FIELDS];
    let mut duplicate = false;
    reddb_types::document_body_codec::visit_field_offsets_with_dict(body, None, |name, offset| {
        if let Some(i) = query.names.iter().position(|key| key == name) {
            duplicate |= offsets[i].replace(offset).is_some();
        }
    })
    .ok()?;
    if duplicate {
        return None;
    }
    let mut values = Vec::with_capacity(query.names.len());
    for (name, offset) in query.names.iter().zip(offsets) {
        let val = match offset {
            Some(offset) => {
                Some(reddb_types::document_body_codec::decode_value_at_offset(body, offset).ok()?)
            }
            None => row.get_field(name).cloned(),
        };
        if matches!(val, Some(Value::Secret(_))) {
            return None;
        }
        values.push(val);
    }
    Some((row_bloom, values))
}

/// Compute the default global budget for `DocBitmapCache` from the runtime's
/// `MemoryPool::IndexMemory` share (capped at 16 MiB).
pub fn default_doc_bitmap_budget_bytes(index_pool_share_bytes: u64) -> usize {
    if index_pool_share_bytes == 0 {
        return DEFAULT_GLOBAL_BUDGET_BYTES;
    }
    usize::try_from(index_pool_share_bytes / 8)
        .unwrap_or(DEFAULT_GLOBAL_BUDGET_BYTES)
        .min(DEFAULT_GLOBAL_BUDGET_BYTES)
}

/// Visit only the sorted `candidate_ids` from a pinned backing view (checking
/// resident overlay first, then seeking the immutable base), preserving strict
/// ascending `EntityId` order and MVCC snapshot visibility.
#[allow(clippy::too_many_arguments)]
fn visit_sorted_candidate_ids(
    view: &PinnedBackingView<'_>,
    candidate_ids: &[EntityId],
    snapshot: Option<&reddb_engine::transaction::read::SnapshotContext>,
    limit_bytes: usize,
    mut observed: Option<&mut CountScan>,
    mut visit: impl FnMut(&UnifiedEntity) -> bool,
) -> Result<(), StoreError> {
    let source = view.source();
    let effective_limit = limit_bytes.min(view.read_bytes_max());
    // Neighbours in the index are often in the same page.
    let mut probe = source.sorted_record_probe();
    for &id in candidate_ids {
        if let Some(keep) = view.visit_resident(id, effective_limit, |entity| {
            if let Some(ref mut counters) = observed {
                counters.resident += 1;
            }
            !crate::storage::unified::SegmentManager::scan_entity_visible(snapshot, entity)
                || visit(entity)
        })? {
            if !keep {
                break;
            }
            continue;
        }
        if view.is_removed(id) {
            continue;
        }
        let record = match probe.as_mut() {
            Some(probe) => probe(id, effective_limit)?,
            None => source.get_record(id, effective_limit)?,
        };
        let Some(record) = record else {
            continue;
        };
        let entity = view.decode_base_record(&record, effective_limit)?;
        if let Some(ref mut counters) = observed {
            counters.decoded += 1;
        }
        if crate::storage::unified::SegmentManager::scan_entity_visible(snapshot, &entity)
            && !visit(&entity)
        {
            break;
        }
    }
    Ok(())
}

/// High-level entry point for `SEARCH SPATIAL BBOX / RADIUS / WITHIN POLYGON`
/// on paged `CollectionModel::Document` collections when no H3 index is present,
/// reusing the same Lazy 32-Byte 8-Sided Convex Geo Page-Envelope cache.
#[allow(clippy::too_many_arguments)]
pub(crate) fn try_scan_document_collection_with_geo_region(
    db: &crate::storage::unified::RedDB,
    manager: &crate::storage::unified::SegmentManager,
    table_name: &str,
    column: &str,
    region: GeoQueryRegion,
    snapshot: Option<&reddb_engine::transaction::read::SnapshotContext>,
    limit_bytes: usize,
    allow_learn: bool,
    mut visit: impl FnMut(&UnifiedEntity) -> bool,
) -> Result<DocBitmapScanOutcome, StoreError> {
    if !doc_bitmap_cache_enabled() || !geo_envelope_enabled() || !manager.has_backing() {
        return Ok(DocBitmapScanOutcome::FallbackToRowScan);
    }
    if snapshot.is_some_and(|ctx| ctx.serializable_reader.is_some()) {
        return Ok(DocBitmapScanOutcome::FallbackToRowScan);
    }
    if crate::runtime::impl_core::current_tenant().is_some() {
        return Ok(DocBitmapScanOutcome::FallbackToRowScan);
    }
    let is_document = db
        .collection_contract(table_name)
        .is_some_and(|c| c.declared_model == crate::catalog::CollectionModel::Document);
    if !is_document {
        return Ok(DocBitmapScanOutcome::FallbackToRowScan);
    }
    let global_budget = if let Some(rt) = db.runtime.get().and_then(|w| w.upgrade()) {
        if rt.has_rls_enabled(table_name) {
            return Ok(DocBitmapScanOutcome::FallbackToRowScan);
        }
        default_doc_bitmap_budget_bytes(
            rt.memory_accounting()
                .share_bytes(crate::storage::memory_pools::MemoryPool::IndexMemory),
        )
    } else {
        DEFAULT_GLOBAL_BUDGET_BYTES
    };
    let Some(query) = DocBitmapQuery::for_geo_region(column, region) else {
        return Ok(DocBitmapScanOutcome::FallbackToRowScan);
    };
    let cache = db.doc_bitmap_cache();
    let outcome = manager.try_walk_pinned_backing(
        |view| {
            Ok(plan_document_walk(
                cache,
                table_name,
                view,
                &query,
                allow_learn,
                global_budget,
            ))
        },
        |view, planned| {
            walk_document_backing(
                cache,
                table_name,
                view,
                planned,
                &query,
                limit_bytes,
                global_budget,
                None,
                |entity| {
                    !crate::storage::unified::SegmentManager::scan_entity_visible(snapshot, entity)
                        || visit(entity)
                },
            )
        },
    )?;
    Ok(outcome.unwrap_or(DocBitmapScanOutcome::FallbackToRowScan))
}

/// Count only proven matches, before candidate density can force a row scan.
/// A mask's live bits describe physical positions, never MVCC visibility.
pub(crate) fn try_count_document_ge(
    db: &crate::storage::unified::RedDB,
    manager: &crate::storage::unified::SegmentManager,
    table: &str,
    alias: &str,
    filter: &Filter,
    snapshot: &reddb_engine::transaction::read::SnapshotContext,
) -> Option<u64> {
    if !doc_bitmap_cache_enabled()
        || snapshot.serializable_reader.is_some()
        || snapshot.requires_index_fallback
        || snapshot.branch.is_some()
        || !snapshot.own_xids.is_empty()
        || !matches!(
            filter,
            Filter::Compare {
                op: CompareOp::Ge,
                ..
            }
        )
    {
        return None;
    }
    let cache = db.doc_bitmap_cache();
    let index = cache.inner.lock().slots.get(table)?.index.clone()?;
    let proof = index.count_coverage?;
    let query = DocBitmapQuery::compile(filter, table, alias)?;
    let BitmapExpr::CompareInt {
        field,
        op: CompareOp::Ge,
        bound: ..=256,
    } = query.expr
    else {
        return None;
    };
    let plan = index.resolve_query(&query);
    if plan.level != 3 {
        return None;
    }

    // Pin the immutable source at the same cut as the no-overlay and revision
    // checks. Release the publication fence before doing the bitwise pass.
    let store = db.store();
    let fence = store.vault_publication_lock.try_lock()?;
    if !std::ptr::eq(manager, store.get_collection(table)?.as_ref()) {
        return None;
    }
    let _cut = manager.clean_backing_cut()?;
    if !index.valid_for(
        &manager.backing_source()?,
        manager.backing_revision(),
        manager.count() as u64,
    ) || manager.backing_read_bytes_max()? < proof.read_limit
        || db.collection_has_timed_visibility(table)
        || proof.writer_range.is_some_and(|(lo, hi)| {
            !snapshot
                .manager
                .snapshot_covers_count(&snapshot.snapshot, lo, hi)
        })
    {
        return None;
    }
    drop(fence);

    let mut count = 0u64;
    for (leaf_idx, leaf) in index.pages.iter().enumerate() {
        for off in (0..leaf.slots).step_by(64) {
            let word = leaf.word_start + off / 64;
            let bits = index.masks[word * index.names.len() + plan.field_slots[field]];
            let mask = index.evaluate_word(leaf_idx, leaf, off, &plan, &query);
            // Do not decide mixed types, negative values or absent fields by
            // subtraction. Let the canonical predicate evaluate the whole scan.
            if bits.nonnull != live_word_mask(leaf.slots - off) || mask.yes & mask.no != 0 {
                return None;
            }
            count += (mask.yes & !mask.no).count_ones() as u64;
        }
    }
    cache.note_probe_outcome(table, index.backing_revision, &query, true, count as usize);
    record_query_hit(index.pages.len() as u64, index.total_entities);
    #[cfg(test)]
    cache.exact_counts.fetch_add(1, Ordering::Relaxed);
    Some(count)
}

/// High-level entry point for SQL `SELECT` and aggregate scans over paged
/// `CollectionModel::Document` collections.
///
/// Enforces all pilot eligibility guards (rollback switch, paged backing,
/// `CollectionModel::Document`, non-serializable snapshot, no active tenant or
/// RLS policy, prunable top-level document filter, and `MemoryPool::IndexMemory`
/// budget) before delegating to [`SegmentManager::try_walk_pinned_backing`].
#[allow(clippy::too_many_arguments)]
pub(crate) fn try_scan_document_collection_with_bitmap(
    db: &crate::storage::unified::RedDB,
    manager: &crate::storage::unified::SegmentManager,
    table_name: &str,
    table_alias: &str,
    filter: &Filter,
    snapshot: Option<&reddb_engine::transaction::read::SnapshotContext>,
    limit_bytes: usize,
    allow_learn: bool,
    borrowed_fallback: bool,
    mut observed: Option<&mut CountScan>,
    mut visit: impl FnMut(&UnifiedEntity) -> bool,
) -> Result<DocBitmapScanOutcome, StoreError> {
    if !doc_bitmap_cache_enabled() || !manager.has_backing() {
        return Ok(DocBitmapScanOutcome::FallbackToRowScan);
    }
    if snapshot.is_some_and(|ctx| ctx.serializable_reader.is_some()) {
        return Ok(DocBitmapScanOutcome::FallbackToRowScan);
    }
    if crate::runtime::impl_core::current_tenant().is_some() {
        return Ok(DocBitmapScanOutcome::FallbackToRowScan);
    }
    let is_document = db
        .collection_contract(table_name)
        .is_some_and(|c| c.declared_model == crate::catalog::CollectionModel::Document);
    if !is_document {
        return Ok(DocBitmapScanOutcome::FallbackToRowScan);
    }
    let runtime = db.runtime.get().and_then(|w| w.upgrade());
    let global_budget = if let Some(ref rt) = runtime {
        if rt.has_rls_enabled(table_name) {
            return Ok(DocBitmapScanOutcome::FallbackToRowScan);
        }
        default_doc_bitmap_budget_bytes(
            rt.memory_accounting()
                .share_bytes(crate::storage::memory_pools::MemoryPool::IndexMemory),
        )
    } else {
        DEFAULT_GLOBAL_BUDGET_BYTES
    };

    // Existing-H3 Index Reuse: when the user already created an H3 secondary
    // index on the spatial column and MVCC permits index lookup, reuse those
    // pre-indexed H3 cells directly (covers Document aggregates too without
    // recomputing H3 per row or building duplicate summaries).
    if geo_envelope_enabled()
        && !crate::runtime::impl_core::current_snapshot_requires_index_fallback()
    {
        if let Some(ref rt) = runtime {
            // A writer that began since the snapshot was taken can have removed
            // entries that the snapshot still needs. Ask after the lookup: it
            // reports itself before it changes the index.
            if let Some(candidate_ids) = rt
                .existing_h3_filter_candidate_ids(table_name, table_alias, filter)
                .filter(|_| snapshot.is_none_or(|ctx| !ctx.writer_began_after(table_name)))
            {
                let used_h3 = manager.try_walk_pinned_backing(
                    |view| {
                        let total = view.total_entities() as usize;
                        Ok((total >= MIN_DOC_BITMAP_ROWS as usize
                            && candidate_ids.len().saturating_mul(4) < total.saturating_mul(3))
                        .then_some(total))
                    },
                    |view, total| {
                        visit_sorted_candidate_ids(
                            view,
                            &candidate_ids,
                            snapshot,
                            limit_bytes,
                            observed.as_deref_mut(),
                            &mut visit,
                        )?;
                        let skipped = total.saturating_sub(candidate_ids.len()) as u64;
                        record_h3_reuse(0);
                        record_query_hit(0, skipped);
                        Ok(())
                    },
                )?;
                if used_h3.is_some() {
                    return Ok(DocBitmapScanOutcome::Handled);
                }
            }
        }
    }

    let Some(mut query) = DocBitmapQuery::compile(filter, table_name, table_alias) else {
        return Ok(DocBitmapScanOutcome::FallbackToRowScan);
    };
    query.prefer_borrowed = borrowed_fallback && query.expr.compares_only_integers();
    let cache = db.doc_bitmap_cache();
    let outcome = manager.try_walk_pinned_backing(
        |view| {
            Ok(plan_document_walk(
                cache,
                table_name,
                view,
                &query,
                allow_learn,
                global_budget,
            ))
        },
        |view, planned| {
            walk_document_backing(
                cache,
                table_name,
                view,
                planned,
                &query,
                limit_bytes,
                global_budget,
                observed,
                |entity| {
                    !crate::storage::unified::SegmentManager::scan_entity_visible(snapshot, entity)
                        || visit(entity)
                },
            )
        },
    )?;
    Ok(outcome.unwrap_or(DocBitmapScanOutcome::FallbackToRowScan))
}

/// How a scan of a paged Document collection uses the bitmaps, decided before
/// it visits any row.
enum DocumentWalk {
    Learn {
        image: (u32, [u8; 32]),
        budget: usize,
    },
    Probe {
        index: Arc<DocBitmapIndex>,
        candidates: CandidatePlan,
    },
}

/// `None` when the rows are to be read without the bitmaps.
fn plan_document_walk(
    cache: &DocBitmapCache,
    collection: &str,
    view: &PinnedBackingView<'_>,
    query: &DocBitmapQuery,
    allow_learn: bool,
    global_budget: usize,
) -> Option<DocumentWalk> {
    if !doc_bitmap_cache_enabled() {
        return None;
    }
    let total_entities = view.total_entities();
    if total_entities < MIN_DOC_BITMAP_ROWS {
        return None;
    }
    let source = view.source();
    let image = source.sealed_primary_image()?;
    let backing_revision = view.backing_revision();

    match cache.decide_action(
        collection,
        source,
        backing_revision,
        total_entities,
        query,
        allow_learn,
        global_budget,
    ) {
        AdmissionDecision::SkipToRowScan => None,
        AdmissionDecision::Learn { budget } => Some(DocumentWalk::Learn { image, budget }),
        AdmissionDecision::Probe { index, covered } => {
            let candidates = index.compute_candidates(query, None);
            cache.note_probe_outcome(
                collection,
                backing_revision,
                query,
                covered,
                candidates.eligible,
            );
            // Dense-scan / hollow-ring guard: fall back gracefully to stock
            // sequential scan when >= 75% of physical base rows survive.
            // A numeric probe with at least half the rows unresolved pays for
            // full record decoding just to recheck them. Let the caller try
            // its guarded borrowed scan before visiting any rows.
            if candidates.eligible.saturating_mul(4) >= (total_entities as usize).saturating_mul(3)
                || candidates.unknown.saturating_mul(2) >= total_entities as usize
            {
                DOC_BITMAP_DENSE_FALLBACKS_TOTAL.fetch_add(1, Ordering::Relaxed);
                if query.geo_count() > 0 && geo_envelope_enabled() {
                    record_hollow_fallback();
                }
                return None;
            }
            Some(DocumentWalk::Probe { index, candidates })
        }
    }
}

/// Merges the rows in memory in strict ascending `EntityId` order. Every
/// surviving candidate (and every resident overlay row) is handed to `visit`,
/// which MUST still enforce MVCC visibility, RLS/policy, TTL, and authoritative
/// filter evaluation.
#[allow(clippy::too_many_arguments)]
fn walk_document_backing(
    cache: &DocBitmapCache,
    collection: &str,
    view: &PinnedBackingView<'_>,
    planned: DocumentWalk,
    query: &DocBitmapQuery,
    limit_bytes: usize,
    global_budget: usize,
    observed: Option<&mut CountScan>,
    visit: impl FnMut(&UnifiedEntity) -> bool,
) -> Result<DocBitmapScanOutcome, StoreError> {
    let effective_limit = limit_bytes.min(view.read_bytes_max());
    match planned {
        DocumentWalk::Learn { image, budget } => {
            let learned = execute_learn_scan(
                view,
                image,
                view.backing_revision(),
                view.total_entities(),
                query,
                effective_limit,
                budget,
                observed,
                visit,
            )?;
            // A save can install a newer base while the walk runs. Bitmaps of
            // the older one would only push out those of the newer.
            if let Some(index) = learned.filter(|_| view.is_installed()) {
                cache.publish_learned(collection, index, global_budget);
            }
        }
        DocumentWalk::Probe { index, candidates } => {
            let (pages_skipped, rows_skipped) =
                execute_probe_scan(view, &index, &candidates, effective_limit, observed, visit)?;
            record_query_hit(pages_skipped, rows_skipped);
            if geo_envelope_enabled() {
                if query.geo_count() > 0 {
                    record_envelope_probe(pages_skipped, rows_skipped);
                }
                if query.h3_count() > 0 {
                    record_h3_reuse(pages_skipped);
                }
            }
        }
    }
    Ok(DocBitmapScanOutcome::Handled)
}

#[allow(clippy::too_many_arguments)]
fn execute_learn_scan(
    view: &PinnedBackingView<'_>,
    image: (u32, [u8; 32]),
    backing_revision: u64,
    total_entities: u64,
    query: &DocBitmapQuery,
    limit_bytes: usize,
    budget: usize,
    mut observed: Option<&mut CountScan>,
    mut visit: impl FnMut(&UnifiedEntity) -> bool,
) -> Result<Option<DocBitmapIndex>, StoreError> {
    let source = view.source();
    let mut index = DocBitmapIndex::new(source, image, backing_revision, total_entities, query);
    let resident_ids = view.resident_identities();
    let mut resident_iter = resident_ids.into_iter().peekable();
    let mut cursor = source.cursor()?;

    let mut coverage = (index.level == 3).then_some(CountCoverage {
        writer_range: None,
        read_limit: limit_bytes,
    });
    let mut seen_base: u64 = 0;
    let mut current_leaf_page = 0u32;
    let mut current_leaf_total = 0usize;
    let mut current_leaf_left = 0usize;
    let mut learn_valid = true;
    let mut stopped_early = false;

    while let Some(base_id) = cursor.peek_id()? {
        // Interleave any resident overlay rows strictly preceding `base_id`.
        while let Some(&res_id) = resident_iter.peek() {
            if res_id >= base_id {
                break;
            }
            resident_iter.next();
            if let Some(keep) = view.visit_resident(res_id, limit_bytes, |entity| {
                if let Some(ref mut counters) = observed {
                    counters.resident += 1;
                }
                visit(entity)
            })? {
                if !keep {
                    stopped_early = true;
                    break;
                }
            }
        }
        if stopped_early {
            break;
        }

        // Capture trusted leaf boundary BEFORE advancing cursor.
        if learn_valid {
            match cursor.immutable_leaf_position()? {
                Some((leaf_page, cells, slot_idx)) if cells > 0 => {
                    if current_leaf_left == 0 {
                        if leaf_page == current_leaf_page || slot_idx != 0 {
                            learn_valid = false;
                        } else {
                            current_leaf_page = leaf_page;
                            current_leaf_total = cells;
                            current_leaf_left = cells;
                            index.add_leaf(base_id.raw(), cells, budget);
                        }
                    } else if leaf_page != current_leaf_page
                        || slot_idx != current_leaf_total - current_leaf_left
                    {
                        learn_valid = false;
                    }
                }
                _ => {
                    learn_valid = false;
                }
            }
        }

        let record = cursor
            .next_record(limit_bytes)?
            .expect("invariant: peeked base row exists");
        let entity = view.decode_base_record(&record, limit_bytes)?;
        if let Some(ref mut counters) = observed {
            counters.decoded += 1;
        }

        if let Some(proof) = &mut coverage {
            if entity.branch_version().is_some()
                || !crate::storage::unified::SegmentManager::scan_entity_visible(None, &entity)
            {
                coverage = None;
            } else if entity.xmin != 0 {
                let (lo, hi) = proof.writer_range.get_or_insert((entity.xmin, entity.xmin));
                *lo = (*lo).min(entity.xmin);
                *hi = (*hi).max(entity.xmin);
            }
        }
        if learn_valid {
            let slot_in_leaf = current_leaf_total - current_leaf_left;
            if let Some((row_bloom, fields)) = extract_rdoc_row_fields(&entity, query) {
                index.record_row(slot_in_leaf, row_bloom, &fields);
                current_leaf_left -= 1;
            } else {
                learn_valid = false;
            }
        }
        seen_base += 1;

        // Handle shadowing: if resident overlay replaces `base_id`, emit the
        // resident row instead of the shadowed base row (still learned the
        // physical base row above!).
        if resident_iter.peek() == Some(&base_id) {
            resident_iter.next();
            if let Some(keep) = view.visit_resident(base_id, limit_bytes, |res_entity| {
                if let Some(ref mut counters) = observed {
                    counters.resident += 1;
                }
                visit(res_entity)
            })? {
                if !keep {
                    stopped_early = true;
                    break;
                }
            }
        } else if !view.is_removed(base_id) && !visit(&entity) {
            stopped_early = true;
            break;
        }
    }

    if !stopped_early {
        for res_id in resident_iter {
            if let Some(keep) = view.visit_resident(res_id, limit_bytes, |entity| {
                if let Some(ref mut counters) = observed {
                    counters.resident += 1;
                }
                visit(entity)
            })? {
                if !keep {
                    stopped_early = true;
                    break;
                }
            }
        }
    }

    // Completeness + immutability proof before publishing.
    let complete = !stopped_early
        && learn_valid
        && current_leaf_left == 0
        && seen_base == total_entities
        && source.sealed_primary_image() == Some(image)
        && index.level() > 0;

    if complete {
        index.count_coverage = coverage;
        index.finish_build();
        Ok(Some(index))
    } else {
        Ok(None)
    }
}

fn execute_probe_scan(
    view: &PinnedBackingView<'_>,
    index: &DocBitmapIndex,
    candidates: &CandidatePlan,
    limit_bytes: usize,
    mut observed: Option<&mut CountScan>,
    mut visit: impl FnMut(&UnifiedEntity) -> bool,
) -> Result<(u64, u64), StoreError> {
    let source = view.source();
    let resident_ids = view.resident_identities();
    let mut resident_iter = resident_ids.into_iter().peekable();
    let mut pages_skipped = 0u64;
    let mut rows_skipped = 0u64;
    let mut stopped = false;

    if candidates.eligible == 0 {
        // Zero base candidates survived: skip 100% of base leaves (0 B-tree
        // reads, 0 V14 decodes) and visit only resident overlay rows.
        pages_skipped = index.pages.len() as u64;
        rows_skipped = index.total_entities;
        for res_id in resident_iter {
            if let Some(keep) = view.visit_resident(res_id, limit_bytes, |entity| {
                if let Some(ref mut counters) = observed {
                    counters.resident += 1;
                }
                visit(entity)
            })? {
                if !keep {
                    break;
                }
            }
        }
        return Ok((pages_skipped, rows_skipped));
    }

    let mut cursor: Option<Box<dyn CollectionCursor + '_>> = None;
    let mut last_visited_leaf: Option<usize> = None;

    'leaves: for (leaf_idx, leaf) in index.pages.iter().enumerate() {
        let (word_start, count) = candidates.leaves[leaf_idx];
        if count == 0 {
            pages_skipped += 1;
            rows_skipped += leaf.slots as u64;
            continue;
        }

        // Emit any resident overlay rows preceding this leaf's first key.
        let leaf_first_id = EntityId::new(leaf.first);
        while let Some(&res_id) = resident_iter.peek() {
            if res_id >= leaf_first_id {
                break;
            }
            resident_iter.next();
            if let Some(keep) = view.visit_resident(res_id, limit_bytes, |entity| {
                if let Some(ref mut counters) = observed {
                    counters.resident += 1;
                }
                visit(entity)
            })? {
                if !keep {
                    stopped = true;
                    break 'leaves;
                }
            }
        }

        // Position cursor at `leaf_idx`: walk short gaps (<= 3 leaves) with
        // `skip_record`, and seek over longer gaps with `cursor_from_id`.
        let gap = last_visited_leaf.map_or(usize::MAX, |prev| leaf_idx - prev - 1);
        if leaf_idx == 0 {
            cursor = Some(source.cursor()?);
        } else if gap > SHORT_EMPTY_LEAF_GAP {
            cursor = Some(source.cursor_from_id(leaf.first).ok_or_else(|| {
                StoreError::StorageIntegrity(StorageIntegrityError::new(
                    "doc-bitmap-cache",
                    leaf.first.to_string(),
                    None,
                    "failed to seek immutable base leaf boundary",
                ))
            })?);
        } else if gap > 0 {
            let c = cursor.as_mut().expect("cursor initialized on earlier leaf");
            for skipped_leaf in &index.pages[leaf_idx - gap..leaf_idx] {
                for _ in 0..skipped_leaf.slots {
                    if !c.skip_record()? {
                        return Err(StoreError::StorageIntegrity(StorageIntegrityError::new(
                            "doc-bitmap-cache",
                            skipped_leaf.first.to_string(),
                            None,
                            "short leaf gap encountered while skipping empty leaves",
                        )));
                    }
                }
            }
        }

        let c = cursor
            .as_mut()
            .expect("cursor positioned on candidate leaf");
        if c.peek_id()? != Some(leaf_first_id) {
            return Err(StoreError::StorageIntegrity(StorageIntegrityError::new(
                "doc-bitmap-cache",
                leaf.first.to_string(),
                None,
                "unexpected leaf boundary key during bitmap probe",
            )));
        }

        for slot in 0..leaf.slots {
            let bit_set = (candidates.words[word_start + slot / 64] & (1u64 << (slot % 64))) != 0;
            if !bit_set {
                if !c.skip_record()? {
                    return Err(StoreError::StorageIntegrity(StorageIntegrityError::new(
                        "doc-bitmap-cache",
                        leaf.first.to_string(),
                        None,
                        "truncated leaf while skipping rejected bitmap slot",
                    )));
                }
                rows_skipped += 1;
                continue;
            }

            let base_id = c.peek_id()?.ok_or_else(|| {
                StoreError::StorageIntegrity(StorageIntegrityError::new(
                    "doc-bitmap-cache",
                    leaf.first.to_string(),
                    None,
                    "truncated leaf before candidate bitmap slot",
                ))
            })?;

            // Emit any resident overlay rows strictly preceding `base_id`
            // (including inserts/updates on skipped slots or skipped leaves!).
            while let Some(&res_id) = resident_iter.peek() {
                if res_id >= base_id {
                    break;
                }
                resident_iter.next();
                if let Some(keep) = view.visit_resident(res_id, limit_bytes, |entity| {
                    if let Some(ref mut counters) = observed {
                        counters.resident += 1;
                    }
                    visit(entity)
                })? {
                    if !keep {
                        stopped = true;
                        break 'leaves;
                    }
                }
            }

            // Shadowed by resident overlay or physically removed?
            if resident_iter.peek() == Some(&base_id) {
                resident_iter.next();
                c.skip_record()?;
                if let Some(keep) = view.visit_resident(base_id, limit_bytes, |entity| {
                    if let Some(ref mut counters) = observed {
                        counters.resident += 1;
                    }
                    visit(entity)
                })? {
                    if !keep {
                        stopped = true;
                        break 'leaves;
                    }
                }
                continue;
            }
            if view.is_removed(base_id) {
                c.skip_record()?;
                continue;
            }

            let record = c.next_record(limit_bytes)?.ok_or_else(|| {
                StoreError::StorageIntegrity(StorageIntegrityError::new(
                    "doc-bitmap-cache",
                    base_id.raw().to_string(),
                    None,
                    "missing candidate base record after peek",
                ))
            })?;
            let entity = view.decode_base_record(&record, limit_bytes)?;
            if let Some(ref mut counters) = observed {
                counters.decoded += 1;
            }
            if !visit(&entity) {
                stopped = true;
                break 'leaves;
            }
        }
        last_visited_leaf = Some(leaf_idx);
    }

    if !stopped {
        for res_id in resident_iter {
            if let Some(keep) = view.visit_resident(res_id, limit_bytes, |entity| {
                if let Some(ref mut counters) = observed {
                    counters.resident += 1;
                }
                visit(entity)
            })? {
                if !keep {
                    break;
                }
            }
        }
    }

    Ok((pages_skipped, rows_skipped))
}

/// Standalone FrozenOverlay learn + probe helper operating directly over an
/// immutable `CollectionRead` + `FrozenOverlay`, matching `bitmap-lab` for
/// direct differential & corruption verification.
#[cfg(test)]
pub(crate) fn learn_from_frozen_source(
    source: &Arc<dyn CollectionRead + Send + Sync>,
    overlay: &FrozenOverlay,
    format_version: u32,
    limit_bytes: usize,
    total_entities: u64,
    query: &DocBitmapQuery,
    budget: usize,
) -> Result<DocBitmapIndex, StoreError> {
    let image = source.sealed_primary_image().ok_or_else(|| {
        StoreError::StorageIntegrity(StorageIntegrityError::new(
            "doc-bitmap-cache",
            "source",
            None,
            "unsealed source cannot build document bitmap index",
        ))
    })?;
    let mut index = DocBitmapIndex::new(source, image, 1, total_entities, query);
    let mut cursor = source.cursor()?;
    let mut seen = 0u64;
    let mut leaf_page = 0u32;
    let mut leaf_total = 0usize;
    let mut leaf_left = 0usize;
    let _ = overlay;
    while let Some(id) = cursor.peek_id()? {
        let Some((page, cells, slot)) = cursor.immutable_leaf_position()? else {
            return Err(StoreError::StorageIntegrity(StorageIntegrityError::new(
                "doc-bitmap-cache",
                id.raw().to_string(),
                None,
                "cursor did not expose trusted leaf boundary",
            )));
        };
        if leaf_left == 0 {
            if page == leaf_page || cells == 0 || slot != 0 {
                return Err(StoreError::StorageIntegrity(StorageIntegrityError::new(
                    "doc-bitmap-cache",
                    id.raw().to_string(),
                    None,
                    "invalid leaf boundary during learn",
                )));
            }
            leaf_page = page;
            leaf_total = cells;
            leaf_left = cells;
            index.add_leaf(id.raw(), cells, budget);
        } else if page != leaf_page || slot != leaf_total - leaf_left {
            return Err(StoreError::StorageIntegrity(StorageIntegrityError::new(
                "doc-bitmap-cache",
                id.raw().to_string(),
                None,
                "unexpected leaf transition during learn",
            )));
        }
        let rec = cursor.next_record(limit_bytes)?.unwrap();
        let (entity, _) = rec.decode_with_budget(format_version, limit_bytes)?;
        let (bloom, fields) = extract_rdoc_row_fields(&entity, query).ok_or_else(|| {
            StoreError::StorageIntegrity(StorageIntegrityError::new(
                "doc-bitmap-cache",
                id.raw().to_string(),
                None,
                "non-RDOC row encountered during frozen learn",
            ))
        })?;
        index.record_row(leaf_total - leaf_left, bloom, &fields);
        leaf_left -= 1;
        seen += 1;
    }
    if leaf_left != 0 || seen != total_entities || source.sealed_primary_image() != Some(image) {
        return Err(StoreError::StorageIntegrity(StorageIntegrityError::new(
            "doc-bitmap-cache",
            "source",
            None,
            "incomplete or mutated source during learn",
        )));
    }
    index.finish_build();
    Ok(index)
}

#[cfg(test)]
pub(crate) fn probe_frozen_source(
    source: &Arc<dyn CollectionRead + Send + Sync>,
    overlay: &FrozenOverlay,
    index: &DocBitmapIndex,
    format_version: u32,
    limit_bytes: usize,
    query: &DocBitmapQuery,
    max_level: Option<u8>,
    mut visit: impl FnMut(&UnifiedEntity),
) -> Result<(usize, usize, u8), StoreError> {
    let candidates = index.compute_candidates(query, max_level);
    let mut overlay_iter = overlay.iter().peekable();
    let mut decoded = 0usize;

    fn drain_overlay_before<'a>(
        overlay_iter: &mut std::iter::Peekable<
            std::collections::btree_map::Iter<'a, EntityId, Option<Arc<[u8]>>>,
        >,
        limit_id: Option<EntityId>,
        format_version: u32,
        limit_bytes: usize,
        decoded: &mut usize,
        visit: &mut impl FnMut(&UnifiedEntity),
    ) -> Result<(), StoreError> {
        while overlay_iter
            .peek()
            .is_some_and(|(&ov_id, _)| limit_id.is_none_or(|bound| ov_id < bound))
        {
            let (&ov_id, ov_val) = overlay_iter.next().unwrap();
            if let Some(bytes) = ov_val {
                let rec = reddb_engine::storage::collection_read::EncodedRecord {
                    id: ov_id,
                    bytes: bytes.to_vec(),
                };
                let (entity, _) = rec.decode_with_budget(format_version, limit_bytes)?;
                *decoded += 1;
                visit(&entity);
            }
        }
        Ok(())
    }

    let mut cursor: Option<Box<dyn CollectionCursor + '_>> = None;
    let mut last_leaf: Option<usize> = None;
    for (k, leaf) in index.pages.iter().enumerate() {
        let (start, count) = candidates.leaves[k];
        if count == 0 {
            continue;
        }
        drain_overlay_before(
            &mut overlay_iter,
            Some(EntityId::new(leaf.first)),
            format_version,
            limit_bytes,
            &mut decoded,
            &mut visit,
        )?;
        let gap = last_leaf.map_or(usize::MAX, |p| k - p - 1);
        if k == 0 {
            cursor = Some(source.cursor()?);
        } else if gap > SHORT_EMPTY_LEAF_GAP {
            cursor = Some(source.cursor_from_id(leaf.first).ok_or_else(|| {
                StoreError::StorageIntegrity(StorageIntegrityError::new(
                    "doc-bitmap-cache",
                    leaf.first.to_string(),
                    None,
                    "seek failed",
                ))
            })?);
        } else if gap > 0 {
            let c = cursor.as_mut().unwrap();
            for skipped in &index.pages[k - gap..k] {
                for _ in 0..skipped.slots {
                    c.skip_record()?;
                }
            }
        }
        let c = cursor.as_mut().unwrap();
        if c.peek_id()?.map(|id| id.raw()) != Some(leaf.first) {
            return Err(StoreError::StorageIntegrity(StorageIntegrityError::new(
                "doc-bitmap-cache",
                leaf.first.to_string(),
                None,
                "unexpected leaf boundary key",
            )));
        }
        for slot in 0..leaf.slots {
            if (candidates.words[start + slot / 64] & (1u64 << (slot % 64))) == 0 {
                c.skip_record()?;
            } else {
                let base_id = c.peek_id()?.unwrap();
                drain_overlay_before(
                    &mut overlay_iter,
                    Some(base_id),
                    format_version,
                    limit_bytes,
                    &mut decoded,
                    &mut visit,
                )?;
                if overlay_iter.peek().is_some_and(|(&id, _)| id == base_id) {
                    let (_, ov_val) = overlay_iter.next().unwrap();
                    c.skip_record()?;
                    if let Some(bytes) = ov_val {
                        let rec = reddb_engine::storage::collection_read::EncodedRecord {
                            id: base_id,
                            bytes: bytes.to_vec(),
                        };
                        let (entity, _) = rec.decode_with_budget(format_version, limit_bytes)?;
                        decoded += 1;
                        visit(&entity);
                    }
                } else {
                    let rec = c.next_record(limit_bytes)?.unwrap();
                    let (entity, _) = rec.decode_with_budget(format_version, limit_bytes)?;
                    decoded += 1;
                    visit(&entity);
                }
            }
        }
        last_leaf = Some(k);
    }
    drain_overlay_before(
        &mut overlay_iter,
        None,
        format_version,
        limit_bytes,
        &mut decoded,
        &mut visit,
    )?;
    Ok((decoded, candidates.empty_leaves, candidates.level))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::RedDBOptions;
    use crate::runtime::RedDBRuntime;
    use crate::storage::memory_pools::MemoryPool;
    use reddb_engine::storage::btree::BTree;
    use reddb_engine::storage::collection_read::{MergedCollection, PagedCollection};
    use reddb_engine::storage::entity::RowData;
    use reddb_engine::storage::metadata_codec::serialize_paged_entity_record;
    use reddb_engine::storage::page::{Page, PageType};
    use reddb_engine::storage::page_store::PageStore;
    use reddb_engine::storage::pager::PagerError;
    use reddb_rql::ast::CompareOp;
    use std::collections::BTreeMap;

    const TEST_VERSION: u32 = 14;
    const TEST_LIMIT: usize = 4 << 20;

    fn col(name: &str) -> FieldRef {
        FieldRef::TableColumn {
            table: String::new(),
            column: name.to_string(),
        }
    }

    /// Minimal in-memory `PageStore` for deterministic frozen B-tree & leaf
    /// corruption tests.
    struct MemPageStore {
        pages: parking_lot::RwLock<BTreeMap<u32, Page>>,
        next_id: AtomicU64,
        reads: AtomicU64,
    }

    impl MemPageStore {
        fn new() -> Self {
            Self {
                pages: parking_lot::RwLock::new(BTreeMap::new()),
                next_id: AtomicU64::new(1),
                reads: AtomicU64::new(0),
            }
        }

        fn reset_reads(&self) {
            self.reads.store(0, Ordering::Relaxed);
        }

        fn read_count(&self) -> u64 {
            self.reads.load(Ordering::Relaxed)
        }

        fn corrupt_first_leaf(&self) -> u32 {
            let mut guard = self.pages.write();
            let (&page_id, page) = guard
                .iter_mut()
                .find(|(_, p)| p.page_type().ok() == Some(PageType::BTreeLeaf))
                .expect("at least one leaf page");
            let content = page.content_mut();
            content[16] ^= 0xFF;
            page_id
        }
    }

    impl PageStore for MemPageStore {
        fn allocate_page(&self, page_type: PageType) -> Result<Page, PagerError> {
            let id = self.next_id.fetch_add(1, Ordering::Relaxed) as u32;
            let page = Page::new(page_type, id);
            self.pages.write().insert(id, page.clone());
            Ok(page)
        }

        fn read_page(&self, page_id: u32) -> Result<Page, PagerError> {
            self.reads.fetch_add(1, Ordering::Relaxed);
            self.pages
                .read()
                .get(&page_id)
                .cloned()
                .ok_or(PagerError::PageNotFound(page_id))
        }

        fn write_page(&self, page_id: u32, mut page: Page) -> Result<(), PagerError> {
            page.update_checksum();
            self.pages.write().insert(page_id, page);
            Ok(())
        }

        fn free_page(&self, _page_id: u32) -> Result<(), PagerError> {
            // Defer reclamation so sealed proof paths remain readable.
            Ok(())
        }

        fn page_count(&self) -> Result<u32, PagerError> {
            Ok(self.pages.read().len() as u32)
        }

        fn enable_deferred_reclamation(&self) -> Result<(), PagerError> {
            Ok(())
        }
    }

    fn encode_rdoc_record(id: u64, pairs: &[(&str, Value)]) -> Vec<u8> {
        let mut body = Vec::new();
        let refs: Vec<(&str, &Value)> = pairs.iter().map(|(k, v)| (*k, v)).collect();
        reddb_types::document_body_codec::encode(&refs, &mut body).expect("encode RDOC");
        let mut named = HashMap::new();
        named.insert("body".to_string(), Value::Json(body));
        let mut row = RowData::new(Vec::new());
        row.named = Some(Box::new(named));
        let entity = UnifiedEntity::new(
            EntityId::new(id),
            EntityKind::TableRow {
                table: Arc::from("docs"),
                row_id: id,
            },
            EntityData::Row(row),
        );
        serialize_paged_entity_record(&entity, None, TEST_VERSION)
    }

    fn build_sealed_paged_docs(
        docs: &[(u64, Vec<(&str, Value)>)],
    ) -> (Arc<MemPageStore>, Arc<dyn CollectionRead + Send + Sync>) {
        let store = Arc::new(MemPageStore::new());
        let tree = BTree::new_verified(Arc::clone(&store)).expect("verified btree");
        for (id, fields) in docs {
            let bytes = encode_rdoc_record(*id, fields);
            tree.insert(&id.to_be_bytes(), &bytes).expect("insert");
        }
        let (root_id, proof) = tree
            .seal_page_proofs()
            .expect("seal proofs")
            .expect("non-empty proof root");
        let verified =
            BTree::with_verified_root(Arc::clone(&store), root_id, proof).expect("verified btree");
        let source: Arc<dyn CollectionRead + Send + Sync> =
            Arc::new(PagedCollection::new(Arc::new(verified)));
        (store, source)
    }

    fn eval_filter_oracle(entity: &UnifiedEntity, filter: &Filter) -> bool {
        crate::runtime::query_exec::evaluate_entity_filter_result_with_db(
            None, entity, filter, "docs", "docs",
        )
        .expect("oracle filter eval")
    }

    fn scan_oracle_ids(
        source: &Arc<dyn CollectionRead + Send + Sync>,
        overlay: &Arc<FrozenOverlay>,
        filter: &Filter,
    ) -> Vec<u64> {
        let merged = MergedCollection::new(source.as_ref(), Arc::clone(overlay));
        let mut cursor = merged.cursor().expect("merged cursor");
        let mut ids = Vec::new();
        while let Some(rec) = cursor.next_record(TEST_LIMIT).expect("next") {
            let (entity, _) = rec
                .decode_with_budget(TEST_VERSION, TEST_LIMIT)
                .expect("decode");
            if eval_filter_oracle(&entity, filter) {
                ids.push(entity.id.raw());
            }
        }
        ids
    }

    #[test]
    fn b147g_duplicate_score_cannot_prove_a_count() {
        let docs = vec![(
            1,
            vec![("score", Value::Integer(300)), ("score", Value::Integer(1))],
        )];
        let (_store, source) = build_sealed_paged_docs(&docs);
        let filter = Filter::Compare {
            field: col("score"),
            op: CompareOp::Ge,
            value: Value::Integer(10),
        };
        let query = DocBitmapQuery::compile(&filter, "docs", "docs").unwrap();
        assert!(learn_from_frozen_source(
            &source,
            &FrozenOverlay::new(),
            TEST_VERSION,
            TEST_LIMIT,
            1,
            &query,
            64 * 1024
        )
        .is_err());
    }

    #[test]
    fn b147a_wide_tag_preserves_mixed_type_and_negated_oracles() {
        assert_eq!(size_of::<NumericPlanes>(), 9 * size_of::<u64>());
        let values = [
            Value::Integer(0),
            Value::Integer(128),
            Value::Integer(255),
            Value::Integer(256),
            Value::BigInt(i64::MAX),
            Value::UnsignedInteger(256),
            Value::UnsignedInteger(u64::MAX),
            Value::Integer(-1),
            Value::Float(7.5),
            Value::text("2"),
            Value::Boolean(true),
            Value::Null,
        ];
        let docs = (0..131u64)
            .map(|i| {
                let mut fields = vec![("rid", Value::Integer(i as i64))];
                if let Some(score) = values.get(i as usize % (values.len() + 1)) {
                    fields.push(("score", score.clone()));
                }
                (i + 1, fields)
            })
            .collect::<Vec<_>>();
        let (_store, source) = build_sealed_paged_docs(&docs);
        let overlay = Arc::new(FrozenOverlay::new());
        let less = |bound| Filter::Compare {
            field: col("score"),
            op: CompareOp::Lt,
            value: Value::Integer(bound),
        };
        let seed = DocBitmapQuery::compile(&less(10), "docs", "docs").expect("query");
        let index = learn_from_frozen_source(
            &source,
            &overlay,
            TEST_VERSION,
            TEST_LIMIT,
            docs.len() as u64,
            &seed,
            64 * 1024,
        )
        .expect("learn numeric planes");
        assert_eq!(index.level(), 3);
        for bound in [i64::MIN, -1, 0, 10, 128, 255, 256, 257, i64::MAX] {
            let ge = Filter::Compare {
                field: col("score"),
                op: CompareOp::Ge,
                value: Value::Integer(bound),
            };
            for filter in [
                ge.clone(),
                Filter::Not(Box::new(ge)),
                less(bound),
                Filter::Not(Box::new(less(bound))),
                Filter::Or(
                    Box::new(less(bound)),
                    Box::new(Filter::IsNull(col("score"))),
                ),
            ] {
                let query = DocBitmapQuery::compile(&filter, "docs", "docs").expect("compile");
                let mut actual = Vec::new();
                probe_frozen_source(
                    &source,
                    &overlay,
                    &index,
                    TEST_VERSION,
                    TEST_LIMIT,
                    &query,
                    None,
                    |entity| {
                        if eval_filter_oracle(entity, &filter) {
                            actual.push(entity.id.raw());
                        }
                    },
                )
                .expect("probe");
                assert_eq!(
                    actual,
                    scan_oracle_ids(&source, &overlay, &filter),
                    "{filter:?}"
                );
            }
        }
    }

    #[test]
    fn exhaustive_two_word_numeric_planes_and_partial_live_tails() {
        for start in [0i64, 64, 128, 192] {
            let mut planes = NumericPlanes::default();
            for i in 0..64 {
                planes.add(&Value::Integer(start + i as i64), 1u64 << i);
            }
            for op in [
                CompareOp::Lt,
                CompareOp::Le,
                CompareOp::Gt,
                CompareOp::Ge,
                CompareOp::Eq,
                CompareOp::Ne,
            ] {
                for bound in [-1i64, 0, 1, 63, 64, 127, 128, 191, 255, 256] {
                    let filter = Filter::Compare {
                        field: col("x"),
                        op,
                        value: Value::Integer(bound),
                    };
                    let query = DocBitmapQuery::compile(&filter, "docs", "docs").unwrap();
                    for live_slots in [1usize, 7, 31, 63, 64] {
                        let live = live_word_mask(live_slots);
                        let exact = [FieldBits {
                            present: live,
                            nonnull: live,
                        }];
                        let mut field_slots = [0usize; MAX_BITMAP_FIELDS];
                        field_slots[0] = 0;
                        let mut plane_slots = [None; MAX_BITMAP_FIELDS];
                        plane_slots[0] = Some(0);
                        let ctx = WordEvalCtx {
                            live,
                            union: u64::MAX,
                            query: &query,
                            exact_word: Some(&exact),
                            plane_word: Some(std::slice::from_ref(&planes)),
                            geo_leaf: None,
                            h3_leaf: None,
                            field_slots,
                            plane_slots,
                            geo_slots: [None; MAX_BITMAP_FIELDS],
                            h3_slots: [None; MAX_BITMAP_FIELDS],
                        };
                        let m = query.expr.eval_mask(&ctx);
                        let truth = (0..live_slots).fold(0u64, |acc, i| {
                            let v = start + i as i64;
                            let hit = match op {
                                CompareOp::Lt => v < bound,
                                CompareOp::Le => v <= bound,
                                CompareOp::Gt => v > bound,
                                CompareOp::Ge => v >= bound,
                                CompareOp::Eq => v == bound,
                                CompareOp::Ne => v != bound,
                            };
                            if hit {
                                acc | (1u64 << i)
                            } else {
                                acc
                            }
                        });
                        assert_eq!(
                            (m.yes, m.no),
                            (truth, live ^ truth),
                            "mismatch op={op:?} start={start} bound={bound} live={live_slots}"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn frozen_rdoc_collision_disjoint_null_exceptions_overlay_and_corruption() {
        assert_eq!(field_name_bloom("coupon"), field_name_bloom("xpx"));

        // 1. Bloom collision (`xpx` vs `coupon`) + disjoint fields + wide/untyped numeric exceptions.
        let mut docs: Vec<(u64, Vec<(&str, Value)>)> = Vec::new();
        for i in 0..320u64 {
            let id = (i + 1) * 3;
            let mut fields = vec![("xpx", Value::Integer(i as i64))];
            if i < 256 {
                fields.push(("score", Value::Integer(i as i64)));
            } else if i == 256 {
                fields.push(("score", Value::Integer(-5)));
            } else if i == 257 {
                fields.push(("score", Value::Integer(i64::MAX)));
            } else if i == 258 {
                fields.push(("score", Value::Float(7.5)));
            } else if i == 259 {
                fields.push(("score", Value::Null));
            } else if i == 260 {
                fields.push(("score", Value::text("2")));
            }
            if i % 2 == 0 {
                fields.push(("left_only", Value::Boolean(true)));
            } else {
                fields.push(("right_only", Value::Boolean(true)));
            }
            docs.push((id, fields));
        }

        let (store, source) = build_sealed_paged_docs(&docs);
        let empty_overlay = Arc::new(FrozenOverlay::new());

        // Collision query: Page-OR sees `xpx` bloom bit and scans, ExactMask skips 100% (0 reads!).
        let f_coupon = Filter::IsNotNull(col("coupon"));
        let q_coupon = DocBitmapQuery::compile(&f_coupon, "docs", "docs").unwrap();
        let idx_coupon = learn_from_frozen_source(
            &source,
            &empty_overlay,
            TEST_VERSION,
            TEST_LIMIT,
            docs.len() as u64,
            &q_coupon,
            64 * 1024,
        )
        .expect("learn coupon");
        assert_eq!(idx_coupon.level(), 2);

        store.reset_reads();
        let mut mask_hits = Vec::new();
        let (decoded_mask, _, lvl) = probe_frozen_source(
            &source,
            &empty_overlay,
            &idx_coupon,
            TEST_VERSION,
            TEST_LIMIT,
            &q_coupon,
            Some(2),
            |e| {
                if eval_filter_oracle(e, &f_coupon) {
                    mask_hits.push(e.id.raw());
                }
            },
        )
        .expect("probe coupon mask");
        assert_eq!(lvl, 2);
        assert_eq!(decoded_mask, 0);
        assert_eq!(
            store.read_count(),
            0,
            "exact mask must read 0 pages on bloom collision"
        );
        assert!(mask_hits.is_empty());

        // Disjoint conjunction: `left_only IS NOT NULL AND right_only IS NOT NULL` -> 0 decodes!
        let f_disjoint = Filter::And(
            Box::new(Filter::IsNotNull(col("left_only"))),
            Box::new(Filter::IsNotNull(col("right_only"))),
        );
        let q_disjoint = DocBitmapQuery::compile(&f_disjoint, "docs", "docs").unwrap();
        let idx_disjoint = learn_from_frozen_source(
            &source,
            &empty_overlay,
            TEST_VERSION,
            TEST_LIMIT,
            docs.len() as u64,
            &q_disjoint,
            64 * 1024,
        )
        .expect("learn disjoint");
        store.reset_reads();
        let (decoded_disjoint, _, _) = probe_frozen_source(
            &source,
            &empty_overlay,
            &idx_disjoint,
            TEST_VERSION,
            TEST_LIMIT,
            &q_disjoint,
            None,
            |_| panic!("disjoint mask must yield zero candidates"),
        )
        .expect("probe disjoint");
        assert_eq!(decoded_disjoint, 0);
        assert_eq!(store.read_count(), 0);

        // Numeric bit-slice parity with wide/negative/float/null/missing exceptions + NOT + budget shedding!
        let f_score_seed = Filter::Compare {
            field: col("score"),
            op: CompareOp::Lt,
            value: Value::Integer(8),
        };
        let q_score_seed = DocBitmapQuery::compile(&f_score_seed, "docs", "docs").unwrap();
        for cap in [0usize, 128, 1024, 65_536] {
            let idx = learn_from_frozen_source(
                &source,
                &empty_overlay,
                TEST_VERSION,
                TEST_LIMIT,
                docs.len() as u64,
                &q_score_seed,
                cap,
            )
            .expect("learn score with budget");
            assert!(idx.payload_bytes() <= cap, "payload exceeded budget {cap}");
            if idx.level() == 0 {
                continue;
            }
            for test_filter in [
                Filter::Compare {
                    field: col("score"),
                    op: CompareOp::Lt,
                    value: Value::Integer(10),
                },
                Filter::Not(Box::new(Filter::Compare {
                    field: col("score"),
                    op: CompareOp::Lt,
                    value: Value::Integer(10),
                })),
                Filter::Between {
                    field: col("score"),
                    low: Value::Integer(5),
                    high: Value::Integer(12),
                },
                Filter::Compare {
                    field: col("score"),
                    op: CompareOp::Ne,
                    value: Value::Integer(7),
                },
                Filter::Compare {
                    field: col("score"),
                    op: CompareOp::Eq,
                    value: Value::Integer(i64::MAX),
                },
                Filter::IsNull(col("score")),
                Filter::IsNotNull(col("score")),
            ] {
                let q = DocBitmapQuery::compile(&test_filter, "docs", "docs").unwrap();
                let expected = scan_oracle_ids(&source, &empty_overlay, &test_filter);
                let mut actual = Vec::new();
                probe_frozen_source(
                    &source,
                    &empty_overlay,
                    &idx,
                    TEST_VERSION,
                    TEST_LIMIT,
                    &q,
                    None,
                    |e| {
                        if eval_filter_oracle(e, &test_filter) {
                            actual.push(e.id.raw());
                        }
                    },
                )
                .expect("probe score");
                assert_eq!(
                    actual, expected,
                    "parity failure cap={cap} filter={test_filter:?}"
                );
            }
        }

        // FrozenOverlay: delete matching row, shadow another to non-match, insert into skipped/negative page!
        let mut overlay = FrozenOverlay::new();
        overlay.insert(EntityId::new(3), None); // physical delete of score=0
        overlay.insert(
            EntityId::new(6),
            Some(Arc::from(encode_rdoc_record(
                6,
                &[("score", Value::Integer(99))],
            ))),
        );
        overlay.insert(
            EntityId::new(500),
            Some(Arc::from(encode_rdoc_record(
                500,
                &[("coupon", Value::Integer(1))],
            ))),
        );
        let overlay = Arc::new(overlay);

        // Coupon index saw 0 base matches, yet overlay inserted id=500 with coupon=1!
        let mut coupon_with_ov = Vec::new();
        probe_frozen_source(
            &source,
            &overlay,
            &idx_coupon,
            TEST_VERSION,
            TEST_LIMIT,
            &q_coupon,
            None,
            |e| {
                if eval_filter_oracle(e, &f_coupon) {
                    coupon_with_ov.push(e.id.raw());
                }
            },
        )
        .expect("probe coupon with overlay");
        assert_eq!(coupon_with_ov, vec![500]);
        assert_eq!(
            coupon_with_ov,
            scan_oracle_ids(&source, &overlay, &f_coupon)
        );

        // Score index with overlay deletions & updates matches MergedCollection oracle in exact ID order!
        let idx_score = learn_from_frozen_source(
            &source,
            &empty_overlay,
            TEST_VERSION,
            TEST_LIMIT,
            docs.len() as u64,
            &q_score_seed,
            65_536,
        )
        .unwrap();
        let mut score_with_ov = Vec::new();
        probe_frozen_source(
            &source,
            &overlay,
            &idx_score,
            TEST_VERSION,
            TEST_LIMIT,
            &q_score_seed,
            None,
            |e| {
                if eval_filter_oracle(e, &f_score_seed) {
                    score_with_ov.push(e.id.raw());
                }
            },
        )
        .expect("probe score with overlay");
        assert_eq!(
            score_with_ov,
            scan_oracle_ids(&source, &overlay, &f_score_seed)
        );

        // Corrupted touched leaf MUST fail integrity verification on BOTH probe and learn!
        store.corrupt_first_leaf();
        let probe_res = probe_frozen_source(
            &source,
            &empty_overlay,
            &idx_score,
            TEST_VERSION,
            TEST_LIMIT,
            &q_score_seed,
            None,
            |_| {},
        );
        assert!(
            probe_res.is_err(),
            "corrupted touched leaf must fail probe integrity verification"
        );
        let learn_res = learn_from_frozen_source(
            &source,
            &empty_overlay,
            TEST_VERSION,
            TEST_LIMIT,
            docs.len() as u64,
            &q_score_seed,
            65_536,
        );
        assert!(
            learn_res.is_err(),
            "corrupted leaf must fail learn integrity verification"
        );
    }

    #[test]
    fn live_sql_document_bitmap_admission_overlay_invalidation_pressure_and_rollback() {
        let _lock = doc_bitmap_override_lock();
        let dir = tempfile::tempdir().expect("doc bitmap dir");
        let path = dir.path().join("doc-bitmap.rdb");
        let opts = RedDBOptions::persistent(&path)
            .with_memory_budget(64 * 1024 * 1024)
            .with_bounded_disk_residency(true)
            .with_auto_checkpoint(0);

        const TOTAL_DOCS: i64 = 240;

        {
            let rt = RedDBRuntime::with_options(opts.clone()).expect("seed runtime");
            rt.execute_query("CREATE DOCUMENT orders")
                .expect("create document collection");
            for i in 0..TOTAL_DOCS {
                let score = match i {
                    236 => -5,
                    237 => 999,
                    _ => i % 200,
                };
                let body = if i < 12 {
                    format!(r#"{{"score":{score},"coupon":"SAVE10","region":"sp"}}"#)
                } else if i == 238 {
                    r#"{"score":null,"region":"rj"}"#.to_string()
                } else if i == 239 {
                    r#"{"region":"mg"}"#.to_string()
                } else {
                    format!(r#"{{"score":{score},"xpx":1,"region":"rj"}}"#)
                };
                rt.execute_query(&format!("INSERT INTO orders DOCUMENT VALUES ({body})"))
                    .expect("insert document");
            }
            rt.checkpoint().expect("checkpoint paged document base");
        }

        let rt = RedDBRuntime::with_options(opts).expect("reopen runtime");
        rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
            .expect("disable result cache");

        let count_query = |sql: &str| -> i64 {
            let res = rt.execute_query(sql).expect("count sql");
            match res.result.records[0].get("n") {
                Some(Value::Integer(n)) => *n,
                other => panic!("unexpected count result for `{sql}`: {other:?}"),
            }
        };

        // Ground truth for `score < 8`:
        // - i in 0..8 -> 8 rows (scores 0..7)
        // - i in 200..208 -> 8 rows (scores 0..7)
        // - i == 236 -> score = -5 (< 8!) -> 1 row
        // Total = 17 rows!
        let before = doc_bitmap_cache_stats_snapshot();
        assert_eq!(rt.db().doc_bitmap_cache().cached_level("orders"), None);

        // 1. Passive repeat admission gate: first query runs stock scan (0 learn overhead).
        assert_eq!(
            count_query("SELECT COUNT(*) AS n FROM orders WHERE score < 8"),
            17
        );
        assert_eq!(
            doc_bitmap_cache_stats_snapshot().learns_total,
            before.learns_total,
            "first one-off query must not pay learn cost"
        );

        // 2. Second query on the same stable generation admits single-pass Learn (Level 3 bit-slice).
        assert_eq!(
            count_query("SELECT COUNT(*) AS n FROM orders WHERE score < 8"),
            17
        );
        let after_learn = doc_bitmap_cache_stats_snapshot();
        assert!(
            after_learn.learns_total > before.learns_total,
            "repeated query must learn document bitmap index"
        );
        assert_eq!(rt.db().doc_bitmap_cache().cached_level("orders"), Some(3));
        let cached_bytes = rt.db().doc_bitmap_cache_bytes_in_use();
        assert!(cached_bytes > 0);
        rt.refresh_memory_accounting();
        assert!(
            rt.memory_accounting().used_bytes(MemoryPool::IndexMemory) >= cached_bytes,
            "document bitmap payload must be charged into MemoryPool::IndexMemory"
        );

        // 3. Reusing Level 3 bit-slice across a different threshold (`score < 5` -> 5 + 5 + 1 = 11)
        //    AND full SELECT projection skips base rows and increments live counters.
        let pre_hit = doc_bitmap_cache_stats_snapshot();
        assert_eq!(
            count_query("SELECT COUNT(*) AS n FROM orders WHERE score < 5"),
            11
        );
        let sel = rt
            .execute_query("SELECT score, region FROM orders WHERE score < 5")
            .expect("select score < 5");
        assert_eq!(sel.result.records.len(), 11);
        let post_hit = doc_bitmap_cache_stats_snapshot();
        assert!(post_hit.hits_total >= pre_hit.hits_total + 2);
        assert!(post_hit.rows_skipped_total > pre_hit.rows_skipped_total);

        // 4. Absent field (`zzz`) answered via Level 1 Page-OR with 0 base decodes,
        //    without displacing the cached `score` Level 3 index!
        let pre_absent = doc_bitmap_cache_stats_snapshot();
        assert_eq!(
            count_query("SELECT COUNT(*) AS n FROM orders WHERE zzz = 'absent'"),
            0
        );
        let post_absent = doc_bitmap_cache_stats_snapshot();
        assert!(post_absent.hits_total > pre_absent.hits_total);
        assert!(post_absent.pages_skipped_total > pre_absent.pages_skipped_total);
        assert_eq!(rt.db().doc_bitmap_cache().cached_level("orders"), Some(3));

        // 5. Dense query (`score >= 0` matches 237/240 >= 75%) falls back to row scan.
        let pre_dense = doc_bitmap_cache_stats_snapshot();
        assert_eq!(
            count_query("SELECT COUNT(*) AS n FROM orders WHERE score >= 0"),
            237
        );
        assert!(
            doc_bitmap_cache_stats_snapshot().dense_fallbacks_total
                > pre_dense.dense_fallbacks_total
        );

        // 6. Live overlay mutations after learning are always reflected cleanly.
        rt.execute_query(r#"INSERT INTO orders DOCUMENT VALUES ({"score":2,"region":"ba"})"#)
            .expect("insert live overlay match");
        assert_eq!(
            count_query("SELECT COUNT(*) AS n FROM orders WHERE score < 5"),
            12
        );
        assert_eq!(
            count_query("SELECT COUNT(*) AS n FROM orders WHERE zzz = 'absent'"),
            0
        );
        rt.execute_query(r#"INSERT INTO orders DOCUMENT VALUES ({"zzz":"absent"})"#)
            .expect("insert live overlay match for absent base field");
        assert_eq!(
            count_query("SELECT COUNT(*) AS n FROM orders WHERE zzz = 'absent'"),
            1
        );

        // 7. Graceful memory-pressure shedding: Level 3 -> Level 2 -> Level 1 -> Level 0!
        let bytes_l3 = rt.db().doc_bitmap_cache_bytes_in_use();
        let freed_q3 = rt.db().shed_doc_bitmap_cache_under_pressure(3);
        assert!(freed_q3 > 0);
        assert_eq!(rt.db().doc_bitmap_cache().cached_level("orders"), Some(2));
        assert!(rt.db().doc_bitmap_cache_bytes_in_use() < bytes_l3);
        assert_eq!(
            count_query("SELECT COUNT(*) AS n FROM orders WHERE score < 5"),
            12
        );

        let bytes_l2 = rt.db().doc_bitmap_cache_bytes_in_use();
        let freed_q2 = rt.db().shed_doc_bitmap_cache_under_pressure(2);
        assert!(freed_q2 > 0);
        assert_eq!(rt.db().doc_bitmap_cache().cached_level("orders"), Some(1));
        assert!(rt.db().doc_bitmap_cache_bytes_in_use() < bytes_l2);
        assert_eq!(
            count_query("SELECT COUNT(*) AS n FROM orders WHERE score < 5"),
            12
        );

        let freed_q1 = rt.db().shed_doc_bitmap_cache_under_pressure(1);
        assert!(freed_q1 > 0);
        assert_eq!(rt.db().doc_bitmap_cache().cached_level("orders"), None);
        assert_eq!(rt.db().doc_bitmap_cache_bytes_in_use(), 0);
        assert_eq!(
            count_query("SELECT COUNT(*) AS n FROM orders WHERE score < 5"),
            12
        );

        // Restore normal pressure, re-learn, then verify stale-root invalidation on checkpoint!
        rt.db().shed_doc_bitmap_cache_under_pressure(4);
        assert_eq!(
            count_query("SELECT COUNT(*) AS n FROM orders WHERE score < 5"),
            12
        );
        assert_eq!(
            count_query("SELECT COUNT(*) AS n FROM orders WHERE score < 5"),
            12
        );
        assert_eq!(rt.db().doc_bitmap_cache().cached_level("orders"), Some(3));

        let pre_ckpt_evict = doc_bitmap_cache_stats_snapshot().evictions_total;
        rt.checkpoint().expect("checkpoint publishes new base root");
        assert_eq!(
            count_query("SELECT COUNT(*) AS n FROM orders WHERE score < 5"),
            12
        );
        assert!(
            doc_bitmap_cache_stats_snapshot().evictions_total > pre_ckpt_evict,
            "checkpoint publishing a new root/revision must invalidate stale bitmap index"
        );

        // 8. Rollback switch (`REDDB_DISABLE_DOC_BITMAP_CACHE=1`) bypasses cache completely.
        {
            let _disabled = ScopedDocBitmapCacheOverride::force(false);
            let snap_pre = doc_bitmap_cache_stats_snapshot();
            assert!(!snap_pre.enabled);
            assert_eq!(
                count_query("SELECT COUNT(*) AS n FROM orders WHERE score < 5"),
                12
            );
            assert_eq!(
                count_query("SELECT COUNT(*) AS n FROM orders WHERE score < 5"),
                12
            );
            let snap_post = doc_bitmap_cache_stats_snapshot();
            assert_eq!(snap_post.hits_total, snap_pre.hits_total);
            assert_eq!(snap_post.learns_total, snap_pre.learns_total);
        }
    }

    /// Changes and a save go on beside a filter that learns or uses the
    /// bitmaps, and the filter doesn't see them (B-1114).
    #[test]
    fn a_document_filter_holds_up_neither_writers_nor_a_save() {
        let _lock = doc_bitmap_override_lock();
        let dir = tempfile::tempdir().expect("directory");
        let rt = RedDBRuntime::with_options(
            RedDBOptions::persistent(dir.path().join("filter.rdb"))
                .with_memory_budget(64 * 1024 * 1024)
                .with_bounded_disk_residency(true)
                .with_auto_checkpoint(0),
        )
        .expect("runtime");
        rt.execute_query("CREATE DOCUMENT orders").expect("create");
        for i in 0..240 {
            rt.execute_query(&format!(
                r#"INSERT INTO orders DOCUMENT VALUES ({{"score":{i},"region":"sp"}})"#
            ))
            .expect("insert");
        }
        rt.checkpoint().expect("save");
        let db = rt.db();
        let manager = db.store().get_collection("orders").expect("orders");
        let filter = Filter::Compare {
            field: FieldRef::TableColumn {
                table: String::new(),
                column: "score".into(),
            },
            op: CompareOp::Lt,
            value: Value::Integer(8),
        };
        // The rows that the filter was shown. `beside` runs at the first one,
        // on this thread: a lock held by the filter would never end.
        let walk = |beside: Option<&str>| {
            let mut beside = beside;
            let mut shown = Vec::new();
            let outcome = try_scan_document_collection_with_bitmap(
                &db,
                &manager,
                "orders",
                "orders",
                &filter,
                None,
                usize::MAX,
                true,
                false,
                None,
                |entity| {
                    if let Some(sql) = beside.take() {
                        rt.execute_query(sql).expect("write beside the filter");
                        rt.execute_query(
                            r#"INSERT INTO orders DOCUMENT VALUES ({"score":2,"region":"rj"})"#,
                        )
                        .expect("insert beside the filter");
                        rt.checkpoint().expect("save beside the filter");
                    }
                    shown.push(entity.id);
                    true
                },
            )
            .expect("filter");
            (outcome == DocBitmapScanOutcome::Handled).then_some(shown)
        };
        // The second filter over the same base learns, and shows every row.
        assert_eq!(walk(None), None);
        let learned = walk(Some("DELETE FROM orders WHERE score = 7")).expect("learns");
        assert_eq!(learned.len(), 240, "the rows from before the changes");

        // Later filters learn the new base and then skip most of its rows.
        let quiet = (0..20)
            .find_map(|_| walk(None).filter(|shown| shown.len() < 100))
            .expect("a filter that uses the bitmaps");
        assert!(quiet.len() >= 8, "{}", quiet.len());
        let disturbed = walk(Some("DELETE FROM orders WHERE score = 6"));
        assert_eq!(disturbed.as_ref(), Some(&quiet));
    }

    #[test]
    fn runtime_e2e_lazy_geo_envelope_prunes_clusters_reuses_h3_and_handles_hollow_rings() {
        use crate::api::RedDBOptions;
        use crate::runtime::RedDBRuntime;
        use crate::storage::geo_envelope::{
            geo_envelope_override_lock, geo_envelope_stats_snapshot, ScopedGeoEnvelopeOverride,
        };

        let _doc_lock = doc_bitmap_override_lock();
        let _geo_lock = geo_envelope_override_lock();
        let dir = tempfile::tempdir().expect("geo envelope e2e tempdir");
        let db_path = dir.path().join("geo-envelope-e2e.rdb");
        let opts = RedDBOptions::persistent(&db_path)
            .with_memory_budget(64 * 1024 * 1024)
            .with_bounded_disk_residency(true)
            .with_auto_checkpoint(0);

        let sp_nw = (-23.40_f64, -46.80_f64);
        let sp_se = (-23.70_f64, -46.45_f64);
        let sp_ne = (-23.42_f64, -46.47_f64);
        let cell_nw = crate::geo::h3::lat_lng_to_cell(sp_nw.0, sp_nw.1, 7);
        let cell_se = crate::geo::h3::lat_lng_to_cell(sp_se.0, sp_se.1, 7);
        let cell_ne = crate::geo::h3::lat_lng_to_cell(sp_ne.0, sp_ne.1, 7);
        let pad = "p".repeat(320);

        {
            let seed = RedDBRuntime::with_options(opts.clone()).expect("seed runtime");
            seed.execute_query("CREATE DOCUMENT places")
                .expect("create places");
            for i in 0..360usize {
                let ((lat, lon), h3_cell) = if i < 170 {
                    (sp_nw, cell_nw)
                } else if i < 340 {
                    (sp_se, cell_se)
                } else {
                    (sp_ne, cell_ne)
                };
                let body = format!(
                    r#"{{"loc":{{"lat":{lat},"lon":{lon}}},"h3_r7":{h3_cell},"pad":"{pad}_{i}"}}"#
                );
                seed.execute_query(&format!("INSERT INTO places DOCUMENT VALUES ({body})"))
                    .expect("insert place");
            }
            seed.checkpoint().expect("checkpoint places");
        }

        let rt = RedDBRuntime::with_options(opts).expect("reopen places");
        rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
            .expect("disable result cache");

        let count_query = |sql: &str| -> i64 {
            let res = rt.execute_query(sql).expect(sql);
            match res.result.records.first().and_then(|r| r.get("n")) {
                Some(Value::Integer(n)) => *n,
                other => panic!("unexpected count for `{sql}`: {other:?}"),
            }
        };

        let poly_ne_sql = "SELECT COUNT(*) AS n FROM places WHERE GEO_WITHIN(loc, POLYGON((-23.44 -46.49), (-23.41 -46.49), (-23.41 -46.46), (-23.44 -46.46)))";
        let before = geo_envelope_stats_snapshot();
        // 1st query: passive repeat gate; 2nd: lazy learn (32 B/leaf 8-sided envelopes); 3rd: pruned probe!
        for _ in 0..3 {
            assert_eq!(count_query(poly_ne_sql), 20);
        }
        let after_poly = geo_envelope_stats_snapshot();
        assert!(
            after_poly.envelopes_built_total > before.envelopes_built_total,
            "expected lazy 8-sided envelopes built"
        );
        assert!(
            after_poly.probes_total > before.probes_total,
            "expected spatial probe count to increment"
        );
        assert!(
            after_poly.pages_pruned_total > before.pages_pruned_total,
            "expected off-region leaves pruned by 8-sided convex envelope"
        );
        assert!(
            after_poly.rows_pruned_total > before.rows_pruned_total,
            "expected off-region rows skipped by 8-sided convex envelope"
        );

        // 2. Moving-window reuse: a DIFFERENT spatial query (GEO_DISTANCE radius)
        //    reuses the exact same cached 8-sided envelope with ZERO rebuild!
        let learns_before_move = doc_bitmap_cache_stats_snapshot().learns_total;
        let pruned_before_move = after_poly.pages_pruned_total;
        assert_eq!(
            count_query(
                "SELECT COUNT(*) AS n FROM places WHERE GEO_DISTANCE(loc, -23.42, -46.47) < 2.0"
            ),
            20
        );
        assert_eq!(
            doc_bitmap_cache_stats_snapshot().learns_total,
            learns_before_move,
            "moving spatial window must reuse cached 8-sided envelope without rebuilding"
        );
        assert!(
            geo_envelope_stats_snapshot().pages_pruned_total > pruned_before_move,
            "radius query must also prune non-intersecting leaves"
        );

        // 3. SEARCH SPATIAL BBOX and WITHIN POLYGON on paged Document without H3 index
        //    also reuse the cached 8-sided envelope and return exact 20 hits!
        let pruned_before_search = geo_envelope_stats_snapshot().pages_pruned_total;
        let bbox_res = rt
            .execute_query(
                "SEARCH SPATIAL BBOX -23.44 -46.49 -23.41 -46.46 COLLECTION places COLUMN loc LIMIT 50",
            )
            .expect("spatial bbox");
        assert_eq!(bbox_res.result.records.len(), 20);
        assert!(geo_envelope_stats_snapshot().pages_pruned_total > pruned_before_search);

        // 4. Live resident overlay mutation inside a previously pruned region is NEVER missed!
        let live_body = format!(
            r#"{{"loc":{{"lat":{},"lon":{}}},"h3_r7":{cell_ne},"pad":"live_overlay"}}"#,
            sp_ne.0, sp_ne.1
        );
        rt.execute_query(&format!("INSERT INTO places DOCUMENT VALUES ({live_body})"))
            .expect("insert live overlay point");
        assert_eq!(count_query(poly_ne_sql), 21);

        // 5. Hollow-ring / non-selective query covering all clusters gracefully falls back.
        let before_hollow = geo_envelope_stats_snapshot().hollow_fallbacks_total;
        let all_box_sql = "SELECT COUNT(*) AS n FROM places WHERE GEO_WITHIN(loc, POLYGON((-24.0 -47.0), (-23.0 -47.0), (-23.0 -46.0), (-24.0 -46.0)))";
        assert_eq!(count_query(all_box_sql), 361);
        assert!(
            geo_envelope_stats_snapshot().hollow_fallbacks_total > before_hollow,
            "non-selective spatial scan must increment hollow_fallbacks_total"
        );

        // 6. Existing-H3 Reuse on already-stored H3 cell column (`WHERE h3_r7 = <cell>`).
        let before_h3 = geo_envelope_stats_snapshot();
        let h3_sql = format!("SELECT COUNT(*) AS n FROM places WHERE h3_r7 = {cell_ne}");
        for _ in 0..3 {
            assert_eq!(count_query(&h3_sql), 21);
        }
        let after_h3 = geo_envelope_stats_snapshot();
        assert!(
            after_h3.h3_reuses_total > before_h3.h3_reuses_total,
            "expected stored H3 cell column Bloom reuse"
        );
        assert!(
            after_h3.h3_pages_pruned_total > before_h3.h3_pages_pruned_total,
            "expected non-matching leaves skipped via stored H3 cell Bloom"
        );

        // 7. Existing-H3 Reuse via pre-existing `IndexStore` H3 index on Document aggregate!
        rt.execute_query("CREATE INDEX idx_places_h3 ON places (loc) USING H3 (7)")
            .expect("create H3 index");
        let before_idx_h3 = geo_envelope_stats_snapshot().h3_reuses_total;
        assert_eq!(count_query(poly_ne_sql), 21);
        assert!(
            geo_envelope_stats_snapshot().h3_reuses_total > before_idx_h3,
            "Document aggregate with existing H3 index must reuse IndexStore H3 cover"
        );

        // 8. Independent rollback switch (`REDDB_DISABLE_GEO_ENVELOPE=1`) disables geo & H3 reuse cleanly.
        {
            let _off = ScopedGeoEnvelopeOverride::force(false);
            let pre_off = geo_envelope_stats_snapshot();
            assert!(!pre_off.enabled);
            assert_eq!(count_query(poly_ne_sql), 21);
            assert_eq!(count_query(&h3_sql), 21);
            let post_off = geo_envelope_stats_snapshot();
            assert_eq!(post_off.probes_total, pre_off.probes_total);
            assert_eq!(post_off.h3_reuses_total, pre_off.h3_reuses_total);
        }
    }
}
