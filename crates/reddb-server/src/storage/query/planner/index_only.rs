//! Index-only (covering) scan eligibility and decision helper.
//!
//! Given a query's projection, filter, and sort columns plus an available
//! paged B-tree index and MVCC/visibility state, decide when it is safe to
//! serve rows directly from decoded B-tree index leaf keys without reading
//! primary-table heap pages.
//!
//! Index-only scan is safe when ALL of:
//!
//! 1. Every projected column is present in the index (the index "covers"
//!    the projection).
//! 2. Every filter and `ORDER BY` column is present in the index (so residual
//!    predicates and ordering never need a heap fetch).
//! 3. Every required column has a lossless canonical ordered-key encoding
//!    (`Boolean`, `Integer`, `BigInt`, `UnsignedInteger`, untruncated `Text`,
//!    `Timestamp`, `TimestampMs`, `NULL`) — never floats (`NaN`, `-0.0`,
//!    int/float coercion) or truncated/overflowed (`SCAN_REQUIRED`) keys.
//! 4. The query runs under a current snapshot with no active concurrent
//!    transactions, no `AS OF` time travel, no column masking, and no
//!    unindexed RLS policy columns.
//! 5. For clean published base entries (`!overlay.touched.contains(id)`),
//!    values are decoded directly from B-tree leaf keys with zero primary
//!    heap fetches; for dirty overlay entries (`PartialCover`), ONLY the
//!    dirty `EntityId`s are verified against the live segment/heap.
//!
//! Wired into runtime execution via
//! `runtime::query_exec::ordered_end::covering_scan` and
//! `runtime::paged_btree_ordered_end`.
//!
//! ## Future `INCLUDE (...)` Extension Point
//!
//! Existing `.rdb` secondary B-tree trees store `(encoded_key || entity_id)` as
//! the B-tree key and an empty `b""` leaf value. Adding non-key covering
//! columns (`CREATE INDEX ... ON tbl (k1, k2) INCLUDE (c1, c2)`) stays 100%
//! backwards-compatible with existing trees by:
//! 1. Adding `include_columns: Vec<String>` to `CreateIndexQuery` /
//!    `RegisteredIndex` and binding it into `ordered_identity` (bumping
//!    `codec_version` ONLY when `include_columns` is non-empty so existing
//!    `b""` leaf trees keep their identity unchanged).
//! 2. Encoding `include_columns` using the same lossless `encode_ordered_key`
//!    tuple concatenation into the secondary B-tree leaf value (leaving leaf
//!    values `b""` when `include_columns.is_empty()`).
//! 3. Appending `include_columns` to `CoveringIndex::covered_columns` while
//!    keeping `key_column_count` for range/order matching so `index_only` and
//!    `covering_scan` seamlessly project non-key `INCLUDE` columns without
//!    affecting sort key width or uniqueness.

use crate::storage::EntityId;
use reddb_rql::ast::Filter;
use reddb_types::{DataType, Value};
use std::collections::HashSet;

/// Family tag for unrepresentable/oversized secondary keys (`SCAN_REQUIRED`).
const ORDERED_KEY_SCAN_REQUIRED_TAG: u8 = 255;
/// Exact 53-bit integer precision ceiling of IEEE-754 `f64` used by SQL
/// `Timestamp` comparisons (mirrors `paged_btree_ordered_end::sorts_alone`).
const TIMESTAMP_EXACT_F64_BOUND: u64 = 1u64 << 53;

/// Decision outcome for a potential index-only scan.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IndexOnlyDecision {
    /// Index covers everything and every target row is clean in the published
    /// base generation — the scan can return rows directly from index leaves
    /// with zero primary heap lookups.
    FullCover,
    /// Index covers the required columns, but at least one row is dirty in
    /// the live overlay (or a target page isn't all-visible). The executor
    /// reconciles ONLY the dirty `EntityId`s against the heap while serving
    /// clean published base entries directly from index leaf keys.
    PartialCover,
    /// Index doesn't cover the required columns or safety preconditions fail.
    /// Must fall back to a regular index scan / table scan with heap fetches.
    NotCovering,
}

/// Information about the index that may be used for an
/// index-only scan. Simpler than the full `IndexStats` /
/// `IndexKind` types so this helper doesn't pull the whole
/// planner dep graph into its scope.
#[derive(Debug, Clone)]
pub struct CoveringIndex {
    pub name: String,
    /// Columns the index physically stores in its leaf entries (key columns
    /// followed by any future `INCLUDE` non-key payload columns).
    /// An index that stores `(user_id, email)` covers the
    /// projection `SELECT email FROM users WHERE user_id = ?`
    /// but not `SELECT email, created_at`.
    pub covered_columns: Vec<String>,
}

impl CoveringIndex {
    /// Returns true when every column in `required` is present
    /// in `covered_columns`. Case-sensitive; the planner should
    /// normalize column names before calling.
    pub fn covers(&self, required: &[String]) -> bool {
        let set: HashSet<&str> = self.covered_columns.iter().map(String::as_str).collect();
        required.iter().all(|c| set.contains(c.as_str()))
    }
}

/// Returns `true` iff `data_type` has an exact, bijective ordered secondary
/// key encoding safe for lossless index-only decoding.
///
/// Explicitly excludes `Float` (`NaN`, `-0.0`, float/int coercion hazards),
/// `AssetCode` (shares the `Text` canonical family tag), `Uuid` (legacy
/// text/uuid coercion), `Decimal`, `Blob`, `Json`, `Array`, `Vector`, etc.
pub fn is_lossless_covering_data_type(data_type: DataType) -> bool {
    matches!(
        data_type,
        DataType::Boolean
            | DataType::Integer
            | DataType::BigInt
            | DataType::UnsignedInteger
            | DataType::Text
            | DataType::Timestamp
            | DataType::TimestampMs
    )
}

/// Returns `true` for system envelope or internal row metadata columns that
/// are not stored as user key payloads in a secondary B-tree index.
///
/// Note on `rid`: after an `UPDATE`, a row's physical `EntityId` (stored in
/// the secondary index posting suffix) diverges from its stable `logical_id`
/// (`rid`). Treating `rid` as reserved fails closed to primary-row resolution
/// so updated rows never report a physical version ID as `rid`.
pub fn is_reserved_envelope_column(name: &str) -> bool {
    matches!(
        name,
        "rid"
            | "entity_id"
            | "rcollection"
            | "rkind"
            | "rtenant"
            | "rcreated_at"
            | "rupdated_at"
            | "red_collection"
            | "red_kind"
            | "red_sequence_id"
            | "red_entity_type"
            | "red_capabilities"
            | "row_id"
            | "__moderation_status"
    )
}

/// Runtime eligibility input combining column coverage with MVCC, masking,
/// and snapshot safety gates.
#[derive(Debug, Clone, Copy)]
pub struct CoveringEligibilityInput<'a> {
    pub projected_columns: &'a [String],
    pub filter_columns: &'a [String],
    pub order_columns: &'a [String],
    pub index: &'a CoveringIndex,
    /// Number of dirty `EntityId`s currently tracked in the index overlay.
    pub dirty_overlay_rows: usize,
    /// Estimated total row count in the collection.
    pub total_rows: usize,
    /// Active concurrent transactions exist (MVCC visibility ambiguity).
    pub has_active_transactions: bool,
    /// Dynamic column masking is active for the current caller on this table.
    pub has_masking: bool,
    /// Query executes under a historical `AS OF`, branch, or serializable view.
    pub is_historical_snapshot: bool,
}

/// Evaluate whether a candidate index is eligible for an index-only covering
/// scan under current MVCC and visibility preconditions.
///
/// Unlike the raw `decide` threshold (`>= 0.999`), any non-zero
/// `dirty_overlay_rows` strictly yields `IndexOnlyDecision::PartialCover` so
/// the executor always reconciles every dirty `EntityId` against the live
/// segment/heap while serving clean published base entries directly from
/// decoded index keys.
pub fn evaluate_covering_eligibility(input: &CoveringEligibilityInput<'_>) -> IndexOnlyDecision {
    if input.has_active_transactions
        || input.has_masking
        || input.is_historical_snapshot
        || input.projected_columns.is_empty()
    {
        return IndexOnlyDecision::NotCovering;
    }

    let mut filter_and_order: Vec<String> =
        Vec::with_capacity(input.filter_columns.len() + input.order_columns.len());
    filter_and_order.extend(input.filter_columns.iter().cloned());
    filter_and_order.extend(input.order_columns.iter().cloned());

    let all_visible_fraction = if input.dirty_overlay_rows == 0 {
        1.0
    } else if input.total_rows == 0 {
        0.0
    } else {
        let clean = input.total_rows.saturating_sub(input.dirty_overlay_rows);
        (clean as f64 / input.total_rows as f64).clamp(0.0, 1.0)
    };

    match decide(
        input.projected_columns,
        &filter_and_order,
        input.index,
        all_visible_fraction,
    ) {
        IndexOnlyDecision::NotCovering => IndexOnlyDecision::NotCovering,
        IndexOnlyDecision::FullCover if input.dirty_overlay_rows > 0 => {
            IndexOnlyDecision::PartialCover
        }
        decision => decision,
    }
}

/// Query-independent MVCC, masking, and snapshot safety state for selecting
/// a covering index.
#[derive(Debug, Clone, Copy)]
pub struct CoveringSafetyState {
    pub dirty_overlay_rows: usize,
    pub total_rows: usize,
    pub has_active_transactions: bool,
    pub has_masking: bool,
    pub is_historical_snapshot: bool,
}

/// Choose the narrowest eligible covering index (fewest covered columns,
/// deterministic name tie-break) from `candidates`.
pub fn select_best_covering_index<'a>(
    candidates: &'a [CoveringIndex],
    projected_columns: &[String],
    filter_columns: &[String],
    order_columns: &[String],
    safety: CoveringSafetyState,
) -> Option<(&'a CoveringIndex, IndexOnlyDecision)> {
    candidates
        .iter()
        .filter_map(|index| {
            let decision = evaluate_covering_eligibility(&CoveringEligibilityInput {
                projected_columns,
                filter_columns,
                order_columns,
                index,
                dirty_overlay_rows: safety.dirty_overlay_rows,
                total_rows: safety.total_rows,
                has_active_transactions: safety.has_active_transactions,
                has_masking: safety.has_masking,
                is_historical_snapshot: safety.is_historical_snapshot,
            });
            (decision != IndexOnlyDecision::NotCovering).then_some((index, decision))
        })
        .min_by(|(left, _), (right, _)| {
            left.covered_columns
                .len()
                .cmp(&right.covered_columns.len())
                .then_with(|| left.name.cmp(&right.name))
        })
}

/// Returns `true` iff `family_tag` is a non-NULL canonical ordered-key family
/// that decodes losslessly and sorts identically to SQL without float or
/// cross-type coercion ambiguity.
///
/// Allowed tags (durable `ordered_secondary_key` codec v1):
/// - `1`: `Boolean`
/// - `2`: `Integer`
/// - `3`: `BigInt`
/// - `4`: `UnsignedInteger`
/// - `6`: `Text` (untruncated UTF-8)
/// - `8`: `Timestamp` (subject to `|ts| < 2^53` via [`value_sorts_alone_for_covering`])
/// - `28`: `TimestampMs`
#[inline]
pub const fn is_lossless_ordered_family(family_tag: u8) -> bool {
    matches!(family_tag, 1 | 2 | 3 | 4 | 6 | 8 | 28)
}

/// Returns `true` iff `value` has unambiguous SQL sort/equality ordering
/// matching its ordered secondary key bytes.
///
/// Rejects `Float` (`NaN`, `-0.0`, int/float coercion) and `Timestamp` values
/// with `|ts| >= 2^53` (where SQL compares timestamps through `f64`).
#[inline]
pub fn value_sorts_alone_for_covering(value: &Value) -> bool {
    match value {
        Value::Null
        | Value::Boolean(_)
        | Value::Integer(_)
        | Value::BigInt(_)
        | Value::UnsignedInteger(_)
        | Value::Text(_)
        | Value::TimestampMs(_) => true,
        Value::Timestamp(ts) => ts.unsigned_abs() < TIMESTAMP_EXACT_F64_BOUND,
        _ => false,
    }
}

/// Decode one lossless canonical value starting at `raw[*offset]`, advancing
/// `*offset` past the value.
///
/// Returns `None` (fail closed) on `Float` (`5`), `SCAN_REQUIRED` (`255`),
/// unsupported families, truncated slices, invalid boolean payloads (`> 1`),
/// invalid UTF-8, or malformed NUL-escape sequences.
pub fn decode_lossless_ordered_value_at(raw: &[u8], offset: &mut usize) -> Option<Value> {
    let tag = *raw.get(*offset)?;
    *offset = offset.checked_add(1)?;
    match tag {
        0 => Some(Value::Null),
        1 => {
            let byte = *raw.get(*offset)?;
            *offset = offset.checked_add(1)?;
            match byte {
                0 => Some(Value::Boolean(false)),
                1 => Some(Value::Boolean(true)),
                _ => None,
            }
        }
        2 => {
            let end = offset.checked_add(8)?;
            let bytes: [u8; 8] = raw.get(*offset..end)?.try_into().ok()?;
            *offset = end;
            let value = (u64::from_be_bytes(bytes) ^ (1u64 << 63)) as i64;
            Some(Value::Integer(value))
        }
        3 => {
            let end = offset.checked_add(8)?;
            let bytes: [u8; 8] = raw.get(*offset..end)?.try_into().ok()?;
            *offset = end;
            let value = (u64::from_be_bytes(bytes) ^ (1u64 << 63)) as i64;
            Some(Value::BigInt(value))
        }
        4 => {
            let end = offset.checked_add(8)?;
            let bytes: [u8; 8] = raw.get(*offset..end)?.try_into().ok()?;
            *offset = end;
            Some(Value::UnsignedInteger(u64::from_be_bytes(bytes)))
        }
        6 => decode_escaped_ordered_text(raw, offset),
        8 => {
            let end = offset.checked_add(8)?;
            let bytes: [u8; 8] = raw.get(*offset..end)?.try_into().ok()?;
            *offset = end;
            let value = (u64::from_be_bytes(bytes) ^ (1u64 << 63)) as i64;
            Some(Value::Timestamp(value))
        }
        28 => {
            let end = offset.checked_add(8)?;
            let bytes: [u8; 8] = raw.get(*offset..end)?.try_into().ok()?;
            *offset = end;
            let value = (u64::from_be_bytes(bytes) ^ (1u64 << 63)) as i64;
            Some(Value::TimestampMs(value))
        }
        _ => None,
    }
}

fn decode_escaped_ordered_text(raw: &[u8], offset: &mut usize) -> Option<Value> {
    let start = *offset;
    let mut at = start;
    // Fast path: strings without embedded NUL bytes decode without an
    // intermediate Vec<u8> copy.
    while let Some(&byte) = raw.get(at) {
        if byte == 0 {
            let escape = *raw.get(at.checked_add(1)?)?;
            match escape {
                0 => {
                    let text = std::str::from_utf8(&raw[start..at]).ok()?;
                    *offset = at.checked_add(2)?;
                    return Some(Value::text(text));
                }
                255 => break,
                _ => return None,
            }
        }
        at = at.checked_add(1)?;
    }

    // Slow path: string contains at least one escaped literal NUL (`0x00 0xFF`).
    let mut buf = Vec::with_capacity(at.saturating_sub(start).saturating_add(16));
    buf.extend_from_slice(&raw[start..at]);
    while let Some(&byte) = raw.get(at) {
        at = at.checked_add(1)?;
        if byte == 0 {
            match *raw.get(at)? {
                0 => {
                    at = at.checked_add(1)?;
                    let text = String::from_utf8(buf).ok()?;
                    *offset = at;
                    return Some(Value::text(text));
                }
                255 => {
                    at = at.checked_add(1)?;
                    buf.push(0);
                }
                _ => return None,
            }
        } else {
            buf.push(byte);
        }
    }
    None
}

/// Decode a complete fixed-arity ordered secondary key tuple of `column_count`
/// lossless values into `out`.
///
/// Fails closed (`None`) if `raw` starts with `SCAN_REQUIRED`, has fewer or
/// more bytes than exactly `column_count` lossless encoded values, or contains
/// any non-lossless family tag.
pub fn decode_lossless_ordered_tuple(
    raw: &[u8],
    column_count: usize,
    out: &mut Vec<Value>,
) -> Option<()> {
    if column_count == 0 || raw.is_empty() || raw[0] == ORDERED_KEY_SCAN_REQUIRED_TAG {
        return None;
    }
    out.clear();
    if out.capacity() < column_count {
        out.try_reserve(column_count - out.len()).ok()?;
    }
    let mut offset = 0usize;
    for _ in 0..column_count {
        let value = decode_lossless_ordered_value_at(raw, &mut offset)?;
        out.push(value);
    }
    (offset == raw.len()).then_some(())
}

/// One row decoded directly from a covering paged B-tree index leaf entry.
#[derive(Debug, Clone)]
pub struct CoveringKeyRow {
    pub entity_id: EntityId,
    /// Decoded column values in the chosen index's column order.
    pub values: Vec<Value>,
}

/// One plain-column `ORDER BY` term for a covering B-tree scan.
#[derive(Debug, Clone, Copy)]
pub struct CoveringOrderClause<'a> {
    pub column: &'a str,
    pub ascending: bool,
    pub nulls_first: bool,
}

/// Request from the SQL table executor to the paged B-tree covering scanner.
pub struct CoveringScanRequest<'a> {
    pub table: &'a str,
    pub projected_columns: &'a [String],
    pub filter_columns: &'a [String],
    pub order_columns: &'a [String],
    pub filter: Option<&'a Filter>,
    pub order_by: &'a [CoveringOrderClause<'a>],
    pub offset: usize,
    pub limit: Option<usize>,
    pub rows_max: usize,
}

/// Result returned by a successful covering B-tree scan.
pub struct CoveringScanOutput {
    pub index_name: String,
    pub index_columns: Vec<String>,
    pub rows: Vec<CoveringKeyRow>,
    /// True when index traversal already satisfied `ORDER BY` (including
    /// physical `EntityId` tie-breaking) and applied `OFFSET`/`LIMIT`.
    pub order_satisfied: bool,
    /// Number of dirty overlay `EntityId`s verified against the live segment.
    pub dirty_reconciled: u64,
}

/// Decide whether an index-only scan is viable for the given
/// query shape. Inputs are intentionally minimal — the
/// planner supplies only what this helper needs so it can be
/// exercised from unit tests without the full optimizer
/// context.
///
/// - `projected` — column names in the SELECT list.
/// - `filter_cols` — column names referenced by the WHERE clause.
/// - `index` — the candidate index.
/// - `all_visible_fraction` — fraction in [0.0, 1.0] of target
///   pages that the visibility map reports as all-visible.
///   The planner computes this via `VisibilityMap::all_visible_count
///   / total_pages`.
pub fn decide(
    projected: &[String],
    filter_cols: &[String],
    index: &CoveringIndex,
    all_visible_fraction: f64,
) -> IndexOnlyDecision {
    // Merge projected + filter columns into a single required set.
    let mut required: Vec<String> = Vec::with_capacity(projected.len() + filter_cols.len());
    required.extend(projected.iter().cloned());
    required.extend(filter_cols.iter().cloned());

    if !index.covers(&required) {
        return IndexOnlyDecision::NotCovering;
    }
    // Coverage passes; decide on visibility.
    if all_visible_fraction >= 0.999 {
        IndexOnlyDecision::FullCover
    } else {
        IndexOnlyDecision::PartialCover
    }
}

/// Estimate the speedup factor an index-only scan would give
/// over a regular index scan with heap fetches. Used by the
/// cost model to pick between the two. The formula is simple:
/// 5x when `FullCover`, scaling down with visibility coverage
/// for `PartialCover`, and 1.0 (no speedup) for `NotCovering`.
///
/// PG's actual formula weights the page-hit cost against the
/// buffer-pool hit ratio; we approximate with the visibility
/// fraction since `all_visible ≈ cache_friendly` in practice.
pub fn speedup_factor(decision: IndexOnlyDecision, all_visible_fraction: f64) -> f64 {
    match decision {
        IndexOnlyDecision::NotCovering => 1.0,
        IndexOnlyDecision::FullCover => {
            // 5× is a conservative estimate — PG typically sees
            // 3-10× for well-covered indexes. The planner cost
            // model compares with the raw index-scan cost so
            // the ratio is what matters, not the absolute.
            5.0
        }
        IndexOnlyDecision::PartialCover => {
            // Linear interpolation between the two: 1.0 at
            // 0% all-visible, 5.0 at 100%.
            1.0 + 4.0 * all_visible_fraction.clamp(0.0, 1.0)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn eligibility_clamps_any_dirty_overlay_row_to_partial_cover() {
        let index = CoveringIndex {
            name: "idx_threads_updated_id".into(),
            covered_columns: vec!["updated_at".into(), "id".into()],
        };
        let projected = vec!["id".into(), "updated_at".into()];
        let order = vec!["updated_at".into()];

        let clean = evaluate_covering_eligibility(&CoveringEligibilityInput {
            projected_columns: &projected,
            filter_columns: &[],
            order_columns: &order,
            index: &index,
            dirty_overlay_rows: 0,
            total_rows: 1_000_000,
            has_active_transactions: false,
            has_masking: false,
            is_historical_snapshot: false,
        });
        assert_eq!(clean, IndexOnlyDecision::FullCover);

        // Even 1 dirty row out of 1,000,000 must demand PartialCover so the
        // executor reconciles that dirty EntityId against the live segment.
        let one_dirty = evaluate_covering_eligibility(&CoveringEligibilityInput {
            projected_columns: &projected,
            filter_columns: &[],
            order_columns: &order,
            index: &index,
            dirty_overlay_rows: 1,
            total_rows: 1_000_000,
            has_active_transactions: false,
            has_masking: false,
            is_historical_snapshot: false,
        });
        assert_eq!(one_dirty, IndexOnlyDecision::PartialCover);
    }

    #[test]
    fn eligibility_fails_closed_on_mvcc_masking_or_missing_column() {
        let index = CoveringIndex {
            name: "idx_threads_updated_id".into(),
            covered_columns: vec!["updated_at".into(), "id".into()],
        };
        let projected = vec!["id".into(), "updated_at".into()];
        let unindexed_filter = vec!["tenant_id".into()];

        assert_eq!(
            evaluate_covering_eligibility(&CoveringEligibilityInput {
                projected_columns: &projected,
                filter_columns: &unindexed_filter,
                order_columns: &[],
                index: &index,
                dirty_overlay_rows: 0,
                total_rows: 1_000,
                has_active_transactions: false,
                has_masking: false,
                is_historical_snapshot: false,
            }),
            IndexOnlyDecision::NotCovering
        );
        assert_eq!(
            evaluate_covering_eligibility(&CoveringEligibilityInput {
                projected_columns: &projected,
                filter_columns: &[],
                order_columns: &[],
                index: &index,
                dirty_overlay_rows: 0,
                total_rows: 1_000,
                has_active_transactions: true,
                has_masking: false,
                is_historical_snapshot: false,
            }),
            IndexOnlyDecision::NotCovering
        );
        assert_eq!(
            evaluate_covering_eligibility(&CoveringEligibilityInput {
                projected_columns: &projected,
                filter_columns: &[],
                order_columns: &[],
                index: &index,
                dirty_overlay_rows: 0,
                total_rows: 1_000,
                has_active_transactions: false,
                has_masking: true,
                is_historical_snapshot: false,
            }),
            IndexOnlyDecision::NotCovering
        );
        assert_eq!(
            evaluate_covering_eligibility(&CoveringEligibilityInput {
                projected_columns: &projected,
                filter_columns: &[],
                order_columns: &[],
                index: &index,
                dirty_overlay_rows: 0,
                total_rows: 1_000,
                has_active_transactions: false,
                has_masking: false,
                is_historical_snapshot: true,
            }),
            IndexOnlyDecision::NotCovering
        );
    }

    #[test]
    fn lossless_data_types_exclude_floats_and_coerced_types() {
        for allowed in [
            DataType::Boolean,
            DataType::Integer,
            DataType::BigInt,
            DataType::UnsignedInteger,
            DataType::Text,
            DataType::Timestamp,
            DataType::TimestampMs,
        ] {
            assert!(is_lossless_covering_data_type(allowed), "{allowed:?}");
        }
        for rejected in [
            DataType::Float,
            DataType::Decimal,
            DataType::DecimalText,
            DataType::Uuid,
            DataType::AssetCode,
            DataType::Blob,
            DataType::Json,
            DataType::Array,
            DataType::Vector,
        ] {
            assert!(!is_lossless_covering_data_type(rejected), "{rejected:?}");
        }
        assert!(is_reserved_envelope_column("rid"));
        assert!(is_reserved_envelope_column("rtenant"));
        assert!(is_reserved_envelope_column("__moderation_status"));
        assert!(!is_reserved_envelope_column("updated_at"));
        assert!(!is_reserved_envelope_column("id"));
    }

    #[test]
    fn select_best_covering_index_prefers_narrowest_covering_index() {
        let wide = CoveringIndex {
            name: "idx_a_wide".into(),
            covered_columns: vec!["updated_at".into(), "id".into(), "title".into()],
        };
        let narrow = CoveringIndex {
            name: "idx_z_narrow".into(),
            covered_columns: vec!["updated_at".into(), "id".into()],
        };
        let non_covering = CoveringIndex {
            name: "idx_single".into(),
            covered_columns: vec!["updated_at".into()],
        };
        let candidates = vec![wide, non_covering, narrow];
        let (picked, decision) = select_best_covering_index(
            &candidates,
            &["id".into(), "updated_at".into()],
            &[],
            &["updated_at".into()],
            CoveringSafetyState {
                dirty_overlay_rows: 0,
                total_rows: 10_000,
                has_active_transactions: false,
                has_masking: false,
                is_historical_snapshot: false,
            },
        )
        .expect("narrow covering index selected");
        assert_eq!(picked.name, "idx_z_narrow");
        assert_eq!(decision, IndexOnlyDecision::FullCover);
    }

    #[test]
    fn lossless_ordered_key_decode_round_trips_all_supported_types_and_rejects_unsafe() {
        use reddb_engine::storage::ordered_secondary_key::encode_ordered_key;
        use reddb_types::value_to_canonical_key;

        let lossless_values = vec![
            Value::Null,
            Value::Boolean(false),
            Value::Boolean(true),
            Value::Integer(i64::MIN),
            Value::Integer(-1),
            Value::Integer(0),
            Value::Integer(42),
            Value::Integer(i64::MAX),
            Value::BigInt(i64::MIN),
            Value::BigInt(0),
            Value::BigInt(i64::MAX),
            Value::UnsignedInteger(0),
            Value::UnsignedInteger(u64::MAX),
            Value::text(""),
            Value::text("hello-world"),
            Value::text("unicode-café-🚀"),
            Value::text("embedded\0nul\0bytes"),
            Value::Timestamp(0),
            Value::Timestamp(1_700_000_000),
            Value::Timestamp(-1_700_000_000),
            Value::TimestampMs(1_700_000_000_123),
            Value::TimestampMs(i64::MIN),
            Value::TimestampMs(i64::MAX),
        ];

        let mut buf = [0u8; 512];
        let mut decoded = Vec::new();
        for value in &lossless_values {
            let key = value_to_canonical_key(value).expect("invariant: canonical key");
            let written = encode_ordered_key(&key, &mut buf).expect("invariant: fits in scratch");
            decode_lossless_ordered_tuple(&buf[..written], 1, &mut decoded)
                .expect("invariant: lossless round-trip");
            assert_eq!(decoded.as_slice(), std::slice::from_ref(value));
            assert!(
                value_sorts_alone_for_covering(value),
                "expected value to sort alone: {value:?}"
            );
        }

        // Composite tuple round-trip: (Text, Boolean, Timestamp, Integer, Null).
        let tuple = vec![
            Value::text("proj\0alpha"),
            Value::Boolean(false),
            Value::Timestamp(1_750_000_000),
            Value::Integer(99_001),
            Value::Null,
        ];
        let mut len = 0usize;
        for value in &tuple {
            let key = value_to_canonical_key(value).expect("invariant: canonical key");
            len += encode_ordered_key(&key, &mut buf[len..]).expect("invariant: fits");
        }
        decode_lossless_ordered_tuple(&buf[..len], tuple.len(), &mut decoded)
            .expect("invariant: composite tuple round-trip");
        assert_eq!(decoded, tuple);

        // Negative space: truncated tuple, trailing byte, wrong arity, SCAN_REQUIRED,
        // invalid boolean byte, malformed NUL escape, floats (-0.0, 0.0, 1.5), huge Timestamp.
        assert!(
            decode_lossless_ordered_tuple(&buf[..len - 1], tuple.len(), &mut decoded).is_none()
        );
        let mut with_extra = buf[..len].to_vec();
        with_extra.push(0);
        assert!(decode_lossless_ordered_tuple(&with_extra, tuple.len(), &mut decoded).is_none());
        assert!(
            decode_lossless_ordered_tuple(&buf[..len], tuple.len() - 1, &mut decoded).is_none()
        );
        assert!(
            decode_lossless_ordered_tuple(&[ORDERED_KEY_SCAN_REQUIRED_TAG], 1, &mut decoded)
                .is_none()
        );
        assert!(decode_lossless_ordered_tuple(&[1, 2], 1, &mut decoded).is_none());
        assert!(decode_lossless_ordered_tuple(&[6, b'a', 0, 1, 0, 0], 1, &mut decoded).is_none());
        assert!(decode_lossless_ordered_tuple(&[6, b'a', b'b'], 1, &mut decoded).is_none());

        for float_val in [Value::Float(0.0), Value::Float(-0.0), Value::Float(1.5)] {
            let key = value_to_canonical_key(&float_val).expect("invariant: finite float key");
            let written = encode_ordered_key(&key, &mut buf).expect("invariant: fits");
            assert!(
                decode_lossless_ordered_tuple(&buf[..written], 1, &mut decoded).is_none(),
                "float must fail closed: {float_val:?}"
            );
            assert!(!value_sorts_alone_for_covering(&float_val));
        }
        assert!(!value_sorts_alone_for_covering(&Value::Float(f64::NAN)));
        assert!(!value_sorts_alone_for_covering(&Value::Timestamp(
            1i64 << 53
        )));
        assert!(!value_sorts_alone_for_covering(&Value::Timestamp(
            -(1i64 << 53)
        )));
        assert!(value_sorts_alone_for_covering(&Value::Timestamp(
            (1i64 << 53) - 1
        )));
    }
}
