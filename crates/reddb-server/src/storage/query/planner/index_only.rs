use crate::storage::EntityId;
use reddb_rql::ast::Filter;
use reddb_types::{DataType, Value};
use std::collections::HashSet;

const ORDERED_KEY_SCAN_REQUIRED_TAG: u8 = 255;
const TIMESTAMP_EXACT_F64_BOUND: u64 = 1u64 << 53;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IndexOnlyDecision {
    FullCover,
    PartialCover,
    NotCovering,
}

#[derive(Debug, Clone)]
pub struct CoveringIndex {
    pub name: String,
    pub covered_columns: Vec<String>,
}

impl CoveringIndex {
    pub fn covers(&self, required: &[String]) -> bool {
        let set: HashSet<&str> = self.covered_columns.iter().map(String::as_str).collect();
        required.iter().all(|c| set.contains(c.as_str()))
    }
}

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

#[derive(Debug, Clone, Copy)]
pub struct CoveringEligibilityInput<'a> {
    pub projected_columns: &'a [String],
    pub filter_columns: &'a [String],
    pub order_columns: &'a [String],
    pub index: &'a CoveringIndex,
    pub dirty_overlay_rows: usize,
    pub total_rows: usize,
    pub has_active_transactions: bool,
    pub has_masking: bool,
    pub is_historical_snapshot: bool,
}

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

#[derive(Debug, Clone, Copy)]
pub struct CoveringSafetyState {
    pub dirty_overlay_rows: usize,
    pub total_rows: usize,
    pub has_active_transactions: bool,
    pub has_masking: bool,
    pub is_historical_snapshot: bool,
}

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

#[inline]
pub const fn is_lossless_ordered_family(family_tag: u8) -> bool {
    matches!(family_tag, 1 | 2 | 3 | 4 | 6 | 8 | 28)
}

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

#[derive(Debug, Clone)]
pub struct CoveringKeyRow {
    pub entity_id: EntityId,
    pub values: Vec<Value>,
}

#[derive(Debug, Clone, Copy)]
pub struct CoveringOrderClause<'a> {
    pub column: &'a str,
    pub ascending: bool,
    pub nulls_first: bool,
}

pub struct CoveringScanRequest<'a> {
    pub table: &'a str,
    pub projected_columns: &'a [String],
    pub filter_columns: &'a [String],
    pub order_columns: &'a [String],
    pub filter: Option<&'a Filter>,
    pub order_by: &'a [CoveringOrderClause<'a>],
    pub offset: usize,
    pub limit: Option<usize>,
}

pub struct CoveringScanOutput {
    pub index_name: String,
    pub index_columns: Vec<String>,
    pub rows: Vec<CoveringKeyRow>,
    pub order_satisfied: bool,
    pub dirty_reconciled: u64,
}

pub fn decide(
    projected: &[String],
    filter_cols: &[String],
    index: &CoveringIndex,
    all_visible_fraction: f64,
) -> IndexOnlyDecision {
    let mut required: Vec<String> = Vec::with_capacity(projected.len() + filter_cols.len());
    required.extend(projected.iter().cloned());
    required.extend(filter_cols.iter().cloned());

    if !index.covers(&required) {
        return IndexOnlyDecision::NotCovering;
    }
    if all_visible_fraction >= 0.999 {
        IndexOnlyDecision::FullCover
    } else {
        IndexOnlyDecision::PartialCover
    }
}

pub fn speedup_factor(decision: IndexOnlyDecision, all_visible_fraction: f64) -> f64 {
    match decision {
        IndexOnlyDecision::NotCovering => 1.0,
        IndexOnlyDecision::FullCover => 5.0,
        IndexOnlyDecision::PartialCover => 1.0 + 4.0 * all_visible_fraction.clamp(0.0, 1.0),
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
