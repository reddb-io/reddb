//! `BatchFilter` — predicate evaluation on a columnar batch.
//!
//! Produces a bitmap of surviving rows, then hands it to
//! [`ColumnBatch::take`]. The predicate surface intentionally
//! handles the common shapes (compare column-to-literal, boolean
//! combinators) without dragging the full SQL AST into the batch
//! module.

use std::ops::Range;

use super::super::column_batch::{ColumnBatch, ColumnVector};

#[derive(Debug, Clone)]
pub enum Predicate {
    Eq { column: usize, value: Literal },
    NotEq { column: usize, value: Literal },
    Lt { column: usize, value: Literal },
    LtEq { column: usize, value: Literal },
    Gt { column: usize, value: Literal },
    GtEq { column: usize, value: Literal },
    And(Vec<Predicate>),
    Or(Vec<Predicate>),
    Not(Box<Predicate>),
    All,
}

#[derive(Debug, Clone)]
pub enum Literal {
    Int64(i64),
    Float64(f64),
    Bool(bool),
    Text(String),
}

impl Predicate {
    /// Collect every distinct batch column index referenced by this predicate,
    /// sorted in ascending order. Used by Polars-style lazy decoding so only
    /// predicate columns are decompressed before row filtering.
    pub fn referenced_columns(&self) -> Vec<usize> {
        let mut cols = Vec::new();
        self.collect_columns(&mut cols);
        cols.sort_unstable();
        cols.dedup();
        cols
    }

    fn collect_columns(&self, out: &mut Vec<usize>) {
        match self {
            Predicate::Eq { column, .. }
            | Predicate::NotEq { column, .. }
            | Predicate::Lt { column, .. }
            | Predicate::LtEq { column, .. }
            | Predicate::Gt { column, .. }
            | Predicate::GtEq { column, .. } => out.push(*column),
            Predicate::And(children) | Predicate::Or(children) => {
                for child in children {
                    child.collect_columns(out);
                }
            }
            Predicate::Not(inner) => inner.collect_columns(out),
            Predicate::All => {}
        }
    }

    /// Rewrite column indices according to `mapping` (`old_col -> Some(new_col)`).
    /// Returns `None` if any referenced column is absent from `mapping`.
    pub fn remap_columns(&self, mapping: &[Option<usize>]) -> Option<Predicate> {
        match self {
            Predicate::Eq { column, value } => Some(Predicate::Eq {
                column: (*mapping.get(*column)?)?,
                value: value.clone(),
            }),
            Predicate::NotEq { column, value } => Some(Predicate::NotEq {
                column: (*mapping.get(*column)?)?,
                value: value.clone(),
            }),
            Predicate::Lt { column, value } => Some(Predicate::Lt {
                column: (*mapping.get(*column)?)?,
                value: value.clone(),
            }),
            Predicate::LtEq { column, value } => Some(Predicate::LtEq {
                column: (*mapping.get(*column)?)?,
                value: value.clone(),
            }),
            Predicate::Gt { column, value } => Some(Predicate::Gt {
                column: (*mapping.get(*column)?)?,
                value: value.clone(),
            }),
            Predicate::GtEq { column, value } => Some(Predicate::GtEq {
                column: (*mapping.get(*column)?)?,
                value: value.clone(),
            }),
            Predicate::And(children) => {
                let mut remapped = Vec::with_capacity(children.len());
                for child in children {
                    remapped.push(child.remap_columns(mapping)?);
                }
                Some(Predicate::And(remapped))
            }
            Predicate::Or(children) => {
                let mut remapped = Vec::with_capacity(children.len());
                for child in children {
                    remapped.push(child.remap_columns(mapping)?);
                }
                Some(Predicate::Or(remapped))
            }
            Predicate::Not(inner) => Some(Predicate::Not(Box::new(inner.remap_columns(mapping)?))),
            Predicate::All => Some(Predicate::All),
        }
    }
}

/// Compact selection vector of surviving row indices (`u32` offsets within a
/// batch or morsel) for Polars-style late materialization.
///
/// Carrying surviving indices instead of immediately slicing every column lets
/// downstream operators skip decoding non-predicate columns on empty blocks
/// and materialize only surviving rows when selectivity is low.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SelectionVector {
    indices: Vec<u32>,
    total_rows: usize,
}

impl SelectionVector {
    /// Construct a selection vector selecting every row in `range`.
    pub fn all(range: Range<usize>) -> Self {
        let total_rows = range.end.saturating_sub(range.start);
        let indices = range.map(|i| i as u32).collect();
        Self {
            indices,
            total_rows,
        }
    }

    /// Construct an empty selection vector for a range of `total_rows`.
    pub fn empty(total_rows: usize) -> Self {
        Self {
            indices: Vec::new(),
            total_rows,
        }
    }

    /// Construct from pre-filtered row indices (sorted ascending).
    pub fn from_indices(indices: Vec<u32>, total_rows: usize) -> Self {
        Self {
            indices,
            total_rows,
        }
    }

    /// Build a compact selection vector from a boolean mask starting at `base_row`.
    pub fn from_mask(base_row: usize, mask: &[bool]) -> Self {
        let mut indices = Vec::new();
        for (offset, &keep) in mask.iter().enumerate() {
            if keep {
                indices.push((base_row + offset) as u32);
            }
        }
        Self {
            indices,
            total_rows: mask.len(),
        }
    }

    #[inline]
    pub fn as_slice(&self) -> &[u32] {
        &self.indices
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.indices.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.indices.is_empty()
    }

    #[inline]
    pub fn total_rows(&self) -> usize {
        self.total_rows
    }

    /// Fraction of rows surviving (`0.0..=1.0`).
    #[inline]
    pub fn selectivity(&self) -> f64 {
        if self.total_rows == 0 {
            0.0
        } else {
            self.indices.len() as f64 / self.total_rows as f64
        }
    }

    /// Convert to `Vec<usize>` for [`ColumnBatch::take`].
    pub fn to_usize_indices(&self) -> Vec<usize> {
        self.indices.iter().map(|&i| i as usize).collect()
    }

    /// Expand back into a boolean mask aligned to `base_row..(base_row + total_rows)`.
    pub fn to_local_mask(&self, base_row: usize) -> Vec<bool> {
        let mut mask = vec![false; self.total_rows];
        for &idx in &self.indices {
            let local = (idx as usize).saturating_sub(base_row);
            if local < mask.len() {
                mask[local] = true;
            }
        }
        mask
    }
}

/// Evaluate `predicate` over `range`, returning a compact [`SelectionVector`]
/// of surviving absolute batch row indices.
///
/// For `Predicate::And`, evaluates children sequentially and short-circuits
/// immediately once the active index list becomes empty — subsequent conjuncts
/// only probe rows that survived earlier terms (Polars-style conjunctive
/// active-set narrowing).
pub fn evaluate_selection_vector(
    batch: &ColumnBatch,
    range: Range<usize>,
    predicate: &Predicate,
) -> SelectionVector {
    let start = range.start.min(batch.len());
    let end = range.end.min(batch.len());
    let n = end.saturating_sub(start);
    if n == 0 {
        return SelectionVector::empty(0);
    }
    match predicate {
        Predicate::All => SelectionVector::all(start..end),
        Predicate::And(children) => {
            if children.is_empty() {
                return SelectionVector::all(start..end);
            }
            let mut active = evaluate_selection_vector(batch, start..end, &children[0]).indices;
            for child in &children[1..] {
                if active.is_empty() {
                    break;
                }
                retain_matching_indices(batch, &mut active, child);
            }
            SelectionVector::from_indices(active, n)
        }
        _ => {
            let mask = evaluate_predicate_range(batch, start..end, predicate);
            SelectionVector::from_mask(start, &mask)
        }
    }
}

fn eval_predicate_at_row(batch: &ColumnBatch, row: usize, predicate: &Predicate) -> bool {
    match predicate {
        Predicate::All => true,
        Predicate::Eq { column, value } => cmp_cell(batch, row, *column, value, |a, b| a == b),
        Predicate::NotEq { column, value } => cmp_cell(batch, row, *column, value, |a, b| a != b),
        Predicate::Lt { column, value } => cmp_cell(batch, row, *column, value, |a, b| a < b),
        Predicate::LtEq { column, value } => cmp_cell(batch, row, *column, value, |a, b| a <= b),
        Predicate::Gt { column, value } => cmp_cell(batch, row, *column, value, |a, b| a > b),
        Predicate::GtEq { column, value } => cmp_cell(batch, row, *column, value, |a, b| a >= b),
        Predicate::And(children) => children
            .iter()
            .all(|child| eval_predicate_at_row(batch, row, child)),
        Predicate::Or(children) => children
            .iter()
            .any(|child| eval_predicate_at_row(batch, row, child)),
        Predicate::Not(inner) => !eval_predicate_at_row(batch, row, inner),
    }
}

fn retain_matching_indices(batch: &ColumnBatch, active: &mut Vec<u32>, predicate: &Predicate) {
    match predicate {
        Predicate::All => {}
        Predicate::And(children) => {
            for child in children {
                if active.is_empty() {
                    break;
                }
                retain_matching_indices(batch, active, child);
            }
        }
        Predicate::Eq { column, value } => {
            retain_cmp_indices(batch, active, *column, value, |a, b| a == b);
        }
        Predicate::NotEq { column, value } => {
            retain_cmp_indices(batch, active, *column, value, |a, b| a != b);
        }
        Predicate::Lt { column, value } => {
            retain_cmp_indices(batch, active, *column, value, |a, b| a < b);
        }
        Predicate::LtEq { column, value } => {
            retain_cmp_indices(batch, active, *column, value, |a, b| a <= b);
        }
        Predicate::Gt { column, value } => {
            retain_cmp_indices(batch, active, *column, value, |a, b| a > b);
        }
        Predicate::GtEq { column, value } => {
            retain_cmp_indices(batch, active, *column, value, |a, b| a >= b);
        }
        Predicate::Or(_) | Predicate::Not(_) => {
            active.retain(|&row| eval_predicate_at_row(batch, row as usize, predicate));
        }
    }
}

fn retain_cmp_indices<F>(
    batch: &ColumnBatch,
    active: &mut Vec<u32>,
    column: usize,
    value: &Literal,
    op: F,
) where
    F: Fn(std::cmp::Ordering, std::cmp::Ordering) -> bool,
{
    let Some(col) = batch.columns.get(column) else {
        active.clear();
        return;
    };
    active.retain(|&row_u32| cmp_vector_cell(col, row_u32 as usize, value, &op));
}

#[inline]
fn cmp_cell<F>(batch: &ColumnBatch, row: usize, column: usize, value: &Literal, op: F) -> bool
where
    F: Fn(std::cmp::Ordering, std::cmp::Ordering) -> bool,
{
    let Some(col) = batch.columns.get(column) else {
        return false;
    };
    cmp_vector_cell(col, row, value, &op)
}

#[inline]
fn cmp_vector_cell<F>(col: &ColumnVector, row: usize, value: &Literal, op: &F) -> bool
where
    F: Fn(std::cmp::Ordering, std::cmp::Ordering) -> bool,
{
    if !col.is_valid(row) {
        return false;
    }
    match (col, value) {
        (ColumnVector::Int64 { data, .. }, Literal::Int64(v)) => {
            op(data[row].cmp(v), std::cmp::Ordering::Equal)
        }
        (ColumnVector::Float64 { data, .. }, Literal::Float64(v)) => data[row]
            .partial_cmp(v)
            .map(|ord| op(ord, std::cmp::Ordering::Equal))
            .unwrap_or(false),
        (ColumnVector::Float64 { data, .. }, Literal::Int64(v)) => data[row]
            .partial_cmp(&(*v as f64))
            .map(|ord| op(ord, std::cmp::Ordering::Equal))
            .unwrap_or(false),
        (ColumnVector::Int64 { data, .. }, Literal::Float64(v)) => (data[row] as f64)
            .partial_cmp(v)
            .map(|ord| op(ord, std::cmp::Ordering::Equal))
            .unwrap_or(false),
        (ColumnVector::Bool { data, .. }, Literal::Bool(v)) => {
            op(data[row].cmp(v), std::cmp::Ordering::Equal)
        }
        (ColumnVector::Text { data, .. }, Literal::Text(v)) => op(
            data[row].as_str().cmp(v.as_str()),
            std::cmp::Ordering::Equal,
        ),
        _ => false,
    }
}

pub fn batch_filter(batch: &ColumnBatch, predicate: &Predicate) -> ColumnBatch {
    let sel = evaluate_selection_vector(batch, 0..batch.len(), predicate);
    batch.take(&sel.to_usize_indices())
}

/// Evaluate `predicate` over the half-open row slice `range` of `batch`,
/// returning a compact L2-resident boolean selection mask of length
/// `end.saturating_sub(start)`. Zero batch copying.
pub fn evaluate_predicate_range(
    batch: &ColumnBatch,
    range: Range<usize>,
    predicate: &Predicate,
) -> Vec<bool> {
    let start = range.start.min(batch.len());
    let end = range.end.min(batch.len());
    let n = end.saturating_sub(start);
    if n == 0 {
        return Vec::new();
    }
    match predicate {
        Predicate::All => vec![true; n],
        Predicate::Eq { column, value } => {
            cmp_vec_range(batch, start..end, *column, value, |a, b| a == b)
        }
        Predicate::NotEq { column, value } => {
            cmp_vec_range(batch, start..end, *column, value, |a, b| a != b)
        }
        Predicate::Lt { column, value } => {
            cmp_vec_range(batch, start..end, *column, value, |a, b| a < b)
        }
        Predicate::LtEq { column, value } => {
            cmp_vec_range(batch, start..end, *column, value, |a, b| a <= b)
        }
        Predicate::Gt { column, value } => {
            cmp_vec_range(batch, start..end, *column, value, |a, b| a > b)
        }
        Predicate::GtEq { column, value } => {
            cmp_vec_range(batch, start..end, *column, value, |a, b| a >= b)
        }
        Predicate::And(children) => {
            let mut acc = vec![true; n];
            for child in children {
                let m = evaluate_predicate_range(batch, start..end, child);
                let mut any = false;
                for (i, value) in acc.iter_mut().enumerate().take(n) {
                    *value = *value && m.get(i).copied().unwrap_or(false);
                    any |= *value;
                }
                if !any {
                    break;
                }
            }
            acc
        }
        Predicate::Or(children) => {
            let mut acc = vec![false; n];
            for child in children {
                let m = evaluate_predicate_range(batch, start..end, child);
                for (i, value) in acc.iter_mut().enumerate().take(n) {
                    *value = *value || m.get(i).copied().unwrap_or(false);
                }
            }
            acc
        }
        Predicate::Not(inner) => {
            let m = evaluate_predicate_range(batch, start..end, inner);
            m.iter().map(|b| !b).collect()
        }
    }
}

fn cmp_vec_range<F>(
    batch: &ColumnBatch,
    range: Range<usize>,
    column: usize,
    value: &Literal,
    op: F,
) -> Vec<bool>
where
    F: Fn(std::cmp::Ordering, std::cmp::Ordering) -> bool,
{
    let n = range.end.saturating_sub(range.start);
    let Some(col) = batch.columns.get(column) else {
        return vec![false; n];
    };
    range
        .map(|i| {
            if !col.is_valid(i) {
                return false;
            }
            match (col, value) {
                (ColumnVector::Int64 { data, .. }, Literal::Int64(v)) => {
                    op(data[i].cmp(v), std::cmp::Ordering::Equal)
                }
                (ColumnVector::Float64 { data, .. }, Literal::Float64(v)) => data[i]
                    .partial_cmp(v)
                    .map(|ord| op(ord, std::cmp::Ordering::Equal))
                    .unwrap_or(false),
                (ColumnVector::Float64 { data, .. }, Literal::Int64(v)) => data[i]
                    .partial_cmp(&(*v as f64))
                    .map(|ord| op(ord, std::cmp::Ordering::Equal))
                    .unwrap_or(false),
                (ColumnVector::Int64 { data, .. }, Literal::Float64(v)) => (data[i] as f64)
                    .partial_cmp(v)
                    .map(|ord| op(ord, std::cmp::Ordering::Equal))
                    .unwrap_or(false),
                (ColumnVector::Bool { data, .. }, Literal::Bool(v)) => {
                    op(data[i].cmp(v), std::cmp::Ordering::Equal)
                }
                (ColumnVector::Text { data, .. }, Literal::Text(v)) => {
                    op(data[i].as_str().cmp(v.as_str()), std::cmp::Ordering::Equal)
                }
                _ => false,
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::super::super::column_batch::{ColumnKind, Field, Schema, ValueRef};
    use super::*;
    use std::sync::Arc;

    fn batch() -> ColumnBatch {
        let schema = Arc::new(Schema::new(vec![
            Field {
                name: "id".into(),
                kind: ColumnKind::Int64,
                nullable: false,
            },
            Field {
                name: "v".into(),
                kind: ColumnKind::Float64,
                nullable: false,
            },
        ]));
        ColumnBatch::new(
            schema,
            vec![
                ColumnVector::Int64 {
                    data: (0..10).collect(),
                    validity: None,
                },
                ColumnVector::Float64 {
                    data: (0..10).map(|i| i as f64).collect(),
                    validity: None,
                },
            ],
        )
    }

    #[test]
    fn filter_eq_keeps_matching_row() {
        let b = batch();
        let out = batch_filter(
            &b,
            &Predicate::Eq {
                column: 0,
                value: Literal::Int64(5),
            },
        );
        assert_eq!(out.len(), 1);
        assert_eq!(out.value(0, 0), ValueRef::Int64(5));
    }

    #[test]
    fn filter_range_via_and() {
        let b = batch();
        let out = batch_filter(
            &b,
            &Predicate::And(vec![
                Predicate::GtEq {
                    column: 0,
                    value: Literal::Int64(3),
                },
                Predicate::Lt {
                    column: 0,
                    value: Literal::Int64(7),
                },
            ]),
        );
        assert_eq!(out.len(), 4);
        for i in 0..out.len() {
            let v = out.value(i, 0).as_i64().unwrap();
            assert!(v >= 3 && v < 7);
        }
    }

    #[test]
    fn filter_or_unions_conditions() {
        let b = batch();
        let out = batch_filter(
            &b,
            &Predicate::Or(vec![
                Predicate::Eq {
                    column: 0,
                    value: Literal::Int64(0),
                },
                Predicate::Eq {
                    column: 0,
                    value: Literal::Int64(9),
                },
            ]),
        );
        assert_eq!(out.len(), 2);
        assert_eq!(out.value(0, 0), ValueRef::Int64(0));
        assert_eq!(out.value(1, 0), ValueRef::Int64(9));
    }

    #[test]
    fn filter_not_inverts_mask() {
        let b = batch();
        let out = batch_filter(
            &b,
            &Predicate::Not(Box::new(Predicate::GtEq {
                column: 0,
                value: Literal::Int64(5),
            })),
        );
        assert_eq!(out.len(), 5);
        for i in 0..out.len() {
            assert!(out.value(i, 0).as_i64().unwrap() < 5);
        }
    }

    #[test]
    fn filter_all_keeps_every_row() {
        let b = batch();
        let out = batch_filter(&b, &Predicate::All);
        assert_eq!(out.len(), b.len());
    }

    #[test]
    fn filter_type_mismatch_returns_empty() {
        let b = batch();
        let out = batch_filter(
            &b,
            &Predicate::Eq {
                column: 0,
                value: Literal::Text("nope".into()),
            },
        );
        assert_eq!(out.len(), 0);
    }

    #[test]
    fn filter_float_comparisons_handle_mixed_int_literal() {
        let b = batch();
        let out = batch_filter(
            &b,
            &Predicate::Gt {
                column: 1,
                value: Literal::Int64(4),
            },
        );
        assert_eq!(out.len(), 5);
        for i in 0..out.len() {
            assert!(out.value(i, 1).as_f64().unwrap() > 4.0);
        }
    }

    #[test]
    fn predicate_referenced_columns_and_remap_preserve_selection_vector_parity() {
        let b = batch();
        let pred = Predicate::And(vec![
            Predicate::GtEq {
                column: 1,
                value: Literal::Float64(2.0),
            },
            Predicate::Lt {
                column: 1,
                value: Literal::Float64(6.0),
            },
        ]);
        assert_eq!(pred.referenced_columns(), vec![1]);

        // Remap column 1 -> column 0 in a 1-column predicate-only sub-batch.
        let remapped = pred.remap_columns(&[None, Some(0)]).expect("remap ok");
        let sub_schema = Arc::new(b.schema.with_subset(&[1]));
        let sub_batch = ColumnBatch::new(sub_schema, vec![b.columns[1].clone()]);

        let full_sel = evaluate_selection_vector(&b, 0..b.len(), &pred);
        let sub_sel = evaluate_selection_vector(&sub_batch, 0..sub_batch.len(), &remapped);
        assert_eq!(full_sel, sub_sel);
        assert_eq!(sub_sel.as_slice(), &[2, 3, 4, 5]);
        assert!((sub_sel.selectivity() - 0.4).abs() < 1e-9);
    }

    #[test]
    fn selection_vector_short_circuits_empty_conjunction() {
        let b = batch();
        let pred = Predicate::And(vec![
            Predicate::Gt {
                column: 0,
                value: Literal::Int64(999),
            },
            Predicate::Eq {
                column: 1,
                value: Literal::Float64(1.0),
            },
        ]);
        let sel = evaluate_selection_vector(&b, 0..b.len(), &pred);
        assert!(sel.is_empty());
        assert_eq!(sel.total_rows(), b.len());
    }
}
