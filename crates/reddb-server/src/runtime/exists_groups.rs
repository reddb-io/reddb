//! The kept rows of an `EXISTS` subquery, found by the value of one column.
//!
//! `EXISTS (SELECT … FROM inner WHERE inner.a = outer.b AND …)` is tested for
//! each outer row. Without help, each of these tests walks over the rows of the
//! inner table. [`RowGroups`] only chooses the rows that a test looks at. All
//! conditions still run on each of them, the row policy first, so it can't
//! accept a row that the walk refuses. Two values with the same hash only make
//! a test look at a few rows more.
//!
//! It must not leave out a row that the walk accepts. So a column gets groups
//! only when all its values are of one kind whose equality is known here, and
//! only an outer value of the same kind uses them. Everything else walks.

use super::join_filter::{visit_expr_fields, with_absent_fields, RecordRow};
use super::memory_admission::MutationMemoryReservations;
use super::RedDBRuntime;
use crate::storage::query::unified::UnifiedRecord;
use crate::RedDBResult;
use reddb_rql::ast::{BinOp, Expr, TableQuery};
use reddb_types::Value;
use std::hash::{BuildHasher, RandomState};

/// A walk over fewer rows costs less than the groups.
const ROWS_MIN: usize = 32;

#[derive(Clone, Copy, Debug, PartialEq)]
enum Kind {
    /// `INTEGER`, `BIGINT` and `UNSIGNED INTEGER` compare as whole numbers.
    Whole,
    Text,
    Uuid,
}

pub(super) struct RowGroups {
    table: String,
    alias: Option<String>,
    column: Expr,
    kind: Kind,
    hasher: RandomState,
    /// The hash of the value and the place of its row, in this order. So the
    /// rows of one value keep the order in which the walk meets them.
    places: Vec<(u64, u32)>,
}

impl RowGroups {
    /// Groups of `rows`, which `inner` reads, for the column that tells them
    /// apart best. `None` when each test has to walk.
    pub(super) fn build(
        runtime: &RedDBRuntime,
        rows: &[UnifiedRecord],
        inner: &TableQuery,
        memory: &mut MutationMemoryReservations<'_>,
    ) -> RedDBResult<Option<Self>> {
        #[cfg(test)]
        if super::exists_groups_tests::WALK.with(std::cell::Cell::get) {
            return Ok(None);
        }
        if rows.len() < ROWS_MIN || u32::try_from(rows.len()).is_err() {
            return Ok(None);
        }
        let mut columns: Vec<&Expr> = Vec::new();
        for (column, _) in comparisons(inner) {
            if !columns.contains(&column) {
                columns.push(column);
            }
        }
        let mut best: Option<(usize, Self)> = None;
        for column in columns {
            let bytes = (rows.len() * std::mem::size_of::<(u64, u32)>()) as u64;
            // Without room for the groups the statement still has its answer.
            if memory.admit_growth(bytes, "exists groups").is_err() {
                break;
            }
            let Some(groups) = Self::of_column(runtime, rows, inner, column)? else {
                continue;
            };
            let values = groups.places.chunk_by(|a, b| a.0 == b.0).count();
            if best.as_ref().is_none_or(|(most, _)| values > *most) {
                best = Some((values, groups));
            }
        }
        Ok(best.map(|(_, groups)| groups))
    }

    fn of_column(
        runtime: &RedDBRuntime,
        rows: &[UnifiedRecord],
        inner: &TableQuery,
        column: &Expr,
    ) -> RedDBResult<Option<Self>> {
        let db = runtime.inner.db.snapshot();
        let (table, alias) = (Some(inner.table.as_str()), inner.alias.as_deref());
        let hasher = RandomState::new();
        let mut kind = None;
        let mut places = Vec::with_capacity(rows.len());
        for (place, record) in rows.iter().enumerate() {
            super::function_budget::charge(1)?;
            // The value that the condition itself sees.
            let record = with_absent_fields(Some(&db), record, table, alias, |visit| {
                visit_expr_fields(column, visit)
            });
            let row = RecordRow {
                db: Some(&db),
                record: record.as_ref(),
                table_name: table,
                table_alias: alias,
                regex_cache: None,
                exists: None,
            };
            let Ok(value) = crate::storage::query::evaluator::evaluate(column, &row) else {
                return Ok(None);
            };
            // `NULL = value` is not true for any value.
            if value.is_null() {
                continue;
            }
            let Some((of, hash)) = hash(&hasher, &value) else {
                return Ok(None);
            };
            if *kind.get_or_insert(of) != of {
                return Ok(None);
            }
            places.push((hash, place as u32));
        }
        let Some(kind) = kind else {
            return Ok(None);
        };
        places.sort_unstable();
        Ok(Some(Self {
            table: inner.table.clone(),
            alias: inner.alias.clone(),
            column: column.clone(),
            kind,
            hasher,
            places,
        }))
    }

    /// The places of the rows that can pass `inner` with the outer values
    /// `params`. `None` when these groups are for another subquery, or when the
    /// test has to walk.
    pub(super) fn places(
        &self,
        inner: &TableQuery,
        params: &[Value],
    ) -> Option<impl Iterator<Item = usize> + '_> {
        if self.table != inner.table || self.alias != inner.alias {
            return None;
        }
        let (_, index) = comparisons(inner).find(|(column, _)| **column == self.column)?;
        let value = params.get(index)?;
        let found = if value.is_null() {
            &self.places[..0]
        } else {
            let (kind, hash) = hash(&self.hasher, value)?;
            if kind != self.kind {
                return None;
            }
            let begin = self.places.partition_point(|(other, _)| *other < hash);
            let rest = &self.places[begin..];
            &rest[..rest.partition_point(|(other, _)| *other == hash)]
        };
        Some(found.iter().map(|(_, place)| *place as usize))
    }
}

/// `column = outer value` for each condition of `inner` that all rows must
/// pass. `bind_exists` has put a parameter in the place of each outer value.
fn comparisons(inner: &TableQuery) -> impl Iterator<Item = (&Expr, usize)> {
    let mut pending: Vec<&Expr> = inner.where_expr.iter().collect();
    std::iter::from_fn(move || {
        while let Some(part) = pending.pop() {
            let Expr::BinaryOp { op, lhs, rhs, .. } = part else {
                continue;
            };
            match (op, lhs.as_ref(), rhs.as_ref()) {
                (BinOp::And, lhs, rhs) => pending.extend([rhs, lhs]),
                (BinOp::Eq, column @ Expr::Column { .. }, Expr::Parameter { index, .. })
                | (BinOp::Eq, Expr::Parameter { index, .. }, column @ Expr::Column { .. }) => {
                    return Some((column, *index));
                }
                _ => {}
            }
        }
        None
    })
}

/// Equal values of one kind have the same hash.
fn hash(hasher: &RandomState, value: &Value) -> Option<(Kind, u64)> {
    Some(match value {
        Value::Integer(n) | Value::BigInt(n) => (Kind::Whole, hasher.hash_one(i128::from(*n))),
        Value::UnsignedInteger(n) => (Kind::Whole, hasher.hash_one(i128::from(*n))),
        Value::Text(text) => (Kind::Text, hasher.hash_one(text.as_bytes())),
        Value::Uuid(id) => (Kind::Uuid, hasher.hash_one(id)),
        _ => return None,
    })
}
