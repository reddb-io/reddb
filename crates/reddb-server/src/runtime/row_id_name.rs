//! `_entity_id`, an earlier name of `rid`, in the condition of a statement.
//!
//! `SELECT * FROM t WHERE _entity_id = 7` finds the row with that ID. So the
//! same condition must mean the same in every other `SELECT`, `UPDATE` and
//! `DELETE` on one table.
//!
//! A table can have a column with this name, and a row can have such a field.
//! Then the name means that value.

use reddb_rql::ast::{visit_expr, Expr, FieldRef, Filter, QueryExpr, TableSource};
use reddb_rql::parser::for_each_column;
use reddb_rql::sql_lowering::expr_to_filter;

use super::keyword_columns::column_names;
use super::RedDBRuntime;
use crate::api::RedDBResult;
use crate::catalog::CollectionModel;

const ENTITY_ID: &str = "_entity_id";
/// At most this many bytes of stored rows in memory at once.
const READ_BYTES: usize = 4 * 1024 * 1024;

impl RedDBRuntime {
    /// Whether `table` is known to have a column or a field `_entity_id`,
    /// without a look at the rows.
    pub(super) fn has_entity_id_column(&self, table: &str) -> bool {
        let db = self.db();
        db.collection_contract_arc(table)
            .is_some_and(|contract| column_names(&contract).any(|name| name == ENTITY_ID))
            || db
                .store()
                .get_collection(table)
                .is_some_and(|rows| rows.has_observed_row_field(ENTITY_ID))
    }

    /// Write `rid` for `_entity_id` in the condition of a statement on one
    /// table. A subquery is a statement of its own.
    pub(super) fn resolve_entity_id(&self, mut expr: QueryExpr) -> RedDBResult<QueryExpr> {
        // With a second table, only a name with the table before it is clear.
        let (table, alias, alone, condition, filter) = match &mut expr {
            QueryExpr::Table(q) if matches!(q.source, None | Some(TableSource::Name(_))) => (
                &q.table,
                q.alias.as_ref(),
                true,
                &mut q.where_expr,
                &mut q.filter,
            ),
            QueryExpr::Update(q) => (
                &q.table,
                q.source.as_ref().and_then(|s| s.target_alias.as_ref()),
                q.source.is_none(),
                &mut q.where_expr,
                &mut q.filter,
            ),
            QueryExpr::Delete(q) => (
                &q.table,
                q.source.as_ref().and_then(|s| s.target_alias.as_ref()),
                q.source.is_none(),
                &mut q.where_expr,
                &mut q.filter,
            ),
            _ => return Ok(expr),
        };
        let Some(condition) = condition else {
            return Ok(expr);
        };
        let is_entity_id = |field: &FieldRef| match field {
            FieldRef::TableColumn {
                table: before,
                column,
            } if column == ENTITY_ID => {
                (before.is_empty() && alone) || before == table || Some(before) == alias
            }
            _ => false,
        };
        let mut found = false;
        visit_expr(condition, &mut |part| {
            found |= matches!(part, Expr::Column { field, .. } if is_entity_id(field));
        });
        if !found || self.entity_id_is_a_field(table)? {
            return Ok(expr);
        }
        for_each_column(condition, &mut |part| {
            if let Expr::Column { field, .. } = part {
                if is_entity_id(field) {
                    if let FieldRef::TableColumn { column, .. } = field {
                        *column = "rid".to_string();
                    }
                }
            }
        });
        *filter = Some(expr_to_filter(condition));
        Ok(expr)
    }

    /// Whether `_entity_id` is something else than the row ID in `table`. Also
    /// for a name that is no stored collection, such as a view.
    fn entity_id_is_a_field(&self, table: &str) -> RedDBResult<bool> {
        let db = self.db();
        let Some(rows) = db.store().get_collection(table) else {
            return Ok(true);
        };
        if self.has_entity_id_column(table) {
            return Ok(true);
        }
        let only_columns = db
            .collection_contract_arc(table)
            .is_some_and(|contract| contract.declared_model == CollectionModel::TABLE);
        if only_columns && !rows.has_backing() {
            return Ok(false);
        }
        // Nobody keeps the names of the fields in documents, nor in rows that
        // are only on disk.
        let has_field = Filter::IsNotNull(FieldRef::column("", ENTITY_ID));
        let _budget = self.query_budget_scope()?;
        let mut found = Ok(false);
        rows.try_for_each_entity(READ_BYTES, |entity| {
            found = super::query_budget::charge(1).map(|()| {
                super::impl_core::entity_visible_under_current_snapshot(entity)
                    && super::query_exec::evaluate_entity_filter_with_db(
                        Some(&db),
                        entity,
                        &has_field,
                        table,
                        table,
                    )
            });
            matches!(found, Ok(false))
        })?;
        found
    }
}
