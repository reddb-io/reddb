use reddb_rql::ast::AlterOperation;
use reddb_types::Value;

use super::index_store::index_field_value_from_entity;
use super::*;
use crate::catalog::CollectionModel;
use crate::physical::CollectionContract;
use crate::storage::unified::{EntityData, SegmentManager};

impl RedDBRuntime {
    pub(super) fn check_rows_have_values(
        &self,
        table: &str,
        operations: &[AlterOperation],
        before: Option<&CollectionContract>,
        after: &CollectionContract,
        rows: &SegmentManager,
    ) -> RedDBResult<()> {
        #[cfg(test)]
        if super::old_index_entries::write_old_trees() {
            return Ok(());
        }
        let old_column = |name: &str| {
            let mut columns = before?.declared_columns.iter();
            columns.find(|column| column.name == name)
        };
        let is_set = |name: &str| {
            operations.iter().any(|operation| {
                matches!(
                    operation,
                    AlterOperation::SetColumnNotNull { column, not_null: true } if column == name
                )
            })
        };
        let is_added_without_default = |name: &str| {
            operations.iter().any(|operation| {
                matches!(
                    operation,
                    AlterOperation::AddColumn(column) if column.name == name && column.default.is_none()
                )
            })
        };
        let columns: Vec<&str> = after
            .declared_columns
            .iter()
            .filter(|column| column.not_null || column.primary_key)
            .filter(|column| !column.generated.as_ref().is_some_and(|of| of.is_virtual()))
            .map(|column| column.name.as_str())
            .filter(|&name| match old_column(name) {
                Some(old) => !old.not_null && !old.primary_key && is_set(name),
                None => is_added_without_default(name),
            })
            .collect();
        if columns.is_empty() {
            return Ok(());
        }

        let is_document = after.declared_model == CollectionModel::Document;
        let common_schema = rows.column_schema();
        let snapshots = self.snapshot_manager();
        let mut without_value = vec![0_u64; columns.len()];
        let mut uncommitted = false;
        rows.try_for_each_entity_unordered(usize::MAX, |entity| {
            let EntityData::Row(row) = &entity.data else {
                return true;
            };
            let is_removed = entity.xmax != 0
                && !snapshots.is_active(entity.xmax)
                && !snapshots.is_aborted(entity.xmax);
            if is_removed || snapshots.is_aborted(entity.xmin) {
                return true;
            }
            let schema = row.schema.as_ref().or(common_schema.as_ref());
            for (&column, count) in columns.iter().zip(&mut without_value) {
                let value = index_field_value_from_entity(
                    column,
                    is_document,
                    entity.logical_id(),
                    |name| match &row.named {
                        Some(named) => named.get(name),
                        None => {
                            let place = schema?.iter().position(|column| column == name)?;
                            row.columns.get(place)
                        }
                    },
                );
                if value.is_none_or(|value| value.is_null()) {
                    *count += 1;
                    uncommitted |=
                        snapshots.is_active(entity.xmin) || snapshots.is_active(entity.xmax);
                }
            }
            !uncommitted
        })?;
        if uncommitted {
            return Err(RedDBError::Query(format!(
                "serialization conflict: table '{table}' has uncommitted rows; retry the schema change"
            )));
        }
        let found = columns
            .iter()
            .zip(without_value)
            .find(|(_, count)| *count != 0);
        let Some((column, count)) = found else {
            return Ok(());
        };
        let rows = if count == 1 { "row has" } else { "rows have" };
        let help = match old_column(column) {
            Some(_) => "Give them a value first",
            None => "Add the column with a DEFAULT, or without NOT NULL",
        };
        Err(RedDBError::Query(format!(
            "column '{column}' in '{table}' can't be NOT NULL: {count} {rows} no value in it. {help}"
        )))
    }
}

#[cfg(test)]
mod tests;
