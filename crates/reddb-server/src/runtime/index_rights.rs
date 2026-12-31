use reddb_rql::ast::CreateIndexQuery;

use super::execution_context::row_policies_limit_caller;
use super::partial_index::extract_predicate_column_names;
use super::RedDBRuntime;
use crate::{RedDBError, RedDBResult};

impl RedDBRuntime {
    pub(super) fn check_index_rights(&self, query: &CreateIndexQuery) -> RedDBResult<()> {
        let predicate_cols: Vec<String> = query
            .predicate
            .as_deref()
            .map(|expr| extract_predicate_column_names(expr, &query.table))
            .unwrap_or_default();
        if predicate_cols.is_empty() {
            self.check_columns_read(&query.table, &query.columns)?;
        } else {
            let mut all_cols = Vec::with_capacity(query.columns.len() + predicate_cols.len());
            all_cols.extend(query.columns.iter().cloned());
            for col in &predicate_cols {
                if !all_cols.iter().any(|existing| existing == col) {
                    all_cols.push(col.clone());
                }
            }
            self.check_columns_read(&query.table, &all_cols)?;
        }
        if let Some(plan) = self.masking_plan_for_caller(&query.table) {
            if let Some(column) = predicate_cols.iter().find(|col| plan.covers(col)) {
                return Err(RedDBError::Query(format!(
                    "permission denied: column `{column}` of `{}` is masked for you, \
                     so you can't use it in a partial index predicate",
                    query.table
                )));
            }
            if query.unique {
                if let Some(column) = query.columns.iter().find(|col| plan.covers(col)) {
                    return Err(RedDBError::Query(format!(
                        "permission denied: column `{column}` of `{}` is masked for you, \
                         so you can't create a unique index on it",
                        query.table
                    )));
                }
            }
        }
        Ok(())
    }
    pub(super) fn index_covers_hidden_data(&self, query: &CreateIndexQuery) -> bool {
        (self.is_rls_enabled(&query.table) && row_policies_limit_caller())
            || self.first_masked_column(query).is_some()
    }
    fn first_masked_column(&self, query: &CreateIndexQuery) -> Option<String> {
        let plan = self.masking_plan_for_caller(&query.table)?;
        if let Some(col) = query.columns.iter().find(|column| plan.covers(column)) {
            return Some(col.clone());
        }
        query
            .predicate
            .as_deref()
            .into_iter()
            .flat_map(|expr| extract_predicate_column_names(expr, &query.table))
            .find(|column| plan.covers(column))
    }
}
