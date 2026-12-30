use reddb_rql::ast::CreateIndexQuery;

use super::execution_context::row_policies_limit_caller;
use super::RedDBRuntime;
use crate::{RedDBError, RedDBResult};

impl RedDBRuntime {
    pub(super) fn check_index_rights(&self, query: &CreateIndexQuery) -> RedDBResult<()> {
        self.check_columns_read(&query.table, &query.columns)?;
        match self.first_masked_column(query) {
            Some(column) if query.unique => Err(RedDBError::Query(format!(
                "permission denied: column `{column}` of `{}` is masked for you, \
                 so you can't create a unique index on it",
                query.table
            ))),
            _ => Ok(()),
        }
    }

    pub(super) fn index_covers_hidden_data(&self, query: &CreateIndexQuery) -> bool {
        (self.is_rls_enabled(&query.table) && row_policies_limit_caller())
            || self.first_masked_column(query).is_some()
    }

    fn first_masked_column<'q>(&self, query: &'q CreateIndexQuery) -> Option<&'q str> {
        let plan = self.masking_plan_for_caller(&query.table)?;
        let mut columns = query.columns.iter().map(String::as_str);
        columns.find(|column| plan.covers(column))
    }
}
