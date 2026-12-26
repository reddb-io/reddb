//! The tables that the subqueries of a statement read.

use reddb_rql::ast::{QueryExpr, TableQuery};

use super::authz::privilege::collect_nested_reads;
use super::impl_core::collect_table_refs;
use super::RedDBRuntime;
use crate::RedDBResult;

impl RedDBRuntime {
    /// The tables that the subqueries of a statement read.
    pub(crate) fn tables_of_subqueries(&self, expr: &QueryExpr) -> RedDBResult<Vec<String>> {
        let mut names = Vec::new();
        if matches!(
            expr,
            QueryExpr::Table(_) | QueryExpr::Update(_) | QueryExpr::Delete(_)
        ) {
            collect_nested_reads(expr, &mut names);
        }
        if names.is_empty() {
            return Ok(names);
        }
        self.stored_tables(names)
    }

    /// The same names, with the tables behind each view in its place.
    pub(super) fn stored_tables(&self, names: Vec<String>) -> RedDBResult<Vec<String>> {
        let mut tables = Vec::new();
        for name in names {
            let read = self.rewrite_view_refs(QueryExpr::Table(TableQuery::new(&name)))?;
            let mut behind = collect_table_refs(&read);
            collect_nested_reads(&read, &mut behind);
            for table in behind {
                if !tables.contains(&table) {
                    tables.push(table);
                }
            }
        }
        Ok(tables)
    }
}
