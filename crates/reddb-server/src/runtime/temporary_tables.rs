//! Private relational catalog owned by a PostgreSQL connection.

use super::authz::privilege::collect_nested_read_tables;
use super::impl_core_result_cache_scopes::collect_table_refs;
use super::{RedDBRuntime, RuntimeQueryResult};
use crate::{RedDBError, RedDBResult};
use reddb_rql::ast::{InsertEntityType, QueryExpr};
use reddb_types::Value;
use std::collections::HashSet;

#[derive(Default)]
pub(crate) struct TemporaryTables {
    // A private in-memory runtime keeps table data and schema out of the
    // primary catalog, result cache, persistent WAL and replica stream.
    engine: Option<RedDBRuntime>,
    names: HashSet<String>,
}

impl TemporaryTables {
    pub(crate) fn try_execute(
        &mut self,
        primary: &RedDBRuntime,
        sql: &str,
        parameters: &[Value],
    ) -> RedDBResult<Option<RuntimeQueryResult>> {
        let start = sql.trim_start();
        if self.names.is_empty()
            && !start
                .get(..6)
                .is_some_and(|verb| verb.eq_ignore_ascii_case("CREATE"))
            && !start.starts_with("--")
            && !start.starts_with("/*")
        {
            return Ok(None);
        }
        let Ok(Some(parsed)) =
            reddb_rql::parser::parse_pg_temporary_sql(sql, !self.names.is_empty())
        else {
            return Ok(None);
        };
        let mut expr = parsed.query;
        if let QueryExpr::CreateTable(table) = &mut expr {
            if !table.temporary {
                return Ok(None);
            }
            reject_transaction(primary)?;
            if table.name.contains('.') || table.name == "any" || table.name.starts_with("__subq_")
            {
                return Err(RedDBError::Query(
                    "temporary tables require an unqualified relation name".into(),
                ));
            }
            primary.check_write(super::write_gate::WriteKind::Ddl)?;
            primary
                .check_query_privilege(&QueryExpr::CreateTable(table.clone()))
                .map_err(RedDBError::Query)?;
            if self.engine.is_none() {
                self.engine = Some(RedDBRuntime::in_memory()?);
            }
            let engine = self.engine.as_ref().expect("temporary runtime initialized");
            table.temporary = false;
            let mut result = engine.execute_create_table(sql, table)?;
            self.names.insert(table.name.clone());
            result.statement_type = "create table";
            return Ok(Some(result));
        }

        let Some(engine) = self.engine.as_ref() else {
            return Ok(None);
        };
        let mut refs = relation_refs(&expr);
        if let Some(with) = &parsed.with_clause {
            for cte in &with.ctes {
                refs.extend(relation_refs(&cte.query));
            }
        }
        if !refs.iter().any(|name| self.names.contains(name)) {
            return Ok(None);
        }
        if parsed.with_clause.is_some() || refs.iter().any(|name| !self.names.contains(name)) {
            return Err(unsupported(
                "queries combining temporary and persistent relations or CTEs",
            ));
        }
        reject_transaction(primary)?;

        if !parameters.is_empty() {
            expr = reddb_engine::query::parameters::bind(&expr, parameters)
                .map_err(|err| RedDBError::Query(err.to_string()))?;
        }
        match &mut expr {
            QueryExpr::DropTable(table) => {
                let mut result = engine.execute_drop_table(sql, table)?;
                self.names.remove(&table.name);
                if self.names.is_empty() {
                    self.engine = None;
                }
                result.statement_type = "drop table";
                return Ok(Some(result));
            }
            QueryExpr::Truncate(table) => return engine.execute_truncate(sql, table).map(Some),
            QueryExpr::Insert(insert)
                if insert.entity_type == InsertEntityType::Row && insert.columns.is_empty() =>
            {
                // PostgreSQL positional inserts use the declared column order.
                let contract = engine
                    .db()
                    .collection_contract_arc(&insert.table)
                    .ok_or_else(|| RedDBError::NotFound(insert.table.clone()))?;
                let width = insert.values.first().map_or(0, Vec::len);
                if width > contract.declared_columns.len()
                    || insert.values.iter().any(|values| values.len() != width)
                {
                    return Err(RedDBError::Query(
                        "INSERT value count does not match temporary table columns".into(),
                    ));
                }
                insert.columns = contract
                    .declared_columns
                    .iter()
                    .take(width)
                    .map(|column| column.name.clone())
                    .collect();
            }
            QueryExpr::Table(_)
            | QueryExpr::Join(_)
            | QueryExpr::Insert(_)
            | QueryExpr::Update(_)
            | QueryExpr::Delete(_) => {}
            _ => return Err(unsupported("this statement on a temporary table")),
        }
        engine.execute_prepared_query(sql, expr).map(Some)
    }
}

fn relation_refs(expr: &QueryExpr) -> Vec<String> {
    let mut names = collect_table_refs(expr);
    collect_nested_read_tables(expr, &mut names);
    names
}

fn reject_transaction(primary: &RedDBRuntime) -> RedDBResult<()> {
    if primary.current_xid().is_some() {
        return Err(unsupported("temporary tables in explicit transactions"));
    }
    Ok(())
}

fn unsupported(feature: &str) -> RedDBError {
    RedDBError::Query(format!("temporary tables do not support {feature}"))
}
