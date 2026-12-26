//! Private relational catalog owned by a PostgreSQL connection.

use super::authz::privilege::collect_nested_read_tables;
use super::impl_core_result_cache_scopes::collect_table_refs;
use super::{RedDBRuntime, RuntimeQueryResult};
use crate::{RedDBError, RedDBResult};
use reddb_rql::ast::{
    Expr, FieldRef, InsertEntityType, MaintenanceCommand, QueryExpr, SelectItem, Span, TableSource,
};
use reddb_types::Value;
use std::collections::HashSet;

mod ctas;

#[derive(Default)]
pub(crate) struct TemporaryTables {
    // A private in-memory runtime keeps table data and schema out of the
    // primary catalog, result cache, persistent WAL and replica stream.
    engine: Option<RedDBRuntime>,
    names: HashSet<String>,
}

impl TemporaryTables {
    pub(crate) fn mentions(&self, sql: &str) -> bool {
        use reddb_rql::{Lexer, Token};
        if self.names.is_empty() {
            return false;
        }
        let mut lexer = Lexer::new(sql);
        loop {
            let Ok(token) = lexer.next_token() else {
                return true;
            };
            match token.token {
                Token::Eof => return false,
                Token::Ident(word) if self.names.contains(&word.to_ascii_lowercase()) => {
                    return true
                }
                Token::QuotedIdent(word) if self.names.contains(&word) => return true,
                _ => {}
            }
        }
    }

    pub(crate) fn may_create(sql: &str) -> bool {
        let start = sql.trim_start();
        start
            .get(..6)
            .is_some_and(|verb| verb.eq_ignore_ascii_case("CREATE"))
            || start.starts_with("--")
            || start.starts_with("/*")
    }

    pub(crate) fn try_execute(
        &mut self,
        primary: &RedDBRuntime,
        sql: &str,
        parameters: &[Value],
    ) -> RedDBResult<Option<RuntimeQueryResult>> {
        // COPY, cursors and locking reads have separate PG execution paths.
        // A statement we cannot route must never fall through to a shadowed table.
        let parsed = reddb_rql::parser::parse_pg_temporary_sql(sql, !self.names.is_empty());
        let Ok(Some(parsed)) = parsed else {
            if self.mentions(sql) {
                return Err(unsupported("this statement on a temporary table"));
            }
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
            if table.partition_by.is_some() {
                return Err(unsupported("partitioned temporary tables"));
            }
            let _write = primary.check_write(super::write_gate::WriteKind::Ddl)?;
            primary
                .check_query_privilege(&QueryExpr::CreateTable(table.clone()))
                .map_err(RedDBError::Query)?;
            if self.engine.is_none() {
                self.engine = Some(RedDBRuntime::in_memory()?);
            }
            if let Some(source) = table.as_select.take() {
                return self
                    .create_as(primary, sql, table, source, parameters)
                    .map(Some);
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
            QueryExpr::Truncate(table) => {
                let mut result = engine.execute_truncate(sql, table)?;
                result.statement_type = "truncate table";
                return Ok(Some(result));
            }
            QueryExpr::MaintenanceCommand(MaintenanceCommand::Analyze {
                target: Some(table),
            }) => {
                engine.refresh_table_planner_stats(table);
                return Ok(Some(RuntimeQueryResult::ok_message(
                    sql.to_string(),
                    "ANALYZE refreshed stats for 1 table(s)",
                    "analyze",
                )));
            }
            QueryExpr::Table(table)
                if matches!(table.select_items.as_slice(), [SelectItem::Wildcard])
                    && matches!(&table.source, None | Some(TableSource::Name(_))) =>
            {
                let contract = engine
                    .db()
                    .collection_contract_arc(&table.table)
                    .ok_or_else(|| RedDBError::NotFound(table.table.clone()))?;
                table.select_items = declared_projection(&contract.declared_columns);
                table.columns.clear();
            }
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

fn declared_projection(
    columns: &[reddb_engine::catalog::DeclaredColumnContract],
) -> Vec<SelectItem> {
    columns
        .iter()
        .map(|column| SelectItem::Expr {
            expr: Expr::Column {
                field: FieldRef::column("", &column.name),
                span: Span::synthetic(),
            },
            alias: None,
        })
        .collect()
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
