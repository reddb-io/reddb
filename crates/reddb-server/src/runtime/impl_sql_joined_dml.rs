//! PostgreSQL joined writes planned under the statement snapshot and applied
//! through the ordinary mutation paths in one transaction.

use std::collections::BTreeSet;

use reddb_engine::query::evaluator::{evaluate, Row};
use reddb_engine::query::parameters::visit_expr;
use reddb_rql::ast::{
    CompareOp, DeleteQuery, Expr, FieldRef, Filter, PolicyAction, Projection, QueryExpr,
    ReturningItem, SqlDmlSource, TableQuery, UpdateQuery, UpdateTarget,
};
use reddb_types::Value;

use super::impl_dml_returning::build_returning_result;
use super::query_exec::execute_runtime_table_query;
use super::{RedDBError, RedDBResult, RedDBRuntime, RuntimeQueryResult, UnifiedRecord};

struct Relation {
    table: String,
    name: String,
    columns: Vec<String>,
    read_columns: BTreeSet<String>,
}

impl Relation {
    fn load(runtime: &RedDBRuntime, table: &str, alias: Option<&str>) -> RedDBResult<Self> {
        let contract = runtime
            .db()
            .collection_contract_arc(table)
            .ok_or_else(|| RedDBError::NotFound(table.to_owned()))?;
        let def = contract.table_def.as_ref().ok_or_else(|| {
            RedDBError::InvalidOperation("joined mutations require declared SQL tables".into())
        })?;
        Ok(Self {
            table: table.to_owned(),
            name: alias.unwrap_or(table).to_owned(),
            columns: def
                .columns
                .iter()
                .map(|column| column.name.clone())
                .collect(),
            read_columns: BTreeSet::new(),
        })
    }

    fn has_column(&self, name: &str) -> bool {
        name == "rid" || self.columns.iter().any(|column| column == name)
    }

    fn query(&self) -> TableQuery {
        let mut query = TableQuery::new(&self.table);
        query.columns = self
            .read_columns
            .iter()
            .cloned()
            .map(Projection::Column)
            .collect();
        if query.columns.is_empty() {
            query
                .columns
                .push(Projection::Alias("1".into(), "_presence".into()));
        }
        query
    }

    fn returning(&self, returning: Option<&[ReturningItem]>) -> Vec<ReturningItem> {
        if returning
            .is_some_and(|items| items.iter().any(|item| matches!(item, ReturningItem::All)))
        {
            return self
                .columns
                .iter()
                .cloned()
                .map(ReturningItem::Column)
                .collect();
        }
        returning.unwrap_or_default().to_vec()
    }
}

#[derive(Clone, Copy)]
enum Side {
    Target,
    Source,
}

struct JoinedRelations {
    target: Relation,
    source: Relation,
}

impl JoinedRelations {
    fn load(runtime: &RedDBRuntime, target: &str, source: &SqlDmlSource) -> RedDBResult<Self> {
        let target = Relation::load(runtime, target, source.target_alias.as_deref())?;
        let source = Relation::load(runtime, &source.table, source.alias.as_deref())?;
        if target.name == source.name {
            return Err(RedDBError::Query(format!(
                "table name '{}' specified more than once",
                target.name
            )));
        }
        Ok(Self { target, source })
    }

    fn side(&self, table: &str, column: &str) -> RedDBResult<Side> {
        let target =
            (table.is_empty() || table == self.target.name) && self.target.has_column(column);
        let source =
            (table.is_empty() || table == self.source.name) && self.source.has_column(column);
        match (target, source) {
            (true, false) => Ok(Side::Target),
            (false, true) => Ok(Side::Source),
            (true, true) => Err(RedDBError::Query(format!(
                "column reference '{column}' is ambiguous"
            ))),
            (false, false) => Err(RedDBError::Query(format!(
                "unknown column '{}'",
                if table.is_empty() {
                    column.to_owned()
                } else {
                    format!("{table}.{column}")
                }
            ))),
        }
    }

    fn read_expr(&mut self, expr: &Expr) -> RedDBResult<()> {
        let mut result = Ok(());
        visit_expr(expr, &mut |part| {
            if result.is_err() {
                return;
            }
            result = match part {
                Expr::Column {
                    field: FieldRef::TableColumn { table, column },
                    ..
                } => self.side(table, column).map(|side| {
                    let relation = match side {
                        Side::Target => &mut self.target,
                        Side::Source => &mut self.source,
                    };
                    relation.read_columns.insert(column.clone());
                }),
                Expr::Column { .. } | Expr::Subquery { .. } | Expr::WindowFunctionCall { .. } => {
                    Err(RedDBError::Query(
                        "unsupported expression in joined mutation".into(),
                    ))
                }
                _ => Ok(()),
            };
        });
        result
    }

    fn read_returning(&mut self, returning: &[ReturningItem]) -> RedDBResult<()> {
        for item in returning {
            if let ReturningItem::Column(column) = item {
                if !self.target.has_column(column) {
                    return Err(RedDBError::Query(format!(
                        "unknown target column '{column}'"
                    )));
                }
                self.target.read_columns.insert(column.clone());
            }
        }
        Ok(())
    }
}

struct JoinedRow<'a> {
    relations: &'a JoinedRelations,
    target: &'a UnifiedRecord,
    source: &'a UnifiedRecord,
}

impl Row for JoinedRow<'_> {
    fn get(&self, field: &FieldRef) -> Option<Value> {
        let FieldRef::TableColumn { table, column } = field else {
            return None;
        };
        let record = match self.relations.side(table, column).ok()? {
            Side::Target => self.target,
            Side::Source => self.source,
        };
        Some(record.get(column).cloned().unwrap_or(Value::Null))
    }
}

impl JoinedRow<'_> {
    fn evaluate(&self, expression: &Expr) -> RedDBResult<Value> {
        evaluate(expression, self).map_err(|error| RedDBError::Query(error.to_string()))
    }
}

fn rid(record: &UnifiedRecord) -> RedDBResult<Value> {
    let value = record.get("rid").cloned();
    match value {
        Some(value @ (Value::UnsignedInteger(_) | Value::Integer(_))) => Ok(value),
        _ => Err(RedDBError::Internal(
            "joined mutation read no target row ID".into(),
        )),
    }
}

fn used_rid_predicate(value: Value) -> Filter {
    Filter::Compare {
        field: FieldRef::column("", "rid"),
        op: CompareOp::Eq,
        value,
    }
}

impl RedDBRuntime {
    fn read_joined_mutation_relation(
        &self,
        relation: &Relation,
        mutation: Option<PolicyAction>,
    ) -> RedDBResult<Vec<UnifiedRecord>> {
        let query = relation.query();
        self.check_query_privilege(&QueryExpr::Table(query.clone()))
            .map_err(|error| RedDBError::Query(format!("permission denied: {error}")))?;
        let Some(mut query) = self.authorize_relational_table_select(query, &self.ai_scope())?
        else {
            return Ok(Vec::new());
        };
        if let Some(action) = mutation {
            if super::rls_injection::rls_is_enabled(self, &relation.table) {
                let Some(policy) =
                    super::rls_injection::rls_policy_filter(self, &relation.table, action)
                else {
                    return Ok(Vec::new());
                };
                query.filter = Some(match query.filter.take() {
                    Some(existing) => Filter::And(Box::new(existing), Box::new(policy)),
                    None => policy,
                });
            }
            if !relation.read_columns.contains("rid") {
                query.columns.push(Projection::Column("rid".into()));
            }
        }
        let result =
            execute_runtime_table_query(self.db().as_ref(), &query, Some(self.index_store_ref()))?;
        for row in &result.records {
            if row
                .iter_fields()
                .any(|(_, value)| matches!(value, Value::Secret(_) | Value::Password(_)))
            {
                return Err(RedDBError::Query(
                    "joined mutations cannot read secret or password columns".into(),
                ));
            }
        }
        Ok(result.records)
    }

    fn joined_mutation_transaction<T>(
        &self,
        execute: impl FnOnce() -> RedDBResult<T>,
    ) -> RedDBResult<T> {
        let nested = self.current_xid().is_some();
        let savepoint = format!(
            "reddb_joined_write_{}",
            crate::crypto::uuid::Uuid::new_v4()
                .to_string()
                .replace('-', "")
        );
        if nested {
            self.execute_query_inner(&format!("SAVEPOINT {savepoint}"))?;
        } else {
            self.execute_query_inner("BEGIN")?;
        }
        let outcome = execute();
        match (nested, outcome.is_ok()) {
            (false, true) => self.execute_query_inner("COMMIT")?,
            (false, false) => self.execute_query_inner("ROLLBACK")?,
            (true, true) => self.execute_query_inner(&format!("RELEASE SAVEPOINT {savepoint}"))?,
            (true, false) => {
                self.execute_query_inner(&format!("ROLLBACK TO SAVEPOINT {savepoint}"))?
            }
        };
        outcome
    }

    pub(super) fn execute_joined_update(
        &self,
        sql: &str,
        query: &UpdateQuery,
        source: &SqlDmlSource,
    ) -> RedDBResult<RuntimeQueryResult> {
        self.check_write(super::write_gate::WriteKind::Dml)?;
        if query.target != UpdateTarget::Rows
            || query.claim_limit.is_some()
            || query.limit.is_some()
            || query.compound_assignment_ops.iter().any(Option::is_some)
        {
            return Err(RedDBError::Query("unsupported UPDATE FROM modifier".into()));
        }
        let mut relations = JoinedRelations::load(self, &query.table, source)?;
        let returning = relations.target.returning(query.returning.as_deref());
        relations.read_returning(&returning)?;
        if let Some(predicate) = &query.where_expr {
            relations.read_expr(predicate)?;
        }
        for (_, expression) in &query.assignment_exprs {
            relations.read_expr(expression)?;
        }
        self.joined_mutation_transaction(|| {
            let sources = self.read_joined_mutation_relation(&relations.source, None)?;
            let targets =
                self.read_joined_mutation_relation(&relations.target, Some(PolicyAction::Update))?;
            super::materialization_limit::guard(
                &self.db(),
                "joined update",
                sources.len().saturating_mul(targets.len()),
            )?;
            let mut update = query.clone();
            update.source = None;
            update.where_expr = None;
            update.assignments.clear();
            update.returning = query.returning.as_ref().map(|_| returning.clone());
            let mut response =
                RuntimeQueryResult::dml_result(sql.into(), 0, "update", "runtime-dml");
            response.result = build_returning_result(&returning, &[], None);
            for target in &targets {
                for source in &sources {
                    super::query_budget::charge(1)?;
                    let row = JoinedRow {
                        relations: &relations,
                        target,
                        source,
                    };
                    if let Some(predicate) = &query.where_expr {
                        if row.evaluate(predicate)? != Value::Boolean(true) {
                            continue;
                        }
                    }
                    update.filter = Some(used_rid_predicate(rid(target)?));
                    update.assignment_exprs = query
                        .assignment_exprs
                        .iter()
                        .map(|(column, expr)| Ok((column.clone(), Expr::lit(row.evaluate(expr)?))))
                        .collect::<RedDBResult<_>>()?;
                    let mut applied = self.with_deferred_store_wal_for_dml(
                        self.update_may_emit_events(&update),
                        || self.execute_update(sql, &update),
                    )?;
                    if applied.affected_rows != 1 {
                        return Err(RedDBError::Query(
                            "joined UPDATE target changed; retry the statement".into(),
                        ));
                    }
                    response.affected_rows += applied.affected_rows;
                    response.result.records.append(&mut applied.result.records);
                    // UPDATE FROM updates each target once. PostgreSQL does
                    // not guarantee which source row wins on duplicate matches.
                    break;
                }
            }
            Ok(response)
        })
    }

    pub(super) fn execute_joined_delete(
        &self,
        sql: &str,
        query: &DeleteQuery,
        source: &SqlDmlSource,
    ) -> RedDBResult<RuntimeQueryResult> {
        self.check_write(super::write_gate::WriteKind::Dml)?;
        let mut relations = JoinedRelations::load(self, &query.table, source)?;
        let returning = relations.target.returning(query.returning.as_deref());
        relations.read_returning(&returning)?;
        if let Some(predicate) = &query.where_expr {
            relations.read_expr(predicate)?;
        }
        self.joined_mutation_transaction(|| {
            let sources = self.read_joined_mutation_relation(&relations.source, None)?;
            let targets =
                self.read_joined_mutation_relation(&relations.target, Some(PolicyAction::Delete))?;
            super::materialization_limit::guard(
                &self.db(),
                "joined delete",
                sources.len().saturating_mul(targets.len()),
            )?;
            let mut ids = Vec::new();
            let mut snapshots = Vec::new();
            for target in &targets {
                for source in &sources {
                    super::query_budget::charge(1)?;
                    let row = JoinedRow {
                        relations: &relations,
                        target,
                        source,
                    };
                    if let Some(predicate) = &query.where_expr {
                        if row.evaluate(predicate)? != Value::Boolean(true) {
                            continue;
                        }
                    }
                    ids.push(rid(target)?);
                    if !returning.is_empty() {
                        snapshots.push(
                            target
                                .iter_fields()
                                .map(|(name, value)| (name.to_string(), value.clone()))
                                .collect(),
                        );
                    }
                    break;
                }
            }
            let expected = ids.len() as u64;
            let mut response = if ids.is_empty() {
                RuntimeQueryResult::dml_result(sql.into(), 0, "delete", "runtime-dml")
            } else {
                let mut delete = query.clone();
                delete.source = None;
                delete.returning = None;
                delete.where_expr = None;
                delete.filter = Some(Filter::In {
                    field: FieldRef::column("", "rid"),
                    values: ids,
                });
                self.execute_delete_statement(sql, &delete)?
            };
            if response.affected_rows != expected {
                return Err(RedDBError::Query(
                    "joined DELETE target changed; retry the statement".into(),
                ));
            }
            response.result = build_returning_result(&returning, &snapshots, None);
            Ok(response)
        })
    }
}
