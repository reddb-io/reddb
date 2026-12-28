//! PostgreSQL joined writes planned under the statement snapshot and applied
//! through the ordinary mutation paths in one transaction.

use std::collections::{BTreeSet, HashSet};

use reddb_engine::query::evaluator::{evaluate, Row};
use reddb_engine::query::parameters::visit_expr;
use reddb_rql::ast::{
    CompareOp, DeleteQuery, Expr, FieldRef, Filter, InsertEntityType, InsertQuery, PolicyAction,
    Projection, QueryExpr, ReturningItem, SqlDmlSource, SqlMergeInsert, TableQuery, UpdateQuery,
    UpdateTarget,
};
use reddb_types::Value;

use super::impl_dml_returning::build_returning_result;
use super::query_exec::execute_runtime_table_query;
use super::{RedDBError, RedDBResult, RedDBRuntime, RuntimeQueryResult, UnifiedRecord};

struct Relation {
    table: String,
    name: String,
    columns: Vec<String>,
    /// Documents declare no columns: any name can be one of their fields.
    documents: bool,
    read_columns: BTreeSet<String>,
}

impl Relation {
    fn load(runtime: &RedDBRuntime, table: &str, alias: Option<&str>) -> RedDBResult<Self> {
        let contract = runtime
            .db()
            .collection_contract_arc(table)
            .ok_or_else(|| RedDBError::NotFound(table.to_owned()))?;
        let documents = contract.declared_model == crate::catalog::CollectionModel::Document;
        let columns = match &contract.table_def {
            Some(def) => def
                .columns
                .iter()
                .map(|column| column.name.clone())
                .collect(),
            None if documents => Vec::new(),
            None => {
                return Err(RedDBError::InvalidOperation(
                    "joined mutations require declared SQL tables".into(),
                ))
            }
        };
        Ok(Self {
            table: table.to_owned(),
            name: alias.unwrap_or(table).to_owned(),
            columns,
            documents,
            read_columns: BTreeSet::new(),
        })
    }

    fn has_column(&self, name: &str) -> bool {
        name == "rid" || self.documents || self.columns.iter().any(|column| column == name)
    }

    fn validate_assignments<'a>(&self, columns: impl Iterator<Item = &'a str>) -> RedDBResult<()> {
        let mut seen = HashSet::new();
        for column in columns {
            if !self.documents && !self.columns.iter().any(|declared| declared == column) {
                return Err(RedDBError::Query(format!(
                    "unknown target column '{column}'"
                )));
            }
            if !seen.insert(column) {
                return Err(RedDBError::Query(format!(
                    "duplicate assignment to '{column}'"
                )));
            }
        }
        Ok(())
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

    fn returning(&self, returning: Option<&[ReturningItem]>) -> RedDBResult<Vec<ReturningItem>> {
        if returning
            .is_some_and(|items| items.iter().any(|item| matches!(item, ReturningItem::All)))
        {
            if self.documents {
                return Err(RedDBError::Query(
                    "RETURNING * isn't supported for documents in a joined mutation, name the fields"
                        .into(),
                ));
            }
            return Ok(self
                .columns
                .iter()
                .cloned()
                .map(ReturningItem::Column)
                .collect());
        }
        Ok(returning.unwrap_or_default().to_vec())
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

    fn read_expr(&mut self, expr: &Expr, source_only: bool) -> RedDBResult<()> {
        let mut result = Ok(());
        visit_expr(expr, &mut |part| {
            if result.is_err() {
                return;
            }
            result = match part {
                Expr::Column {
                    field: FieldRef::TableColumn { table, column },
                    ..
                } => self.side(table, column).and_then(|side| {
                    let relation = match side {
                        Side::Target if source_only => {
                            return Err(RedDBError::Query(
                                "MERGE WHEN NOT MATCHED values cannot reference the target".into(),
                            ))
                        }
                        Side::Target => &mut self.target,
                        Side::Source => &mut self.source,
                    };
                    relation.read_columns.insert(column.clone());
                    Ok(())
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

    /// The evaluator refuses `t.n <> 'abc'` itself, but not `NOT IN ('abc')`.
    fn refuse_unreadable(
        &self,
        runtime: &RedDBRuntime,
        predicate: Option<&Expr>,
    ) -> RedDBResult<()> {
        let tables =
            [&self.target, &self.source].map(|side| (side.table.as_str(), side.name.as_str()));
        super::text_comparison::refuse_joined_write(&runtime.db(), predicate, tables)
            .map_or(Ok(()), Err)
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

    fn assignment_values(&self, query: &UpdateQuery) -> RedDBResult<Vec<(String, Expr)>> {
        query
            .assignment_exprs
            .iter()
            .map(|(column, expr)| Ok((column.clone(), Expr::lit(self.evaluate(expr)?))))
            .collect()
    }
}

fn rid(record: &UnifiedRecord) -> RedDBResult<u64> {
    match record.get("rid") {
        Some(Value::UnsignedInteger(value)) => Some(*value),
        Some(Value::Integer(value)) => u64::try_from(*value).ok(),
        _ => None,
    }
    .ok_or_else(|| RedDBError::Internal("joined mutation read no target row ID".into()))
}

fn used_rid_predicate(value: u64) -> Filter {
    Filter::Compare {
        field: FieldRef::column("", "rid"),
        op: CompareOp::Eq,
        value: Value::UnsignedInteger(value),
    }
}

impl RedDBRuntime {
    fn read_joined_mutation_relation(
        &self,
        relation: &Relation,
        mutation: Option<PolicyAction>,
    ) -> RedDBResult<Vec<UnifiedRecord>> {
        let mut query = relation.query();
        // The policy for the change must not limit other reads of the table.
        let _masking = super::masking::ActiveMaskingGuard::enter(self);
        // A target read used only for its internal row identity requires
        // the mutation privilege. User-visible target columns and the
        // source relation require the ordinary SELECT checks.
        if mutation.is_none() || !relation.read_columns.is_empty() {
            self.check_query_privilege(&QueryExpr::Table(query.clone()))
                .map_err(|error| RedDBError::Query(format!("permission denied: {error}")))?;
            let Some(authorized) =
                self.authorize_relational_table_select(query, &self.ai_scope())?
            else {
                return Ok(Vec::new());
            };
            query = authorized;
        }
        if let Some(action) = mutation {
            if super::rls_injection::rls_is_enabled(self, &relation.table) {
                let Some(policy) =
                    super::rls_injection::rls_policy_filter(self, &relation.table, action)?
                else {
                    return Ok(Vec::new());
                };
                let policy = super::masking::keep_row_policy(&relation.table, policy);
                query.filter = Some(super::rls_injection::with_row_policy(
                    query.filter.take(),
                    policy,
                ));
            }
            if !relation.read_columns.contains("rid") {
                query.columns.push(Projection::Column("rid".into()));
            }
        }
        if !relation.read_columns.is_empty() {
            let names = relation.read_columns.iter().map(String::as_str);
            let rid = mutation.map(|_| "rid");
            let rid = rid.filter(|rid| !relation.read_columns.contains(*rid));
            super::virtual_columns::expand_named_columns(self, &mut query, names.chain(rid))?;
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
        let outcome = super::row_reservation::undone_on_error(execute);
        match (nested, outcome.is_ok()) {
            (false, true) => self.execute_query_inner("COMMIT")?,
            (false, false) => self.execute_query_inner("ROLLBACK")?,
            (true, success) => {
                if !success {
                    self.execute_query_inner(&format!("ROLLBACK TO SAVEPOINT {savepoint}"))?;
                }
                self.execute_query_inner(&format!("RELEASE SAVEPOINT {savepoint}"))?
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
        if let Some(insert) = &source.merge_insert {
            return self.execute_sql_merge(sql, query, source, insert);
        }
        if query.target != UpdateTarget::Rows
            || query.claim_limit.is_some()
            || query.limit.is_some()
            || query.compound_assignment_ops.iter().any(Option::is_some)
        {
            return Err(RedDBError::Query("unsupported UPDATE FROM modifier".into()));
        }
        let mut relations = JoinedRelations::load(self, &query.table, source)?;
        relations.target.validate_assignments(
            query
                .assignment_exprs
                .iter()
                .map(|(column, _)| column.as_str()),
        )?;
        let returning = relations.target.returning(query.returning.as_deref())?;
        relations.read_returning(&returning)?;
        if let Some(predicate) = &query.where_expr {
            relations.read_expr(predicate, false)?;
        }
        for (_, expression) in &query.assignment_exprs {
            relations.read_expr(expression, false)?;
        }
        self.joined_mutation_transaction(|| {
            let sources = self.read_joined_mutation_relation(&relations.source, None)?;
            let targets =
                self.read_joined_mutation_relation(&relations.target, Some(PolicyAction::Update))?;
            relations.refuse_unreadable(self, query.where_expr.as_ref())?;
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
                RuntimeQueryResult::dml_result(sql.into(), 0, "update", "runtime-joined-dml");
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
                    update.assignment_exprs = row.assignment_values(query)?;
                    let mut applied = self.with_deferred_store_wal_for_dml(
                        self.update_may_emit_events(&update),
                        || self.execute_update(sql, &update),
                    )?;
                    if applied.affected_rows != 1 {
                        return Err(RedDBError::Query(
                            "serialization conflict: joined UPDATE target changed".into(),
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
        self.check_write(super::write_gate::WriteKind::Delete)?;
        let mut relations = JoinedRelations::load(self, &query.table, source)?;
        let returning = relations.target.returning(query.returning.as_deref())?;
        relations.read_returning(&returning)?;
        if let Some(predicate) = &query.where_expr {
            relations.read_expr(predicate, false)?;
        }
        self.joined_mutation_transaction(|| {
            let sources = self.read_joined_mutation_relation(&relations.source, None)?;
            let targets =
                self.read_joined_mutation_relation(&relations.target, Some(PolicyAction::Delete))?;
            relations.refuse_unreadable(self, query.where_expr.as_ref())?;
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
                    ids.push(Value::UnsignedInteger(rid(target)?));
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
                    "serialization conflict: joined DELETE target changed".into(),
                ));
            }
            response.engine = "runtime-joined-dml";
            response.result = build_returning_result(&returning, &snapshots, None);
            crate::runtime::masking::mask_records_for_table(
                &query.table,
                &mut response.result.records,
            );
            Ok(response)
        })
    }

    fn execute_sql_merge(
        &self,
        sql: &str,
        query: &UpdateQuery,
        source: &SqlDmlSource,
        insert_arm: &SqlMergeInsert,
    ) -> RedDBResult<RuntimeQueryResult> {
        if super::rls_injection::rls_is_enabled(self, &query.table) {
            return Err(RedDBError::InvalidOperation(
                "MERGE into a row-level security target is unsupported".into(),
            ));
        }
        let predicate = query
            .where_expr
            .as_ref()
            .ok_or_else(|| RedDBError::Internal("MERGE has no match condition".into()))?;
        let mut relations = JoinedRelations::load(self, &query.table, source)?;
        if relations.target.documents {
            return Err(RedDBError::InvalidOperation(
                "MERGE into documents is unsupported".into(),
            ));
        }
        relations
            .target
            .validate_assignments(query.assignment_exprs.iter().map(|(name, _)| name.as_str()))?;
        relations
            .target
            .validate_assignments(insert_arm.columns.iter().map(String::as_str))?;
        self.refuse_generated_columns(&query.table, insert_arm.columns.iter())?;
        relations.read_expr(predicate, false)?;
        for (_, expression) in &query.assignment_exprs {
            relations.read_expr(expression, false)?;
        }
        for expression in &insert_arm.values {
            relations.read_expr(expression, true)?;
        }
        let mut insert = InsertQuery {
            table: query.table.clone(),
            entity_type: InsertEntityType::Row,
            columns: insert_arm.columns.clone(),
            value_exprs: Vec::new(),
            values: Vec::new(),
            source: None,
            on_conflict: None,
            returning: None,
            keyword_names: Vec::new(),
            ttl_ms: None,
            expires_at_ms: None,
            with_metadata: Vec::new(),
            auto_embed: None,
            suppress_events: false,
        };
        self.check_query_privilege(&QueryExpr::Insert(insert.clone()))
            .map_err(|error| RedDBError::Query(format!("permission denied: {error}")))?;
        self.check_insert_column_policy(&insert)?;
        self.joined_mutation_transaction(|| {
            let sources = self.read_joined_mutation_relation(&relations.source, None)?;
            let targets =
                self.read_joined_mutation_relation(&relations.target, Some(PolicyAction::Update))?;
            relations.refuse_unreadable(self, Some(predicate))?;
            super::materialization_limit::guard(
                &self.db(),
                "merge",
                sources.len().saturating_mul(targets.len()),
            )?;
            let mut updated_targets = HashSet::new();
            let mut updates = Vec::new();
            let empty_target = UnifiedRecord::new();
            for source in &sources {
                let mut matched = false;
                for target in &targets {
                    super::query_budget::charge(1)?;
                    let row = JoinedRow {
                        relations: &relations,
                        target,
                        source,
                    };
                    if row.evaluate(predicate)? != Value::Boolean(true) {
                        continue;
                    }
                    matched = true;
                    let rid = rid(target)?;
                    if !updated_targets.insert(rid) {
                        return Err(RedDBError::Query(
                            "MERGE command cannot affect row a second time".into(),
                        ));
                    }
                    updates.push((rid, row.assignment_values(query)?));
                }
                if !matched {
                    let row = JoinedRow {
                        relations: &relations,
                        target: &empty_target,
                        source,
                    };
                    insert.values.push(
                        insert_arm
                            .values
                            .iter()
                            .map(|expression| row.evaluate(expression))
                            .collect::<RedDBResult<_>>()?,
                    );
                }
            }
            let mut affected = 0;
            let mut update = query.clone();
            update.source = None;
            update.where_expr = None;
            for (rid, assignments) in updates {
                update.filter = Some(used_rid_predicate(rid));
                update.assignment_exprs = assignments;
                let result = self.with_deferred_store_wal_for_dml(
                    self.update_may_emit_events(&update),
                    || self.execute_update(sql, &update),
                )?;
                if result.affected_rows != 1 {
                    return Err(RedDBError::Query(
                        "serialization conflict: MERGE target changed".into(),
                    ));
                }
                affected += 1;
            }
            if !insert.values.is_empty() {
                affected += self.execute_insert(sql, &insert)?.affected_rows;
            }
            Ok(RuntimeQueryResult::dml_result(
                sql.into(),
                affected,
                "merge",
                "runtime-joined-dml",
            ))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MERGE: &str = "MERGE INTO stock s USING arrivals a ON s.id = a.id \
        WHEN MATCHED THEN UPDATE SET code = a.code \
        WHEN NOT MATCHED THEN INSERT (id, code) VALUES (a.id, a.code)";

    fn stock(source: &str) -> RedDBRuntime {
        let db = RedDBRuntime::in_memory().unwrap();
        for sql in [
            "CREATE TABLE stock (id INT PRIMARY KEY, code INT)",
            "CREATE UNIQUE INDEX stock_code ON stock (code) USING BTREE",
            "INSERT INTO stock (id, code) VALUES (1, 40)",
            "CREATE TABLE arrivals (id INT, code INT)",
            source,
            "BEGIN",
        ] {
            db.execute_query(sql).expect(sql);
        }
        db
    }

    fn assert_stock(db: &RedDBRuntime, code: i64) {
        let result = db.execute_query("SELECT id, code FROM stock").unwrap();
        let rows = &result.result.records;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].get("id"), Some(&Value::Integer(1)));
        assert_eq!(rows[0].get("code"), Some(&Value::Integer(code)));
    }

    #[test]
    fn repeated_merge_errors_return_to_the_callers_savepoint() {
        let db = stock("INSERT INTO arrivals (id, code) VALUES (1, 50), (1, 60)");
        let parent = db.current_xid().unwrap();
        db.execute_query("SAVEPOINT user_sp").unwrap();
        let writer = db.current_xid().unwrap();
        assert_ne!(writer, parent);
        db.execute_query("UPDATE stock SET code = 41 WHERE id = 1")
            .unwrap();

        for _ in 0..2 {
            let error = db.execute_query(MERGE).unwrap_err().to_string();
            assert!(error.contains("cannot affect row a second time"), "{error}");
            assert_eq!(db.current_xid(), Some(writer));
            assert_stock(&db, 41);
        }
        db.execute_query("UPDATE stock SET code = 42 WHERE id = 1")
            .unwrap();
        assert_stock(&db, 42);
        db.execute_query("ROLLBACK TO SAVEPOINT user_sp").unwrap();
        assert_stock(&db, 40);
        db.execute_query("RELEASE SAVEPOINT user_sp").unwrap();
        assert_eq!(db.current_xid(), Some(parent));
        db.execute_query("COMMIT").unwrap();
    }

    #[test]
    fn failed_merge_insert_undoes_only_the_statement_update() {
        let db = stock("INSERT INTO arrivals (id, code) VALUES (1, 50), (2, 50)");
        let parent = db.current_xid().unwrap();
        db.execute_query("UPDATE stock SET code = 41 WHERE id = 1")
            .unwrap();
        let error = db.execute_query(MERGE).unwrap_err().to_string();
        assert!(
            error.contains("duplicate key violates unique index 'stock_code'"),
            "{error}"
        );
        assert_eq!(db.current_xid(), Some(parent));
        db.execute_query("COMMIT").unwrap();
        assert_stock(&db, 41);
    }

    #[test]
    fn refused_joined_cascade_leaves_the_previous_delete_in_the_user_savepoint() {
        let db = RedDBRuntime::in_memory().unwrap();
        for sql in [
            "CREATE TABLE orders (id INT PRIMARY KEY)",
            "CREATE TABLE lines (id INT PRIMARY KEY, oid INT, FOREIGN KEY (oid) REFERENCES orders (id) ON DELETE CASCADE)",
            "CREATE TABLE holds (line_id INT, FOREIGN KEY (line_id) REFERENCES lines (id))",
            "INSERT INTO orders (id) VALUES (1), (2)",
            "INSERT INTO lines (id, oid) VALUES (11, 1), (22, 2)",
            "INSERT INTO holds (line_id) VALUES (22)",
            "BEGIN",
            "SAVEPOINT user_sp",
        ] {
            db.execute_query(sql).expect(sql);
        }
        let writer = db.current_xid().unwrap();
        let delete = |id: i64| {
            db.execute_query(&format!(
                "DELETE FROM orders USING lines WHERE orders.id = lines.oid AND lines.id = {id}"
            ))
        };
        assert_eq!(delete(11).unwrap().affected_rows, 1);
        let error = delete(22).unwrap_err().to_string();
        assert!(error.contains("foreign key"), "{error}");
        assert_eq!(db.current_xid(), Some(writer));

        let ids = |table: &str| {
            db.execute_query(&format!("SELECT id FROM {table} ORDER BY id"))
                .unwrap()
                .result
                .records
                .iter()
                .map(|r| r.get("id").unwrap().clone())
                .collect::<Vec<_>>()
        };
        assert_eq!(ids("orders"), [Value::Integer(2)]);
        assert_eq!(ids("lines"), [Value::Integer(22)]);
        db.execute_query("ROLLBACK TO SAVEPOINT user_sp").unwrap();
        db.execute_query("RELEASE SAVEPOINT user_sp").unwrap();
        db.execute_query("COMMIT").unwrap();
        assert_eq!(ids("orders"), [Value::Integer(1), Value::Integer(2)]);
        assert_eq!(ids("lines"), [Value::Integer(11), Value::Integer(22)]);
    }
}
