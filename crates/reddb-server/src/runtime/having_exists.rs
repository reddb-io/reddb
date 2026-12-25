//! Bind a HAVING EXISTS to one outer group and an ordinary inner SELECT.

use super::authz::policy_columns::collect_expr_columns;
use super::exists_groups::RowGroups;
use super::impl_core_outer_scope::{written_table, OuterScope};
use super::join_filter::evaluate_runtime_filter_result_with_db;
use super::nested_from::{Has, Relation};
use super::query_exec::{
    execute_runtime_table_query_with_exists, table_query_is_implicit_scalar_select, RowBufferArena,
};
use super::record_search::scan_runtime_table_source_records_matching;
use super::statement_frame::ReadFrame;
use super::RedDBRuntime;
use crate::storage::query::unified::{UnifiedRecord, UnifiedResult};
use crate::{RedDBError, RedDBResult};
use reddb_engine::query::parameters::{bind, visit_expr};
use reddb_engine::query::planning::aggregation::{
    prepare_aggregate_group_bindings, AggregateGroupBinding,
};
use reddb_engine::query::runtime::aggregation::{has_aggregate_projections, is_aggregate_function};
use reddb_rql::ast::{
    BinOp, CompareOp, Expr, FieldRef, Filter, QueryExpr, SelectItem, Span, TableQuery, TableSource,
    EXISTS_EXPR,
};
use reddb_rql::sql_lowering::effective_table_projections;
use reddb_types::Value;
use std::cell::RefCell;
use std::collections::{BTreeSet, HashMap};
use std::rc::Rc;

fn query_error(message: impl Into<String>) -> RedDBError {
    RedDBError::Query(message.into())
}

pub(super) fn visit_exists(expr: Option<&Expr>, mut visit: impl FnMut(&QueryExpr)) {
    if let Some(having) = expr {
        visit_expr(having, &mut |expr| {
            if let Expr::FunctionCall { name, args, .. } = expr {
                if name == EXISTS_EXPR {
                    if let Some(Expr::Subquery { query, .. }) = args.first() {
                        visit(&query.query);
                    }
                }
            }
        });
    }
}

pub(super) fn visit_table_exists(table: &TableQuery, mut visit: impl FnMut(&QueryExpr)) {
    visit_exists(table.where_expr.as_ref(), &mut visit);
    visit_exists(table.having_expr.as_ref(), visit);
}

impl RedDBRuntime {
    pub(super) fn execute_table_with_exists(
        &self,
        mut table: TableQuery,
        frame: &dyn ReadFrame,
        arena: Option<Rc<RefCell<RowBufferArena>>>,
    ) -> RedDBResult<UnifiedResult> {
        super::virtual_columns::expand_virtual_generated_columns(self, &mut table)?;
        let mut has_exists = false;
        visit_exists(table.having_expr.as_ref(), |_| has_exists = true);
        let _where_memory = self.resolve_where_exists(&mut table, frame)?;
        if let Some(result) = self.execute_correlated_scalar_projection(&table, frame)? {
            return Ok(result);
        }
        let index_store = Some(&self.inner.index_store);
        if !has_exists {
            return execute_runtime_table_query_with_exists(
                &self.inner.db.snapshot(),
                &table,
                index_store,
                arena,
                None,
            );
        }

        if table.source.is_some() && !matches!(table.source, Some(TableSource::Name(_))) {
            return Err(query_error(
                "HAVING EXISTS requires an ordinary outer table",
            ));
        }
        let groups = prepare_aggregate_group_bindings(&table).map_err(query_error)?;
        let outer = Relation::new(self, &table)?;
        let outer_query = written_table(&table.table, table.alias.as_deref());
        let mut outer_columns = BTreeSet::new();
        let mut rows = HashMap::new();
        let mut having = table.having_expr.take().expect("EXISTS found in HAVING");
        rewrite_expr(&mut having, &mut |expr| {
            let Expr::FunctionCall { name, args, .. } = expr else {
                return Ok(false);
            };
            if name != EXISTS_EXPR {
                return Ok(false);
            }
            let [Expr::Subquery { query, .. }] = args.as_mut_slice() else {
                return Err(query_error("EXISTS requires a SELECT subquery"));
            };
            let QueryExpr::Table(inner) = query.query.as_mut() else {
                return Err(query_error("HAVING EXISTS requires a single inner table"));
            };
            let (bindings, read) =
                self.bind_exists(inner, &outer, &outer_query, Some(&groups), frame)?;
            if let Some(read) = read {
                keep_rows(inner, read, &mut rows);
            }
            for binding in &bindings {
                collect_expr_columns(
                    binding,
                    &table.table,
                    table.alias.as_deref(),
                    &mut outer_columns,
                );
            }
            args.extend(bindings);
            Ok(true)
        })?;
        table.having_expr = Some(having);
        table.having = None;
        // Correlation inputs now appear as ordinary HAVING arguments, so
        // the column gate also checks aggregates used only in the subquery.
        self.check_table_column_projection_authz_with_columns(&table, frame, outer_columns)?;

        let exists = |query: &QueryExpr, parameters: &[Value]| {
            let bound = bind(query, parameters).map_err(|err| query_error(err.to_string()))?;
            let QueryExpr::Table(inner) = bound else {
                return Err(query_error("HAVING EXISTS requires a single inner table"));
            };
            match rows.get(&inner.table) {
                Some(rows) => self.any_row_matches(rows, inner),
                None => self.having_exists_matches(&inner),
            }
        };
        execute_runtime_table_query_with_exists(
            &self.inner.db.snapshot(),
            &table,
            index_store,
            arena,
            Some(&exists),
        )
    }

    fn resolve_where_exists<'a>(
        &'a self,
        table: &mut TableQuery,
        frame: &dyn ReadFrame,
    ) -> RedDBResult<Option<super::memory_admission::MutationMemoryReservations<'a>>> {
        let mut has_exists = false;
        visit_exists(table.where_expr.as_ref(), |_| has_exists = true);
        if !has_exists {
            return Ok(None);
        }
        if table.as_of.is_some() || !matches!(table.source, None | Some(TableSource::Name(_))) {
            return Err(query_error(
                "WHERE EXISTS requires a current ordinary outer table",
            ));
        }
        let mut filter = reddb_rql::sql_lowering::effective_table_filter(table)
            .expect("invariant: WHERE EXISTS has a predicate");
        let mut plan = RowExists::prepare(
            self,
            &table.table,
            table.alias.as_deref(),
            &mut filter,
            table.where_expr.as_ref(),
            frame,
        )?
        .expect("invariant: WHERE EXISTS has a bound subquery");
        let mut ids = Vec::new();
        scan_runtime_table_source_records_matching(
            &self.inner.db.snapshot(),
            &table.table,
            0,
            usize::MAX,
            |record| {
                if super::join_filter::evaluate_runtime_filter_with_exists(
                    Some(&self.inner.db.snapshot()),
                    record,
                    &filter,
                    Some(&table.table),
                    table.alias.as_deref(),
                    Some(&|query, args| plan.matches(query, args)),
                )? {
                    plan.memory
                        .admit_growth((2 * std::mem::size_of::<Value>()) as u64, "select exists")?;
                    ids.push(
                        record.get("rid").cloned().ok_or_else(|| {
                            query_error("WHERE EXISTS source has no row identity")
                        })?,
                    );
                }
                Ok(false)
            },
        )?;
        let selected = Filter::In {
            field: FieldRef::column("", "rid"),
            values: ids,
        };
        table.where_expr = Some(reddb_rql::sql_lowering::filter_to_expr(&selected));
        table.filter = Some(selected);
        Ok(Some(plan.memory))
    }

    fn having_exists_matches(&self, inner: &TableQuery) -> RedDBResult<bool> {
        if inner.limit == Some(0) {
            return Ok(false);
        }
        let filter = inner.where_expr.clone().map(conditions);
        let table = &inner.table;
        let db = self.inner.db.snapshot();
        let offset = inner.offset.unwrap_or(0);
        let matches = |record: &UnifiedRecord| match &filter {
            Some(filter) => evaluate_runtime_filter_result_with_db(
                Some(&db),
                record,
                filter,
                Some(table),
                inner.alias.as_deref(),
            ),
            None => Ok(true),
        };
        if table_query_is_implicit_scalar_select(inner) {
            return if offset == 0 {
                matches(&UnifiedRecord::new())
            } else {
                Ok(false)
            };
        }
        let contract = db.collection_contract_arc(table);
        let retained = super::retention_filter::retained_rows(contract.as_deref());
        let tombstones = self.integrity_tombstone_ranges()?;
        let records = scan_runtime_table_source_records_matching(
            &db,
            table,
            usize::try_from(offset).unwrap_or(usize::MAX),
            1,
            |record| {
                if retained.as_ref().is_some_and(|retained| !retained(record))
                    || super::integrity_tombstone::record_tombstoned(&tombstones, record)
                {
                    return Ok(false);
                }
                matches(record)
            },
        )?;
        Ok(!records.is_empty())
    }

    fn bind_exists(
        &self,
        inner: &mut TableQuery,
        outer: &Relation,
        outer_query: &QueryExpr,
        groups: Option<&[AggregateGroupBinding]>,
        frame: &dyn ReadFrame,
    ) -> RedDBResult<(Vec<Expr>, Option<Vec<UnifiedRecord>>)> {
        if !matches!(
            inner.source,
            None | Some(TableSource::Name(_) | TableSource::Subquery(_))
        ) || !only_tests_rows(inner)
        {
            return Err(query_error("unsupported SELECT shape in HAVING EXISTS"));
        }
        let local = Relation::new(self, inner)?;
        if groups.is_none() && !local.has_known_columns() {
            return Err(query_error(format!(
                "EXISTS requires a declared inner table: {}",
                inner.table
            )));
        }
        if local.is_select() && inner.where_expr.is_none() {
            inner.where_expr = inner
                .filter
                .take()
                .map(|filter| reddb_rql::sql_lowering::filter_to_expr(&filter));
        }
        let mut parameters = Vec::new();
        if let Some(predicate) = &mut inner.where_expr {
            rewrite_expr(predicate, &mut |expr| {
                let span = expr.span();
                if let Expr::Column { field, .. } = expr {
                    let relation = if local.leaves_to(outer, field)? {
                        outer
                    } else {
                        &local
                    };
                    if let FieldRef::TableColumn { column, .. } = field {
                        if (groups.is_none() || relation.is_select())
                            && relation.has(column) == Has::No
                        {
                            return Err(query_error(format!(
                                "unknown column {}.{}",
                                relation.name, column
                            )));
                        }
                    }
                }
                let outer_arg = match expr {
                    Expr::Column { field, .. } if local.leaves_to(outer, field)? => {
                        let FieldRef::TableColumn { column, .. } = field else {
                            unreachable!("relation binding requires table columns");
                        };
                        if let Some(groups) = groups {
                            let group = groups.iter().find(|group| {
                                matches!(&group.expression, Expr::Column {
                                field: FieldRef::TableColumn { column: name, .. }, ..
                            } if name == column)
                            });
                            let group = group.ok_or_else(|| {
                                query_error(format!("subquery uses ungrouped column {column}"))
                            })?;
                            group.expression.clone()
                        } else {
                            expr.clone()
                        }
                    }
                    Expr::FunctionCall { name, args, .. } if is_aggregate_function(name) => {
                        if groups.is_none() {
                            return Err(query_error(
                                "aggregate functions are not allowed in WHERE",
                            ));
                        }
                        let mut outer_only = true;
                        let mut contains_column = false;
                        for arg in args {
                            rewrite_expr(arg, &mut |part| {
                                if let Expr::Column { field, .. } = part {
                                    contains_column = true;
                                    if local.leaves_to(outer, field)? {
                                        let FieldRef::TableColumn { table, .. } = field else {
                                            unreachable!("relation binding requires table columns");
                                        };
                                        table.clear();
                                    } else {
                                        outer_only = false;
                                    }
                                }
                                Ok(false)
                            })?;
                        }
                        if !outer_only || !contains_column {
                            return Err(query_error(
                                "aggregate functions are not allowed in WHERE",
                            ));
                        }
                        expr.clone()
                    }
                    Expr::Parameter { .. } => {
                        return Err(query_error("unbound parameter in HAVING EXISTS"));
                    }
                    _ => return Ok(false),
                };
                let index = parameters.len();
                parameters.push(outer_arg);
                *expr = Expr::Parameter { index, span };
                Ok(true)
            })?;
            inner.filter = None;
        }

        if local.is_select() {
            match self.select_behind_view(&local, inner, only_tests_rows)? {
                Some(behind) => {
                    self.check_query_privilege(&QueryExpr::Table(behind.clone()))
                        .map_err(|error| query_error(format!("permission denied: {error}")))?;
                    *inner = behind;
                }
                None => {
                    let rows = self.rows_for_subquery(&local, inner, outer_query)?.records;
                    inner.alias = Some(local.name);
                    inner.source = None;
                    test_one_row(inner);
                    return Ok((parameters, Some(rows)));
                }
            }
        }

        // Authorize predicate columns and apply row policies before scanning.
        // Preserve the original projection for the column gate. EXISTS itself
        // only tests whether there is a row, so the scan can project a constant.
        let mut inner_columns = BTreeSet::new();
        if let Some(predicate) = &inner.where_expr {
            collect_expr_columns(
                predicate,
                &inner.table,
                inner.alias.as_deref(),
                &mut inner_columns,
            );
        }
        // The row policy comes first here.
        let predicate = inner.where_expr.take();
        let Some(authorized) = self.authorize_relational_table_select_with_columns(
            inner.clone(),
            frame,
            inner_columns,
        )?
        else {
            inner.limit = Some(0);
            return Ok((parameters, None));
        };
        *inner = authorized;
        if inner.where_expr.is_none() {
            inner.where_expr = inner
                .filter
                .as_ref()
                .map(reddb_rql::sql_lowering::filter_to_expr);
        }
        inner.where_expr = match (inner.where_expr.take(), predicate) {
            (Some(policy), Some(predicate)) => Some(Expr::BinaryOp {
                op: BinOp::And,
                lhs: Box::new(policy),
                rhs: Box::new(predicate),
                span: Span::synthetic(),
            }),
            (policy, predicate) => policy.or(predicate),
        };
        test_one_row(inner);
        Ok((parameters, None))
    }

    /// Whether one of `rows`, which `inner` stands for, passes its conditions.
    fn any_row_matches<'r>(
        &self,
        rows: impl IntoIterator<Item = &'r UnifiedRecord>,
        inner: TableQuery,
    ) -> RedDBResult<bool> {
        if inner.limit == Some(0) {
            return Ok(false);
        }
        let predicate = inner.where_expr.map(conditions);
        let mut offset = inner.offset.unwrap_or(0);
        for record in rows {
            #[cfg(test)]
            super::exists_groups_tests::ROWS_TESTED.with(|rows| rows.set(rows.get() + 1));
            super::function_budget::charge(1)?;
            super::query_budget::charge(1)?;
            if let Some(filter) = &predicate {
                if !evaluate_runtime_filter_result_with_db(
                    Some(&self.inner.db.snapshot()),
                    record,
                    filter,
                    Some(&inner.table),
                    inner.alias.as_deref(),
                )? {
                    continue;
                }
            }
            if offset == 0 {
                return Ok(true);
            }
            offset -= 1;
        }
        Ok(false)
    }
}

/// Whether `EXISTS (inner)` depends on its FROM and WHERE only.
fn only_tests_rows(inner: &TableQuery) -> bool {
    inner.group_by.is_empty()
        && inner.group_by_exprs.is_empty()
        && inner.having.is_none()
        && inner.having_expr.is_none()
        && inner.expand.is_none()
        && inner.sessionize.is_none()
        && inner.as_of.is_none()
        && inner.limit_param.is_none()
        && inner.offset_param.is_none()
        && !(inner.distinct && inner.offset.unwrap_or(0) > 0)
        && !has_aggregate_projections(&effective_table_projections(inner))
}

fn test_one_row(inner: &mut TableQuery) {
    inner.select_items = vec![SelectItem::Expr {
        expr: Expr::lit(Value::Integer(1)),
        alias: None,
    }];
    inner.columns.clear();
    inner.order_by.clear();
    inner.distinct = false;
    inner.limit = Some(inner.limit.unwrap_or(1).min(1));
}

/// Keeps the rows of a view for `inner`, under a name that no table can have.
fn keep_rows(
    inner: &mut TableQuery,
    read: Vec<UnifiedRecord>,
    rows: &mut HashMap<String, Vec<UnifiedRecord>>,
) {
    inner.table = format!("\0view{}", rows.len());
    rows.insert(inner.table.clone(), read);
}

#[derive(Clone, Copy)]
pub(crate) struct DeletePredicate<'a> {
    pub(super) filter: &'a Filter,
    pub(super) exists: Option<&'a RowExists<'a>>,
    pub(super) side_values: &'a super::side_values::SideValues,
}

impl DeletePredicate<'_> {
    pub(super) fn matches(
        &self,
        runtime: &RedDBRuntime,
        table: &str,
        entity: &crate::storage::UnifiedEntity,
    ) -> RedDBResult<bool> {
        let row = super::record_search::StoredRows::of(&runtime.db(), table).read(entity);
        let entity = self.side_values.complete(
            runtime,
            table,
            self.filter,
            self.exists.map(|plan| &plan.outer_columns),
            row.as_ref(),
        )?;
        let entity = entity.as_ref();
        let Some(plan) = self.exists else {
            return super::query_exec::evaluate_entity_filter_result_with_db(
                Some(runtime.db().as_ref()),
                entity,
                self.filter,
                table,
                table,
            );
        };
        let record = super::record_search::runtime_table_record_from_entity(entity.clone())
            .ok_or_else(|| query_error("DELETE EXISTS requires a table row"))?;
        super::join_filter::evaluate_runtime_filter_with_exists(
            Some(runtime.db().as_ref()),
            &record,
            self.filter,
            Some(table),
            Some(table),
            Some(&|query, params| plan.matches(query, params)),
        )
    }
}

pub(super) struct RowExists<'a> {
    rows: HashMap<String, Vec<UnifiedRecord>>,
    /// For a subquery with `column = outer value`: its rows by that column.
    groups: Vec<RowGroups>,
    /// The columns of the outer row that a subquery reads.
    pub(super) outer_columns: BTreeSet<String>,
    memory: super::memory_admission::MutationMemoryReservations<'a>,
    runtime: &'a RedDBRuntime,
}

impl<'a> RowExists<'a> {
    pub(super) fn prepare(
        runtime: &'a RedDBRuntime,
        table: &str,
        alias: Option<&str>,
        filter: &mut Filter,
        original: Option<&Expr>,
        scope: &dyn ReadFrame,
    ) -> RedDBResult<Option<Self>> {
        use reddb_rql::sql_lowering::{expr_to_filter, filter_to_expr};
        if !original.is_some_and(super::where_subquery::contains_subquery) {
            return Ok(None);
        }
        // Resolve ordinary IN/scalar SELECTs once in the statement snapshot.
        // EXISTS retains its inner scope for correlation against each target.
        let mut predicate = runtime.resolve_where_subqueries(
            filter_to_expr(filter),
            &OuterScope::of([&written_table(table, alias)]),
            scope,
        )?;
        let mut has_exists = false;
        visit_expr(&predicate, &mut |expr| {
            if matches!(expr, Expr::FunctionCall { name, .. } if name == EXISTS_EXPR) {
                has_exists = true;
            }
        });
        if !has_exists {
            *filter = expr_to_filter(&predicate);
            return Ok(None);
        }
        let mut outer_query = TableQuery::new(table);
        outer_query.alias = alias.map(str::to_owned);
        outer_query.select_items = vec![SelectItem::Expr {
            expr: Expr::lit(Value::Integer(1)),
            alias: None,
        }];
        let outer = Relation::new(runtime, &outer_query)?;
        let written = written_table(table, alias);
        let mut plan = Self {
            rows: HashMap::new(),
            groups: Vec::new(),
            outer_columns: BTreeSet::new(),
            memory: super::memory_admission::MutationMemoryReservations::new(runtime),
            runtime,
        };
        rewrite_expr(&mut predicate, &mut |expr| {
            let Expr::FunctionCall { name, args, .. } = expr else {
                return Ok(false);
            };
            if name != EXISTS_EXPR {
                return Ok(false);
            }
            let [Expr::Subquery { query, .. }] = args.as_mut_slice() else {
                return Err(query_error("EXISTS requires a subquery"));
            };
            let QueryExpr::Table(inner) = query.query.as_mut() else {
                return Err(query_error("EXISTS requires one inner table"));
            };
            let (bindings, read) = runtime.bind_exists(inner, &outer, &written, None, scope)?;
            for binding in &bindings {
                collect_expr_columns(binding, table, alias, &mut plan.outer_columns);
            }
            if let Some(read) = read {
                for record in &read {
                    plan.memory.admit_growth(
                        (record.retained_heap_bytes() + std::mem::size_of::<UnifiedRecord>())
                            as u64,
                        "exists",
                    )?;
                }
                keep_rows(inner, read, &mut plan.rows);
            }
            if inner.limit != Some(0) && !plan.rows.contains_key(&inner.table) {
                // Materialize the statement snapshot before acquiring target row locks.
                // Each bound inner predicate below still includes its own SELECT policies.
                let db = runtime.inner.db.snapshot();
                let contract = db.collection_contract_arc(&inner.table);
                let retained = super::retention_filter::retained_rows(contract.as_deref());
                let tombstones = runtime.integrity_tombstone_ranges()?;
                let rows = scan_runtime_table_source_records_matching(
                    &db,
                    &inner.table,
                    0,
                    usize::MAX,
                    |record| {
                        if retained.as_ref().is_some_and(|test| !test(record))
                            || super::integrity_tombstone::record_tombstoned(&tombstones, record)
                        {
                            return Ok(false);
                        }
                        plan.memory.admit_growth(
                            (record.retained_heap_bytes()
                                + 2 * std::mem::size_of::<UnifiedRecord>())
                                as u64,
                            "delete exists",
                        )?;
                        Ok(true)
                    },
                )?;
                plan.rows.insert(inner.table.clone(), rows);
            }
            if let Some(rows) = plan.rows.get(&inner.table) {
                let groups = RowGroups::build(runtime, rows, inner, &mut plan.memory)?;
                plan.groups.extend(groups);
            }
            args.extend(bindings);
            Ok(true)
        })?;
        if !plan.outer_columns.is_empty() {
            runtime.check_table_column_projection_authz_with_columns(
                &outer_query,
                scope,
                plan.outer_columns.clone(),
            )?;
        }
        *filter = expr_to_filter(&predicate);
        Ok(Some(plan))
    }

    pub(super) fn matches(&self, query: &QueryExpr, params: &[Value]) -> RedDBResult<bool> {
        let places = match query {
            QueryExpr::Table(inner) => self
                .groups
                .iter()
                .find_map(|groups| groups.places(inner, params)),
            _ => None,
        };
        let QueryExpr::Table(inner) =
            bind(query, params).map_err(|err| query_error(err.to_string()))?
        else {
            return Err(query_error("EXISTS requires one inner table"));
        };
        if inner.limit == Some(0) {
            return Ok(false);
        }
        let rows = &self.rows[&inner.table];
        match places {
            Some(places) => self
                .runtime
                .any_row_matches(places.map(|place| &rows[place]), inner),
            None => self.runtime.any_row_matches(rows, inner),
        }
    }
}

/// The conditions of an inner `WHERE`, each with NULL logic. They are tested
/// one after the other, the row policy first.
fn conditions(predicate: Expr) -> Filter {
    match predicate {
        Expr::BinaryOp {
            op: BinOp::And,
            lhs,
            rhs,
            ..
        } => Filter::And(Box::new(conditions(*lhs)), Box::new(conditions(*rhs))),
        // The tests that a row policy adds stand on their own.
        Expr::BinaryOp {
            op: BinOp::Or,
            lhs,
            rhs,
            ..
        } => Filter::Or(Box::new(conditions(*lhs)), Box::new(conditions(*rhs))),
        Expr::BinaryOp {
            op: BinOp::Eq,
            lhs,
            rhs,
            ..
        } if super::rule_columns::is_test(&lhs) => Filter::CompareExpr {
            lhs: *lhs,
            op: CompareOp::Eq,
            rhs: *rhs,
        },
        // So does a part of a row policy that can fail.
        part if super::rule_columns::holds_guard(&part) => super::rule_columns::guarded_whole(part),
        lhs => Filter::CompareExpr {
            lhs,
            op: CompareOp::Eq,
            rhs: Expr::lit(Value::Boolean(true)),
        },
    }
}

// The replacement is visited at its original scope only. In particular a
// nested SELECT never inherits correlation bindings from a sibling EXISTS.
pub(super) fn rewrite_expr(
    expr: &mut Expr,
    replace: &mut impl FnMut(&mut Expr) -> RedDBResult<bool>,
) -> RedDBResult<()> {
    if replace(expr)? {
        return Ok(());
    }
    match expr {
        Expr::BinaryOp { lhs, rhs, .. } => {
            rewrite_expr(lhs, replace)?;
            rewrite_expr(rhs, replace)?;
        }
        Expr::UnaryOp { operand, .. } | Expr::IsNull { operand, .. } => {
            rewrite_expr(operand, replace)?;
        }
        Expr::Cast { inner, .. } => rewrite_expr(inner, replace)?,
        Expr::FunctionCall { args, .. } => {
            for arg in args {
                rewrite_expr(arg, replace)?;
            }
        }
        Expr::Case {
            branches, else_, ..
        } => {
            for (condition, value) in branches {
                rewrite_expr(condition, replace)?;
                rewrite_expr(value, replace)?;
            }
            if let Some(value) = else_ {
                rewrite_expr(value, replace)?;
            }
        }
        Expr::InList { target, values, .. } => {
            rewrite_expr(target, replace)?;
            for value in values {
                rewrite_expr(value, replace)?;
            }
        }
        Expr::Between {
            target, low, high, ..
        } => {
            rewrite_expr(target, replace)?;
            rewrite_expr(low, replace)?;
            rewrite_expr(high, replace)?;
        }
        Expr::Subquery { .. } | Expr::WindowFunctionCall { .. } => {
            return Err(query_error(
                "nested subqueries and window functions are unsupported in HAVING EXISTS",
            ));
        }
        Expr::Literal { .. } | Expr::Column { .. } | Expr::Parameter { .. } => {}
    }
    Ok(())
}
