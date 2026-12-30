use super::aggregate::NativeAggregateHost;
use super::*;
use crate::catalog::CollectionModel;
use crate::physical::CollectionContract;
use crate::runtime::fast_hash::{FastHashMap, SeededFastBuildHasher};
use crate::runtime::join_filter::refuse_unnamed_variant;
use crate::runtime::join_own_columns;
use crate::runtime::query_budget::QueryCancellationHandle;
use crate::runtime::record_search::{
    JOIN_ABSENT_RELATION, JOIN_LEFT_AGGREGATE_INPUTS, JOIN_RIGHT_AGGREGATE_INPUTS,
};
use crate::runtime::text_comparison::bind_join_filter;
use crate::runtime::virtual_columns::add_to_join_side;
use crate::runtime::where_subquery::join_may_read;
use crate::storage::query::planner::CanonicalLogicalNode;
use crate::storage::unified::SegmentManager;
use reddb_engine::query::evaluator::{EvalError, Row};
use reddb_engine::query::labels::projection_name;
use reddb_engine::query::parameters::visit_expr;
use reddb_engine::query::runtime::aggregation::{
    aggregate_projection_result_with_host, aggregate_value_to_f64, base_function_name,
    build_aggregate_group_key, AggregateGroupKey, CompiledAggPlan, ProjSlot, SlottedAggState,
};
use reddb_engine::query::runtime::text::RegexCache;
use reddb_rql::ast::{BinOp, TableSource, UnaryOp};
use reddb_rql::sql_lowering::{
    aggregate_filter_projection, case_condition_projection, effective_join_filter,
    effective_join_projections, filter_to_expr, projection_to_expr, select_item_to_projection,
};
use std::cell::Cell;
use std::collections::hash_map::Entry;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering as AtomicOrdering};
use std::sync::Arc;

#[path = "join_having.rs"]
mod having;
use having::JoinHaving;
#[path = "join_paged_documents.rs"]
mod paged_documents;
#[path = "join_sorted_rows.rs"]
mod sorted_rows;
#[path = "join_through_index.rs"]
mod through_index;
use sorted_rows::SortedRows;

type JoinTables<'a> = (
    Option<&'a str>,
    Option<&'a str>,
    Option<&'a str>,
    Option<&'a str>,
);

fn resolve_join_field(
    record: &UnifiedRecord,
    field: &FieldRef,
    t: JoinTables<'_>,
) -> Option<Value> {
    resolve_runtime_join_field(record, field, t.0, t.1, t.2, t.3)
}

fn eval_secret_err(error: EvalError, secret: bool, msg: &str) -> RedDBError {
    RedDBError::Query(
        if secret && !matches!(error, EvalError::ReadLimitExceeded { .. }) {
            msg.into()
        } else {
            error.to_string()
        },
    )
}

fn upsert_out_slot<T>(labels: &mut Vec<Arc<str>>, slots: &mut Vec<T>, label: &str, slot: T) {
    if let Some(existing) = labels.iter().position(|n| n.as_ref() == label) {
        slots[existing] = slot;
    } else {
        labels.push(Arc::from(label));
        slots.push(slot);
    }
}

fn refuse_window_functions(query: &JoinQuery) -> RedDBResult<()> {
    let mut found = query
        .return_
        .iter()
        .any(|item| matches!(item, Projection::Window { .. }));
    for item in &query.return_items {
        if let SelectItem::Expr { expr, .. } = item {
            visit_expr(expr, &mut |part| {
                found |= matches!(part, Expr::WindowFunctionCall { .. });
            });
        }
    }
    crate::bail_if!(
        found,
        RedDBError::query(
            "NOT_YET_SUPPORTED: a window function in the select list of a JOIN; write the \
             JOIN in FROM (SELECT ... JOIN ...) AS q, and the window function in the SELECT \
             around it"
        )
    );
    Ok(())
}

pub(crate) fn execute_runtime_join_query(
    runtime: &RedDBRuntime,
    query: &JoinQuery,
) -> RedDBResult<UnifiedResult> {
    refuse_window_functions(query)?;
    let using_layout = join_using_layout(&runtime.inner.db.snapshot(), query)?;
    let records = execute_runtime_canonical_join_query(runtime, query)?;
    let effective_projections = effective_join_projections(query);
    if let Some(layout) = using_layout {
        if effective_projections.is_empty()
            || matches!(effective_projections.as_slice(), [Projection::All])
        {
            let tables = runtime_join_table_context(query);
            let columns: Vec<_> = layout.iter().map(|(_, col)| col.clone()).collect();
            let schema = Arc::new(columns.iter().map(|col| Arc::from(col.as_str())).collect());
            let records = records
                .into_iter()
                .map(|row| {
                    let values = layout
                        .iter()
                        .map(|(rel, col)| {
                            resolve_join_field(&row, &FieldRef::column(rel, col), tables)
                                .unwrap_or(Value::Null)
                        })
                        .collect();
                    UnifiedRecord::with_schema(Arc::clone(&schema), values)
                })
                .collect();
            return Ok(UnifiedResult {
                columns,
                records,
                ..Default::default()
            });
        }
        crate::bail_if!(
            effective_projections
                .iter()
                .any(|p| matches!(p, Projection::All)),
            RedDBError::query("JOIN USING wildcard must be the only projection")
        );
    }
    let columns = projected_columns(&records, &effective_projections);
    Ok(UnifiedResult {
        columns,
        records,
        ..Default::default()
    })
}

fn join_using_layout(db: &RedDB, join: &JoinQuery) -> RedDBResult<Option<Vec<(String, String)>>> {
    if join.using_columns.is_empty() {
        return Ok(None);
    }
    let (QueryExpr::Table(left), QueryExpr::Table(right)) =
        (join.left.as_ref(), join.right.as_ref())
    else {
        return Err(RedDBError::query("JOIN USING requires two table relations"));
    };
    let mut layout = Vec::new();
    for (side, input) in [left, right].into_iter().enumerate() {
        let name = input.alias.as_deref().unwrap_or(&input.table);
        let declared = match &input.source {
            Some(TableSource::Values { columns, .. }) => columns.clone(),
            None | Some(TableSource::Name(_)) => db
                .collection_contract_arc(&input.table)
                .ok_or_else(|| RedDBError::NotFound(input.table.clone()))?
                .declared_columns
                .iter()
                .map(|col| col.name.clone())
                .collect(),
            _ => {
                return Err(RedDBError::query(
                    "JOIN USING requires declared or VALUES input columns",
                ))
            }
        };
        for column in &join.using_columns {
            crate::bail_if!(
                !declared.contains(column),
                Query,
                "column {name}.{column} is missing from JOIN USING input"
            );
        }
        if side == 0 {
            layout.extend(
                join.using_columns
                    .iter()
                    .cloned()
                    .map(|c| (name.to_owned(), c)),
            );
        }
        layout.extend(
            declared
                .into_iter()
                .filter(|c| !join.using_columns.contains(c))
                .map(|c| (name.to_owned(), c)),
        );
    }
    Ok(Some(layout))
}

pub(crate) fn execute_runtime_canonical_join_query(
    runtime: &RedDBRuntime,
    query: &JoinQuery,
) -> RedDBResult<Vec<UnifiedRecord>> {
    validate_projection_functions(&query.return_items)?;
    validate_sort_keys(&query.order_by, &query.return_items, |name| {
        !query.group_by.is_empty() || join_may_read(&runtime.inner.db.snapshot(), query, name)
    })?;
    let _own = join_own_columns::enter(runtime, query);
    if !join_own_columns::any_denied() {
        if let Some(fast) = try_execute_direct_table_radix_join(runtime, query)? {
            return Ok(fast);
        }
        if let Some(fast) = try_execute_direct_table_join_aggregate(runtime, query)? {
            return Ok(fast);
        }
    }
    let db_guard = runtime.inner.db.snapshot();
    let db = db_guard.as_ref();
    let mut bound = query.clone();
    crate::runtime::virtual_columns::expand_join_sides(runtime, &mut bound)?;
    through_index::copy_inner_key_condition(runtime, db, &mut bound);
    if !bound.group_by.is_empty() {
        let projections = effective_join_projections(query);
        for relation in [query.left.as_ref(), query.right.as_ref()] {
            let QueryExpr::Table(source) = relation else {
                continue;
            };
            if !matches!(source.source, None | Some(TableSource::Name(_))) {
                continue;
            }
            let Some(contract) = db.collection_contract_arc(&source.table) else {
                continue;
            };
            let name = source.alias.as_deref().unwrap_or(&source.table);
            let determines_row = contract
                .table_def
                .iter()
                .flat_map(|table| &table.constraints)
                .any(|key| {
                    key.constraint_type == reddb_types::ConstraintType::PrimaryKey
                        && !key.columns.is_empty()
                        && key
                            .columns
                            .iter()
                            .all(|col| query.group_by.contains(&FieldRef::column(name, col)))
                });
            if determines_row {
                for projection in &projections {
                    if let Projection::Field(field @ FieldRef::TableColumn { table, column }, _) =
                        projection
                    {
                        if table == name
                            && contract.declared_columns.iter().any(|c| &c.name == column)
                            && !bound.group_by.contains(field)
                        {
                            bound.group_by.push(field.clone());
                        }
                    }
                }
            }
        }
    }
    let plan = CanonicalPlanner::new(db).build(&QueryExpr::Join(bound.clone()));
    let mut records = execute_runtime_canonical_join_node(runtime, &plan.root, &bound)?;
    join_own_columns::drop_hidden(&mut records);
    Ok(records)
}

pub(crate) fn execute_runtime_canonical_join_node(
    runtime: &RedDBRuntime,
    node: &CanonicalLogicalNode,
    query: &JoinQuery,
) -> RedDBResult<Vec<UnifiedRecord>> {
    let db_guard = runtime.inner.db.snapshot();
    let db = db_guard.as_ref();
    let tables = runtime_join_table_context(query);
    match node.operator.as_str() {
        "filter" | "join" => {
            let mut records = Vec::new();
            stream_runtime_canonical_join_node(runtime, node, query, &mut records)?;
            Ok(records)
        }
        "join_aggregate" => {
            let projections = effective_join_projections(query);
            let arguments = join_aggregate_arguments(query, &projections)?;
            let output = JoinGroupOutput::compile(query, &projections)?;
            let records = execute_runtime_canonical_join_child(runtime, node, query)?;
            aggregate_join_records(db, query, &projections, &arguments, &output, &records)
        }
        "sort" | "document_sort" | "entity_sort" => {
            if !query.order_by.is_empty() {
                let mut rows = SortedRows::new(db, query);
                stream_runtime_canonical_join_node(
                    runtime,
                    canonical_join_child(node)?,
                    query,
                    &mut rows,
                )?;
                return Ok(rows.finish());
            }
            let mut records = execute_runtime_canonical_join_child(runtime, node, query)?;
            if node.operator == "entity_sort" {
                records.sort_by(compare_runtime_ranked_records);
            }
            Ok(records)
        }
        "offset" => Ok(execute_runtime_canonical_join_child(runtime, node, query)?
            .into_iter()
            .skip(query.offset.unwrap_or(0) as usize)
            .collect()),
        "limit" => {
            let records = execute_runtime_canonical_join_child(runtime, node, query)?;
            Ok(match query.limit {
                Some(limit) => records.into_iter().take(limit as usize).collect(),
                None => records,
            })
        }
        "projection" => {
            let records = execute_runtime_canonical_join_child(runtime, node, query)?;
            let projections = effective_join_projections(query);
            if let Some(fast) = try_project_join_records_columnar(&records, &projections, tables) {
                return Ok(fast);
            }
            records
                .iter()
                .map(|r| {
                    project_runtime_join_record_with_db(
                        Some(db),
                        r,
                        &projections,
                        tables.0,
                        tables.1,
                        tables.2,
                        tables.3,
                    )
                })
                .collect()
        }
        other => Err(crate::err!(
            Query,
            "unsupported canonical join operator {other}"
        )),
    }
}

fn stream_runtime_canonical_join_node(
    runtime: &RedDBRuntime,
    node: &CanonicalLogicalNode,
    query: &JoinQuery,
    output: &mut dyn JoinOutput,
) -> RedDBResult<()> {
    match node.operator.as_str() {
        "filter" => {
            let child = canonical_join_child(node)?;
            let db_guard = runtime.inner.db.snapshot();
            let db = db_guard.as_ref();
            let Some(filter) = bind_join_filter(db, query)? else {
                return stream_runtime_canonical_join_node(runtime, child, query, output);
            };
            crate::bail_if!(
                super::super::where_subquery::contains_subquery(&filter_to_expr(&filter)),
                RedDBError::query("a subquery in the condition of a JOIN did not run; run it first, or use it in FROM (SELECT ... WHERE ...)")
            );
            if child.operator == "join"
                && !query.lateral
                && join_own_columns::current().is_empty()
                && matches!(canonical_join_type(child)?, JoinType::Cross)
                && try_execute_expression_equi_join(runtime, db, child, query, &filter, output)?
            {
                return Ok(());
            }
            let mut accepted = AcceptedRows {
                db,
                filter: &filter,
                tables: runtime_join_table_context(query),
                output,
            };
            stream_runtime_canonical_join_node(runtime, child, query, &mut accepted)
        }
        "join" if join_own_columns::current().is_empty() => {
            execute_runtime_canonical_join_base(runtime, node, query, output)
        }
        "join" => {
            let mut output = join_own_columns::FillAbsent::new(query, output);
            execute_runtime_canonical_join_base(runtime, node, query, &mut output)
        }
        _ => push_all(
            output,
            execute_runtime_canonical_join_node(runtime, node, query)?,
        ),
    }
}

fn push_all(output: &mut dyn JoinOutput, records: Vec<UnifiedRecord>) -> RedDBResult<()> {
    output.reserve(records.len());
    records.into_iter().try_for_each(|r| output.push(r))
}

struct AcceptedRows<'a> {
    db: &'a RedDB,
    filter: &'a Filter,
    tables: JoinTables<'a>,
    output: &'a mut dyn JoinOutput,
}

impl JoinOutput for AcceptedRows<'_> {
    fn push(&mut self, record: UnifiedRecord) -> RedDBResult<()> {
        if try_evaluate_runtime_join_filter_with_db(
            Some(self.db),
            &record,
            self.filter,
            self.tables,
        )? {
            self.output.push(record)?;
        }
        Ok(())
    }
}

#[derive(Default)]
struct JoinAggregateInput {
    value: Option<Expr>,
    filter: Option<Expr>,
}

impl JoinAggregateInput {
    fn expressions(&self) -> impl Iterator<Item = &Expr> {
        self.value.iter().chain(&self.filter)
    }
}

fn join_aggregate_arguments(
    query: &JoinQuery,
    projections: &[Projection],
) -> RedDBResult<Vec<JoinAggregateInput>> {
    let mut items = query
        .return_items
        .iter()
        .filter(|item| select_item_to_projection(item).is_some());
    projections
        .iter()
        .map(|projection| {
            let item = items.next();
            if !query.group_by.is_empty()
                && matches!(
                    projection,
                    Projection::Field(FieldRef::TableColumn { .. }, _)
                )
            {
                return Ok(JoinAggregateInput::default());
            }
            let expression = match item {
                Some(SelectItem::Expr {
                    expr: Expr::FunctionCall { args, .. },
                    ..
                }) => args.first(),
                _ => None,
            };
            join_aggregate_argument(projection, expression)
        })
        .collect()
}

fn join_aggregate_argument(
    projection: &Projection,
    expression: Option<&Expr>,
) -> RedDBResult<JoinAggregateInput> {
    if let Projection::Function(name, args) = projection {
        let (inputs, filter) = aggregate_filter_projection(args)
            .map_or((args.as_slice(), None), |(i, p)| (i, Some(p.clone())));
        match (base_function_name(name), inputs) {
            ("COUNT", [Projection::All]) => {
                return Ok(JoinAggregateInput {
                    value: None,
                    filter,
                })
            }
            ("COUNT" | "SUM" | "AVG" | "SUM_DISTINCT" | "MIN" | "MAX", [argument]) => {
                let expr = expression
                    .cloned()
                    .or_else(|| projection_to_expr(argument).map(|(e, _)| e));
                if let Some(value) = expr.and_then(join_arithmetic_expression) {
                    return Ok(JoinAggregateInput {
                        value: Some(value),
                        filter,
                    });
                }
            }
            _ => {}
        }
    }
    Err(RedDBError::query("join aggregates support grouping columns, COUNT(*) or COUNT(expression), MIN or MAX of an expression, and SUM, SUM(DISTINCT) or AVG of a numeric expression"))
}

fn join_arithmetic_expression(expression: Expr) -> Option<Expr> {
    match expression {
        Expr::Literal { value, .. } => Some(Expr::lit(value)),
        Expr::Column { field, .. } if matches!(&field, FieldRef::TableColumn { column, .. } if column != "*") => {
            Some(Expr::col(field))
        }
        Expr::UnaryOp {
            op: UnaryOp::Neg,
            operand,
            ..
        } => Some(Expr::UnaryOp {
            op: UnaryOp::Neg,
            operand: Box::new(join_arithmetic_expression(*operand)?),
            span: reddb_rql::ast::Span::synthetic(),
        }),
        Expr::BinaryOp { op, lhs, rhs, .. }
            if matches!(
                op,
                BinOp::Add | BinOp::Sub | BinOp::Mul | BinOp::Div | BinOp::Mod
            ) =>
        {
            Some(Expr::binop(
                op,
                join_arithmetic_expression(*lhs)?,
                join_arithmetic_expression(*rhs)?,
            ))
        }
        _ => None,
    }
}

fn join_aggregate_fields(
    arguments: &[JoinAggregateInput],
    group_by: &[FieldRef],
    output: &JoinGroupOutput<'_>,
) -> HashMap<FieldRef, usize> {
    let mut fields = HashMap::new();
    let mut insert = |field: &FieldRef| {
        let next = fields.len();
        fields.entry(field.clone()).or_insert(next);
    };
    for field in group_by
        .iter()
        .chain(output.column_references().map(|c| c.field))
    {
        insert(field);
    }
    for argument in output
        .arguments(arguments)
        .flat_map(JoinAggregateInput::expressions)
    {
        visit_expr(argument, &mut |expr| {
            if let Expr::Column { field, .. } = expr {
                insert(field);
            }
        });
    }
    fields
}

struct JoinGroupColumn<'a> {
    field: &'a FieldRef,
    index: usize,
}

enum JoinGroupOrder<'a> {
    Key(JoinGroupColumn<'a>),
    Projection(usize),
}

struct JoinGroupOutput<'a> {
    keys: Vec<Option<JoinGroupColumn<'a>>>,
    order: Vec<JoinGroupOrder<'a>>,
    having: Option<JoinHaving<'a>>,
    order_aggregates: Vec<(Projection, JoinAggregateInput)>,
}

impl<'a> JoinGroupOutput<'a> {
    fn compile(query: &'a JoinQuery, projections: &'a [Projection]) -> RedDBResult<Self> {
        let mut output = Self {
            keys: Vec::new(),
            order: Vec::new(),
            having: None,
            order_aggregates: Vec::new(),
        };
        if query.group_by.is_empty() {
            crate::bail_if!(
                query.having.is_some(),
                RedDBError::query("HAVING on joins requires GROUP BY")
            );
            return Ok(output);
        }
        crate::bail_if!(
            !matches!(query.left.as_ref(), QueryExpr::Table(_))
                || !matches!(query.right.as_ref(), QueryExpr::Table(_)),
            RedDBError::query("GROUP BY on joins requires two table inputs")
        );
        let group_column = |field: &'a FieldRef| {
            query
                .group_by
                .iter()
                .position(|key| key == field)
                .or_else(|| {
                    let FieldRef::TableColumn { table, column } = field else {
                        return None;
                    };
                    query.group_by.iter().position(|key| {
                        matches!(key, FieldRef::TableColumn { table: kt, column: kc }
                            if column == kc && (table.is_empty() || kt.is_empty()))
                    })
                })
                .map(|index| JoinGroupColumn { field, index })
                .ok_or_else(|| {
                    let label = reddb_engine::query::labels::field_ref_name(field);
                    crate::err!(
                        Query,
                        "join aggregate column {label} must appear in GROUP BY or be an aggregate"
                    )
                })
        };
        let labels: Vec<_> = projections.iter().map(projection_name).collect();
        if let Some(having) = &query.having {
            output.having = Some(JoinHaving::compile(
                having,
                &group_column,
                projections.len(),
            )?);
        }
        for projection in projections {
            output.keys.push(match projection {
                Projection::Field(field, _) => Some(group_column(field)?),
                _ => None,
            });
        }
        let ordinal = |position: i64| {
            usize::try_from(position)
                .ok()
                .and_then(|p| p.checked_sub(1))
                .filter(|i| *i < projections.len())
                .map(JoinGroupOrder::Projection)
                .ok_or_else(|| {
                    crate::err!(
                        Query,
                        "ORDER BY position {position} is not in the select list"
                    )
                })
        };
        for clause in &query.order_by {
            let key = match &clause.expr {
                Some(Expr::Literal {
                    value: Value::Integer(position),
                    ..
                }) => ordinal(*position)?,
                Some(Expr::UnaryOp {
                    op: UnaryOp::Neg,
                    operand,
                    ..
                }) if matches!(
                    operand.as_ref(),
                    Expr::Literal {
                        value: Value::Integer(_),
                        ..
                    }
                ) =>
                {
                    let Expr::Literal {
                        value: Value::Integer(p),
                        ..
                    } = operand.as_ref()
                    else {
                        unreachable!()
                    };
                    ordinal(p.saturating_neg())?
                }
                None => {
                    let mut matches = labels.iter().enumerate().filter(|(_, label)| {
                        matches!(&clause.field, FieldRef::TableColumn { table, column }
                            if table.is_empty() && column == *label)
                    });
                    if let Some((index, label)) = matches.next() {
                        crate::bail_if!(
                            matches.next().is_some(),
                            Query,
                            "join aggregate column {label} is ambiguous"
                        );
                        JoinGroupOrder::Projection(index)
                    } else {
                        JoinGroupOrder::Key(group_column(&clause.field)?)
                    }
                }
                Some(expr @ Expr::FunctionCall { name, args, .. })
                    if reddb_engine::query::runtime::aggregation::is_aggregate_function(name) =>
                {
                    let projection = reddb_rql::sql_lowering::expr_to_projection(expr)
                        .ok_or_else(|| RedDBError::query("unsupported join ORDER BY aggregate"))?;
                    let input = join_aggregate_argument(&projection, args.first())?;
                    let index = projections.len()
                        + output.having.as_ref().map_or(0, |h| h.aggregates.len())
                        + output.order_aggregates.len();
                    output.order_aggregates.push((projection, input));
                    JoinGroupOrder::Projection(index)
                }
                _ => return Err(RedDBError::query(
                    "ORDER BY on grouped joins requires a group column, SELECT alias, or position",
                )),
            };
            output.order.push(key);
        }
        Ok(output)
    }
    fn column_references(&self) -> impl Iterator<Item = &JoinGroupColumn<'a>> {
        self.keys
            .iter()
            .flatten()
            .chain(self.order.iter().filter_map(|o| match o {
                JoinGroupOrder::Key(column) => Some(column),
                JoinGroupOrder::Projection(_) => None,
            }))
            .chain(self.having.iter().flat_map(JoinHaving::group_columns))
    }
    fn arguments<'b>(
        &'b self,
        visible: &'b [JoinAggregateInput],
    ) -> impl Iterator<Item = &'b JoinAggregateInput> {
        visible
            .iter()
            .chain(self.having.iter().flat_map(|h| &h.arguments))
            .chain(self.order_aggregates.iter().map(|(_, arg)| arg))
    }
}

struct JoinAggregateRow<'a> {
    fields: &'a HashMap<FieldRef, usize>,
    inputs: [&'a [Value]; 2],
    sensitive: Cell<bool>,
    regex_cache: &'a RegexCache,
}

impl Row for JoinAggregateRow<'_> {
    fn get(&self, field: &FieldRef) -> Option<Value> {
        self.try_get(field).ok().flatten()
    }
    fn regex_cache(&self) -> Option<&RegexCache> {
        Some(self.regex_cache)
    }
    fn try_get(&self, field: &FieldRef) -> Result<Option<Value>, EvalError> {
        let Some(&index) = self.fields.get(field) else {
            return Ok(None);
        };
        let value = self
            .inputs
            .iter()
            .filter_map(|values| values.get(index))
            .find(|v| !v.is_null())
            .cloned()
            .unwrap_or(Value::Null);
        decode_join_value(value, &self.sensitive).map(Some)
    }
}

fn decode_join_value(value: Value, sensitive: &Cell<bool>) -> Result<Value, EvalError> {
    if matches!(&value, Value::Secret(_)) {
        sensitive.set(true);
    }
    super::super::execution_context::try_secret_query_input(value)
        .map(|value| value.unwrap_or(Value::Null))
        .map_err(|limit| EvalError::ReadLimitExceeded {
            required_bytes: limit.required_bytes,
            limit_bytes: limit.limit_bytes,
        })
}

struct JoinConditionRow<F> {
    field: F,
    sensitive: Cell<bool>,
}

impl<F: Fn(&FieldRef) -> Option<Value>> Row for JoinConditionRow<F> {
    fn get(&self, field: &FieldRef) -> Option<Value> {
        self.try_get(field).ok().flatten()
    }
    fn try_get(&self, field: &FieldRef) -> Result<Option<Value>, EvalError> {
        decode_join_value((self.field)(field).unwrap_or(Value::Null), &self.sensitive).map(Some)
    }
}

struct JoinAggregateGroup {
    values: Vec<Value>,
    sensitive_keys: Vec<bool>,
    state: SlottedAggState,
    sensitive: Vec<bool>,
    integer_sums: Vec<Option<i128>>,
}

impl JoinAggregateGroup {
    fn new(plan: &CompiledAggPlan, values: Vec<Value>, sensitive: &[bool]) -> Self {
        let state = SlottedAggState::new(plan);
        Self {
            sensitive_keys: vec![false; values.len()],
            values,
            sensitive: sensitive.to_vec(),
            integer_sums: vec![Some(0); state.sum_slot_count()],
            state,
        }
    }
}

fn int_sum_to_value(total: i128) -> Value {
    i64::try_from(total)
        .map(Value::Integer)
        .unwrap_or_else(|_| Value::DecimalText(total.to_string()))
}

fn compare_join_order_values(
    left: &Value,
    right: &Value,
    ascending: bool,
    nulls_first: bool,
) -> Ordering {
    reddb_engine::query::runtime::ordering::compare_runtime_optional_values_directed(
        &crate::runtime::execution_context::secret_query_input,
        Some(left),
        Some(right),
        ascending,
        nulls_first,
    )
}

fn join_integer_average(total: i128, count: u64) -> Value {
    if count == 0 {
        return Value::Null;
    }
    let leading_group = |mut number: u128| {
        let mut weight = 0_i32;
        while number >= 10_000 {
            number /= 10_000;
            weight += 1;
        }
        (weight, number)
    };
    let (magnitude, count) = (total.unsigned_abs(), u128::from(count));
    let (sum_weight, sum_digit) = leading_group(magnitude);
    let (count_weight, count_digit) = leading_group(count);
    let quotient_weight = sum_weight - count_weight - i32::from(sum_digit <= count_digit);
    let scale = (16 - 4 * quotient_weight).max(0) as usize;
    let (mut whole, mut remainder, mut fraction) = (magnitude / count, magnitude % count, 0_u128);
    for _ in 0..scale {
        remainder *= 10;
        fraction = fraction * 10 + remainder / count;
        remainder %= count;
    }
    if remainder * 2 >= count {
        fraction += 1;
        if fraction == 10_u128.pow(scale as u32) {
            whole += 1;
            fraction = 0;
        }
    }
    let sign = if total < 0 && (whole != 0 || fraction != 0) {
        "-"
    } else {
        ""
    };
    if scale == 0 {
        Value::DecimalText(format!("{sign}{whole}"))
    } else {
        Value::DecimalText(format!("{sign}{whole}.{fraction:0scale$}"))
    }
}

fn aggregate_join_records(
    db: &RedDB,
    query: &JoinQuery,
    projections: &[Projection],
    arguments: &[JoinAggregateInput],
    output: &JoinGroupOutput<'_>,
    records: &[UnifiedRecord],
) -> RedDBResult<Vec<UnifiedRecord>> {
    let typed_projections: Vec<_> = projections
        .iter()
        .chain(output.having.iter().flat_map(|h| &h.aggregates))
        .chain(output.order_aggregates.iter().map(|(p, _)| p))
        .zip(output.arguments(arguments))
        .map(|(projection, input)| match (projection, &input.value) {
            (Projection::Function(name, args), Some(value)) => {
                let mut args = args.clone();
                args[0] = case_condition_projection(value.clone());
                Projection::Function(name.clone(), args)
            }
            _ => projection.clone(),
        })
        .collect();
    let plan = CompiledAggPlan::compile(&typed_projections)
        .ok_or_else(|| RedDBError::query("join aggregate projections are too deeply nested"))?;
    let slot_key = |slot: &ProjSlot| match *slot {
        ProjSlot::SumCount(i) => Some((0, i)),
        ProjSlot::CountOnly(i) => Some((1, i)),
        ProjSlot::SumDistinct(i) => Some((2, i)),
        ProjSlot::Min(i) => Some((3, i)),
        ProjSlot::Max(i) => Some((4, i)),
        _ => None,
    };
    let mut counts = [0usize; 5];
    for slot in &plan.proj_slots {
        if let Some((kind, _)) = slot_key(slot) {
            counts[kind] += 1;
        }
    }
    let mut offsets = [0usize; 5];
    for i in 1..5 {
        offsets[i] = offsets[i - 1] + counts[i - 1];
    }
    let sensitivity_index = |slot: &ProjSlot| slot_key(slot).map(|(k, i)| offsets[k] + i);
    let mut sensitive = vec![false; offsets[4] + counts[4]];
    for (slot, input) in plan.proj_slots.iter().zip(output.arguments(arguments)) {
        if let Some(index) = sensitivity_index(slot) {
            for argument in input.expressions() {
                visit_expr(argument, &mut |expr| {
                    sensitive[index] |= matches!(
                        expr,
                        Expr::Literal {
                            value: Value::Secret(_),
                            ..
                        }
                    );
                });
            }
        }
    }
    let fields = join_aggregate_fields(arguments, &query.group_by, output);
    let grouped = !query.group_by.is_empty();
    let mut scalar = JoinAggregateGroup::new(&plan, Vec::new(), &sensitive);
    let mut groups = HashMap::new();
    let group_limit = if grouped {
        crate::runtime::materialization_limit::max_materialized_rows(db)?
    } else {
        usize::MAX
    };
    let inputs = if !grouped && sensitive.is_empty() {
        scalar.state.count = records.len() as u64;
        &[]
    } else {
        records
    };
    let regex_cache = RegexCache::default();
    for record in inputs {
        let row_inputs = [JOIN_LEFT_AGGREGATE_INPUTS, JOIN_RIGHT_AGGREGATE_INPUTS].map(|key| {
            match record.get(key) {
                Some(Value::Array(values)) => values.as_slice(),
                _ => &[],
            }
        });
        let row = JoinAggregateRow {
            fields: &fields,
            inputs: row_inputs,
            sensitive: Cell::new(false),
            regex_cache: &regex_cache,
        };
        let group = if grouped {
            let keys = query
                .group_by
                .iter()
                .map(|field| {
                    row.sensitive.set(false);
                    row.try_get(field)
                        .map(|v| (v.unwrap_or(Value::Null), row.sensitive.get()))
                        .map_err(RedDBError::query)
                })
                .collect::<RedDBResult<Vec<_>>>()?;
            let (values, sensitivity): (Vec<_>, Vec<_>) = keys.into_iter().unzip();
            let next = groups.len() + 1;
            let group = match groups.entry(build_aggregate_group_key(&values)) {
                Entry::Occupied(entry) => entry.into_mut(),
                Entry::Vacant(entry) => {
                    crate::runtime::materialization_limit::check("aggregation", next, group_limit)?;
                    entry.insert(JoinAggregateGroup::new(&plan, values, &sensitive))
                }
            };
            for (s, ks) in group.sensitive_keys.iter_mut().zip(sensitivity) {
                *s |= ks;
            }
            group
        } else {
            &mut scalar
        };
        group.state.count += 1;
        for (slot, input) in plan.proj_slots.iter().zip(output.arguments(arguments)) {
            let Some(index) = sensitivity_index(slot) else {
                continue;
            };
            row.sensitive.set(false);
            let mut evaluate = |expression: &Expr| {
                let value = super::super::expr_eval::evaluate_typed_expr_with_secret_literals(
                    expression, &row,
                );
                group.sensitive[index] |= row.sensitive.get();
                value.map_err(|err| {
                    eval_secret_err(
                        err,
                        group.sensitive[index],
                        "secret expression evaluation failed",
                    )
                })
            };
            if let Some(predicate) = &input.filter {
                if !super::super::join_filter::aggregate_filter_accepts(Some(evaluate(predicate)?))?
                {
                    continue;
                }
            }
            let value = input
                .value
                .as_ref()
                .map(evaluate)
                .transpose()?
                .unwrap_or(Value::Boolean(true));
            if let ProjSlot::SumCount(index) = *slot {
                if let Some(total) = &mut group.integer_sums[index] {
                    match value {
                        Value::Integer(v) | Value::BigInt(v) => *total += i128::from(v),
                        Value::UnsignedInteger(v) => *total += i128::from(v),
                        _ if aggregate_value_to_f64(&value).is_some() => {
                            group.integer_sums[index] = None;
                        }
                        _ => {}
                    }
                }
            }
            group.state.accumulate(&NativeAggregateHost, slot, value);
        }
    }
    let mut records = Vec::with_capacity(if grouped { groups.len() } else { 1 });
    for group in groups.into_values().chain((!grouped).then_some(scalar)) {
        let mut values = Vec::with_capacity(typed_projections.len());
        for (position, typed) in typed_projections.iter().enumerate() {
            let pair = if let Some(Some(key)) = output.keys.get(position) {
                (
                    group.values[key.index].clone(),
                    group.sensitive_keys[key.index],
                )
            } else {
                let (_, mut value) = aggregate_projection_result_with_host(
                    &NativeAggregateHost,
                    typed,
                    &group.state,
                    &plan,
                )
                .expect("validated join aggregate has a result slot");
                let mut is_sensitive = false;
                if let Projection::Function(name, args) = typed {
                    let func = base_function_name(name);
                    let (kind, slot) = match func {
                        "COUNT" => (1, plan.count_slot(args)),
                        "SUM_DISTINCT" => (2, plan.sum_distinct_slot(args)),
                        "MIN" => (3, plan.min_slot(args)),
                        "MAX" => (4, plan.max_slot(args)),
                        _ => (0, plan.sum_count_slot(args)),
                    };
                    if let Some(i) = slot {
                        if kind == 0 {
                            if let Some(total) = group.integer_sums[i] {
                                match func {
                                    "SUM" if !value.is_null() => value = int_sum_to_value(total),
                                    "AVG" => {
                                        value = join_integer_average(
                                            total,
                                            group.state.sum_agg_counts[i],
                                        );
                                    }
                                    _ => {}
                                }
                            }
                        }
                        is_sensitive = group.sensitive[offsets[kind] + i];
                    }
                }
                (value, is_sensitive)
            };
            values.push(pair);
        }
        if let Some(having) = &output.having {
            if !having.matches(&group, &values)? {
                continue;
            }
        }
        let mut record = UnifiedRecord::new();
        for (projection, (value, is_sensitive)) in projections.iter().zip(&values) {
            let output_value = if *is_sensitive {
                super::super::execution_context::secret_query_output(value.clone())?
            } else {
                value.clone()
            };
            record.set(&projection_name(projection), output_value);
        }
        let sort_keys: Vec<_> = output
            .order
            .iter()
            .map(|key| match key {
                JoinGroupOrder::Key(column) => group.values[column.index].clone(),
                JoinGroupOrder::Projection(index) => values[*index].0.clone(),
            })
            .collect();
        records.push((record, sort_keys));
    }
    if !output.order.is_empty() {
        records.sort_by(|(_, left), (_, right)| {
            left.iter()
                .zip(right)
                .zip(&query.order_by)
                .find_map(|((l, r), c)| {
                    let ord = compare_join_order_values(l, r, c.ascending, c.nulls_first);
                    (ord != Ordering::Equal).then_some(ord)
                })
                .unwrap_or(Ordering::Equal)
        });
    }
    Ok(records.into_iter().map(|(record, _)| record).collect())
}

fn attach_join_aggregate_columns(
    fields: &HashMap<FieldRef, usize>,
    group_by: &[FieldRef],
    output: &JoinGroupOutput<'_>,
    db: &RedDB,
    mut inputs: [(&mut [UnifiedRecord], Option<&str>, Option<&str>); 2],
) -> RedDBResult<()> {
    let contracts = inputs
        .each_ref()
        .map(|(_, name, _)| name.and_then(|name| db.collection_contract_arc(name)));
    let mut bound = [vec![None; fields.len()], vec![None; fields.len()]];
    for (field, index) in fields {
        let FieldRef::TableColumn { table, column } = field else {
            return Err(RedDBError::query(
                "join aggregate expressions require table columns",
            ));
        };
        let has_column = |side: usize| {
            contracts[side]
                .as_ref()
                .is_some_and(|c| c.declared_columns.iter().any(|d| d.name == *column))
                || inputs[side].0.iter().any(|r| r.contains_column(column))
        };
        let matching = if table.is_empty() {
            std::array::from_fn(has_column)
        } else {
            inputs
                .each_ref()
                .map(|(_, name, alias)| runtime_table_context_matches(table, *name, *alias))
        };
        let side = match matching {
            [true, false] => 0,
            [false, true] => 1,
            [true, true] => crate::bail!(Query, "join aggregate column {column} is ambiguous"),
            [false, false] => crate::bail!(Query, "join aggregate column {column} does not exist"),
        };
        crate::bail_if!(
            contracts[side]
                .as_ref()
                .is_some_and(|c| !c.declared_columns.is_empty())
                && !has_column(side),
            Query,
            "join aggregate column {column} does not exist"
        );
        bound[side][*index] = Some(column.as_str());
    }
    for column in output.column_references() {
        let (projected, grouped) = (fields[column.field], fields[&group_by[column.index]]);
        if !bound
            .iter()
            .any(|side| side[projected].is_some() && side[projected] == side[grouped])
        {
            let label = reddb_engine::query::labels::field_ref_name(column.field);
            crate::bail!(
                Query,
                "join aggregate column {label} must appear in GROUP BY or be an aggregate"
            );
        }
    }
    let keys = [JOIN_LEFT_AGGREGATE_INPUTS, JOIN_RIGHT_AGGREGATE_INPUTS];
    for (side, (records, _, _)) in inputs.iter_mut().enumerate() {
        let has_inputs = bound[side].iter().any(Option::is_some);
        for record in records.iter_mut() {
            crate::bail_if!(
                keys.iter().any(|key| record.contains_column(key)),
                RedDBError::query("join input uses a reserved aggregate column")
            );
            let values = if has_inputs {
                bound[side]
                    .iter()
                    .map(|col| {
                        col.and_then(|c| record.get(c))
                            .cloned()
                            .unwrap_or(Value::Null)
                    })
                    .collect()
            } else {
                Vec::new()
            };
            record.set(keys[side], Value::Array(values));
        }
    }
    Ok(())
}

#[cfg(test)]
thread_local! {
    static EXPR_EQUI_JOIN_HASH_HITS: Cell<u64> = const { Cell::new(0) };
}

#[cfg(test)]
pub(crate) fn reset_expr_equi_join_hash_hits() {
    EXPR_EQUI_JOIN_HASH_HITS.with(|hits| hits.set(0));
}

#[cfg(test)]
pub(crate) fn expr_equi_join_hash_hits() -> u64 {
    EXPR_EQUI_JOIN_HASH_HITS.with(Cell::get)
}

struct ExpressionEquiJoinPlan {
    left_key_expr: Expr,
    right_key_expr: Expr,
    residual_filter: Option<Filter>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum JoinExprSide {
    Constant,
    LeftOnly,
    RightOnly,
    MixedOrUnknown,
}

fn collect_join_relation_names(expr: &QueryExpr, out: &mut Vec<String>) {
    match expr {
        QueryExpr::Table(table) => {
            if !table.table.is_empty() {
                out.push(table.table.clone());
            }
            if let Some(alias) = table.alias.as_ref().filter(|a| !a.is_empty()) {
                out.push(alias.clone());
            }
        }
        QueryExpr::Vector(vector) => {
            out.push("vector".to_string());
            if let Some(alias) = vector.alias.as_ref().filter(|a| !a.is_empty()) {
                out.push(alias.clone());
            }
        }
        QueryExpr::Join(join) => {
            collect_join_relation_names(&join.left, out);
            collect_join_relation_names(&join.right, out);
        }
        _ => {}
    }
}

fn declared_table_columns(db: &RedDB, expr: &QueryExpr) -> Option<Vec<String>> {
    let QueryExpr::Table(table) = expr else {
        return None;
    };
    if !matches!(table.source, None | Some(TableSource::Name(_))) {
        return None;
    }
    let contract = db.collection_contract_arc(&table.table)?;
    (contract.declared_model == CollectionModel::TABLE).then(|| {
        contract
            .declared_columns
            .iter()
            .map(|col| col.name.clone())
            .collect()
    })
}

fn combine_join_expr_side(left: JoinExprSide, right: JoinExprSide) -> JoinExprSide {
    use JoinExprSide::*;
    match (left, right) {
        (Constant, other) | (other, Constant) => other,
        (LeftOnly, LeftOnly) => LeftOnly,
        (RightOnly, RightOnly) => RightOnly,
        _ => MixedOrUnknown,
    }
}

struct SideClassifier<'a> {
    left_names: &'a [String],
    right_names: &'a [String],
    left_cols: Option<&'a [String]>,
    right_cols: Option<&'a [String]>,
}

impl SideClassifier<'_> {
    fn from_flags(on_left: bool, on_right: bool) -> JoinExprSide {
        match (on_left, on_right) {
            (true, false) => JoinExprSide::LeftOnly,
            (false, true) => JoinExprSide::RightOnly,
            _ => JoinExprSide::MixedOrUnknown,
        }
    }
    fn classify_all<'a>(
        &self,
        exprs: impl IntoIterator<Item = &'a Expr>,
        depth: u32,
    ) -> JoinExprSide {
        let mut side = JoinExprSide::Constant;
        for expr in exprs {
            side = combine_join_expr_side(side, self.classify(expr, depth));
            if side == JoinExprSide::MixedOrUnknown {
                return side;
            }
        }
        side
    }
    fn classify(&self, expr: &Expr, depth: u32) -> JoinExprSide {
        use JoinExprSide::*;
        if depth > reddb_rql::limits::JSON_LITERAL_MAX_DEPTH {
            return MixedOrUnknown;
        }
        match expr {
            Expr::Literal { value, .. } => {
                if matches!(value, Value::Secret(_)) {
                    MixedOrUnknown
                } else {
                    Constant
                }
            }
            Expr::Column { field, .. } => {
                let FieldRef::TableColumn { table, column } = field else {
                    return MixedOrUnknown;
                };
                if column.is_empty() || column == "*" {
                    return MixedOrUnknown;
                }
                if !table.is_empty() {
                    Self::from_flags(
                        self.left_names
                            .iter()
                            .any(|k| k.eq_ignore_ascii_case(table)),
                        self.right_names
                            .iter()
                            .any(|k| k.eq_ignore_ascii_case(table)),
                    )
                } else if let (Some(lcols), Some(rcols)) = (self.left_cols, self.right_cols) {
                    let root = column.split('.').next().unwrap_or(column);
                    Self::from_flags(
                        lcols.iter().any(|c| c == root),
                        rcols.iter().any(|c| c == root),
                    )
                } else {
                    MixedOrUnknown
                }
            }
            Expr::UnaryOp { operand, .. }
            | Expr::IsNull { operand, .. }
            | Expr::Cast { inner: operand, .. } => self.classify(operand, depth + 1),
            Expr::BinaryOp { lhs, rhs, .. } => {
                self.classify_all([lhs.as_ref(), rhs.as_ref()], depth + 1)
            }
            Expr::FunctionCall { name, args, .. } => {
                if name == reddb_rql::ast::EXISTS_EXPR
                    || reddb_rql::known_functions::answers_anew(name)
                {
                    MixedOrUnknown
                } else {
                    self.classify_all(args, depth + 1)
                }
            }
            Expr::Case {
                branches, else_, ..
            } => self.classify_all(
                branches
                    .iter()
                    .flat_map(|(c, v)| [c, v])
                    .chain(else_.as_deref()),
                depth + 1,
            ),
            Expr::InList { target, values, .. } => {
                self.classify_all(std::iter::once(target.as_ref()).chain(values), depth + 1)
            }
            Expr::Between {
                target, low, high, ..
            } => self.classify_all([target.as_ref(), low.as_ref(), high.as_ref()], depth + 1),
            Expr::Parameter { .. } | Expr::Subquery { .. } | Expr::WindowFunctionCall { .. } => {
                MixedOrUnknown
            }
        }
    }
}

fn flatten_and_conjuncts<'a>(filter: &'a Filter, out: &mut Vec<&'a Filter>, depth: u32) -> bool {
    if depth > reddb_rql::limits::JSON_LITERAL_MAX_DEPTH {
        return false;
    }
    match filter {
        Filter::And(left, right) => {
            flatten_and_conjuncts(left, out, depth + 1)
                && flatten_and_conjuncts(right, out, depth + 1)
        }
        other => {
            out.push(other);
            true
        }
    }
}

fn has_nested_outer_join(expr: &QueryExpr) -> bool {
    match expr {
        QueryExpr::Join(join) => {
            !matches!(join.join_type, JoinType::Inner | JoinType::Cross)
                || has_nested_outer_join(join.left.as_ref())
                || has_nested_outer_join(join.right.as_ref())
        }
        _ => false,
    }
}

fn extract_expression_equi_join_plan(
    db: &RedDB,
    query: &JoinQuery,
    filter: &Filter,
) -> Option<ExpressionEquiJoinPlan> {
    if has_nested_outer_join(query.left.as_ref()) || has_nested_outer_join(query.right.as_ref()) {
        return None;
    }
    let mut conjuncts = Vec::new();
    if !flatten_and_conjuncts(filter, &mut conjuncts, 0) {
        return None;
    }
    let (mut left_names, mut right_names) = (Vec::new(), Vec::new());
    collect_join_relation_names(query.left.as_ref(), &mut left_names);
    collect_join_relation_names(query.right.as_ref(), &mut right_names);
    let left_declared = declared_table_columns(db, query.left.as_ref());
    let right_declared = declared_table_columns(db, query.right.as_ref());
    let classifier = SideClassifier {
        left_names: &left_names,
        right_names: &right_names,
        left_cols: left_declared.as_deref(),
        right_cols: right_declared.as_deref(),
    };
    let (selected_idx, left_key_expr, right_key_expr) =
        conjuncts.iter().enumerate().find_map(|(idx, conjunct)| {
            let Filter::CompareExpr {
                lhs,
                op: CompareOp::Eq,
                rhs,
            } = conjunct
            else {
                return None;
            };
            if rhs.any_array_operand().is_some() {
                return None;
            }
            match (classifier.classify(lhs, 0), classifier.classify(rhs, 0)) {
                (JoinExprSide::LeftOnly, JoinExprSide::RightOnly) => {
                    Some((idx, lhs.clone(), rhs.clone()))
                }
                (JoinExprSide::RightOnly, JoinExprSide::LeftOnly) => {
                    Some((idx, rhs.clone(), lhs.clone()))
                }
                _ => None,
            }
        })?;
    let residual_filter = conjuncts
        .into_iter()
        .enumerate()
        .filter(|(idx, _)| *idx != selected_idx)
        .map(|(_, c)| c.clone())
        .reduce(|prev, next| Filter::And(Box::new(prev), Box::new(next)));
    Some(ExpressionEquiJoinPlan {
        left_key_expr,
        right_key_expr,
        residual_filter,
    })
}

enum JoinLeftQuery<'a> {
    Borrowed(&'a TableQuery),
    Owned(Box<TableQuery>),
}

impl JoinLeftQuery<'_> {
    fn as_ref(&self) -> &TableQuery {
        match self {
            Self::Borrowed(table) => table,
            Self::Owned(table) => table,
        }
    }
}

fn join_left_table_query(expr: &QueryExpr) -> Option<JoinLeftQuery<'_>> {
    match expr {
        QueryExpr::Table(table) => Some(JoinLeftQuery::Borrowed(table)),
        QueryExpr::Vector(vector) => Some(JoinLeftQuery::Owned(Box::new(TableQuery {
            alias: vector.alias.clone(),
            ..TableQuery::new("vector")
        }))),
        QueryExpr::Join(_) => Some(JoinLeftQuery::Owned(Box::new(TableQuery::new("")))),
        _ => None,
    }
}

fn prepare_join_side_records(
    runtime: &RedDBRuntime,
    db: &RedDB,
    query: &JoinQuery,
    left_records: &mut [UnifiedRecord],
    right_records: &mut [UnifiedRecord],
) -> RedDBResult<()> {
    add_to_join_side(runtime, &query.left, left_records)?;
    add_to_join_side(runtime, &query.right, right_records)?;
    join_own_columns::fill_declared(&query.left, left_records);
    join_own_columns::fill_declared(&query.right, right_records);
    let projections = effective_join_projections(query);
    if !query.group_by.is_empty()
        || query.having.is_some()
        || has_aggregate_projections(&projections)
    {
        let arguments = join_aggregate_arguments(query, &projections)?;
        let group_output = JoinGroupOutput::compile(query, &projections)?;
        if !query.group_by.is_empty()
            || arguments
                .iter()
                .any(|input| input.expressions().next().is_some())
        {
            let (ln, la, rn, ra) = runtime_join_table_context(query);
            attach_join_aggregate_columns(
                &join_aggregate_fields(&arguments, &query.group_by, &group_output),
                &query.group_by,
                &group_output,
                db,
                [(left_records, ln, la), (right_records, rn, ra)],
            )?;
        }
    }
    Ok(())
}

fn try_execute_expression_equi_join(
    runtime: &RedDBRuntime,
    db: &RedDB,
    join_node: &CanonicalLogicalNode,
    query: &JoinQuery,
    filter: &Filter,
    output: &mut dyn JoinOutput,
) -> RedDBResult<bool> {
    if join_node.children.len() != 2 {
        return Ok(false);
    }
    let Some(plan) = extract_expression_equi_join_plan(db, query, filter) else {
        return Ok(false);
    };
    let Some(left_query_holder) = join_left_table_query(query.left.as_ref()) else {
        return Ok(false);
    };
    let left_query = left_query_holder.as_ref();
    let tables = runtime_join_table_context(query);
    let mut left_records =
        execute_runtime_canonical_expr_node(runtime, &join_node.children[0], query.left.as_ref())?;
    let mut right_records =
        execute_runtime_canonical_expr_node(runtime, &join_node.children[1], query.right.as_ref())?;
    prepare_join_side_records(runtime, db, query, &mut left_records, &mut right_records)?;
    let (left_tables, right_tables) = ([(tables.0, tables.1)], [(tables.2, tables.3)]);
    let residual = plan.residual_filter.as_ref();
    let handled = execute_runtime_expr_hash_join(
        runtime,
        left_query,
        &left_records,
        &right_records,
        tables.3.or(tables.2),
        JoinType::Inner,
        |r| {
            super::super::expr_eval::try_evaluate_condition_expr_with_db(
                Some(db),
                &plan.left_key_expr,
                r,
                &left_tables,
            )
        },
        |r| {
            super::super::expr_eval::try_evaluate_condition_expr_with_db(
                Some(db),
                &plan.right_key_expr,
                r,
                &right_tables,
            )
        },
        |merged| match residual {
            None => Ok(true),
            Some(f) => try_evaluate_runtime_join_filter_with_db(Some(db), merged, f, tables),
        },
        output,
    )?;
    if handled {
        #[cfg(test)]
        EXPR_EQUI_JOIN_HASH_HITS.with(|hits| hits.set(hits.get().saturating_add(1)));
        return Ok(true);
    }
    let mut accepted = AcceptedRows {
        db,
        filter,
        tables,
        output,
    };
    let sentinel = FieldRef::column("", "");
    execute_runtime_nested_loop_join(
        left_query,
        &left_records,
        tables.0,
        tables.1,
        &sentinel,
        &right_records,
        tables.2,
        tables.3,
        &sentinel,
        JoinType::Cross,
        &mut accepted,
    )?;
    Ok(true)
}

pub(crate) fn execute_runtime_canonical_join_base(
    runtime: &RedDBRuntime,
    node: &CanonicalLogicalNode,
    query: &JoinQuery,
    output: &mut dyn JoinOutput,
) -> RedDBResult<()> {
    let (ln, la, rn, ra) = runtime_join_table_context(query);
    crate::bail_if!(
        node.children.len() != 2,
        RedDBError::query("canonical join operator must contain exactly two child plans")
    );
    if query.lateral {
        return push_all(
            output,
            super::lateral::execute_lateral_join(runtime, &node.children[0], query)?,
        );
    }
    let join_type = canonical_join_type(node)?;
    let left_join_field = canonical_join_field(node, "left_field")?;
    let right_join_field = canonical_join_field(node, "right_field")?;
    let join_strategy = canonical_join_strategy(node)?;
    let left_query_holder = join_left_table_query(query.left.as_ref()).ok_or_else(|| {
        RedDBError::query("runtime joins currently require a table expression on the left side")
    })?;
    let left_query = left_query_holder.as_ref();
    let phase_start = tracing::enabled!(target: "reddb::runtime::join", tracing::Level::TRACE)
        .then(std::time::Instant::now);
    let masked = crate::runtime::masking::any_active_masking();
    let fields = [&left_join_field, &right_join_field];
    let pruned_inputs =
        if !masked && matches!(join_strategy, CanonicalJoinStrategy::IndexedNestedLoop) {
            paged_documents::try_inputs(runtime, node, query, &join_type, fields)?
        } else {
            None
        };
    let indexed_inputs = if masked || pruned_inputs.is_some() {
        None
    } else {
        through_index::try_inputs(runtime, node, query, &join_type, fields)?
    };
    let ((mut left_records, mut right_records), _document_memory) =
        match (pruned_inputs, indexed_inputs) {
            (Some(inputs), _) => inputs,
            (None, Some(inputs)) => (inputs, None),
            (None, None) => (
                (
                    execute_runtime_canonical_expr_node(
                        runtime,
                        &node.children[0],
                        query.left.as_ref(),
                    )?,
                    execute_runtime_canonical_expr_node(
                        runtime,
                        &node.children[1],
                        query.right.as_ref(),
                    )?,
                ),
                None,
            ),
        };
    prepare_join_side_records(
        runtime,
        &runtime.inner.db.snapshot(),
        query,
        &mut left_records,
        &mut right_records,
    )?;
    let mut unmatched = Vec::new();
    if matches!(join_type, JoinType::FullOuter)
        && matches!(query.left.as_ref(), QueryExpr::Table(_))
        && matches!(query.right.as_ref(), QueryExpr::Table(_))
    {
        let right_prefix = ra.or(rn);
        for (side, records, key, table, alias) in [
            (0, &mut left_records, &left_join_field, ln, la),
            (1, &mut right_records, &right_join_field, rn, ra),
        ] {
            for record in records.extract_if(.., |r| {
                resolve_runtime_field(r, key, table, alias).is_none_or(|v| v.is_null())
            }) {
                super::super::function_budget::charge(1)?;
                let (left, right) = if side == 0 {
                    (Some(&record), None)
                } else {
                    (None, Some(&record))
                };
                unmatched.push(super::super::record_search::merge_join_records(
                    left,
                    right,
                    left_query,
                    right_prefix,
                ));
            }
        }
    }
    let join_strategy = if !matches!(join_strategy, CanonicalJoinStrategy::GraphLookupJoin)
        && typed_join_target(
            (&left_records, &left_join_field, ln, la),
            (&right_records, &right_join_field, rn, ra),
        )?
        .is_some()
    {
        CanonicalJoinStrategy::NestedLoop
    } else if matches!(join_strategy, CanonicalJoinStrategy::NestedLoop)
        && left_records.len() * right_records.len() > 10_000
    {
        CanonicalJoinStrategy::HashJoin
    } else {
        join_strategy
    };
    if let Some(start) = phase_start {
        tracing::trace!(
            target: "reddb::runtime::join",
            ?join_strategy,
            left = left_records.len(),
            right = right_records.len(),
            input_us = start.elapsed().as_micros(),
            "join inputs ready"
        );
    }
    let join_fn = match join_strategy {
        CanonicalJoinStrategy::IndexedNestedLoop => execute_runtime_indexed_join,
        CanonicalJoinStrategy::HashJoin => execute_runtime_hash_join,
        CanonicalJoinStrategy::NestedLoop => execute_runtime_full_scan_join,
        CanonicalJoinStrategy::GraphLookupJoin => execute_runtime_graph_lookup_join,
    };
    join_fn(
        left_query,
        &left_records,
        ln,
        la,
        &left_join_field,
        &right_records,
        rn,
        ra,
        &right_join_field,
        join_type,
        output,
    )?;
    push_all(output, unmatched)
}

pub(crate) fn execute_runtime_canonical_join_child(
    runtime: &RedDBRuntime,
    node: &CanonicalLogicalNode,
    query: &JoinQuery,
) -> RedDBResult<Vec<UnifiedRecord>> {
    execute_runtime_canonical_join_node(runtime, canonical_join_child(node)?, query)
}

fn canonical_join_child(node: &CanonicalLogicalNode) -> RedDBResult<&CanonicalLogicalNode> {
    node.children.first().ok_or_else(|| {
        crate::err!(
            Query,
            "canonical join operator {} is missing its child plan",
            node.operator
        )
    })
}

pub(crate) fn runtime_join_table_context(
    query: &JoinQuery,
) -> (Option<&str>, Option<&str>, Option<&str>, Option<&str>) {
    let (ln, la) = match query.left.as_ref() {
        QueryExpr::Table(t) => (
            Some(t.table.as_str()),
            Some(t.alias.as_deref().unwrap_or(&t.table)),
        ),
        QueryExpr::Vector(v) => (Some("vector"), v.alias.as_deref().or(Some("vector"))),
        _ => (None, None),
    };
    let (rn, ra) = match query.right.as_ref() {
        QueryExpr::Table(t) => (
            Some(t.table.as_str()),
            Some(t.alias.as_deref().unwrap_or(&t.table)),
        ),
        QueryExpr::Graph(g) => (Some("graph"), g.alias.as_deref().or(Some("graph"))),
        QueryExpr::Path(p) => (Some("path"), p.alias.as_deref().or(Some("path"))),
        QueryExpr::Vector(v) => (Some("vector"), v.alias.as_deref().or(Some("vector"))),
        QueryExpr::Hybrid(h) => (Some("hybrid"), h.alias.as_deref().or(Some("hybrid"))),
        QueryExpr::Join(_) => (Some("join"), Some("join")),
        _ => (None, None),
    };
    (ln, la, rn, ra)
}

pub(crate) fn resolve_runtime_join_field(
    record: &UnifiedRecord,
    field: &FieldRef,
    left_table_name: Option<&str>,
    left_table_alias: Option<&str>,
    right_table_name: Option<&str>,
    right_table_alias: Option<&str>,
) -> Option<Value> {
    match field {
        FieldRef::TableColumn { table, column } if !table.is_empty() => {
            let matches_left =
                runtime_table_context_matches(table, left_table_name, left_table_alias);
            let matches_right =
                runtime_table_context_matches(table, right_table_name, right_table_alias);
            let left_present = record.contains_column(JOIN_LEFT_AGGREGATE_INPUTS);
            let right_present = record.contains_column(JOIN_RIGHT_AGGREGATE_INPUTS);
            if (matches_left && right_present && !left_present)
                || (matches_right && left_present && !right_present)
            {
                return None;
            }
            if let Some(value) = record.get(&format!("{table}.{column}")) {
                return Some(value.clone());
            }
            let source = if matches_left {
                left_table_alias.or(left_table_name)
            } else if matches_right {
                right_table_alias.or(right_table_name)
            } else {
                None
            };
            if record.contains_column(&format!(
                "{JOIN_ABSENT_RELATION}{}",
                source.unwrap_or(table)
            )) {
                return None;
            }
            if !(matches_left || matches_right) {
                return (left_table_name.is_none() && left_table_alias.is_none())
                    .then(|| record.get(column.as_str()).cloned())
                    .flatten();
            }
            record
                .get(column.as_str())
                .cloned()
                .or_else(|| resolve_runtime_document_path(record, column))
        }
        _ => resolve_runtime_field(record, field, None, None),
    }
}

pub(crate) fn project_runtime_join_record_with_db(
    db: Option<&RedDB>,
    source: &UnifiedRecord,
    projections: &[Projection],
    left_table_name: Option<&str>,
    left_table_alias: Option<&str>,
    right_table_name: Option<&str>,
    right_table_alias: Option<&str>,
) -> RedDBResult<UnifiedRecord> {
    let tables = (
        left_table_name,
        left_table_alias,
        right_table_name,
        right_table_alias,
    );
    let select_all = projections.is_empty()
        || projections
            .iter()
            .any(|item| matches!(item, Projection::All));
    let mut record = UnifiedRecord::new();
    record.nodes = source.nodes.clone();
    record.edges = source.edges.clone();
    record.paths = source.paths.clone();
    record.vector_results = source.vector_results.clone();
    if select_all {
        let any_hidden = source
            .iter_fields()
            .any(|(key, _)| key.starts_with(join_own_columns::HIDDEN));
        for key in visible_value_keys(source) {
            if any_hidden && source.contains_column(&format!("{}{key}", join_own_columns::HIDDEN)) {
                continue;
            }
            if let Some(value) = source.get(key.as_str()) {
                record.set_arc(Arc::from(key), value.clone());
            }
        }
    }
    for projection in projections {
        if matches!(projection, Projection::All) {
            continue;
        }
        let label = projection_name(projection);
        let sensitive =
            super::super::join_filter::projection_uses_secret(projection, source, None, None);
        let value = match projection {
            Projection::Function(_, _) | Projection::Expression(_, _) if sensitive => {
                super::super::join_filter::project_runtime_record_with_db(
                    db,
                    source,
                    std::slice::from_ref(projection),
                    None,
                    None,
                    false,
                    false,
                )?
                .get(&label)
                .cloned()
            }
            Projection::Column(col) | Projection::Alias(col, _) if col.starts_with("LIT:") => {
                reddb_rql::projection_literal::decode_projection_literal(col)
            }
            Projection::Column(col) | Projection::Alias(col, _) => source
                .get(col.as_str())
                .cloned()
                .or_else(|| resolve_runtime_document_path(source, col)),
            Projection::Field(field, _) => resolve_join_field(source, field, tables),
            Projection::Expression(filter, _) => Some(Value::Boolean(
                try_evaluate_runtime_join_filter_with_db(db, source, filter, tables)
                    .unwrap_or(false),
            )),
            Projection::Function(name, args) if super::super::expr_eval::is_embed(name) => {
                super::super::join_filter::try_evaluate_embed(args, source)?
            }
            Projection::Function(name, args) => {
                super::super::expr_eval::try_evaluate_projection_function(
                    db,
                    name,
                    args,
                    source,
                    (None, None),
                )?
            }
            Projection::All | Projection::Window { .. } => None,
        };
        let value = value.unwrap_or(Value::Null);
        let value = if sensitive {
            super::super::execution_context::secret_query_output(value)?
        } else {
            value
        };
        record.set_arc(Arc::from(label), value);
    }
    Ok(record)
}

const DIRECT_CHAIN_END: u32 = u32::MAX;

struct DirectTableJoin<'a> {
    left_name: &'a str,
    left_alias: Option<&'a str>,
    right_name: &'a str,
    right_alias: Option<&'a str>,
    left_contract: Arc<CollectionContract>,
    left_mgr: Arc<SegmentManager>,
    right_mgr: Arc<SegmentManager>,
    left_schema: Arc<Vec<String>>,
    right_schema: Arc<Vec<String>>,
    left_key_idx: usize,
    right_key_idx: usize,
    reject_underscore: bool,
}

fn prepare_direct_side(
    runtime: &RedDBRuntime,
    db: &RedDB,
    t: &TableQuery,
) -> RedDBResult<
    Option<(
        Arc<CollectionContract>,
        Arc<SegmentManager>,
        Arc<Vec<String>>,
    )>,
> {
    let plain = matches!(t.source, None | Some(TableSource::Name(_)))
        && !t.table.is_empty()
        && !t.table.starts_with("red.")
        && t.filter.is_none()
        && t.where_expr.is_none()
        && t.limit.is_none()
        && t.offset.is_none()
        && t.order_by.is_empty()
        && t.group_by.is_empty()
        && t.group_by_exprs.is_empty()
        && t.having.is_none()
        && t.having_expr.is_none()
        && !t.has_expansion()
        && t.as_of.is_none()
        && t.sessionize.is_none()
        && !t.distinct
        && t.distinct_on.is_empty()
        && t.grouping_sets.is_empty();
    if !plain || runtime.inner.rls_enabled_tables.read().contains(&t.table) {
        return Ok(None);
    }
    if runtime.vcs_is_versioned(&t.table)? || db.collection_has_timed_visibility(&t.table) {
        return Ok(None);
    }
    let Some(c) = db.collection_contract_arc(&t.table) else {
        return Ok(None);
    };
    if c.declared_model != CollectionModel::TABLE
        || c.declared_columns.is_empty()
        || crate::runtime::virtual_columns::contract_has_virtual_generated_columns(&c)
        || c.declared_columns
            .iter()
            .any(|col| col.data_type.eq_ignore_ascii_case("secret"))
    {
        return Ok(None);
    }
    let Some(mgr) = db
        .store()
        .get_collection(&t.table)
        .filter(|m| !m.has_backing())
    else {
        return Ok(None);
    };
    let Some(schema) = mgr.column_schema() else {
        return Ok(None);
    };
    Ok(Some((c, mgr, schema)))
}

impl<'a> DirectTableJoin<'a> {
    fn prepare(
        runtime: &RedDBRuntime,
        db: &RedDB,
        query: &'a JoinQuery,
        reject_underscore: bool,
    ) -> RedDBResult<Option<(Self, Vec<Projection>)>> {
        if query.lateral
            || !query.using_columns.is_empty()
            || query.having.is_some()
            || crate::runtime::function_budget::stored_function_active()
            || crate::runtime::masking::any_active_masking()
        {
            return Ok(None);
        }
        let projections = effective_join_projections(query);
        if projections.is_empty() || projections.iter().any(|p| matches!(p, Projection::All)) {
            return Ok(None);
        }
        let (QueryExpr::Table(left_tq), QueryExpr::Table(right_tq)) =
            (query.left.as_ref(), query.right.as_ref())
        else {
            return Ok(None);
        };
        let (Some((left_contract, left_mgr, left_schema)), Some((_, right_mgr, right_schema))) = (
            prepare_direct_side(runtime, db, left_tq)?,
            prepare_direct_side(runtime, db, right_tq)?,
        ) else {
            return Ok(None);
        };
        let mut setup = Self {
            left_name: left_tq.table.as_str(),
            left_alias: left_tq.alias.as_deref(),
            right_name: right_tq.table.as_str(),
            right_alias: right_tq.alias.as_deref(),
            left_contract,
            left_mgr,
            right_mgr,
            left_schema,
            right_schema,
            left_key_idx: 0,
            right_key_idx: 0,
            reject_underscore,
        };
        let (Some((lk_side, lk_idx)), Some((rk_side, rk_idx))) = (
            setup.resolve_side_col(&query.on.left_field),
            setup.resolve_side_col(&query.on.right_field),
        ) else {
            return Ok(None);
        };
        match (lk_side, rk_side) {
            (false, true) => (setup.left_key_idx, setup.right_key_idx) = (lk_idx, rk_idx),
            (true, false) => (setup.left_key_idx, setup.right_key_idx) = (rk_idx, lk_idx),
            _ => return Ok(None),
        }
        Ok(Some((setup, projections)))
    }
    fn resolve_side_col(&self, field: &FieldRef) -> Option<(bool, usize)> {
        let FieldRef::TableColumn { table, column } = field else {
            return None;
        };
        if column.contains('.') || (self.reject_underscore && column.starts_with('_')) {
            return None;
        }
        let in_left = self.left_schema.iter().position(|c| c == column);
        let in_right = self.right_schema.iter().position(|c| c == column);
        if !table.is_empty() {
            let t = table.as_str();
            let matches = |name: &str, alias: Option<&str>| t == name || alias == Some(t);
            return match (
                matches(self.left_name, self.left_alias),
                matches(self.right_name, self.right_alias),
            ) {
                (true, false) => in_left.map(|idx| (false, idx)),
                (false, true) => in_right.map(|idx| (true, idx)),
                _ => None,
            };
        }
        match (in_left, in_right) {
            (Some(l), None) => Some((false, l)),
            (None, Some(r))
                if !self
                    .left_contract
                    .declared_columns
                    .iter()
                    .any(|c| c.name == *column) =>
            {
                Some((true, r))
            }
            _ => None,
        }
    }
    fn resolve_proj_col(&self, proj: &Projection) -> Option<(bool, usize)> {
        match proj {
            Projection::Field(field, _) => self.resolve_side_col(field),
            Projection::Column(col) | Projection::Alias(col, _)
                if !col.contains('.') && !col.starts_with("LIT:") && col != "*" =>
            {
                self.resolve_side_col(&FieldRef::TableColumn {
                    table: String::new(),
                    column: col.clone(),
                })
            }
            _ => None,
        }
    }
}

fn intern_col(cols: &mut Vec<usize>, col_idx: usize) -> usize {
    if let Some(pos) = cols.iter().position(|&c| c == col_idx) {
        pos
    } else {
        cols.push(col_idx);
        cols.len() - 1
    }
}

fn push_non_secret_cols(cols: &[Value], needed: &[usize], out: &mut Vec<Value>) -> bool {
    for &col in needed {
        let v = &cols[col];
        if matches!(v, Value::Secret(_)) {
            return false;
        }
        out.push(v.clone());
    }
    true
}

fn build_direct_hash_chains(
    keys: impl DoubleEndedIterator<Item = i64> + ExactSizeIterator,
    heads: &mut FastHashMap<i64, u32>,
    next: &mut Vec<u32>,
) {
    heads.clear();
    next.clear();
    next.resize(keys.len(), DIRECT_CHAIN_END);
    for (pos, k) in keys.enumerate().rev() {
        let pos_u32 = pos as u32;
        if let Some(head) = heads.get_mut(&k) {
            next[pos] = *head;
            *head = pos_u32;
        } else {
            heads.insert(k, pos_u32);
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn scan_direct_rows(
    mgr: &SegmentManager,
    schema: &Arc<Vec<String>>,
    snapshot: Option<&crate::runtime::impl_core::SnapshotContext>,
    cancel: &QueryCancellationHandle,
    key_idx: usize,
    skip_null_key: bool,
    mut pred: impl FnMut(&[Value]) -> bool,
    mut on_row: impl FnMut(&[Value], i64) -> RedDBResult<bool>,
) -> RedDBResult<bool> {
    let (mut bail, mut scan_err, mut scanned, schema_len) = (false, None, 0u32, schema.len());
    mgr.scan_for_each(snapshot, |entity| {
        if cancel.is_active() && (scanned & 255) == 0 {
            if let Err(err) = cancel.check() {
                scan_err = Some(err);
                return false;
            }
        }
        scanned = scanned.wrapping_add(1);
        let Some(row) = entity.data.as_row() else {
            bail = true;
            return false;
        };
        if row.named.is_some()
            || row.columns.len() != schema_len
            || !row.schema.as_ref().is_some_and(|s| Arc::ptr_eq(s, schema))
        {
            bail = true;
            return false;
        }
        if !pred(&row.columns) {
            return true;
        }
        let key = match &row.columns[key_idx] {
            Value::Null if skip_null_key => return true,
            Value::Integer(n) | Value::BigInt(n) => *n,
            Value::UnsignedInteger(u) => match i64::try_from(*u) {
                Ok(n) => n,
                Err(_) => {
                    bail = true;
                    return false;
                }
            },
            _ => {
                bail = true;
                return false;
            }
        };
        match on_row(&row.columns, key) {
            Ok(true) => true,
            Ok(false) => {
                bail = true;
                false
            }
            Err(err) => {
                scan_err = Some(err);
                false
            }
        }
    });
    if let Some(err) = scan_err {
        return Err(err);
    }
    Ok(!bail)
}

fn try_execute_direct_table_radix_join(
    runtime: &RedDBRuntime,
    query: &JoinQuery,
) -> RedDBResult<Option<Vec<UnifiedRecord>>> {
    if cfg!(target_family = "wasm")
        || !matches!(query.join_type, JoinType::Inner | JoinType::LeftOuter)
        || query.filter.is_some()
        || effective_join_filter(query).is_some()
        || !query.group_by.is_empty()
        || !query.order_by.is_empty()
        || query.limit.is_some()
        || query.offset.is_some()
    {
        return Ok(None);
    }
    let db_guard = runtime.inner.db.snapshot();
    let db = db_guard.as_ref();
    let Some((setup, projections)) = DirectTableJoin::prepare(runtime, db, query, false)? else {
        return Ok(None);
    };
    #[derive(Clone, Copy)]
    enum OutSrc {
        Left(usize),
        Right(usize),
    }
    let (mut left_needed, mut right_needed) = (Vec::new(), Vec::new());
    let mut out_sources = Vec::with_capacity(projections.len());
    let mut out_labels = Vec::with_capacity(projections.len());
    for proj in &projections {
        let Some((is_right, col_idx)) = setup.resolve_proj_col(proj) else {
            return Ok(None);
        };
        let src = if is_right {
            OutSrc::Right(intern_col(&mut right_needed, col_idx))
        } else {
            OutSrc::Left(intern_col(&mut left_needed, col_idx))
        };
        upsert_out_slot(
            &mut out_labels,
            &mut out_sources,
            &projection_name(proj),
            src,
        );
    }
    let cancel = QueryCancellationHandle::capture();
    cancel.check()?;
    let snapshot = crate::runtime::impl_core::capture_current_snapshot();
    let hasher = SeededFastBuildHasher::new();
    const RADIX_BITS: u32 = 7;
    const PARTITIONS: usize = 1 << RADIX_BITS;
    let (right_count_est, left_count_est) = (setup.right_mgr.count(), setup.left_mgr.count());
    if right_count_est >= u32::MAX as usize || left_count_est >= u32::MAX as usize {
        return Ok(None);
    }
    let scan_radix_side = |mgr: &SegmentManager,
                           schema: &Arc<Vec<String>>,
                           key_idx: usize,
                           needed: &[usize],
                           count_est: usize|
     -> RedDBResult<Option<(Vec<Value>, Vec<Vec<(i64, u32)>>, u32)>> {
        let mut vals = Vec::with_capacity(count_est * needed.len());
        let part_cap = (count_est / PARTITIONS).max(16);
        let mut parts: Vec<Vec<(i64, u32)>> = (0..PARTITIONS)
            .map(|_| Vec::with_capacity(part_cap))
            .collect();
        let mut row_count = 0u32;
        let ok = scan_direct_rows(
            mgr,
            schema,
            snapshot.as_ref(),
            &cancel,
            key_idx,
            false,
            |_| true,
            |cols, key| {
                if !push_non_secret_cols(cols, needed, &mut vals) {
                    return Ok(false);
                }
                parts[(hasher.hash_i64(key) >> (64 - RADIX_BITS)) as usize].push((key, row_count));
                row_count += 1;
                Ok(true)
            },
        )?;
        Ok(ok.then_some((vals, parts, row_count)))
    };
    let Some((right_vals, right_parts, _)) = scan_radix_side(
        &setup.right_mgr,
        &setup.right_schema,
        setup.right_key_idx,
        &right_needed,
        right_count_est,
    )?
    else {
        return Ok(None);
    };
    let Some((left_vals, left_parts, left_row_count)) = scan_radix_side(
        &setup.left_mgr,
        &setup.left_schema,
        setup.left_key_idx,
        &left_needed,
        left_count_est,
    )?
    else {
        return Ok(None);
    };
    let out_schema = Arc::new(out_labels);
    let (left_stride, right_stride) = (left_needed.len(), right_needed.len());
    let is_left_outer = matches!(query.join_type, JoinType::LeftOuter);
    let r_part_cap = (right_count_est / PARTITIONS).max(16);
    let workers = if left_row_count >= 4_096 {
        std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(1)
            .clamp(1, 8)
    } else {
        1
    };
    let chunk_size = PARTITIONS.div_ceil(workers);
    let (left_vals_ref, right_vals_ref, out_sources_ref, out_schema_ref) = (
        left_vals.as_slice(),
        right_vals.as_slice(),
        out_sources.as_slice(),
        &out_schema,
    );
    let cancelled_flag = AtomicBool::new(false);
    let row_limit = crate::runtime::materialization_limit::max_materialized_rows(db)?;
    let emitted = AtomicUsize::new(0);
    let (emitted_ref, cancel_ref, cancelled_ref) = (&emitted, &cancel, &cancelled_flag);
    let mut worker_batches: Vec<Vec<UnifiedRecord>> = Vec::with_capacity(workers);
    let mut total_emitted = 0usize;
    std::thread::scope(|scope| {
        let handles: Vec<_> = left_parts
            .chunks(chunk_size)
            .zip(right_parts.chunks(chunk_size))
            .map(|(l_chunk, r_chunk)| {
                scope.spawn(move || {
                    let mut heads: FastHashMap<i64, u32> =
                        FastHashMap::with_capacity_and_hasher(r_part_cap * 2, hasher);
                    let mut next = Vec::with_capacity(r_part_cap * 2);
                    let mut out = Vec::with_capacity(l_chunk.iter().map(Vec::len).sum());
                    let push_row =
                        |out: &mut Vec<UnifiedRecord>, l_base: usize, r_base: Option<usize>| {
                            let row_vals = out_sources_ref
                                .iter()
                                .map(|src| match *src {
                                    OutSrc::Left(off) => left_vals_ref[l_base + off].clone(),
                                    OutSrc::Right(off) => r_base
                                        .map_or(Value::Null, |rb| right_vals_ref[rb + off].clone()),
                                })
                                .collect();
                            out.push(UnifiedRecord::with_schema(
                                Arc::clone(out_schema_ref),
                                row_vals,
                            ));
                        };
                    let must_stop = |rows: usize| {
                        if !rows.is_multiple_of(256) {
                            return false;
                        }
                        if cancel_ref.is_active() && cancel_ref.check().is_err() {
                            cancelled_ref.store(true, AtomicOrdering::Release);
                        }
                        cancelled_ref.load(AtomicOrdering::Acquire)
                            || emitted_ref.fetch_add(256, AtomicOrdering::Relaxed) + 256 > row_limit
                    };
                    for (l_part, r_part) in l_chunk.iter().zip(r_chunk.iter()) {
                        if cancel_ref.is_active()
                            && (cancelled_ref.load(AtomicOrdering::Acquire)
                                || cancel_ref.check().is_err())
                        {
                            cancelled_ref.store(true, AtomicOrdering::Release);
                            return out;
                        }
                        if l_part.is_empty() {
                            continue;
                        }
                        if r_part.is_empty() {
                            if is_left_outer {
                                for &(_, l_idx) in l_part {
                                    push_row(&mut out, l_idx as usize * left_stride, None);
                                }
                            }
                            continue;
                        }
                        build_direct_hash_chains(
                            r_part.iter().map(|&(k, _)| k),
                            &mut heads,
                            &mut next,
                        );
                        for &(k, l_idx) in l_part {
                            let l_base = l_idx as usize * left_stride;
                            if let Some(&head) = heads.get(&k) {
                                let mut cur = head;
                                while cur != DIRECT_CHAIN_END {
                                    let pos = cur as usize;
                                    push_row(
                                        &mut out,
                                        l_base,
                                        Some(r_part[pos].1 as usize * right_stride),
                                    );
                                    if must_stop(out.len()) {
                                        return out;
                                    }
                                    cur = next[pos];
                                }
                            } else if is_left_outer {
                                push_row(&mut out, l_base, None);
                            }
                        }
                    }
                    out
                })
            })
            .collect();
        for handle in handles {
            if let Ok(batch) = handle.join() {
                total_emitted += batch.len();
                worker_batches.push(batch);
            }
        }
    });
    if cancelled_flag.load(AtomicOrdering::Acquire) {
        cancel.check()?;
    }
    crate::runtime::materialization_limit::check("join", total_emitted, row_limit)?;
    let mut records = Vec::with_capacity(total_emitted);
    for mut batch in worker_batches {
        records.append(&mut batch);
    }
    Ok(Some(records))
}

enum DirectPred {
    Compare {
        col_idx: usize,
        op: CompareOp,
        value: Value,
    },
    Between {
        col_idx: usize,
        low: Value,
        high: Value,
    },
    IsNull(usize),
    IsNotNull(usize),
}

impl DirectPred {
    #[inline]
    fn matches(&self, columns: &[Value]) -> bool {
        match self {
            Self::Compare { col_idx, op, value } => {
                compare_runtime_values(&columns[*col_idx], value, *op)
            }
            Self::Between { col_idx, low, high } => {
                let v = &columns[*col_idx];
                compare_runtime_values(v, low, CompareOp::Ge)
                    && compare_runtime_values(v, high, CompareOp::Le)
            }
            Self::IsNull(col_idx) => columns[*col_idx] == Value::Null,
            Self::IsNotNull(col_idx) => columns[*col_idx] != Value::Null,
        }
    }
}

fn collect_direct_preds(
    filter: &Filter,
    setup: &DirectTableJoin<'_>,
    sides: &mut [Vec<DirectPred>; 2],
) -> bool {
    if reddb_rql::sql_lowering::boolean_column_test(filter).is_some() {
        return false;
    }
    if let Filter::And(l, r) = filter {
        return collect_direct_preds(l, setup, sides) && collect_direct_preds(r, setup, sides);
    }
    let mut push = |field: &FieldRef, make: &dyn Fn(usize) -> DirectPred| {
        let Some((is_right, col_idx)) = setup.resolve_side_col(field) else {
            return false;
        };
        sides[usize::from(is_right)].push(make(col_idx));
        true
    };
    match filter {
        Filter::Compare { field, op, value } if !matches!(value, Value::Secret(_)) => {
            push(field, &|col_idx| DirectPred::Compare {
                col_idx,
                op: *op,
                value: value.clone(),
            })
        }
        Filter::Between { field, low, high }
            if !matches!(low, Value::Secret(_)) && !matches!(high, Value::Secret(_)) =>
        {
            push(field, &|col_idx| DirectPred::Between {
                col_idx,
                low: low.clone(),
                high: high.clone(),
            })
        }
        Filter::IsNull(field) => push(field, &DirectPred::IsNull),
        Filter::IsNotNull(field) => push(field, &DirectPred::IsNotNull),
        _ => false,
    }
}

#[derive(Clone, Copy)]
enum ValSrc {
    Left(usize),
    Right(usize),
}

#[derive(Clone, Copy)]
enum FastAggOp {
    Count,
    Sum,
    Avg,
    Min,
    Max,
}

#[derive(Clone)]
enum FastAggAcc {
    Count(u64),
    SumAvg {
        int_sum: Option<i128>,
        float_sum: f64,
        count: u64,
        is_avg: bool,
    },
    Extremum(Option<Value>, CompareOp),
}

impl FastAggAcc {
    fn new(op: FastAggOp) -> Self {
        match op {
            FastAggOp::Count => Self::Count(0),
            FastAggOp::Sum | FastAggOp::Avg => Self::SumAvg {
                int_sum: Some(0),
                float_sum: 0.0,
                count: 0,
                is_avg: matches!(op, FastAggOp::Avg),
            },
            FastAggOp::Min => Self::Extremum(None, CompareOp::Lt),
            FastAggOp::Max => Self::Extremum(None, CompareOp::Gt),
        }
    }
    #[inline]
    fn update(&mut self, val: &Value) {
        if val.is_null() {
            return;
        }
        match self {
            Self::Count(c) => *c += 1,
            Self::SumAvg {
                int_sum,
                float_sum,
                count,
                ..
            } => {
                let int_val = match val {
                    Value::Integer(n) | Value::BigInt(n) => Some((i128::from(*n), *n as f64)),
                    Value::UnsignedInteger(u) => Some((i128::from(*u), *u as f64)),
                    _ => None,
                };
                if let Some((iv, fv)) = int_val {
                    if let Some(total) = int_sum {
                        *total += iv;
                    }
                    *float_sum += fv;
                    *count += 1;
                } else if let Some(f) = aggregate_value_to_f64(val) {
                    *int_sum = None;
                    *float_sum += f;
                    *count += 1;
                }
            }
            Self::Extremum(slot, op) => {
                if slot
                    .as_ref()
                    .is_none_or(|cur| compare_runtime_values(val, cur, *op))
                {
                    *slot = Some(val.clone());
                }
            }
        }
    }
    fn finish(self) -> Value {
        match self {
            Self::Count(c) => Value::Integer(c as i64),
            Self::SumAvg {
                int_sum,
                float_sum,
                count,
                is_avg,
            } => {
                if count == 0 {
                    return Value::Null;
                }
                match (is_avg, int_sum) {
                    (true, Some(total)) => join_integer_average(total, count),
                    (true, None) => Value::Float(float_sum / count as f64),
                    (false, Some(total)) => int_sum_to_value(total),
                    (false, None) => Value::Float(float_sum),
                }
            }
            Self::Extremum(v, _) => v.unwrap_or(Value::Null),
        }
    }
}

#[derive(Clone, PartialEq, Eq, Hash)]
enum FastGroupKey {
    SingleNull,
    SingleBool(bool),
    SingleInt(i64),
    SingleUInt(u64),
    SingleUuid([u8; 16]),
    SingleText(Arc<str>),
    Multi(AggregateGroupKey),
}

impl FastGroupKey {
    #[inline]
    fn from_single(val: &Value) -> Self {
        match val {
            Value::Null => Self::SingleNull,
            Value::Boolean(b) => Self::SingleBool(*b),
            Value::Integer(n) | Value::BigInt(n) => Self::SingleInt(*n),
            Value::UnsignedInteger(u) => Self::SingleUInt(*u),
            Value::Uuid(bytes) => Self::SingleUuid(*bytes),
            Value::Text(s) => Self::SingleText(Arc::clone(s)),
            _ => Self::Multi(build_aggregate_group_key(std::slice::from_ref(val))),
        }
    }
}

fn try_execute_direct_table_join_aggregate(
    runtime: &RedDBRuntime,
    query: &JoinQuery,
) -> RedDBResult<Option<Vec<UnifiedRecord>>> {
    if !matches!(query.join_type, JoinType::Inner) {
        return Ok(None);
    }
    let db_guard = runtime.inner.db.snapshot();
    let db = db_guard.as_ref();
    let Some((setup, projections)) = DirectTableJoin::prepare(runtime, db, query, true)? else {
        return Ok(None);
    };
    if (query.group_by.is_empty() && !has_aggregate_projections(&projections))
        || setup.right_mgr.count() >= u32::MAX as usize
    {
        return Ok(None);
    }
    let mut preds = [Vec::new(), Vec::new()];
    if let Some(filter) = bind_join_filter(db, query)?.as_ref() {
        if !collect_direct_preds(filter, &setup, &mut preds) {
            return Ok(None);
        }
    }
    let [left_preds, right_preds] = preds;
    let Some(group_cols): Option<Vec<_>> = query
        .group_by
        .iter()
        .map(|f| setup.resolve_side_col(f))
        .collect()
    else {
        return Ok(None);
    };
    let mut right_needed = Vec::new();
    let mut to_val_src = |(is_right, col_idx): (bool, usize)| {
        if is_right {
            ValSrc::Right(intern_col(&mut right_needed, col_idx))
        } else {
            ValSrc::Left(col_idx)
        }
    };
    let group_srcs: Vec<ValSrc> = group_cols.iter().copied().map(&mut to_val_src).collect();
    enum FastProj {
        GroupKey(usize),
        Agg(usize),
    }
    let mut select_items = query
        .return_items
        .iter()
        .filter(|item| select_item_to_projection(item).is_some());
    let mut agg_specs: Vec<(FastAggOp, Option<ValSrc>)> = Vec::new();
    let mut out_projs = Vec::with_capacity(projections.len());
    let mut out_labels: Vec<Arc<str>> = Vec::with_capacity(projections.len());
    for proj in &projections {
        let item = select_items.next();
        match proj {
            Projection::Field(_, _) | Projection::Column(_) | Projection::Alias(_, _) => {
                let Some(group_idx) = setup
                    .resolve_proj_col(proj)
                    .and_then(|sc| group_cols.iter().position(|&g| g == sc))
                else {
                    return Ok(None);
                };
                out_projs.push(FastProj::GroupKey(group_idx));
            }
            Projection::Function(name, args) => {
                if aggregate_filter_projection(args).is_some() {
                    return Ok(None);
                }
                let func = base_function_name(name);
                if let Some(SelectItem::Expr {
                    expr:
                        Expr::FunctionCall {
                            args: expr_args, ..
                        },
                    ..
                }) = item
                {
                    if let Some(first_expr) = expr_args.first() {
                        if !(matches!(first_expr, Expr::Column { .. })
                            || (func == "COUNT" && matches!(args.as_slice(), [Projection::All])))
                        {
                            return Ok(None);
                        }
                    }
                }
                let op = match func {
                    "COUNT" => FastAggOp::Count,
                    "SUM" => FastAggOp::Sum,
                    "AVG" => FastAggOp::Avg,
                    "MIN" => FastAggOp::Min,
                    "MAX" => FastAggOp::Max,
                    _ => return Ok(None),
                };
                let src = match (op, args.as_slice()) {
                    (FastAggOp::Count, [Projection::All]) => None,
                    (_, [arg]) => {
                        let Some(sc) = setup.resolve_proj_col(arg) else {
                            return Ok(None);
                        };
                        Some(to_val_src(sc))
                    }
                    _ => return Ok(None),
                };
                out_projs.push(FastProj::Agg(agg_specs.len()));
                agg_specs.push((op, src));
            }
            _ => return Ok(None),
        }
        out_labels.push(Arc::from(projection_name(proj).as_str()));
    }
    let Some(order_srcs): Option<Vec<_>> = query
        .order_by
        .iter()
        .map(|clause| {
            if clause.expr.is_some() {
                return None;
            }
            let slot = setup
                .resolve_side_col(&clause.field)
                .and_then(|sc| group_cols.iter().position(|&g| g == sc))
                .and_then(|gi| {
                    out_projs
                        .iter()
                        .position(|p| matches!(p, FastProj::GroupKey(i) if *i == gi))
                })
                .or_else(|| match &clause.field {
                    FieldRef::TableColumn { table, column } if table.is_empty() => out_labels
                        .iter()
                        .position(|l| l.as_ref() == column.as_str()),
                    _ => None,
                })?;
            Some((slot, clause.ascending, clause.nulls_first))
        })
        .collect()
    else {
        return Ok(None);
    };
    let cancel = QueryCancellationHandle::capture();
    cancel.check()?;
    let snapshot = crate::runtime::impl_core::capture_current_snapshot();
    let hasher = SeededFastBuildHasher::new();
    let group_limit = if !group_cols.is_empty() {
        crate::runtime::materialization_limit::max_materialized_rows(db)?
    } else {
        usize::MAX
    };
    let right_stride = right_needed.len();
    let right_est = setup.right_mgr.count();
    let mut right_vals = Vec::with_capacity(right_est * right_stride);
    let mut right_keys = Vec::with_capacity(right_est);
    if !scan_direct_rows(
        &setup.right_mgr,
        &setup.right_schema,
        snapshot.as_ref(),
        &cancel,
        setup.right_key_idx,
        true,
        |cols| right_preds.iter().all(|p| p.matches(cols)),
        |cols, key| {
            if !push_non_secret_cols(cols, &right_needed, &mut right_vals) {
                return Ok(false);
            }
            right_keys.push(key);
            Ok(true)
        },
    )? {
        return Ok(None);
    }
    let mut heads: FastHashMap<i64, u32> =
        FastHashMap::with_capacity_and_hasher(right_keys.len(), hasher);
    let mut next = Vec::with_capacity(right_keys.len());
    build_direct_hash_chains(right_keys.iter().copied(), &mut heads, &mut next);
    let (grouped, single_group) = (!group_srcs.is_empty(), group_srcs.len() == 1);
    let make_accs = || {
        agg_specs
            .iter()
            .map(|&(op, _)| FastAggAcc::new(op))
            .collect::<Vec<_>>()
    };
    let mut scalar_accs = make_accs();
    let mut groups: FastHashMap<FastGroupKey, (Vec<Value>, Vec<FastAggAcc>)> =
        FastHashMap::with_hasher(hasher);
    fn val_at<'a>(
        src: ValSrc,
        cols: &'a [Value],
        right_vals: &'a [Value],
        r_base: usize,
    ) -> &'a Value {
        match src {
            ValSrc::Left(idx) => &cols[idx],
            ValSrc::Right(off) => &right_vals[r_base + off],
        }
    }
    if !right_keys.is_empty()
        && !scan_direct_rows(
            &setup.left_mgr,
            &setup.left_schema,
            snapshot.as_ref(),
            &cancel,
            setup.left_key_idx,
            true,
            |cols| left_preds.iter().all(|p| p.matches(cols)),
            |cols, key| {
                let Some(&head) = heads.get(&key) else {
                    return Ok(true);
                };
                let mut cur = head;
                while cur != DIRECT_CHAIN_END {
                    let pos = cur as usize;
                    let r_base = pos * right_stride;
                    let accs: &mut [FastAggAcc] = if grouped {
                        let (gkey, prebuilt) = if single_group {
                            let v = val_at(group_srcs[0], cols, &right_vals, r_base);
                            if matches!(v, Value::Secret(_)) {
                                return Ok(false);
                            }
                            (FastGroupKey::from_single(v), None)
                        } else {
                            let mut kvals = Vec::with_capacity(group_srcs.len());
                            for &src in &group_srcs {
                                let v = val_at(src, cols, &right_vals, r_base);
                                if matches!(v, Value::Secret(_)) {
                                    return Ok(false);
                                }
                                kvals.push(v.clone());
                            }
                            let key = FastGroupKey::Multi(build_aggregate_group_key(&kvals));
                            (key, Some(kvals))
                        };
                        if let Some(existing) = groups.get_mut(&gkey) {
                            &mut existing.1
                        } else {
                            crate::runtime::materialization_limit::check(
                                "aggregation",
                                groups.len() + 1,
                                group_limit,
                            )?;
                            let keys = prebuilt.unwrap_or_else(|| {
                                vec![val_at(group_srcs[0], cols, &right_vals, r_base).clone()]
                            });
                            &mut groups.entry(gkey).or_insert_with(|| (keys, make_accs())).1
                        }
                    } else {
                        &mut scalar_accs
                    };
                    for (&(_, src), acc) in agg_specs.iter().zip(accs.iter_mut()) {
                        match src {
                            None => {
                                if let FastAggAcc::Count(c) = acc {
                                    *c += 1;
                                }
                            }
                            Some(src) => {
                                let v = val_at(src, cols, &right_vals, r_base);
                                if matches!(v, Value::Secret(_)) {
                                    return Ok(false);
                                }
                                acc.update(v);
                            }
                        }
                    }
                    cur = next[pos];
                }
                Ok(true)
            },
        )?
    {
        return Ok(None);
    }
    let out_schema = Arc::new(out_labels);
    let materialize = |keys: &[Value], accs: Vec<FastAggAcc>| {
        let finished: Vec<Value> = accs.into_iter().map(FastAggAcc::finish).collect();
        out_projs
            .iter()
            .map(|p| match *p {
                FastProj::GroupKey(i) => keys.get(i).cloned().unwrap_or(Value::Null),
                FastProj::Agg(i) => finished[i].clone(),
            })
            .collect::<Vec<_>>()
    };
    let mut rows: Vec<Vec<Value>> = if grouped {
        groups
            .into_values()
            .map(|(keys, accs)| materialize(&keys, accs))
            .collect()
    } else {
        vec![materialize(&[], scalar_accs)]
    };
    if !order_srcs.is_empty() {
        rows.sort_by(|left, right| {
            order_srcs
                .iter()
                .find_map(|&(slot, asc, nulls_first)| {
                    let ord =
                        compare_join_order_values(&left[slot], &right[slot], asc, nulls_first);
                    (ord != Ordering::Equal).then_some(ord)
                })
                .unwrap_or(Ordering::Equal)
        });
    }
    Ok(Some(
        rows.into_iter()
            .skip(query.offset.unwrap_or(0) as usize)
            .take(query.limit.map_or(usize::MAX, |l| l as usize))
            .map(|vals| UnifiedRecord::with_schema(Arc::clone(&out_schema), vals))
            .collect(),
    ))
}

fn try_project_join_records_columnar(
    records: &[UnifiedRecord],
    projections: &[Projection],
    tables: JoinTables<'_>,
) -> Option<Vec<UnifiedRecord>> {
    if records.is_empty()
        || projections.is_empty()
        || projections.iter().any(|p| matches!(p, Projection::All))
    {
        return None;
    }
    let first_cols = records[0].columns();
    if first_cols.is_empty()
        || records[0].overflow().is_some()
        || !records.iter().all(|r| {
            r.overflow().is_none()
                && std::ptr::eq(r.columns().as_ptr(), first_cols.as_ptr())
                && r.columns().len() == first_cols.len()
                && r.nodes.is_empty()
                && r.edges.is_empty()
                && r.paths.is_empty()
                && r.vector_results.is_empty()
        })
    {
        return None;
    }
    let find_col = |name: &str| first_cols.iter().position(|c| c.as_ref() == name);
    let find_side = |name: Option<&str>, alias: Option<&str>, table: &str, col: &str| {
        (name == Some(table) || alias == Some(table)).then(|| {
            alias
                .or(name)
                .and_then(|alt| find_col(&format!("{alt}.{col}")))
                .or_else(|| find_col(col))
        })
    };
    let mut out_names = Vec::with_capacity(projections.len());
    let mut src_indices = Vec::with_capacity(projections.len());
    for proj in projections {
        let src_idx = match proj {
            Projection::Column(col) | Projection::Alias(col, _)
                if !col.contains('.') && !col.starts_with("LIT:") =>
            {
                Some(find_col(col.as_str())?)
            }
            Projection::Field(FieldRef::TableColumn { table, column }, _)
                if !column.contains('.') =>
            {
                if table.is_empty() {
                    find_col(column.as_str())
                } else if let Some(idx) = find_col(&format!("{table}.{column}")) {
                    Some(idx)
                } else if let Some(found) = find_side(tables.0, tables.1, table, column)
                    .or_else(|| find_side(tables.2, tables.3, table, column))
                {
                    found
                } else if tables.0.is_some() || tables.1.is_some() {
                    return None;
                } else {
                    Some(find_col(column.as_str())?)
                }
            }
            _ => return None,
        };
        upsert_out_slot(
            &mut out_names,
            &mut src_indices,
            &projection_name(proj),
            src_idx,
        );
    }
    let out_schema = Arc::new(out_names);
    let mut out = Vec::with_capacity(records.len());
    for rec in records {
        let src_vals = rec.schema_values();
        let mut vals = Vec::with_capacity(src_indices.len());
        for slot in &src_indices {
            let v = slot
                .and_then(|idx| src_vals.get(idx))
                .cloned()
                .unwrap_or(Value::Null);
            if matches!(v, Value::Secret(_)) {
                return None;
            }
            vals.push(v);
        }
        out.push(UnifiedRecord::with_schema(Arc::clone(&out_schema), vals));
    }
    Some(out)
}

pub(crate) fn evaluate_runtime_join_filter_with_db(
    db: Option<&RedDB>,
    record: &UnifiedRecord,
    filter: &Filter,
    left_table_name: Option<&str>,
    left_table_alias: Option<&str>,
    right_table_name: Option<&str>,
    right_table_alias: Option<&str>,
) -> bool {
    try_evaluate_runtime_join_filter_with_db(
        db,
        record,
        filter,
        (
            left_table_name,
            left_table_alias,
            right_table_name,
            right_table_alias,
        ),
    )
    .unwrap_or(false)
}

fn evaluate_join_condition(
    condition: &Expr,
    field: &impl Fn(&FieldRef) -> Option<Value>,
    has_odd_value: impl Fn() -> bool,
) -> RedDBResult<Value> {
    let row = JoinConditionRow {
        field,
        sensitive: Cell::new(false),
    };
    match super::super::expr_eval::evaluate_typed_expr_with_secret_literals(condition, &row) {
        Ok(value) => Ok(value),
        Err(EvalError::UnknownFunction { name, .. }) => Err(crate::err!(Query, "NOT_YET_SUPPORTED: {name} in this condition of a JOIN; use it in FROM (SELECT ... WHERE ...) instead")),
        Err(error) if error.is_wrong_type() && has_odd_value() => Ok(Value::Null),
        Err(error) => {
            let secret = row.sensitive.get()
                || super::super::expr_eval::expression_contains_secret_literal(condition);
            Err(eval_secret_err(error, secret, "secret comparison evaluation failed"))
        }
    }
}

fn try_evaluate_runtime_join_filter_with_db(
    db: Option<&RedDB>,
    record: &UnifiedRecord,
    filter: &Filter,
    t: JoinTables<'_>,
) -> RedDBResult<bool> {
    let field_value = |field: &FieldRef| resolve_join_field(record, field, t);
    let tables = [(t.0, t.1), (t.2, t.3)];
    let eval_expr = |expr: &Expr| {
        super::super::expr_eval::try_evaluate_condition_expr_with_db(db, expr, record, &tables)
    };
    let truth = |value: Option<Value>| match value {
        Some(Value::Boolean(value)) => Ok(Some(value)),
        Some(Value::Null) | None => Ok(None),
        Some(_) => Err(RedDBError::query("WHERE requires a boolean expression")),
    };
    reddb_engine::query::runtime::filter::evaluate_conditions(filter, &|filter| {
        if let Filter::CompareExpr {
            lhs,
            op: CompareOp::Eq,
            rhs:
                Expr::Literal {
                    value: Value::Boolean(true),
                    ..
                },
        } = filter
        {
            if super::super::where_subquery::needs_null_logic(lhs) {
                return truth(Some(evaluate_join_condition(lhs, &field_value, || {
                    super::super::expr_eval::has_odd_value(db, lhs, record, &tables)
                })?));
            }
        }
        if let Some((operand, expected)) = reddb_rql::sql_lowering::boolean_column_test(filter) {
            let value = match operand {
                Expr::Column { field, .. } => field_value(field)
                    .map(super::super::join_filter::try_secret_runtime_input)
                    .transpose()?
                    .flatten(),
                expr => eval_expr(expr)?,
            };
            return truth(value).map(|v| v.map(|v| v == expected));
        }
        if let Filter::CompareExpr { lhs, op, rhs } = filter {
            if *op == CompareOp::Eq && rhs.any_array_operand().is_some() {
                return truth(eval_expr(&reddb_rql::sql_lowering::filter_to_expr(filter))?);
            }
            let (Some(left), Some(right)) = (eval_expr(lhs)?, eval_expr(rhs)?) else {
                return Ok(None);
            };
            if left.is_null() || right.is_null() {
                return Ok(None);
            }
            let left = literal_beside_number(lhs, left, (rhs, &right));
            let right = literal_beside_number(rhs, right, (lhs, &left));
            refuse_unnamed_variant(&left, &right)?;
            return Ok(Some(compare_runtime_values(&left, &right, *op)));
        }
        if !matches!(filter, Filter::IsNull(_) | Filter::IsNotNull(_)) {
            let mut null_path = false;
            crate::runtime::join_filter::visit_filter_fields(filter, &mut |field| {
                if let FieldRef::TableColumn { table, column } = field {
                    null_path |= !table.is_empty()
                        && crate::runtime::authz::denied_columns::is_path(column)
                        && record
                            .get(&format!("{table}.{column}"))
                            .is_some_and(Value::is_null);
                }
            });
            if null_path {
                return Ok(None);
            }
        }
        evaluate_runtime_join_filter_leaf(record, filter, t).map(Some)
    })
}

fn evaluate_runtime_join_filter_leaf(
    record: &UnifiedRecord,
    filter: &Filter,
    t: JoinTables<'_>,
) -> RedDBResult<bool> {
    let resolve = |field: &FieldRef| resolve_join_field(record, field, t);
    let compare = |left: &Value, right: &Value, op: CompareOp| -> RedDBResult<bool> {
        refuse_unnamed_variant(left, right)?;
        Ok(compare_runtime_values(left, right, op))
    };
    let text_matches = |field: &FieldRef, check: &dyn Fn(&str) -> bool| {
        resolve(field)
            .as_ref()
            .and_then(runtime_value_text)
            .is_some_and(|value| check(&value))
    };
    Ok(match filter {
        Filter::Compare { field, op, value } => match resolve(field) {
            Some(c) => match evaluate_metadata_field_compare(field, &c, *op, value) {
                Some(verdict) => verdict,
                None => compare(&c, value, *op)?,
            },
            None => false,
        },
        Filter::CompareFields { left, op, right } => match (resolve(left), resolve(right)) {
            (Some(l), Some(r)) => compare(&l, &r, *op)?,
            _ => false,
        },
        Filter::And(..) | Filter::Or(..) | Filter::Not(..) | Filter::CompareExpr { .. } => {
            unreachable!("handled before leaf evaluation")
        }
        Filter::IsNull(field) => resolve(field).is_none_or(|v| v == Value::Null),
        Filter::IsNotNull(field) => resolve(field).is_some_and(|v| v != Value::Null),
        Filter::In { field, values } => {
            let Some(c) = resolve(field) else {
                return Ok(false);
            };
            if let Some(verdict) = evaluate_metadata_field_in(field, &c, values) {
                return Ok(verdict);
            }
            for value in values {
                if compare(&c, value, CompareOp::Eq)? {
                    return Ok(true);
                }
            }
            false
        }
        Filter::Between { field, low, high } => match resolve(field) {
            Some(c) => compare(&c, low, CompareOp::Ge)? && compare(&c, high, CompareOp::Le)?,
            None => false,
        },
        Filter::Like { field, pattern } => text_matches(field, &|v| like_matches(v, pattern)),
        Filter::StartsWith { field, prefix } => text_matches(field, &|v| v.starts_with(prefix)),
        Filter::EndsWith { field, suffix } => text_matches(field, &|v| v.ends_with(suffix)),
        Filter::Contains { field, substring } => text_matches(field, &|v| v.contains(substring)),
    })
}

#[cfg(test)]
mod expression_equi_join_tests {
    use super::*;
    use crate::{RedDBOptions, RedDBRuntime};
    use std::time::Instant;
    #[test]
    fn expression_equi_join_json_extract_text_2000x2000_hash_join_and_nulls() {
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("");
        runtime.exec("CREATE TABLE messages (id TEXT, grp INT)");
        runtime.exec("CREATE TABLE events (bid INT, payload_json TEXT, kind TEXT)");
        for start in (0..2_000_usize).step_by(500) {
            let msgs: Vec<_> = (start..start + 500)
                .map(|i| {
                    if i < 1_995 {
                        format!("('msg-{i}', {})", i % 10)
                    } else {
                        format!("(NULL, {})", i % 10)
                    }
                })
                .collect();
            runtime.exec(&format!(
                "INSERT INTO messages (id, grp) VALUES {}",
                msgs.join(", ")
            ));
            let evts: Vec<_> = (start..start + 500)
                .map(|i| {
                    let kind = if i % 2 == 0 { "keep" } else { "skip" };
                    let payload = if i < 1_500 {
                        format!(r#"'{{"refId":"msg-{i}","seq":{i}}}'"#)
                    } else if i < 1_750 {
                        r#"'{"other":"no_ref"}'"#.to_string()
                    } else {
                        "NULL".to_string()
                    };
                    format!("({i}, {payload}, '{kind}')")
                })
                .collect();
            runtime.exec(&format!(
                "INSERT INTO events (bid, payload_json, kind) VALUES {}",
                evts.join(", ")
            ));
        }
        reset_expr_equi_join_hash_hits();
        let started = Instant::now();
        let res = runtime.exec(
            "SELECT a.id AS aid, b.bid AS bid \
                 FROM messages a \
                 JOIN events b ON a.id = JSON_EXTRACT_TEXT(b.payload_json, '$.refId') \
                 ORDER BY b.bid ASC",
        );
        let elapsed_ms = started.elapsed().as_millis();
        assert_eq!(expr_equi_join_hash_hits(), 1);
        assert_eq!(res.result.records.len(), 1_500);
        for (i, rec) in res.result.records.iter().enumerate() {
            assert_eq!(rec.get("aid"), Some(&Value::text(format!("msg-{i}"))));
            assert_eq!(rec.get("bid"), Some(&Value::Integer(i as i64)));
        }
        #[cfg(not(debug_assertions))]
        assert!(elapsed_ms < 500);
        #[cfg(debug_assertions)]
        assert!(elapsed_ms < 5_000);
        reset_expr_equi_join_hash_hits();
        let filtered = runtime.exec(
            "SELECT a.id AS aid, b.bid AS bid \
                 FROM messages a \
                 JOIN events b \
                   ON JSON_EXTRACT_TEXT(b.payload_json, '$.refId') = a.id \
                  AND b.kind = 'keep' \
                 ORDER BY b.bid ASC",
        );
        assert_eq!(expr_equi_join_hash_hits(), 1);
        assert_eq!(filtered.result.records.len(), 750);
        assert_eq!(
            filtered.result.records[0].get("aid"),
            Some(&Value::text("msg-0"))
        );
        assert_eq!(
            filtered.result.records[749].get("aid"),
            Some(&Value::text("msg-1498"))
        );
    }
}
