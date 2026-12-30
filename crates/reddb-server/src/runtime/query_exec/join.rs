//! Join query executor.
//!
//! Handles INNER/LEFT/RIGHT/FULL joins across the canonical plan tree,
//! plus filter/sort/projection passes on join results. Split out of
//! `query_exec.rs` to isolate the ~580-line join code from the rest
//! of the table-scan executor.
//!
//! Uses `use super::*;` to inherit everything query_exec.rs already
//! imports from the runtime module. Public entry point is
//! [`execute_runtime_join_query`].

use super::super::*;
use super::aggregate::NativeAggregateHost;
use super::*;
use crate::runtime::join_filter::refuse_unnamed_variant;
use crate::runtime::join_own_columns;
use crate::runtime::record_search::{
    JOIN_ABSENT_RELATION, JOIN_LEFT_AGGREGATE_INPUTS, JOIN_RIGHT_AGGREGATE_INPUTS,
};
use crate::runtime::text_comparison::bind_join_filter;
use crate::runtime::virtual_columns::add_to_join_side;
use crate::runtime::where_subquery::join_may_read;
use reddb_engine::query::evaluator::{EvalError, Row};
use reddb_engine::query::labels::projection_name;
use reddb_engine::query::parameters::visit_expr;
use reddb_engine::query::runtime::aggregation::{
    aggregate_projection_result_with_host, aggregate_value_to_f64, base_function_name,
    build_aggregate_group_key, CompiledAggPlan, ProjSlot, SlottedAggState,
};
use reddb_engine::query::runtime::text::RegexCache;
use reddb_rql::ast::{BinOp, UnaryOp};
use reddb_rql::sql_lowering::{
    aggregate_filter_projection, case_condition_projection, effective_join_filter,
    effective_join_projections, filter_to_expr, projection_to_expr, select_item_to_projection,
};
use std::cell::Cell;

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

/// The select list of a join has no window functions yet: they would all be
/// NULL (B-885). Remove this check when they are computed.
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
    if found {
        return Err(RedDBError::Query(
            "NOT_YET_SUPPORTED: a window function in the select list of a JOIN; write the \
             JOIN in FROM (SELECT ... JOIN ...) AS q, and the window function in the SELECT \
             around it"
                .to_string(),
        ));
    }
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
            let (left_name, left_alias, right_name, right_alias) =
                runtime_join_table_context(query);
            let columns: Vec<_> = layout.iter().map(|(_, column)| column.clone()).collect();
            let schema = std::sync::Arc::new(
                columns
                    .iter()
                    .map(|column| std::sync::Arc::from(column.as_str()))
                    .collect(),
            );
            let records = records
                .into_iter()
                .map(|row| {
                    let values = layout
                        .iter()
                        .map(|(relation, column)| {
                            resolve_runtime_join_field(
                                &row,
                                &FieldRef::column(relation, column),
                                left_name,
                                left_alias,
                                right_name,
                                right_alias,
                            )
                            .unwrap_or(Value::Null)
                        })
                        .collect();
                    UnifiedRecord::with_schema(std::sync::Arc::clone(&schema), values)
                })
                .collect();
            return Ok(UnifiedResult {
                columns,
                records,
                stats: Default::default(),
                pre_serialized_json: None,
            });
        }
        if effective_projections
            .iter()
            .any(|projection| matches!(projection, Projection::All))
        {
            return Err(RedDBError::Query(
                "JOIN USING wildcard must be the only projection".into(),
            ));
        }
    }
    let columns = projected_columns(&records, &effective_projections);

    Ok(UnifiedResult {
        columns,
        records,
        stats: Default::default(),
        pre_serialized_json: None,
    })
}

fn join_using_layout(db: &RedDB, join: &JoinQuery) -> RedDBResult<Option<Vec<(String, String)>>> {
    if join.using_columns.is_empty() {
        return Ok(None);
    }
    let (QueryExpr::Table(left), QueryExpr::Table(right)) =
        (join.left.as_ref(), join.right.as_ref())
    else {
        return Err(RedDBError::Query(
            "JOIN USING requires two table relations".into(),
        ));
    };
    let mut layout = Vec::new();
    for (side, input) in [left, right].into_iter().enumerate() {
        let name = input.alias.as_deref().unwrap_or(&input.table);
        let declared = match &input.source {
            Some(reddb_rql::ast::TableSource::Values { columns, .. }) => columns.clone(),
            None | Some(reddb_rql::ast::TableSource::Name(_)) => db
                .collection_contract_arc(&input.table)
                .ok_or_else(|| RedDBError::NotFound(input.table.clone()))?
                .declared_columns
                .iter()
                .map(|column| column.name.clone())
                .collect(),
            _ => {
                return Err(RedDBError::Query(
                    "JOIN USING requires declared or VALUES input columns".into(),
                ))
            }
        };
        for column in &join.using_columns {
            if !declared.contains(column) {
                return Err(RedDBError::Query(format!(
                    "column {name}.{column} is missing from JOIN USING input"
                )));
            }
        }
        if side == 0 {
            layout.extend(
                join.using_columns
                    .iter()
                    .cloned()
                    .map(|column| (name.to_owned(), column)),
            );
        }
        layout.extend(
            declared
                .into_iter()
                .filter(|column| !join.using_columns.contains(column))
                .map(|column| (name.to_owned(), column)),
        );
    }
    Ok(Some(layout))
}

pub(crate) fn execute_runtime_canonical_join_query(
    runtime: &RedDBRuntime,
    query: &JoinQuery,
) -> RedDBResult<Vec<UnifiedRecord>> {
    validate_projection_functions(&query.return_items)?;
    // A grouped join accepts only a column, a name or a position (`sort_keys`).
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
        // Every column of a base relation is determined by its full primary
        // key. Adding those projected columns leaves group membership intact.
        let projections = effective_join_projections(query);
        for relation in [query.left.as_ref(), query.right.as_ref()] {
            let QueryExpr::Table(source) = relation else {
                continue;
            };
            if !matches!(
                source.source,
                None | Some(reddb_rql::ast::TableSource::Name(_))
            ) {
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
                            .all(|column| query.group_by.contains(&FieldRef::column(name, column)))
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
    node: &crate::storage::query::planner::CanonicalLogicalNode,
    query: &JoinQuery,
) -> RedDBResult<Vec<UnifiedRecord>> {
    let db_guard = runtime.inner.db.snapshot();
    let db = db_guard.as_ref();
    let (left_table_name, left_table_alias, right_table_name, right_table_alias) =
        runtime_join_table_context(query);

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
                let child = canonical_join_child(node)?;
                stream_runtime_canonical_join_node(runtime, child, query, &mut rows)?;
                return Ok(rows.finish());
            }
            let mut records = execute_runtime_canonical_join_child(runtime, node, query)?;
            if node.operator == "entity_sort" {
                records.sort_by(compare_runtime_ranked_records);
            }
            Ok(records)
        }
        "offset" => {
            let records = execute_runtime_canonical_join_child(runtime, node, query)?;
            let offset = query.offset.unwrap_or(0) as usize;
            Ok(records.into_iter().skip(offset).collect())
        }
        "limit" => {
            let records = execute_runtime_canonical_join_child(runtime, node, query)?;
            let limit = query.limit.map(|value| value as usize);
            Ok(match limit {
                Some(limit) => records.into_iter().take(limit).collect(),
                None => records,
            })
        }
        "projection" => {
            let records = execute_runtime_canonical_join_child(runtime, node, query)?;
            let effective_projections = effective_join_projections(query);
            if let Some(fast) = try_project_join_records_columnar(
                &records,
                &effective_projections,
                left_table_name,
                left_table_alias,
                right_table_name,
                right_table_alias,
            ) {
                return Ok(fast);
            }
            records
                .iter()
                .map(|record| {
                    project_runtime_join_record_with_db(
                        Some(db),
                        record,
                        &effective_projections,
                        left_table_name,
                        left_table_alias,
                        right_table_name,
                        right_table_alias,
                    )
                })
                .collect()
        }
        other => Err(RedDBError::Query(format!(
            "unsupported canonical join operator {other}"
        ))),
    }
}

/// Sends the rows of a node to `output`. A condition and a join pass on each
/// row at once, so that the output decides what stays in memory.
fn stream_runtime_canonical_join_node(
    runtime: &RedDBRuntime,
    node: &crate::storage::query::planner::CanonicalLogicalNode,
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
            // The row test reads a subquery as "no value", and NOT would
            // then accept every row.
            if super::super::where_subquery::contains_subquery(&filter_to_expr(&filter)) {
                return Err(RedDBError::Query(
                    "a subquery in the condition of a JOIN did not run; run it first, or use it in FROM (SELECT ... WHERE ...)".into(),
                ));
            }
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
    records
        .into_iter()
        .try_for_each(|record| output.push(record))
}

/// Passes on the rows that the condition of the statement accepts.
struct AcceptedRows<'a> {
    db: &'a RedDB,
    filter: &'a Filter,
    tables: (
        Option<&'a str>,
        Option<&'a str>,
        Option<&'a str>,
        Option<&'a str>,
    ),
    output: &'a mut dyn JoinOutput,
}

impl JoinOutput for AcceptedRows<'_> {
    fn push(&mut self, record: UnifiedRecord) -> RedDBResult<()> {
        let (left_name, left_alias, right_name, right_alias) = self.tables;
        if try_evaluate_runtime_join_filter_with_db(
            Some(self.db),
            &record,
            self.filter,
            left_name,
            left_alias,
            right_name,
            right_alias,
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
            .map_or((args.as_slice(), None), |(inputs, predicate)| {
                (inputs, Some(predicate.clone()))
            });
        let name = base_function_name(name);
        match (name, inputs) {
            ("COUNT", [Projection::All]) => {
                return Ok(JoinAggregateInput {
                    value: None,
                    filter,
                })
            }
            ("COUNT" | "SUM" | "AVG" | "SUM_DISTINCT" | "MIN" | "MAX", [argument]) => {
                let expression = expression
                    .cloned()
                    .or_else(|| projection_to_expr(argument).map(|(expr, _)| expr));
                if let Some(expression) = expression.and_then(join_arithmetic_expression) {
                    return Ok(JoinAggregateInput {
                        value: Some(expression),
                        filter,
                    });
                }
            }
            _ => {}
        }
    }
    Err(RedDBError::Query(
        "join aggregates support grouping columns, COUNT(*) or COUNT(expression), MIN or MAX of an expression, and SUM, SUM(DISTINCT) or AVG of a numeric expression"
            .into(),
    ))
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
    for field in group_by
        .iter()
        .chain(output.column_references().map(|column| column.field))
    {
        let next = fields.len();
        fields.entry(field.clone()).or_insert(next);
    }
    for argument in output
        .arguments(arguments)
        .flat_map(JoinAggregateInput::expressions)
    {
        visit_expr(argument, &mut |expr| {
            if let Expr::Column { field, .. } = expr {
                let next = fields.len();
                fields.entry(field.clone()).or_insert(next);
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
            if query.having.is_some() {
                return Err(RedDBError::Query(
                    "HAVING on joins requires GROUP BY".into(),
                ));
            }
            return Ok(output);
        }
        if !matches!(query.left.as_ref(), QueryExpr::Table(_))
            || !matches!(query.right.as_ref(), QueryExpr::Table(_))
        {
            return Err(RedDBError::Query(
                "GROUP BY on joins requires two table inputs".into(),
            ));
        }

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
                        matches!(key, FieldRef::TableColumn { table: key_table, column: key_column }
                        if column == key_column && (table.is_empty() || key_table.is_empty()))
                    })
                })
                .map(|index| JoinGroupColumn { field, index })
                .ok_or_else(|| {
                    let label = reddb_engine::query::labels::field_ref_name(field);
                    RedDBError::Query(format!(
                        "join aggregate column {label} must appear in GROUP BY or be an aggregate"
                    ))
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
            let key = match projection {
                Projection::Field(field, _) => Some(group_column(field)?),
                _ => None,
            };
            output.keys.push(key);
        }
        for clause in &query.order_by {
            let ordinal = |position: i64| {
                usize::try_from(position)
                    .ok()
                    .and_then(|position| position.checked_sub(1))
                    .filter(|index| *index < projections.len())
                    .map(JoinGroupOrder::Projection)
                    .ok_or_else(|| {
                        RedDBError::Query(format!(
                            "ORDER BY position {position} is not in the select list"
                        ))
                    })
            };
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
                        value: Value::Integer(position),
                        ..
                    } = operand.as_ref()
                    else {
                        unreachable!("matched a negative ORDER BY position");
                    };
                    ordinal(position.saturating_neg())?
                }
                None => {
                    let mut matches = labels.iter().enumerate().filter(|(_, label)| {
                        matches!(&clause.field, FieldRef::TableColumn { table, column }
                            if table.is_empty() && column == *label)
                    });
                    if let Some((index, label)) = matches.next() {
                        if matches.next().is_some() {
                            return Err(RedDBError::Query(format!(
                                "join aggregate column {label} is ambiguous"
                            )));
                        }
                        JoinGroupOrder::Projection(index)
                    } else {
                        JoinGroupOrder::Key(group_column(&clause.field)?)
                    }
                }
                Some(expr @ Expr::FunctionCall { name, args, .. })
                    if reddb_engine::query::runtime::aggregation::is_aggregate_function(name) =>
                {
                    let projection =
                        reddb_rql::sql_lowering::expr_to_projection(expr).ok_or_else(|| {
                            RedDBError::Query("unsupported join ORDER BY aggregate".into())
                        })?;
                    let input = join_aggregate_argument(&projection, args.first())?;
                    let index = projections.len()
                        + output.having.as_ref().map_or(0, |h| h.aggregates.len())
                        + output.order_aggregates.len();
                    output.order_aggregates.push((projection, input));
                    JoinGroupOrder::Projection(index)
                }
                _ => return Err(RedDBError::Query(
                    "ORDER BY on grouped joins requires a group column, SELECT alias, or position"
                        .into(),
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
            .chain(self.order.iter().filter_map(|order| match order {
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
            .chain(self.having.iter().flat_map(|having| &having.arguments))
            .chain(self.order_aggregates.iter().map(|(_, argument)| argument))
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
        let Some(index) = self.fields.get(field) else {
            return Ok(None);
        };
        let value = self
            .inputs
            .iter()
            .filter_map(|values| values.get(*index))
            .find(|value| !value.is_null())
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

/// A joined row for the evaluator that a single table uses for its conditions.
struct JoinConditionRow<F> {
    field: F,
    sensitive: Cell<bool>,
}

impl<F: Fn(&FieldRef) -> Option<Value>> Row for JoinConditionRow<F> {
    fn get(&self, field: &FieldRef) -> Option<Value> {
        self.try_get(field).ok().flatten()
    }

    fn try_get(&self, field: &FieldRef) -> Result<Option<Value>, EvalError> {
        let value = (self.field)(field).unwrap_or(Value::Null);
        decode_join_value(value, &self.sensitive).map(Some)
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
    let magnitude = total.unsigned_abs();
    let count = u128::from(count);
    let (sum_weight, sum_digit) = leading_group(magnitude);
    let (count_weight, count_digit) = leading_group(count);
    // PostgreSQL estimates the quotient's weight in groups of four digits
    // and aims for at least 16 significant decimal digits.
    let quotient_weight = sum_weight - count_weight - i32::from(sum_digit <= count_digit);
    let scale = (16 - 4 * quotient_weight).max(0) as usize;

    // Divide one decimal digit at a time so scaling the full i128 sum
    // cannot overflow. The u64 divisor bounds the scale to 36 digits.
    let mut whole = magnitude / count;
    let mut remainder = magnitude % count;
    let mut fraction = 0_u128;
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
    // Storage slots must distinguish typed operands such as 5 and 5.0.
    let typed_projections: Vec<_> = projections
        .iter()
        .chain(output.having.iter().flat_map(|having| &having.aggregates))
        .chain(
            output
                .order_aggregates
                .iter()
                .map(|(projection, _)| projection),
        )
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
    let plan = CompiledAggPlan::compile(&typed_projections).ok_or_else(|| {
        RedDBError::Query("join aggregate projections are too deeply nested".into())
    })?;
    let numeric_slots = plan
        .proj_slots
        .iter()
        .filter(|slot| matches!(slot, ProjSlot::SumCount(_)))
        .count();
    let count_slots = plan
        .proj_slots
        .iter()
        .filter(|slot| matches!(slot, ProjSlot::CountOnly(_)))
        .count();
    let sum_distinct_slots = plan
        .proj_slots
        .iter()
        .filter(|slot| matches!(slot, ProjSlot::SumDistinct(_)))
        .count();
    let sum_distinct_offset = numeric_slots + count_slots;
    let min_slots = plan
        .proj_slots
        .iter()
        .filter(|slot| matches!(slot, ProjSlot::Min(_)))
        .count();
    let max_slots = plan
        .proj_slots
        .iter()
        .filter(|slot| matches!(slot, ProjSlot::Max(_)))
        .count();
    let min_offset = sum_distinct_offset + sum_distinct_slots;
    let max_offset = min_offset + min_slots;
    let sensitivity_index = |slot: &ProjSlot| match *slot {
        ProjSlot::SumCount(index) => Some(index),
        ProjSlot::CountOnly(index) => Some(numeric_slots + index),
        ProjSlot::SumDistinct(index) => Some(sum_distinct_offset + index),
        ProjSlot::Min(index) => Some(min_offset + index),
        ProjSlot::Max(index) => Some(max_offset + index),
        _ => None,
    };
    let mut sensitive = vec![false; max_offset + max_slots];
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
        let inputs = [JOIN_LEFT_AGGREGATE_INPUTS, JOIN_RIGHT_AGGREGATE_INPUTS].map(|key| {
            match record.get(key) {
                Some(Value::Array(values)) => values.as_slice(),
                _ => &[],
            }
        });
        let row = JoinAggregateRow {
            fields: &fields,
            inputs,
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
                        .map(|value| (value.unwrap_or(Value::Null), row.sensitive.get()))
                        .map_err(|error| RedDBError::Query(error.to_string()))
                })
                .collect::<RedDBResult<Vec<_>>>()?;
            let (values, sensitivity): (Vec<_>, Vec<_>) = keys.into_iter().unzip();
            let key = build_aggregate_group_key(&values);
            let next = groups.len() + 1;
            let group = match groups.entry(key) {
                std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
                std::collections::hash_map::Entry::Vacant(entry) => {
                    crate::runtime::materialization_limit::check("aggregation", next, group_limit)?;
                    entry.insert(JoinAggregateGroup::new(&plan, values, &sensitive))
                }
            };
            for (sensitive, key_sensitive) in group.sensitive_keys.iter_mut().zip(sensitivity) {
                *sensitive |= key_sensitive;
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
                value.map_err(|error| {
                    RedDBError::Query(
                        if group.sensitive[index]
                            && !matches!(error, EvalError::ReadLimitExceeded { .. })
                        {
                            "secret expression evaluation failed".into()
                        } else {
                            error.to_string()
                        },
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
                    // A materialized Vec has at most isize::MAX inputs. Even
                    // the largest u64 addends fit in an i128 at that bound.
                    match value {
                        Value::Integer(value) | Value::BigInt(value) => *total += i128::from(value),
                        Value::UnsignedInteger(value) => *total += i128::from(value),
                        _ if aggregate_value_to_f64(&value).is_some() => {
                            group.integer_sums[index] = None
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
            let (value, sensitive) = if let Some(Some(key)) = output.keys.get(position) {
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
                let mut sensitive = false;
                if let Projection::Function(name, args) = typed {
                    let func = base_function_name(name);
                    if func == "COUNT" {
                        if let Some(index) = plan.count_slot(args) {
                            sensitive = group.sensitive[numeric_slots + index];
                        }
                    } else if func == "SUM_DISTINCT" {
                        if let Some(index) = plan.sum_distinct_slot(args) {
                            sensitive = group.sensitive[sum_distinct_offset + index];
                        }
                    } else if func == "MIN" {
                        if let Some(index) = plan.min_slot(args) {
                            sensitive = group.sensitive[min_offset + index];
                        }
                    } else if func == "MAX" {
                        if let Some(index) = plan.max_slot(args) {
                            sensitive = group.sensitive[max_offset + index];
                        }
                    } else if let Some(index) = plan.sum_count_slot(args) {
                        if let Some(total) = group.integer_sums[index] {
                            match func {
                                "SUM" if !value.is_null() => {
                                    value = i64::try_from(total)
                                        .map(Value::Integer)
                                        .unwrap_or_else(|_| Value::DecimalText(total.to_string()))
                                }
                                "AVG" => {
                                    value = join_integer_average(
                                        total,
                                        group.state.sum_agg_counts[index],
                                    )
                                }
                                _ => {}
                            }
                        }
                        sensitive = group.sensitive[index];
                    }
                }
                (value, sensitive)
            };
            values.push((value, sensitive));
        }
        if let Some(having) = &output.having {
            if !having.matches(&group, &values)? {
                continue;
            }
        }
        let mut record = UnifiedRecord::new();
        for (projection, (value, sensitive)) in projections.iter().zip(&values) {
            let output_value = if *sensitive {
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
            for ((left, right), clause) in left.iter().zip(right).zip(&query.order_by) {
                let order =
                    reddb_engine::query::runtime::ordering::compare_runtime_optional_values_directed(
                        &crate::runtime::execution_context::secret_query_input,
                        Some(left),
                        Some(right),
                        clause.ascending,
                        clause.nulls_first,
                    );
                if order != Ordering::Equal {
                    return order;
                }
            }
            Ordering::Equal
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
            return Err(RedDBError::Query(
                "join aggregate expressions require table columns".into(),
            ));
        };
        let has_column = |side: usize| {
            contracts[side].as_ref().is_some_and(|contract| {
                contract
                    .declared_columns
                    .iter()
                    .any(|declared| declared.name == *column)
            }) || inputs[side]
                .0
                .iter()
                .any(|record| record.contains_column(column))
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
            [true, true] => {
                return Err(RedDBError::Query(format!(
                    "join aggregate column {column} is ambiguous"
                )))
            }
            [false, false] => {
                return Err(RedDBError::Query(format!(
                    "join aggregate column {column} does not exist"
                )))
            }
        };
        if contracts[side]
            .as_ref()
            .is_some_and(|contract| !contract.declared_columns.is_empty())
            && !has_column(side)
        {
            return Err(RedDBError::Query(format!(
                "join aggregate column {column} does not exist"
            )));
        }
        bound[side][*index] = Some(column.as_str());
    }
    for column in output.column_references() {
        let projected = fields[column.field];
        let grouped = fields[&group_by[column.index]];
        if !bound
            .iter()
            .any(|side| side[projected].is_some() && side[projected] == side[grouped])
        {
            let label = reddb_engine::query::labels::field_ref_name(column.field);
            return Err(RedDBError::Query(format!(
                "join aggregate column {label} must appear in GROUP BY or be an aggregate"
            )));
        }
    }
    // Carry each source's inputs separately. An absent outer-join source
    // contributes NULL even when the other source has a column of the same name.
    let keys = [JOIN_LEFT_AGGREGATE_INPUTS, JOIN_RIGHT_AGGREGATE_INPUTS];
    for (side, (records, _, _)) in inputs.iter_mut().enumerate() {
        let has_inputs = bound[side].iter().any(Option::is_some);
        for record in records.iter_mut() {
            if keys.iter().any(|key| record.contains_column(key)) {
                return Err(RedDBError::Query(
                    "join input uses a reserved aggregate column".into(),
                ));
            }
            let values = if has_inputs {
                bound[side]
                    .iter()
                    .map(|column| {
                        column
                            .and_then(|column| record.get(column))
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
            if let Some(alias) = &table.alias {
                if !alias.is_empty() {
                    out.push(alias.clone());
                }
            }
        }
        QueryExpr::Vector(vector) => {
            out.push("vector".to_string());
            if let Some(alias) = &vector.alias {
                if !alias.is_empty() {
                    out.push(alias.clone());
                }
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
    if !matches!(
        table.source,
        None | Some(reddb_rql::ast::TableSource::Name(_))
    ) {
        return None;
    }
    let contract = db.collection_contract_arc(&table.table)?;
    if contract.declared_model != crate::catalog::CollectionModel::TABLE {
        return None;
    }
    Some(
        contract
            .declared_columns
            .iter()
            .map(|col| col.name.clone())
            .collect(),
    )
}

fn combine_join_expr_side(left: JoinExprSide, right: JoinExprSide) -> JoinExprSide {
    match (left, right) {
        (JoinExprSide::Constant, other) | (other, JoinExprSide::Constant) => other,
        (JoinExprSide::LeftOnly, JoinExprSide::LeftOnly) => JoinExprSide::LeftOnly,
        (JoinExprSide::RightOnly, JoinExprSide::RightOnly) => JoinExprSide::RightOnly,
        _ => JoinExprSide::MixedOrUnknown,
    }
}

fn classify_join_expr_side(
    expr: &Expr,
    left_names: &[String],
    right_names: &[String],
    left_declared_cols: Option<&[String]>,
    right_declared_cols: Option<&[String]>,
    depth: u32,
) -> JoinExprSide {
    if depth > reddb_rql::limits::JSON_LITERAL_MAX_DEPTH {
        return JoinExprSide::MixedOrUnknown;
    }
    match expr {
        Expr::Literal { value, .. } => {
            if matches!(value, Value::Secret(_)) {
                JoinExprSide::MixedOrUnknown
            } else {
                JoinExprSide::Constant
            }
        }
        Expr::Column { field, .. } => {
            let FieldRef::TableColumn { table, column } = field else {
                return JoinExprSide::MixedOrUnknown;
            };
            if column.is_empty() || column == "*" {
                return JoinExprSide::MixedOrUnknown;
            }
            if !table.is_empty() {
                let on_left = left_names
                    .iter()
                    .any(|known| known.eq_ignore_ascii_case(table));
                let on_right = right_names
                    .iter()
                    .any(|known| known.eq_ignore_ascii_case(table));
                match (on_left, on_right) {
                    (true, false) => JoinExprSide::LeftOnly,
                    (false, true) => JoinExprSide::RightOnly,
                    _ => JoinExprSide::MixedOrUnknown,
                }
            } else if let (Some(lcols), Some(rcols)) = (left_declared_cols, right_declared_cols) {
                let root = column.split('.').next().unwrap_or(column);
                let on_left = lcols.iter().any(|c| c == root);
                let on_right = rcols.iter().any(|c| c == root);
                match (on_left, on_right) {
                    (true, false) => JoinExprSide::LeftOnly,
                    (false, true) => JoinExprSide::RightOnly,
                    _ => JoinExprSide::MixedOrUnknown,
                }
            } else {
                JoinExprSide::MixedOrUnknown
            }
        }
        Expr::UnaryOp { operand, .. } | Expr::IsNull { operand, .. } => classify_join_expr_side(
            operand,
            left_names,
            right_names,
            left_declared_cols,
            right_declared_cols,
            depth + 1,
        ),
        Expr::Cast { inner, .. } => classify_join_expr_side(
            inner,
            left_names,
            right_names,
            left_declared_cols,
            right_declared_cols,
            depth + 1,
        ),
        Expr::BinaryOp { lhs, rhs, .. } => {
            let left = classify_join_expr_side(
                lhs,
                left_names,
                right_names,
                left_declared_cols,
                right_declared_cols,
                depth + 1,
            );
            let right = classify_join_expr_side(
                rhs,
                left_names,
                right_names,
                left_declared_cols,
                right_declared_cols,
                depth + 1,
            );
            combine_join_expr_side(left, right)
        }
        Expr::FunctionCall { name, args, .. } => {
            if name == reddb_rql::ast::EXISTS_EXPR || reddb_rql::known_functions::answers_anew(name)
            {
                return JoinExprSide::MixedOrUnknown;
            }
            let mut side = JoinExprSide::Constant;
            for arg in args {
                let arg_side = classify_join_expr_side(
                    arg,
                    left_names,
                    right_names,
                    left_declared_cols,
                    right_declared_cols,
                    depth + 1,
                );
                side = combine_join_expr_side(side, arg_side);
                if side == JoinExprSide::MixedOrUnknown {
                    return side;
                }
            }
            side
        }
        Expr::Case {
            branches, else_, ..
        } => {
            let mut side = JoinExprSide::Constant;
            for (cond, val) in branches {
                let cond_side = classify_join_expr_side(
                    cond,
                    left_names,
                    right_names,
                    left_declared_cols,
                    right_declared_cols,
                    depth + 1,
                );
                let val_side = classify_join_expr_side(
                    val,
                    left_names,
                    right_names,
                    left_declared_cols,
                    right_declared_cols,
                    depth + 1,
                );
                side = combine_join_expr_side(side, combine_join_expr_side(cond_side, val_side));
                if side == JoinExprSide::MixedOrUnknown {
                    return side;
                }
            }
            if let Some(else_expr) = else_ {
                let else_side = classify_join_expr_side(
                    else_expr,
                    left_names,
                    right_names,
                    left_declared_cols,
                    right_declared_cols,
                    depth + 1,
                );
                side = combine_join_expr_side(side, else_side);
            }
            side
        }
        Expr::InList { target, values, .. } => {
            let mut side = classify_join_expr_side(
                target,
                left_names,
                right_names,
                left_declared_cols,
                right_declared_cols,
                depth + 1,
            );
            for value in values {
                let val_side = classify_join_expr_side(
                    value,
                    left_names,
                    right_names,
                    left_declared_cols,
                    right_declared_cols,
                    depth + 1,
                );
                side = combine_join_expr_side(side, val_side);
                if side == JoinExprSide::MixedOrUnknown {
                    return side;
                }
            }
            side
        }
        Expr::Between {
            target, low, high, ..
        } => {
            let target_side = classify_join_expr_side(
                target,
                left_names,
                right_names,
                left_declared_cols,
                right_declared_cols,
                depth + 1,
            );
            let low_side = classify_join_expr_side(
                low,
                left_names,
                right_names,
                left_declared_cols,
                right_declared_cols,
                depth + 1,
            );
            let high_side = classify_join_expr_side(
                high,
                left_names,
                right_names,
                left_declared_cols,
                right_declared_cols,
                depth + 1,
            );
            combine_join_expr_side(target_side, combine_join_expr_side(low_side, high_side))
        }
        Expr::Parameter { .. } | Expr::Subquery { .. } | Expr::WindowFunctionCall { .. } => {
            JoinExprSide::MixedOrUnknown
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

    let mut left_names = Vec::new();
    let mut right_names = Vec::new();
    collect_join_relation_names(query.left.as_ref(), &mut left_names);
    collect_join_relation_names(query.right.as_ref(), &mut right_names);
    let left_declared = declared_table_columns(db, query.left.as_ref());
    let right_declared = declared_table_columns(db, query.right.as_ref());

    let mut selected: Option<(usize, Expr, Expr)> = None;
    for (idx, conjunct) in conjuncts.iter().enumerate() {
        let Filter::CompareExpr {
            lhs,
            op: CompareOp::Eq,
            rhs,
        } = conjunct
        else {
            continue;
        };
        if rhs.any_array_operand().is_some() {
            continue;
        }
        let lhs_side = classify_join_expr_side(
            lhs,
            &left_names,
            &right_names,
            left_declared.as_deref(),
            right_declared.as_deref(),
            0,
        );
        let rhs_side = classify_join_expr_side(
            rhs,
            &left_names,
            &right_names,
            left_declared.as_deref(),
            right_declared.as_deref(),
            0,
        );
        match (lhs_side, rhs_side) {
            (JoinExprSide::LeftOnly, JoinExprSide::RightOnly) => {
                selected = Some((idx, lhs.clone(), rhs.clone()));
                break;
            }
            (JoinExprSide::RightOnly, JoinExprSide::LeftOnly) => {
                selected = Some((idx, rhs.clone(), lhs.clone()));
                break;
            }
            _ => {}
        }
    }

    let (selected_idx, left_key_expr, right_key_expr) = selected?;
    let mut residual_filter: Option<Filter> = None;
    for (idx, conjunct) in conjuncts.into_iter().enumerate() {
        if idx == selected_idx {
            continue;
        }
        residual_filter = match residual_filter {
            None => Some(conjunct.clone()),
            Some(prev) => Some(Filter::And(Box::new(prev), Box::new(conjunct.clone()))),
        };
    }

    Some(ExpressionEquiJoinPlan {
        left_key_expr,
        right_key_expr,
        residual_filter,
    })
}

fn try_execute_expression_equi_join(
    runtime: &RedDBRuntime,
    db: &RedDB,
    join_node: &crate::storage::query::planner::CanonicalLogicalNode,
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

    let synthetic_left_query;
    let left_query = match query.left.as_ref() {
        QueryExpr::Table(table) => table,
        QueryExpr::Vector(vector) => {
            synthetic_left_query = TableQuery {
                alias: vector.alias.clone(),
                ..TableQuery::new("vector")
            };
            &synthetic_left_query
        }
        QueryExpr::Join(_) => {
            synthetic_left_query = TableQuery::new("");
            &synthetic_left_query
        }
        _ => return Ok(false),
    };

    let (left_table_name, left_table_alias, right_table_name, right_table_alias) =
        runtime_join_table_context(query);

    let mut left_records =
        execute_runtime_canonical_expr_node(runtime, &join_node.children[0], query.left.as_ref())?;
    let mut right_records =
        execute_runtime_canonical_expr_node(runtime, &join_node.children[1], query.right.as_ref())?;
    add_to_join_side(runtime, &query.left, &mut left_records)?;
    add_to_join_side(runtime, &query.right, &mut right_records)?;
    join_own_columns::fill_declared(&query.left, &mut left_records);
    join_own_columns::fill_declared(&query.right, &mut right_records);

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
            attach_join_aggregate_columns(
                &join_aggregate_fields(&arguments, &query.group_by, &group_output),
                &query.group_by,
                &group_output,
                db,
                [
                    (&mut left_records, left_table_name, left_table_alias),
                    (&mut right_records, right_table_name, right_table_alias),
                ],
            )?;
        }
    }

    let left_tables = [(left_table_name, left_table_alias)];
    let right_tables = [(right_table_name, right_table_alias)];
    let residual = plan.residual_filter.as_ref();
    let handled = execute_runtime_expr_hash_join(
        runtime,
        left_query,
        &left_records,
        &right_records,
        right_table_alias.or(right_table_name),
        JoinType::Inner,
        |left_record| {
            super::super::expr_eval::try_evaluate_condition_expr_with_db(
                Some(db),
                &plan.left_key_expr,
                left_record,
                &left_tables,
            )
        },
        |right_record| {
            super::super::expr_eval::try_evaluate_condition_expr_with_db(
                Some(db),
                &plan.right_key_expr,
                right_record,
                &right_tables,
            )
        },
        |merged| match residual {
            None => Ok(true),
            Some(residual_filter) => try_evaluate_runtime_join_filter_with_db(
                Some(db),
                merged,
                residual_filter,
                left_table_name,
                left_table_alias,
                right_table_name,
                right_table_alias,
            ),
        },
        output,
    )?;

    if handled {
        #[cfg(test)]
        EXPR_EQUI_JOIN_HASH_HITS.with(|hits| hits.set(hits.get().saturating_add(1)));
        return Ok(true);
    }

    // Fallback using the already-materialized left/right inputs (zero rescan).
    let mut accepted = AcceptedRows {
        db,
        filter,
        tables: (
            left_table_name,
            left_table_alias,
            right_table_name,
            right_table_alias,
        ),
        output,
    };
    let sentinel = FieldRef::column("", "");
    execute_runtime_nested_loop_join(
        left_query,
        &left_records,
        left_table_name,
        left_table_alias,
        &sentinel,
        &right_records,
        right_table_name,
        right_table_alias,
        &sentinel,
        JoinType::Cross,
        &mut accepted,
    )?;
    Ok(true)
}

pub(crate) fn execute_runtime_canonical_join_base(
    runtime: &RedDBRuntime,
    node: &crate::storage::query::planner::CanonicalLogicalNode,
    query: &JoinQuery,
    output: &mut dyn JoinOutput,
) -> RedDBResult<()> {
    let (left_table_name, left_table_alias, right_table_name, right_table_alias) =
        runtime_join_table_context(query);
    if node.children.len() != 2 {
        return Err(RedDBError::Query(
            "canonical join operator must contain exactly two child plans".to_string(),
        ));
    }

    if query.lateral {
        let records = super::lateral::execute_lateral_join(runtime, &node.children[0], query)?;
        return push_all(output, records);
    }

    let join_type = canonical_join_type(node)?;
    let left_join_field = canonical_join_field(node, "left_field")?;
    let right_join_field = canonical_join_field(node, "right_field")?;
    let join_strategy = canonical_join_strategy(node)?;

    let synthetic_left_query;
    let left_query = match query.left.as_ref() {
        QueryExpr::Table(table) => table,
        QueryExpr::Vector(vector) => {
            synthetic_left_query = TableQuery {
                alias: vector.alias.clone(),
                ..TableQuery::new("vector")
            };
            &synthetic_left_query
        }
        QueryExpr::Join(_) => {
            synthetic_left_query = TableQuery::new("");
            &synthetic_left_query
        }
        _ => {
            return Err(RedDBError::Query(
                "runtime joins currently require a table expression on the left side".to_string(),
            ))
        }
    };

    let phase_start = tracing::enabled!(target: "reddb::runtime::join", tracing::Level::TRACE)
        .then(std::time::Instant::now);
    let masked = crate::runtime::masking::any_active_masking();
    let pruned_inputs = if masked {
        None
    } else {
        match join_strategy {
            CanonicalJoinStrategy::IndexedNestedLoop => paged_documents::try_inputs(
                runtime,
                node,
                query,
                &join_type,
                [&left_join_field, &right_join_field],
            )?,
            _ => None,
        }
    };
    let indexed_inputs = if masked || pruned_inputs.is_some() {
        None
    } else {
        through_index::try_inputs(
            runtime,
            node,
            query,
            &join_type,
            [&left_join_field, &right_join_field],
        )?
    };
    let (inputs, _document_memory) = match (pruned_inputs, indexed_inputs) {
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
    let (mut left_records, mut right_records) = inputs;
    add_to_join_side(runtime, &query.left, &mut left_records)?;
    add_to_join_side(runtime, &query.right, &mut right_records)?;
    join_own_columns::fill_declared(&query.left, &mut left_records);
    join_own_columns::fill_declared(&query.right, &mut right_records);

    let projections = effective_join_projections(query);
    if !query.group_by.is_empty()
        || query.having.is_some()
        || has_aggregate_projections(&projections)
    {
        let arguments = join_aggregate_arguments(query, &projections)?;
        let output = JoinGroupOutput::compile(query, &projections)?;
        if !query.group_by.is_empty()
            || arguments
                .iter()
                .any(|input| input.expressions().next().is_some())
        {
            attach_join_aggregate_columns(
                &join_aggregate_fields(&arguments, &query.group_by, &output),
                &query.group_by,
                &output,
                &runtime.inner.db.snapshot(),
                [
                    (&mut left_records, left_table_name, left_table_alias),
                    (&mut right_records, right_table_name, right_table_alias),
                ],
            )?;
        }
    }
    // A SQL equality key that is NULL can never match. A full join still
    // returns each of these input rows once, with its opposite side absent.
    let mut unmatched = Vec::new();
    if matches!(join_type, JoinType::FullOuter)
        && matches!(query.left.as_ref(), QueryExpr::Table(_))
        && matches!(query.right.as_ref(), QueryExpr::Table(_))
    {
        let right_prefix = right_table_alias.or(right_table_name);
        for (side, records, key, table, alias) in [
            (
                0,
                &mut left_records,
                &left_join_field,
                left_table_name,
                left_table_alias,
            ),
            (
                1,
                &mut right_records,
                &right_join_field,
                right_table_name,
                right_table_alias,
            ),
        ] {
            for record in records.extract_if(.., |record| {
                resolve_runtime_field(record, key, table, alias).is_none_or(|value| value.is_null())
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
    // The keys of the other strategies differ between types, where `7` has to
    // find `7.0`. The nested loop makes its own keys for them.
    let join_strategy = if !matches!(join_strategy, CanonicalJoinStrategy::GraphLookupJoin)
        && typed_join_target(
            (
                &left_records,
                &left_join_field,
                left_table_name,
                left_table_alias,
            ),
            (
                &right_records,
                &right_join_field,
                right_table_name,
                right_table_alias,
            ),
        )?
        .is_some()
    {
        CanonicalJoinStrategy::NestedLoop
    // Auto-upgrade to hash join for large datasets
    } else if matches!(join_strategy, CanonicalJoinStrategy::NestedLoop)
        && left_records.len() * right_records.len() > 10_000
    {
        CanonicalJoinStrategy::HashJoin
    } else {
        join_strategy
    };

    if let Some(start) = phase_start {
        tracing::trace!(target: "reddb::runtime::join", ?join_strategy,
            left = left_records.len(), right = right_records.len(),
            input_us = start.elapsed().as_micros(), "join inputs ready");
    }
    match join_strategy {
        CanonicalJoinStrategy::IndexedNestedLoop => execute_runtime_indexed_join(
            left_query,
            &left_records,
            left_table_name,
            left_table_alias,
            &left_join_field,
            &right_records,
            right_table_name,
            right_table_alias,
            &right_join_field,
            join_type,
            output,
        ),
        CanonicalJoinStrategy::HashJoin => execute_runtime_hash_join(
            left_query,
            &left_records,
            left_table_name,
            left_table_alias,
            &left_join_field,
            &right_records,
            right_table_name,
            right_table_alias,
            &right_join_field,
            join_type,
            output,
        ),
        CanonicalJoinStrategy::NestedLoop => execute_runtime_full_scan_join(
            left_query,
            &left_records,
            left_table_name,
            left_table_alias,
            &left_join_field,
            &right_records,
            right_table_name,
            right_table_alias,
            &right_join_field,
            join_type,
            output,
        ),
        CanonicalJoinStrategy::GraphLookupJoin => execute_runtime_graph_lookup_join(
            left_query,
            &left_records,
            left_table_name,
            left_table_alias,
            &left_join_field,
            &right_records,
            right_table_name,
            right_table_alias,
            &right_join_field,
            join_type,
            output,
        ),
    }?;
    push_all(output, unmatched)
}

pub(crate) fn execute_runtime_canonical_join_child(
    runtime: &RedDBRuntime,
    node: &crate::storage::query::planner::CanonicalLogicalNode,
    query: &JoinQuery,
) -> RedDBResult<Vec<UnifiedRecord>> {
    execute_runtime_canonical_join_node(runtime, canonical_join_child(node)?, query)
}

fn canonical_join_child(
    node: &crate::storage::query::planner::CanonicalLogicalNode,
) -> RedDBResult<&crate::storage::query::planner::CanonicalLogicalNode> {
    node.children.first().ok_or_else(|| {
        RedDBError::Query(format!(
            "canonical join operator {} is missing its child plan",
            node.operator
        ))
    })
}

pub(crate) fn runtime_join_table_context(
    query: &JoinQuery,
) -> (Option<&str>, Option<&str>, Option<&str>, Option<&str>) {
    let (left_table_name, left_table_alias) = match query.left.as_ref() {
        QueryExpr::Table(table) => (
            Some(table.table.as_str()),
            Some(table.alias.as_deref().unwrap_or(table.table.as_str())),
        ),
        QueryExpr::Vector(vector) => (Some("vector"), vector.alias.as_deref().or(Some("vector"))),
        _ => (None, None),
    };
    let (right_table_name, right_table_alias) = match query.right.as_ref() {
        QueryExpr::Table(table) => (
            Some(table.table.as_str()),
            Some(table.alias.as_deref().unwrap_or(table.table.as_str())),
        ),
        QueryExpr::Graph(graph) => (Some("graph"), graph.alias.as_deref().or(Some("graph"))),
        QueryExpr::Path(path) => (Some("path"), path.alias.as_deref().or(Some("path"))),
        QueryExpr::Vector(vector) => (Some("vector"), vector.alias.as_deref().or(Some("vector"))),
        QueryExpr::Hybrid(hybrid) => (Some("hybrid"), hybrid.alias.as_deref().or(Some("hybrid"))),
        QueryExpr::Join(_) => (Some("join"), Some("join")),
        QueryExpr::Insert(_)
        | QueryExpr::Update(_)
        | QueryExpr::Delete(_)
        | QueryExpr::CreateTable(_)
        | QueryExpr::CreateCollection(_)
        | QueryExpr::CreateVector(_)
        | QueryExpr::DropTable(_)
        | QueryExpr::DropGraph(_)
        | QueryExpr::DropVector(_)
        | QueryExpr::DropDocument(_)
        | QueryExpr::DropKv(_)
        | QueryExpr::DropCollection(_)
        | QueryExpr::Truncate(_)
        | QueryExpr::AlterTable(_)
        | QueryExpr::CreateVcsRef(_)
        | QueryExpr::DropVcsRef(_)
        | QueryExpr::GraphCommand(_)
        | QueryExpr::SearchCommand(_)
        | QueryExpr::CreateIndex(_)
        | QueryExpr::DropIndex(_)
        | QueryExpr::ProbabilisticCommand(_)
        | QueryExpr::Ask(_)
        | QueryExpr::SetConfig { .. }
        | QueryExpr::ShowConfig { .. }
        | QueryExpr::SetSecret { .. }
        | QueryExpr::DeleteSecret { .. }
        | QueryExpr::SetKv { .. }
        | QueryExpr::DeleteKv { .. }
        | QueryExpr::ShowSecrets { .. }
        | QueryExpr::SetTenant(_)
        | QueryExpr::ShowTenant
        | QueryExpr::CreateTimeSeries(_)
        | QueryExpr::CreateMetric(_)
        | QueryExpr::AlterMetric(_)
        | QueryExpr::CreateSlo(_)
        | QueryExpr::DropTimeSeries(_)
        | QueryExpr::CreateQueue(_)
        | QueryExpr::AlterQueue(_)
        | QueryExpr::DropQueue(_)
        | QueryExpr::QueueSelect(_)
        | QueryExpr::QueueCommand(_)
        | QueryExpr::CreateStream(_)
        | QueryExpr::AlterStream(_)
        | QueryExpr::DropStream(_)
        | QueryExpr::StreamCommand(_)
        | QueryExpr::KvCommand(_)
        | QueryExpr::ConfigCommand(_)
        | QueryExpr::CreateTree(_)
        | QueryExpr::DropTree(_)
        | QueryExpr::TreeCommand(_)
        | QueryExpr::ExplainAlter(_)
        | QueryExpr::TransactionControl(_)
        | QueryExpr::MaintenanceCommand(_)
        | QueryExpr::CreateSchema(_)
        | QueryExpr::DropSchema(_)
        | QueryExpr::CreateSequence(_)
        | QueryExpr::DropSequence(_)
        | QueryExpr::CopyFrom(_)
        | QueryExpr::CreateView(_)
        | QueryExpr::DropView(_)
        | QueryExpr::RefreshMaterializedView(_)
        | QueryExpr::CreatePolicy(_)
        | QueryExpr::DropPolicy(_)
        | QueryExpr::CreateServer(_)
        | QueryExpr::DropServer(_)
        | QueryExpr::CreateForeignTable(_)
        | QueryExpr::DropForeignTable(_)
        | QueryExpr::Grant(_)
        | QueryExpr::Revoke(_)
        | QueryExpr::AlterUser(_)
        | QueryExpr::CreateUser(_)
        | QueryExpr::CreateIamPolicy { .. }
        | QueryExpr::DropIamPolicy { .. }
        | QueryExpr::AttachPolicy { .. }
        | QueryExpr::DetachPolicy { .. }
        | QueryExpr::ShowPolicies { .. }
        | QueryExpr::ShowEffectivePermissions { .. }
        | QueryExpr::RankOf(_)
        | QueryExpr::ApproxRankOf(_)
        | QueryExpr::RankRange(_)
        | QueryExpr::SimulatePolicy { .. }
        | QueryExpr::LintPolicy { .. }
        | QueryExpr::MigratePolicyMode { .. }
        | QueryExpr::CreateMigration(_)
        | QueryExpr::ApplyMigration(_)
        | QueryExpr::RollbackMigration(_)
        | QueryExpr::ExplainMigration(_)
        | QueryExpr::EventsBackfill(_)
        | QueryExpr::EventsBackfillStatus { .. } => (None, None),
        _ => (None, None),
    };

    (
        left_table_name,
        left_table_alias,
        right_table_name,
        right_table_alias,
    )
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
                runtime_table_context_matches(table.as_str(), left_table_name, left_table_alias);
            let matches_right =
                runtime_table_context_matches(table.as_str(), right_table_name, right_table_alias);
            // Numeric aggregates carry source presence through null extension,
            // so a qualified WHERE field cannot fall through to the other side.
            let left_present = record.contains_column(JOIN_LEFT_AGGREGATE_INPUTS);
            let right_present = record.contains_column(JOIN_RIGHT_AGGREGATE_INPUTS);
            if (matches_left && right_present && !left_present)
                || (matches_right && left_present && !right_present)
            {
                return None;
            }
            if let Some(value) = record.get(format!("{table}.{column}").as_str()) {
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
                if left_table_name.is_none() && left_table_alias.is_none() {
                    if let Some(value) = record.get(column.as_str()) {
                        return Some(value.clone());
                    }
                }
                return None;
            }

            record
                .get(column.as_str())
                .cloned()
                .or_else(|| resolve_runtime_document_path(record, column))
        }
        _ => resolve_runtime_field(record, field, None, None),
    }
}

pub(crate) fn project_runtime_join_record(
    source: &UnifiedRecord,
    projections: &[Projection],
    left_table_name: Option<&str>,
    left_table_alias: Option<&str>,
    right_table_name: Option<&str>,
    right_table_alias: Option<&str>,
) -> UnifiedRecord {
    project_runtime_join_record_with_db(
        None,
        source,
        projections,
        left_table_name,
        left_table_alias,
        right_table_name,
        right_table_alias,
    )
    .unwrap_or_else(|_| UnifiedRecord::new())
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
                let cloned = value.clone();
                record.set_arc(std::sync::Arc::from(key), cloned);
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
            // A constant can look like a path: `'x.email'` is not `email`.
            Projection::Column(column) | Projection::Alias(column, _)
                if column.starts_with("LIT:") =>
            {
                reddb_rql::projection_literal::decode_projection_literal(column)
            }
            Projection::Column(column) | Projection::Alias(column, _) => source
                .get(column.as_str())
                .cloned()
                .or_else(|| resolve_runtime_document_path(source, column)),
            Projection::Field(field, _) => resolve_runtime_join_field(
                source,
                field,
                left_table_name,
                left_table_alias,
                right_table_name,
                right_table_alias,
            ),
            Projection::Expression(filter, _) => {
                Some(Value::Boolean(evaluate_runtime_join_filter_with_db(
                    db,
                    source,
                    filter,
                    left_table_name,
                    left_table_alias,
                    right_table_name,
                    right_table_alias,
                )))
            }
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
            Projection::All => None,
            Projection::Window { .. } => None,
        };

        let value = value.unwrap_or(Value::Null);
        let value = if sensitive {
            super::super::execution_context::secret_query_output(value)?
        } else {
            value
        };
        record.set_arc(std::sync::Arc::from(label), value);
    }

    Ok(record)
}

/// Fused direct-scan L1/L2 cache-resident radix-partitioned integer hash join
/// for plain `Table INNER/LEFT JOIN Table ON l.col = r.col` queries.
///
/// Bypasses intermediate full-row `UnifiedRecord` materialization (50k × 14 cols),
/// full-row join merging (25k × 27 cols), and per-row HashMap re-projection by
/// scanning both resident `SegmentManager`s directly for ONLY the join key and
/// projected columns, partitioning into 128 L1-hot (~4–16 KiB) buckets, and
/// probing + materializing columnar `UnifiedRecord::with_schema` outputs in
/// parallel across CPU cores.
fn try_execute_direct_table_radix_join(
    runtime: &RedDBRuntime,
    query: &JoinQuery,
) -> RedDBResult<Option<Vec<UnifiedRecord>>> {
    // Even a single radix partition worker spawns an OS thread.
    if cfg!(target_family = "wasm")
        || query.lateral
        || !query.using_columns.is_empty()
        || !matches!(query.join_type, JoinType::Inner | JoinType::LeftOuter)
        || query.filter.is_some()
        || effective_join_filter(query).is_some()
        || !query.group_by.is_empty()
        || query.having.is_some()
        || !query.order_by.is_empty()
        || query.limit.is_some()
        || query.offset.is_some()
        || crate::runtime::function_budget::stored_function_active()
        || crate::runtime::masking::any_active_masking()
    {
        return Ok(None);
    }

    let (QueryExpr::Table(left_tq), QueryExpr::Table(right_tq)) =
        (query.left.as_ref(), query.right.as_ref())
    else {
        return Ok(None);
    };

    let is_plain_table = |t: &TableQuery| -> bool {
        matches!(t.source, None | Some(reddb_rql::ast::TableSource::Name(_)))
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
            && t.expand.is_none()
            && t.as_of.is_none()
            && t.sessionize.is_none()
            && !t.distinct
            && t.distinct_on.is_empty()
            && t.grouping_sets.is_empty()
    };
    if !is_plain_table(left_tq) || !is_plain_table(right_tq) {
        return Ok(None);
    }

    let db_guard = runtime.inner.db.snapshot();
    let db = db_guard.as_ref();
    {
        let rls = runtime.inner.rls_enabled_tables.read();
        if rls.contains(&left_tq.table) || rls.contains(&right_tq.table) {
            return Ok(None);
        }
    }
    if runtime.vcs_is_versioned(&left_tq.table)?
        || runtime.vcs_is_versioned(&right_tq.table)?
        || db.collection_has_timed_visibility(&left_tq.table)
        || db.collection_has_timed_visibility(&right_tq.table)
    {
        return Ok(None);
    }

    let Some(left_contract) = db.collection_contract_arc(&left_tq.table) else {
        return Ok(None);
    };
    let Some(right_contract) = db.collection_contract_arc(&right_tq.table) else {
        return Ok(None);
    };
    let contract_clean = |c: &crate::physical::CollectionContract| -> bool {
        c.declared_model == crate::catalog::CollectionModel::TABLE
            && !c.declared_columns.is_empty()
            && !c
                .declared_columns
                .iter()
                .any(|col| col.data_type.eq_ignore_ascii_case("secret"))
    };
    if !contract_clean(&left_contract) || !contract_clean(&right_contract) {
        return Ok(None);
    }

    let store = db.store();
    let Some(left_mgr) = store.get_collection(&left_tq.table) else {
        return Ok(None);
    };
    let Some(right_mgr) = store.get_collection(&right_tq.table) else {
        return Ok(None);
    };
    if left_mgr.has_backing() || right_mgr.has_backing() {
        return Ok(None);
    }
    let (Some(left_schema), Some(right_schema)) =
        (left_mgr.column_schema(), right_mgr.column_schema())
    else {
        return Ok(None);
    };

    let left_name = left_tq.table.as_str();
    let left_alias = left_tq.alias.as_deref();
    let right_name = right_tq.table.as_str();
    let right_alias = right_tq.alias.as_deref();

    let matches_side = |qualifier: &str, name: &str, alias: Option<&str>| -> bool {
        !qualifier.is_empty() && (qualifier == name || alias == Some(qualifier))
    };

    let resolve_side_col = |field: &FieldRef| -> Option<(bool, usize)> {
        let FieldRef::TableColumn { table, column } = field else {
            return None;
        };
        if column.contains('.') {
            return None;
        }
        let in_left = left_schema.iter().position(|c| c == column);
        let in_right = right_schema.iter().position(|c| c == column);
        if !table.is_empty() {
            let is_l = matches_side(table, left_name, left_alias);
            let is_r = matches_side(table, right_name, right_alias);
            if is_l && !is_r {
                return in_left.map(|idx| (false, idx));
            }
            if is_r && !is_l {
                return in_right.map(|idx| (true, idx));
            }
            return None;
        }
        match (in_left, in_right) {
            (Some(l), None) => Some((false, l)),
            // The first table has it too, but no value in these rows.
            (None, Some(r))
                if !left_contract
                    .declared_columns
                    .iter()
                    .any(|c| c.name == *column) =>
            {
                Some((true, r))
            }
            _ => None,
        }
    };

    let Some((lk_side, lk_idx)) = resolve_side_col(&query.on.left_field) else {
        return Ok(None);
    };
    let Some((rk_side, rk_idx)) = resolve_side_col(&query.on.right_field) else {
        return Ok(None);
    };
    let (left_key_idx, right_key_idx) = match (lk_side, rk_side) {
        (false, true) => (lk_idx, rk_idx),
        (true, false) => (rk_idx, lk_idx),
        _ => return Ok(None),
    };

    let projections = effective_join_projections(query);
    if projections.is_empty() || projections.iter().any(|p| matches!(p, Projection::All)) {
        return Ok(None);
    }

    #[derive(Clone, Copy)]
    enum OutSrc {
        Left(usize),
        Right(usize),
    }

    let mut left_needed: Vec<usize> = Vec::new();
    let mut right_needed: Vec<usize> = Vec::new();
    let mut out_sources: Vec<OutSrc> = Vec::with_capacity(projections.len());
    let mut out_labels: Vec<std::sync::Arc<str>> = Vec::with_capacity(projections.len());

    for proj in &projections {
        let label = projection_name(proj);
        let Some((is_right, col_idx)) = (match proj {
            Projection::Field(field, _) => resolve_side_col(field),
            Projection::Column(col) | Projection::Alias(col, _)
                if !col.contains('.') && !col.starts_with("LIT:") =>
            {
                let field = FieldRef::TableColumn {
                    table: String::new(),
                    column: col.clone(),
                };
                resolve_side_col(&field)
            }
            _ => None,
        }) else {
            return Ok(None);
        };
        let src = if is_right {
            let pos = match right_needed.iter().position(|&c| c == col_idx) {
                Some(p) => p,
                None => {
                    let p = right_needed.len();
                    right_needed.push(col_idx);
                    p
                }
            };
            OutSrc::Right(pos)
        } else {
            let pos = match left_needed.iter().position(|&c| c == col_idx) {
                Some(p) => p,
                None => {
                    let p = left_needed.len();
                    left_needed.push(col_idx);
                    p
                }
            };
            OutSrc::Left(pos)
        };
        if let Some(existing) = out_labels.iter().position(|n| n.as_ref() == label.as_str()) {
            out_sources[existing] = src;
        } else {
            out_labels.push(std::sync::Arc::from(label.as_str()));
            out_sources.push(src);
        }
    }

    let cancel = crate::runtime::query_budget::QueryCancellationHandle::capture();
    cancel.check()?;
    let snapshot = crate::runtime::impl_core::capture_current_snapshot();
    let hasher = crate::runtime::fast_hash::SeededFastBuildHasher::new();

    const RADIX_BITS: u32 = 7;
    const PARTITIONS: usize = 1 << RADIX_BITS;
    const CHAIN_END: u32 = u32::MAX;

    let right_count_est = right_mgr.count();
    let left_count_est = left_mgr.count();
    if right_count_est >= u32::MAX as usize || left_count_est >= u32::MAX as usize {
        return Ok(None);
    }

    let right_stride = right_needed.len();
    let mut right_vals: Vec<Value> = Vec::with_capacity(right_count_est * right_stride);
    let r_part_cap = (right_count_est / PARTITIONS).max(16);
    let mut right_parts: Vec<Vec<(i64, u32)>> = (0..PARTITIONS)
        .map(|_| Vec::with_capacity(r_part_cap))
        .collect();
    let mut right_row_count = 0u32;
    let mut bail = false;
    let mut cancel_err: Option<RedDBError> = None;
    let r_schema_len = right_schema.len();

    right_mgr.scan_for_each(snapshot.as_ref(), |entity| {
        if cancel.is_active() && (right_row_count & 255) == 0 {
            if let Err(err) = cancel.check() {
                cancel_err = Some(err);
                return false;
            }
        }
        let Some(row) = entity.data.as_row() else {
            bail = true;
            return false;
        };
        if row.named.is_some()
            || row.columns.len() != r_schema_len
            || !row
                .schema
                .as_ref()
                .is_some_and(|s| std::sync::Arc::ptr_eq(s, &right_schema))
        {
            bail = true;
            return false;
        }
        let key = match &row.columns[right_key_idx] {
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
        for &col in &right_needed {
            let v = &row.columns[col];
            if matches!(v, Value::Secret(_)) {
                bail = true;
                return false;
            }
            right_vals.push(v.clone());
        }
        let p = (hasher.hash_i64(key) >> (64 - RADIX_BITS)) as usize;
        right_parts[p].push((key, right_row_count));
        right_row_count += 1;
        true
    });
    if let Some(err) = cancel_err {
        return Err(err);
    }
    if bail {
        return Ok(None);
    }

    let left_stride = left_needed.len();
    let mut left_vals: Vec<Value> = Vec::with_capacity(left_count_est * left_stride);
    let l_part_cap = (left_count_est / PARTITIONS).max(16);
    let mut left_parts: Vec<Vec<(i64, u32)>> = (0..PARTITIONS)
        .map(|_| Vec::with_capacity(l_part_cap))
        .collect();
    let mut left_row_count = 0u32;
    let l_schema_len = left_schema.len();

    left_mgr.scan_for_each(snapshot.as_ref(), |entity| {
        if cancel.is_active() && (left_row_count & 255) == 0 {
            if let Err(err) = cancel.check() {
                cancel_err = Some(err);
                return false;
            }
        }
        let Some(row) = entity.data.as_row() else {
            bail = true;
            return false;
        };
        if row.named.is_some()
            || row.columns.len() != l_schema_len
            || !row
                .schema
                .as_ref()
                .is_some_and(|s| std::sync::Arc::ptr_eq(s, &left_schema))
        {
            bail = true;
            return false;
        }
        let key = match &row.columns[left_key_idx] {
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
        for &col in &left_needed {
            let v = &row.columns[col];
            if matches!(v, Value::Secret(_)) {
                bail = true;
                return false;
            }
            left_vals.push(v.clone());
        }
        let p = (hasher.hash_i64(key) >> (64 - RADIX_BITS)) as usize;
        left_parts[p].push((key, left_row_count));
        left_row_count += 1;
        true
    });
    if let Some(err) = cancel_err {
        return Err(err);
    }
    if bail {
        return Ok(None);
    }

    let out_schema = std::sync::Arc::new(out_labels);
    let out_len = out_sources.len();
    let is_left_outer = matches!(query.join_type, JoinType::LeftOuter);

    let workers = if left_row_count >= 4_096 {
        std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(1)
            .clamp(1, 8)
    } else {
        1
    };
    let chunk_size = PARTITIONS.div_ceil(workers);
    let left_vals_ref = left_vals.as_slice();
    let right_vals_ref = right_vals.as_slice();
    let out_sources_ref = out_sources.as_slice();
    let out_schema_ref = &out_schema;
    let cancelled_flag = std::sync::atomic::AtomicBool::new(false);
    let row_limit = crate::runtime::materialization_limit::max_materialized_rows(db)?;
    let emitted = std::sync::atomic::AtomicUsize::new(0);
    let emitted_ref = &emitted;
    let cancel_ref = &cancel;
    let cancelled_ref = &cancelled_flag;

    let mut worker_batches: Vec<Vec<UnifiedRecord>> = Vec::with_capacity(workers);
    let mut total_emitted = 0usize;

    std::thread::scope(|scope| {
        let mut handles = Vec::with_capacity(workers);
        for (l_chunk, r_chunk) in left_parts
            .chunks(chunk_size)
            .zip(right_parts.chunks(chunk_size))
        {
            let handle = scope.spawn(move || {
                let mut heads: crate::runtime::fast_hash::FastHashMap<i64, u32> =
                    crate::runtime::fast_hash::FastHashMap::with_capacity_and_hasher(
                        r_part_cap * 2,
                        hasher,
                    );
                let mut next: Vec<u32> = Vec::with_capacity(r_part_cap * 2);
                let est: usize = l_chunk.iter().map(Vec::len).sum();
                let mut out = Vec::with_capacity(est);
                // Every 256 rows: stop when all workers together are over the row
                // limit, or when the query is cancelled or out of time.
                let must_stop = |rows: usize| {
                    if !rows.is_multiple_of(256) {
                        return false;
                    }
                    if cancel_ref.is_active() && cancel_ref.check().is_err() {
                        cancelled_ref.store(true, std::sync::atomic::Ordering::Release);
                    }
                    cancelled_ref.load(std::sync::atomic::Ordering::Acquire)
                        || emitted_ref.fetch_add(256, std::sync::atomic::Ordering::Relaxed) + 256
                            > row_limit
                };

                for (l_part, r_part) in l_chunk.iter().zip(r_chunk.iter()) {
                    if cancel_ref.is_active()
                        && (cancelled_ref.load(std::sync::atomic::Ordering::Acquire)
                            || cancel_ref.check().is_err())
                    {
                        cancelled_ref.store(true, std::sync::atomic::Ordering::Release);
                        return out;
                    }
                    if l_part.is_empty() {
                        continue;
                    }
                    if r_part.is_empty() {
                        if is_left_outer {
                            for &(_, l_idx) in l_part {
                                let l_base = l_idx as usize * left_stride;
                                let mut row_vals = Vec::with_capacity(out_len);
                                for src in out_sources_ref {
                                    row_vals.push(match *src {
                                        OutSrc::Left(off) => left_vals_ref[l_base + off].clone(),
                                        OutSrc::Right(_) => Value::Null,
                                    });
                                }
                                out.push(UnifiedRecord::with_schema(
                                    std::sync::Arc::clone(out_schema_ref),
                                    row_vals,
                                ));
                            }
                        }
                        continue;
                    }

                    heads.clear();
                    next.clear();
                    next.resize(r_part.len(), CHAIN_END);
                    for (pos, &(k, _)) in r_part.iter().enumerate().rev() {
                        let pos_u32 = pos as u32;
                        if let Some(head) = heads.get_mut(&k) {
                            next[pos] = *head;
                            *head = pos_u32;
                        } else {
                            heads.insert(k, pos_u32);
                        }
                    }

                    for &(k, l_idx) in l_part {
                        let l_base = l_idx as usize * left_stride;
                        if let Some(&head) = heads.get(&k) {
                            let mut cur = head;
                            while cur != CHAIN_END {
                                let pos = cur as usize;
                                let r_base = r_part[pos].1 as usize * right_stride;
                                let mut row_vals = Vec::with_capacity(out_len);
                                for src in out_sources_ref {
                                    row_vals.push(match *src {
                                        OutSrc::Left(off) => left_vals_ref[l_base + off].clone(),
                                        OutSrc::Right(off) => right_vals_ref[r_base + off].clone(),
                                    });
                                }
                                out.push(UnifiedRecord::with_schema(
                                    std::sync::Arc::clone(out_schema_ref),
                                    row_vals,
                                ));
                                if must_stop(out.len()) {
                                    return out;
                                }
                                cur = next[pos];
                            }
                        } else if is_left_outer {
                            let mut row_vals = Vec::with_capacity(out_len);
                            for src in out_sources_ref {
                                row_vals.push(match *src {
                                    OutSrc::Left(off) => left_vals_ref[l_base + off].clone(),
                                    OutSrc::Right(_) => Value::Null,
                                });
                            }
                            out.push(UnifiedRecord::with_schema(
                                std::sync::Arc::clone(out_schema_ref),
                                row_vals,
                            ));
                        }
                    }
                }
                out
            });
            handles.push(handle);
        }
        for handle in handles {
            if let Ok(batch) = handle.join() {
                total_emitted += batch.len();
                worker_batches.push(batch);
            }
        }
    });
    if cancelled_flag.load(std::sync::atomic::Ordering::Acquire) {
        cancel.check()?;
    }

    crate::runtime::materialization_limit::check("join", total_emitted, row_limit)?;
    let mut records = Vec::with_capacity(total_emitted);
    for mut batch in worker_batches {
        records.append(&mut batch);
    }
    Ok(Some(records))
}

/// Fused direct-scan integer hash-join + pushed single-side filter + streaming
/// hash aggregation for `INNER JOIN` queries with `GROUP BY` and/or aggregates
/// (`COUNT(*)`, `COUNT(col)`, `SUM(col)`, `AVG(col)`, `MIN(col)`, `MAX(col)`).
///
/// Eliminates full-row `UnifiedRecord` materialization, `attach_join_aggregate_columns`,
/// intermediate joined-row HashMaps, and post-join filter scans by pushing
/// single-side filters directly into the resident `SegmentManager` scans and
/// updating per-group aggregate accumulators inline on every hash match.
fn try_execute_direct_table_join_aggregate(
    runtime: &RedDBRuntime,
    query: &JoinQuery,
) -> RedDBResult<Option<Vec<UnifiedRecord>>> {
    if query.lateral
        || !query.using_columns.is_empty()
        || !matches!(query.join_type, JoinType::Inner)
        || query.having.is_some()
        || crate::runtime::function_budget::stored_function_active()
        || crate::runtime::masking::any_active_masking()
    {
        return Ok(None);
    }

    let projections = effective_join_projections(query);
    if projections.is_empty()
        || projections.iter().any(|p| matches!(p, Projection::All))
        || (query.group_by.is_empty() && !has_aggregate_projections(&projections))
    {
        return Ok(None);
    }

    let (QueryExpr::Table(left_tq), QueryExpr::Table(right_tq)) =
        (query.left.as_ref(), query.right.as_ref())
    else {
        return Ok(None);
    };

    let is_plain_table = |t: &TableQuery| -> bool {
        matches!(t.source, None | Some(reddb_rql::ast::TableSource::Name(_)))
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
            && t.expand.is_none()
            && t.as_of.is_none()
            && t.sessionize.is_none()
            && !t.distinct
            && t.distinct_on.is_empty()
            && t.grouping_sets.is_empty()
    };
    if !is_plain_table(left_tq) || !is_plain_table(right_tq) {
        return Ok(None);
    }

    let db_guard = runtime.inner.db.snapshot();
    let db = db_guard.as_ref();
    {
        let rls = runtime.inner.rls_enabled_tables.read();
        if rls.contains(&left_tq.table) || rls.contains(&right_tq.table) {
            return Ok(None);
        }
    }
    if runtime.vcs_is_versioned(&left_tq.table)?
        || runtime.vcs_is_versioned(&right_tq.table)?
        || db.collection_has_timed_visibility(&left_tq.table)
        || db.collection_has_timed_visibility(&right_tq.table)
    {
        return Ok(None);
    }

    let Some(left_contract) = db.collection_contract_arc(&left_tq.table) else {
        return Ok(None);
    };
    let Some(right_contract) = db.collection_contract_arc(&right_tq.table) else {
        return Ok(None);
    };
    let contract_clean = |c: &crate::physical::CollectionContract| -> bool {
        c.declared_model == crate::catalog::CollectionModel::TABLE
            && !c.declared_columns.is_empty()
            && !c
                .declared_columns
                .iter()
                .any(|col| col.data_type.eq_ignore_ascii_case("secret"))
    };
    if !contract_clean(&left_contract) || !contract_clean(&right_contract) {
        return Ok(None);
    }

    let store = db.store();
    let Some(left_mgr) = store.get_collection(&left_tq.table) else {
        return Ok(None);
    };
    let Some(right_mgr) = store.get_collection(&right_tq.table) else {
        return Ok(None);
    };
    if left_mgr.has_backing() || right_mgr.has_backing() {
        return Ok(None);
    }
    let (Some(left_schema), Some(right_schema)) =
        (left_mgr.column_schema(), right_mgr.column_schema())
    else {
        return Ok(None);
    };
    if right_mgr.count() >= u32::MAX as usize {
        return Ok(None);
    }

    let left_name = left_tq.table.as_str();
    let left_alias = left_tq.alias.as_deref();
    let right_name = right_tq.table.as_str();
    let right_alias = right_tq.alias.as_deref();

    let matches_side = |qualifier: &str, name: &str, alias: Option<&str>| -> bool {
        !qualifier.is_empty() && (qualifier == name || alias == Some(qualifier))
    };

    let resolve_side_col = |field: &FieldRef| -> Option<(bool, usize)> {
        let FieldRef::TableColumn { table, column } = field else {
            return None;
        };
        if column.contains('.') || column.starts_with('_') {
            return None;
        }
        let in_left = left_schema.iter().position(|c| c == column);
        let in_right = right_schema.iter().position(|c| c == column);
        if !table.is_empty() {
            let is_l = matches_side(table, left_name, left_alias);
            let is_r = matches_side(table, right_name, right_alias);
            if is_l && !is_r {
                return in_left.map(|idx| (false, idx));
            }
            if is_r && !is_l {
                return in_right.map(|idx| (true, idx));
            }
            return None;
        }
        match (in_left, in_right) {
            (Some(l), None) => Some((false, l)),
            // The first table has it too, but no value in these rows.
            (None, Some(r))
                if !left_contract
                    .declared_columns
                    .iter()
                    .any(|c| c.name == *column) =>
            {
                Some((true, r))
            }
            _ => None,
        }
    };

    let Some((lk_side, lk_idx)) = resolve_side_col(&query.on.left_field) else {
        return Ok(None);
    };
    let Some((rk_side, rk_idx)) = resolve_side_col(&query.on.right_field) else {
        return Ok(None);
    };
    let (left_key_idx, right_key_idx) = match (lk_side, rk_side) {
        (false, true) => (lk_idx, rk_idx),
        (true, false) => (rk_idx, lk_idx),
        _ => return Ok(None),
    };

    // Push simple conjunctive single-column filters directly to left or right scans.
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
        resolve: &impl Fn(&FieldRef) -> Option<(bool, usize)>,
        left_preds: &mut Vec<DirectPred>,
        right_preds: &mut Vec<DirectPred>,
    ) -> bool {
        if reddb_rql::sql_lowering::boolean_column_test(filter).is_some() {
            return false;
        }
        match filter {
            Filter::And(l, r) => {
                collect_direct_preds(l, resolve, left_preds, right_preds)
                    && collect_direct_preds(r, resolve, left_preds, right_preds)
            }
            Filter::Compare { field, op, value } => {
                let Some((is_right, col_idx)) = resolve(field) else {
                    return false;
                };
                if matches!(value, Value::Secret(_)) {
                    return false;
                }
                let pred = DirectPred::Compare {
                    col_idx,
                    op: *op,
                    value: value.clone(),
                };
                if is_right {
                    right_preds.push(pred);
                } else {
                    left_preds.push(pred);
                }
                true
            }
            Filter::Between { field, low, high } => {
                let Some((is_right, col_idx)) = resolve(field) else {
                    return false;
                };
                if matches!(low, Value::Secret(_)) || matches!(high, Value::Secret(_)) {
                    return false;
                }
                let pred = DirectPred::Between {
                    col_idx,
                    low: low.clone(),
                    high: high.clone(),
                };
                if is_right {
                    right_preds.push(pred);
                } else {
                    left_preds.push(pred);
                }
                true
            }
            Filter::IsNull(field) => {
                let Some((is_right, col_idx)) = resolve(field) else {
                    return false;
                };
                if is_right {
                    right_preds.push(DirectPred::IsNull(col_idx));
                } else {
                    left_preds.push(DirectPred::IsNull(col_idx));
                }
                true
            }
            Filter::IsNotNull(field) => {
                let Some((is_right, col_idx)) = resolve(field) else {
                    return false;
                };
                if is_right {
                    right_preds.push(DirectPred::IsNotNull(col_idx));
                } else {
                    left_preds.push(DirectPred::IsNotNull(col_idx));
                }
                true
            }
            _ => false,
        }
    }

    let mut left_preds = Vec::new();
    let mut right_preds = Vec::new();
    if let Some(filter) = bind_join_filter(db, query)?.as_ref() {
        if !collect_direct_preds(filter, &resolve_side_col, &mut left_preds, &mut right_preds) {
            return Ok(None);
        }
    }

    // Resolve GROUP BY columns.
    let mut group_cols: Vec<(bool, usize)> = Vec::with_capacity(query.group_by.len());
    for field in &query.group_by {
        let Some(side_col) = resolve_side_col(field) else {
            return Ok(None);
        };
        group_cols.push(side_col);
    }

    // Track only the right-side columns actually referenced by GROUP BY or aggregates.
    let mut right_needed: Vec<usize> = Vec::new();
    let mut intern_right = |col_idx: usize| -> usize {
        if let Some(pos) = right_needed.iter().position(|&c| c == col_idx) {
            pos
        } else {
            let pos = right_needed.len();
            right_needed.push(col_idx);
            pos
        }
    };

    #[derive(Clone, Copy)]
    enum ValSrc {
        Left(usize),
        Right(usize),
    }

    let mut group_srcs: Vec<ValSrc> = Vec::with_capacity(group_cols.len());
    for &(is_right, col_idx) in &group_cols {
        group_srcs.push(if is_right {
            ValSrc::Right(intern_right(col_idx))
        } else {
            ValSrc::Left(col_idx)
        });
    }

    // Verify return_items don't carry expressions/FILTER clauses that alter simple arg semantics.
    let mut select_items = query
        .return_items
        .iter()
        .filter(|item| select_item_to_projection(item).is_some());

    #[derive(Clone, Copy)]
    enum FastAggKind {
        CountStar,
        CountCol(ValSrc),
        Sum(ValSrc),
        Avg(ValSrc),
        Min(ValSrc),
        Max(ValSrc),
    }

    enum FastProj {
        GroupKey(usize),
        Agg(usize),
    }

    let mut agg_specs: Vec<FastAggKind> = Vec::new();
    let mut out_projs: Vec<FastProj> = Vec::with_capacity(projections.len());
    let mut out_labels: Vec<std::sync::Arc<str>> = Vec::with_capacity(projections.len());

    let resolve_proj_col = |proj: &Projection| -> Option<(bool, usize)> {
        match proj {
            Projection::Field(field, _) => resolve_side_col(field),
            Projection::Column(col) | Projection::Alias(col, _)
                if !col.contains('.') && !col.starts_with("LIT:") && col != "*" =>
            {
                let field = FieldRef::TableColumn {
                    table: String::new(),
                    column: col.clone(),
                };
                resolve_side_col(&field)
            }
            _ => None,
        }
    };

    for proj in &projections {
        let item = select_items.next();
        let label = projection_name(proj);
        match proj {
            Projection::Field(_, _) | Projection::Column(_) | Projection::Alias(_, _) => {
                let Some(side_col) = resolve_proj_col(proj) else {
                    return Ok(None);
                };
                let Some(group_idx) = group_cols.iter().position(|&g| g == side_col) else {
                    return Ok(None);
                };
                out_projs.push(FastProj::GroupKey(group_idx));
                out_labels.push(std::sync::Arc::from(label.as_str()));
            }
            Projection::Function(name, args) => {
                if aggregate_filter_projection(args).is_some() {
                    return Ok(None);
                }
                let func = base_function_name(name);
                // Guard against complex expressions in return_items (e.g. SUM(a + b)).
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
                let spec = match (func, args.as_slice()) {
                    ("COUNT", [Projection::All]) => FastAggKind::CountStar,
                    ("COUNT" | "SUM" | "AVG" | "MIN" | "MAX", [arg]) => {
                        let Some((is_right, col_idx)) = resolve_proj_col(arg) else {
                            return Ok(None);
                        };
                        let src = if is_right {
                            ValSrc::Right(intern_right(col_idx))
                        } else {
                            ValSrc::Left(col_idx)
                        };
                        match func {
                            "COUNT" => FastAggKind::CountCol(src),
                            "SUM" => FastAggKind::Sum(src),
                            "AVG" => FastAggKind::Avg(src),
                            "MIN" => FastAggKind::Min(src),
                            "MAX" => FastAggKind::Max(src),
                            _ => unreachable!(),
                        }
                    }
                    _ => return Ok(None),
                };
                let agg_idx = agg_specs.len();
                agg_specs.push(spec);
                out_projs.push(FastProj::Agg(agg_idx));
                out_labels.push(std::sync::Arc::from(label.as_str()));
            }
            _ => return Ok(None),
        }
    }

    // Resolve optional ORDER BY over output labels or grouped columns.
    #[derive(Clone, Copy)]
    enum FastOrderSrc {
        OutSlot(usize),
    }
    let mut order_srcs: Vec<(FastOrderSrc, bool, bool)> = Vec::with_capacity(query.order_by.len());
    for clause in &query.order_by {
        if clause.expr.is_some() {
            return Ok(None);
        }
        let found = if let Some(side_col) = resolve_side_col(&clause.field) {
            group_cols
                .iter()
                .position(|&g| g == side_col)
                .and_then(|g_idx| {
                    out_projs
                        .iter()
                        .position(|p| matches!(p, FastProj::GroupKey(i) if *i == g_idx))
                })
        } else {
            None
        }
        .or_else(|| {
            let col_name = match &clause.field {
                FieldRef::TableColumn { table, column } if table.is_empty() => column.as_str(),
                _ => return None,
            };
            out_labels.iter().position(|l| l.as_ref() == col_name)
        });
        let Some(slot) = found else {
            return Ok(None);
        };
        order_srcs.push((
            FastOrderSrc::OutSlot(slot),
            clause.ascending,
            clause.nulls_first,
        ));
    }

    let cancel = crate::runtime::query_budget::QueryCancellationHandle::capture();
    cancel.check()?;
    let snapshot = crate::runtime::impl_core::capture_current_snapshot();
    let hasher = crate::runtime::fast_hash::SeededFastBuildHasher::new();
    let group_limit = if !group_cols.is_empty() {
        crate::runtime::materialization_limit::max_materialized_rows(db)?
    } else {
        usize::MAX
    };

    const CHAIN_END: u32 = u32::MAX;
    let right_stride = right_needed.len();
    let right_est = right_mgr.count();
    let mut right_vals: Vec<Value> = Vec::with_capacity(right_est * right_stride);
    let mut right_keys: Vec<i64> = Vec::with_capacity(right_est);
    let mut bail = false;
    let mut cancel_err: Option<RedDBError> = None;
    let mut scanned_r = 0u32;
    let r_schema_len = right_schema.len();

    right_mgr.scan_for_each(snapshot.as_ref(), |entity| {
        if cancel.is_active() && (scanned_r & 255) == 0 {
            if let Err(err) = cancel.check() {
                cancel_err = Some(err);
                return false;
            }
        }
        scanned_r = scanned_r.wrapping_add(1);
        let Some(row) = entity.data.as_row() else {
            bail = true;
            return false;
        };
        if row.named.is_some()
            || row.columns.len() != r_schema_len
            || !row
                .schema
                .as_ref()
                .is_some_and(|s| std::sync::Arc::ptr_eq(s, &right_schema))
        {
            bail = true;
            return false;
        }
        for pred in &right_preds {
            if !pred.matches(&row.columns) {
                return true;
            }
        }
        let key = match &row.columns[right_key_idx] {
            Value::Null => return true, // SQL INNER JOIN: NULL never matches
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
        for &col in &right_needed {
            let v = &row.columns[col];
            if matches!(v, Value::Secret(_)) {
                bail = true;
                return false;
            }
            right_vals.push(v.clone());
        }
        right_keys.push(key);
        true
    });
    if let Some(err) = cancel_err {
        return Err(err);
    }
    if bail {
        return Ok(None);
    }

    // Build flat L1-hot hash table over right keys.
    let mut heads: crate::runtime::fast_hash::FastHashMap<i64, u32> =
        crate::runtime::fast_hash::FastHashMap::with_capacity_and_hasher(right_keys.len(), hasher);
    let mut next: Vec<u32> = vec![CHAIN_END; right_keys.len()];
    for (pos, &k) in right_keys.iter().enumerate().rev() {
        let pos_u32 = pos as u32;
        if let Some(head) = heads.get_mut(&k) {
            next[pos] = *head;
            *head = pos_u32;
        } else {
            heads.insert(k, pos_u32);
        }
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
        Min(Option<Value>),
        Max(Option<Value>),
    }

    impl FastAggAcc {
        fn new(kind: FastAggKind) -> Self {
            match kind {
                FastAggKind::CountStar | FastAggKind::CountCol(_) => Self::Count(0),
                FastAggKind::Sum(_) => Self::SumAvg {
                    int_sum: Some(0),
                    float_sum: 0.0,
                    count: 0,
                    is_avg: false,
                },
                FastAggKind::Avg(_) => Self::SumAvg {
                    int_sum: Some(0),
                    float_sum: 0.0,
                    count: 0,
                    is_avg: true,
                },
                FastAggKind::Min(_) => Self::Min(None),
                FastAggKind::Max(_) => Self::Max(None),
            }
        }

        #[inline]
        fn update(&mut self, val: &Value) {
            match self {
                Self::Count(c) => {
                    if !val.is_null() {
                        *c += 1;
                    }
                }
                Self::SumAvg {
                    int_sum,
                    float_sum,
                    count,
                    ..
                } => match val {
                    Value::Null => {}
                    Value::Integer(n) | Value::BigInt(n) => {
                        if let Some(total) = int_sum {
                            *total += i128::from(*n);
                        }
                        *float_sum += *n as f64;
                        *count += 1;
                    }
                    Value::UnsignedInteger(u) => {
                        if let Some(total) = int_sum {
                            *total += i128::from(*u);
                        }
                        *float_sum += *u as f64;
                        *count += 1;
                    }
                    other => {
                        if let Some(f) = aggregate_value_to_f64(other) {
                            *int_sum = None;
                            *float_sum += f;
                            *count += 1;
                        }
                    }
                },
                Self::Min(slot) => {
                    if !val.is_null()
                        && slot
                            .as_ref()
                            .is_none_or(|cur| compare_runtime_values(val, cur, CompareOp::Lt))
                    {
                        *slot = Some(val.clone());
                    }
                }
                Self::Max(slot) => {
                    if !val.is_null()
                        && slot
                            .as_ref()
                            .is_none_or(|cur| compare_runtime_values(val, cur, CompareOp::Gt))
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
                    if is_avg {
                        match int_sum {
                            Some(total) => join_integer_average(total, count),
                            None => Value::Float(float_sum / count as f64),
                        }
                    } else {
                        match int_sum {
                            Some(total) => i64::try_from(total)
                                .map(Value::Integer)
                                .unwrap_or_else(|_| Value::DecimalText(total.to_string())),
                            None => Value::Float(float_sum),
                        }
                    }
                }
                Self::Min(v) | Self::Max(v) => v.unwrap_or(Value::Null),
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
        SingleText(std::sync::Arc<str>),
        Multi(reddb_engine::query::runtime::aggregation::AggregateGroupKey),
    }

    impl FastGroupKey {
        #[inline]
        fn from_single(val: &Value) -> Option<Self> {
            match val {
                Value::Null => Some(Self::SingleNull),
                Value::Boolean(b) => Some(Self::SingleBool(*b)),
                Value::Integer(n) | Value::BigInt(n) => Some(Self::SingleInt(*n)),
                Value::UnsignedInteger(u) => Some(Self::SingleUInt(*u)),
                Value::Uuid(bytes) => Some(Self::SingleUuid(*bytes)),
                Value::Text(s) => Some(Self::SingleText(std::sync::Arc::clone(s))),
                _ => None,
            }
        }
    }

    struct FastGroupState {
        keys: Vec<Value>,
        accs: Vec<FastAggAcc>,
    }

    let grouped = !group_srcs.is_empty();
    let single_group = group_srcs.len() == 1;
    let make_accs = || {
        agg_specs
            .iter()
            .copied()
            .map(FastAggAcc::new)
            .collect::<Vec<_>>()
    };
    let mut scalar_accs = make_accs();
    let mut groups: crate::runtime::fast_hash::FastHashMap<FastGroupKey, FastGroupState> =
        crate::runtime::fast_hash::FastHashMap::with_hasher(hasher);
    let mut limit_err: Option<RedDBError> = None;
    let mut scanned_l = 0u32;
    let l_schema_len = left_schema.len();

    if !right_keys.is_empty() {
        left_mgr.scan_for_each(snapshot.as_ref(), |entity| {
            if cancel.is_active() && (scanned_l & 255) == 0 {
                if let Err(err) = cancel.check() {
                    cancel_err = Some(err);
                    return false;
                }
            }
            scanned_l = scanned_l.wrapping_add(1);
            let Some(row) = entity.data.as_row() else {
                bail = true;
                return false;
            };
            if row.named.is_some()
                || row.columns.len() != l_schema_len
                || !row
                    .schema
                    .as_ref()
                    .is_some_and(|s| std::sync::Arc::ptr_eq(s, &left_schema))
            {
                bail = true;
                return false;
            }
            for pred in &left_preds {
                if !pred.matches(&row.columns) {
                    return true;
                }
            }
            let key = match &row.columns[left_key_idx] {
                Value::Null => return true, // SQL INNER JOIN: NULL never matches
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
            let Some(&head) = heads.get(&key) else {
                return true;
            };
            let mut cur = head;
            while cur != CHAIN_END {
                let pos = cur as usize;
                let r_base = pos * right_stride;
                let accs: &mut [FastAggAcc] = if grouped {
                    let gkey = if single_group {
                        let v = match group_srcs[0] {
                            ValSrc::Left(idx) => &row.columns[idx],
                            ValSrc::Right(off) => &right_vals[r_base + off],
                        };
                        if matches!(v, Value::Secret(_)) {
                            bail = true;
                            return false;
                        }
                        match FastGroupKey::from_single(v) {
                            Some(k) => k,
                            None => FastGroupKey::Multi(build_aggregate_group_key(
                                std::slice::from_ref(v),
                            )),
                        }
                    } else {
                        let mut kvals = Vec::with_capacity(group_srcs.len());
                        for src in &group_srcs {
                            let v = match *src {
                                ValSrc::Left(idx) => &row.columns[idx],
                                ValSrc::Right(off) => &right_vals[r_base + off],
                            };
                            if matches!(v, Value::Secret(_)) {
                                bail = true;
                                return false;
                            }
                            kvals.push(v.clone());
                        }
                        FastGroupKey::Multi(build_aggregate_group_key(&kvals))
                    };
                    if let Some(existing) = groups.get_mut(&gkey) {
                        &mut existing.accs
                    } else {
                        let next_count = groups.len() + 1;
                        if let Err(err) = crate::runtime::materialization_limit::check(
                            "aggregation",
                            next_count,
                            group_limit,
                        ) {
                            limit_err = Some(err);
                            return false;
                        }
                        let mut kvals = Vec::with_capacity(group_srcs.len());
                        for src in &group_srcs {
                            let v = match *src {
                                ValSrc::Left(idx) => &row.columns[idx],
                                ValSrc::Right(off) => &right_vals[r_base + off],
                            };
                            kvals.push(v.clone());
                        }
                        &mut groups
                            .entry(gkey)
                            .or_insert_with(|| FastGroupState {
                                keys: kvals,
                                accs: make_accs(),
                            })
                            .accs
                    }
                } else {
                    &mut scalar_accs
                };

                for (spec, acc) in agg_specs.iter().zip(accs.iter_mut()) {
                    match *spec {
                        FastAggKind::CountStar => {
                            if let FastAggAcc::Count(c) = acc {
                                *c += 1;
                            }
                        }
                        FastAggKind::CountCol(src)
                        | FastAggKind::Sum(src)
                        | FastAggKind::Avg(src)
                        | FastAggKind::Min(src)
                        | FastAggKind::Max(src) => {
                            let v = match src {
                                ValSrc::Left(idx) => &row.columns[idx],
                                ValSrc::Right(off) => &right_vals[r_base + off],
                            };
                            if matches!(v, Value::Secret(_)) {
                                bail = true;
                                return false;
                            }
                            acc.update(v);
                        }
                    }
                }
                cur = next[pos];
            }
            true
        });
    }
    if let Some(err) = cancel_err {
        return Err(err);
    }
    if let Some(err) = limit_err {
        return Err(err);
    }
    if bail {
        return Ok(None);
    }

    let out_schema = std::sync::Arc::new(out_labels);
    let mut rows: Vec<Vec<Value>> = Vec::with_capacity(if grouped { groups.len() } else { 1 });

    if grouped {
        for group in groups.into_values() {
            let finished_aggs: Vec<Value> =
                group.accs.into_iter().map(FastAggAcc::finish).collect();
            let mut vals = Vec::with_capacity(out_projs.len());
            for p in &out_projs {
                vals.push(match *p {
                    FastProj::GroupKey(i) => group.keys[i].clone(),
                    FastProj::Agg(i) => finished_aggs[i].clone(),
                });
            }
            rows.push(vals);
        }
    } else {
        let finished_aggs: Vec<Value> = scalar_accs.into_iter().map(FastAggAcc::finish).collect();
        let mut vals = Vec::with_capacity(out_projs.len());
        for p in &out_projs {
            vals.push(match *p {
                FastProj::GroupKey(_) => Value::Null,
                FastProj::Agg(i) => finished_aggs[i].clone(),
            });
        }
        rows.push(vals);
    }

    if !order_srcs.is_empty() {
        rows.sort_by(|left, right| {
            for &(FastOrderSrc::OutSlot(slot), ascending, nulls_first) in &order_srcs {
                let ord =
                    reddb_engine::query::runtime::ordering::compare_runtime_optional_values_directed(
                        &crate::runtime::execution_context::secret_query_input,
                        Some(&left[slot]),
                        Some(&right[slot]),
                        ascending,
                        nulls_first,
                    );
                if ord != Ordering::Equal {
                    return ord;
                }
            }
            Ordering::Equal
        });
    }

    let mut records: Vec<UnifiedRecord> = rows
        .into_iter()
        .map(|vals| UnifiedRecord::with_schema(std::sync::Arc::clone(&out_schema), vals))
        .collect();

    if let Some(offset) = query.offset {
        let offset = offset as usize;
        if offset < records.len() {
            records = records.into_iter().skip(offset).collect();
        } else {
            records.clear();
        }
    }
    if let Some(limit) = query.limit {
        records.truncate(limit as usize);
    }

    Ok(Some(records))
}

/// Columnar O(1) projection fast path for general join outputs whose rows share
/// a uniform columnar schema with no overflow map or secrets.
fn try_project_join_records_columnar(
    records: &[UnifiedRecord],
    projections: &[Projection],
    left_table_name: Option<&str>,
    left_table_alias: Option<&str>,
    right_table_name: Option<&str>,
    right_table_alias: Option<&str>,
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
    let mut out_names: Vec<std::sync::Arc<str>> = Vec::with_capacity(projections.len());
    let mut src_indices: Vec<Option<usize>> = Vec::with_capacity(projections.len());

    for proj in projections {
        let label = projection_name(proj);
        let src_idx = match proj {
            Projection::Column(col) | Projection::Alias(col, _)
                if !col.contains('.') && !col.starts_with("LIT:") =>
            {
                Some(find_col(col.as_str())?)
            }
            Projection::Field(FieldRef::TableColumn { table, column }, _)
                if !column.contains('.') =>
            {
                if !table.is_empty() {
                    let qualified = format!("{table}.{column}");
                    let mut found = find_col(&qualified);
                    if found.is_none()
                        && (left_table_name == Some(table.as_str())
                            || left_table_alias == Some(table.as_str()))
                    {
                        if let Some(alt) = left_table_alias.or(left_table_name) {
                            found = find_col(&format!("{alt}.{column}"));
                        }
                        if found.is_none() {
                            found = find_col(column.as_str());
                        }
                    } else if found.is_none()
                        && (right_table_name == Some(table.as_str())
                            || right_table_alias == Some(table.as_str()))
                    {
                        if let Some(alt) = right_table_alias.or(right_table_name) {
                            found = find_col(&format!("{alt}.{column}"));
                        }
                        if found.is_none() {
                            found = find_col(column.as_str());
                        }
                    } else if found.is_none() {
                        // A table inside a nested join, which has no name of its own.
                        if left_table_name.is_some() || left_table_alias.is_some() {
                            return None;
                        }
                        found = Some(find_col(column.as_str())?);
                    }
                    found
                } else {
                    find_col(column.as_str())
                }
            }
            _ => return None,
        };
        if let Some(existing) = out_names.iter().position(|n| n.as_ref() == label.as_str()) {
            src_indices[existing] = src_idx;
        } else {
            out_names.push(std::sync::Arc::from(label.as_str()));
            src_indices.push(src_idx);
        }
    }

    let out_schema = std::sync::Arc::new(out_names);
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
        out.push(UnifiedRecord::with_schema(
            std::sync::Arc::clone(&out_schema),
            vals,
        ));
    }
    Some(out)
}

pub(crate) fn evaluate_runtime_join_filter(
    record: &UnifiedRecord,
    filter: &Filter,
    left_table_name: Option<&str>,
    left_table_alias: Option<&str>,
    right_table_name: Option<&str>,
    right_table_alias: Option<&str>,
) -> bool {
    evaluate_runtime_join_filter_with_db(
        None,
        record,
        filter,
        left_table_name,
        left_table_alias,
        right_table_name,
        right_table_alias,
    )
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
        left_table_name,
        left_table_alias,
        right_table_name,
        right_table_alias,
    )
    .unwrap_or(false)
}

/// Test a condition as a single table does.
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
        // The leaf test may know it, but there NOT and `<>` accept a NULL.
        Err(EvalError::UnknownFunction { name, .. }) => Err(RedDBError::Query(format!(
            "NOT_YET_SUPPORTED: {name} in this condition of a JOIN; use it in FROM (SELECT ... WHERE ...) instead"
        ))),
        Err(error) if error.is_wrong_type() && has_odd_value() => Ok(Value::Null),
        Err(error) => {
            let secret = row.sensitive.get()
                || super::super::expr_eval::expression_contains_secret_literal(condition);
            Err(RedDBError::Query(
                if secret && !matches!(error, EvalError::ReadLimitExceeded { .. }) {
                    "secret comparison evaluation failed".into()
                } else {
                    error.to_string()
                },
            ))
        }
    }
}

fn try_evaluate_runtime_join_filter_with_db(
    db: Option<&RedDB>,
    record: &UnifiedRecord,
    filter: &Filter,
    left_table_name: Option<&str>,
    left_table_alias: Option<&str>,
    right_table_name: Option<&str>,
    right_table_alias: Option<&str>,
) -> RedDBResult<bool> {
    let field_value = |field: &FieldRef| {
        resolve_runtime_join_field(
            record,
            field,
            left_table_name,
            left_table_alias,
            right_table_name,
            right_table_alias,
        )
    };
    let tables = [
        (left_table_name, left_table_alias),
        (right_table_name, right_table_alias),
    ];
    let truth = |value: Option<Value>| match value {
        Some(Value::Boolean(value)) => Ok(Some(value)),
        Some(Value::Null) | None => Ok(None),
        Some(_) => Err(RedDBError::Query(
            "WHERE requires a boolean expression".into(),
        )),
    };
    reddb_engine::query::runtime::filter::evaluate_conditions(filter, &|filter| {
        // The leaf test has no NULL logic: `(id <> NULL) = TRUE` accepts every
        // row there.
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
                expression => super::super::expr_eval::try_evaluate_condition_expr_with_db(
                    db, expression, record, &tables,
                )?,
            };
            return truth(value).map(|value| value.map(|value| value == expected));
        }
        if let Filter::CompareExpr { lhs, op, rhs } = filter {
            // A column of either side names its table, and is found by it.
            let side = |expression: &Expr| {
                super::super::expr_eval::try_evaluate_condition_expr_with_db(
                    db, expression, record, &tables,
                )
            };
            if *op == CompareOp::Eq && rhs.any_array_operand().is_some() {
                return truth(side(&reddb_rql::sql_lowering::filter_to_expr(filter))?);
            }
            let (Some(left), Some(right)) = (side(lhs)?, side(rhs)?) else {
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
        evaluate_runtime_join_filter_leaf(
            record,
            filter,
            left_table_name,
            left_table_alias,
            right_table_name,
            right_table_alias,
        )
        .map(Some)
    })
}

fn evaluate_runtime_join_filter_leaf(
    record: &UnifiedRecord,
    filter: &Filter,
    left_table_name: Option<&str>,
    left_table_alias: Option<&str>,
    right_table_name: Option<&str>,
    right_table_alias: Option<&str>,
) -> RedDBResult<bool> {
    let compare = |left: &Value, right: &Value, op: CompareOp| -> RedDBResult<bool> {
        refuse_unnamed_variant(left, right)?;
        Ok(compare_runtime_values(left, right, op))
    };
    Ok(match filter {
        Filter::Compare { field, op, value } => {
            let candidate = resolve_runtime_join_field(
                record,
                field,
                left_table_name,
                left_table_alias,
                right_table_name,
                right_table_alias,
            );
            match candidate {
                Some(candidate) => {
                    match evaluate_metadata_field_compare(field, &candidate, *op, value) {
                        Some(verdict) => verdict,
                        None => compare(&candidate, value, *op)?,
                    }
                }
                None => false,
            }
        }
        Filter::CompareFields { left, op, right } => {
            let left_val = resolve_runtime_join_field(
                record,
                left,
                left_table_name,
                left_table_alias,
                right_table_name,
                right_table_alias,
            );
            let right_val = resolve_runtime_join_field(
                record,
                right,
                left_table_name,
                left_table_alias,
                right_table_name,
                right_table_alias,
            );
            match (left_val, right_val) {
                (Some(l), Some(r)) => compare(&l, &r, *op)?,
                _ => false,
            }
        }
        Filter::And(..) | Filter::Or(..) | Filter::Not(..) | Filter::CompareExpr { .. } => {
            unreachable!("handled before leaf evaluation")
        }
        Filter::IsNull(field) => resolve_runtime_join_field(
            record,
            field,
            left_table_name,
            left_table_alias,
            right_table_name,
            right_table_alias,
        )
        .map(|value| value == Value::Null)
        .unwrap_or(true),
        Filter::IsNotNull(field) => resolve_runtime_join_field(
            record,
            field,
            left_table_name,
            left_table_alias,
            right_table_name,
            right_table_alias,
        )
        .map(|value| value != Value::Null)
        .unwrap_or(false),
        Filter::In { field, values } => {
            let candidate = resolve_runtime_join_field(
                record,
                field,
                left_table_name,
                left_table_alias,
                right_table_name,
                right_table_alias,
            );
            let Some(candidate) = candidate else {
                return Ok(false);
            };
            if let Some(verdict) = evaluate_metadata_field_in(field, &candidate, values) {
                return Ok(verdict);
            }
            for value in values {
                if compare(&candidate, value, CompareOp::Eq)? {
                    return Ok(true);
                }
            }
            false
        }
        Filter::Between { field, low, high } => {
            let candidate = resolve_runtime_join_field(
                record,
                field,
                left_table_name,
                left_table_alias,
                right_table_name,
                right_table_alias,
            );
            match candidate {
                Some(candidate) => {
                    compare(&candidate, low, CompareOp::Ge)?
                        && compare(&candidate, high, CompareOp::Le)?
                }
                None => false,
            }
        }
        Filter::Like { field, pattern } => resolve_runtime_join_field(
            record,
            field,
            left_table_name,
            left_table_alias,
            right_table_name,
            right_table_alias,
        )
        .as_ref()
        .and_then(runtime_value_text)
        .is_some_and(|value| like_matches(&value, pattern)),
        Filter::StartsWith { field, prefix } => resolve_runtime_join_field(
            record,
            field,
            left_table_name,
            left_table_alias,
            right_table_name,
            right_table_alias,
        )
        .as_ref()
        .and_then(runtime_value_text)
        .is_some_and(|value| value.starts_with(prefix)),
        Filter::EndsWith { field, suffix } => resolve_runtime_join_field(
            record,
            field,
            left_table_name,
            left_table_alias,
            right_table_name,
            right_table_alias,
        )
        .as_ref()
        .and_then(runtime_value_text)
        .is_some_and(|value| value.ends_with(suffix)),
        Filter::Contains { field, substring } => resolve_runtime_join_field(
            record,
            field,
            left_table_name,
            left_table_alias,
            right_table_name,
            right_table_alias,
        )
        .as_ref()
        .and_then(runtime_value_text)
        .is_some_and(|value| value.contains(substring)),
    })
}

#[cfg(test)]
mod expression_equi_join_tests {
    use super::*;
    use crate::{RedDBOptions, RedDBRuntime};
    use std::time::Instant;

    #[test]
    fn expression_equi_join_json_extract_text_2000x2000_hash_join_and_nulls() {
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory())
            .expect("in-memory runtime for expression equi-join test");

        runtime
            .execute_query("CREATE TABLE messages (id TEXT, grp INT)")
            .expect("create messages table");
        runtime
            .execute_query("CREATE TABLE events (bid INT, payload_json TEXT, kind TEXT)")
            .expect("create events table");

        // 2,000 left rows: 1,995 keyed rows + 5 NULL id rows (must never match NULL).
        for batch_start in (0..2_000_usize).step_by(500) {
            let mut rows = Vec::with_capacity(500);
            for i in batch_start..(batch_start + 500) {
                if i < 1_995 {
                    rows.push(format!("('msg-{i}', {})", i % 10));
                } else {
                    rows.push(format!("(NULL, {})", i % 10));
                }
            }
            let sql = format!("INSERT INTO messages (id, grp) VALUES {}", rows.join(", "));
            runtime.execute_query(&sql).expect("seed messages batch");
        }

        // 2,000 right rows:
        // - 0..1500 match `msg-0`..`msg-1499`
        // - 1500..1750 have JSON missing `$.refId` (extracts NULL -> must not match)
        // - 1750..2000 have `payload_json = NULL` (must not match)
        for batch_start in (0..2_000_usize).step_by(500) {
            let mut rows = Vec::with_capacity(500);
            for i in batch_start..(batch_start + 500) {
                let kind = if i % 2 == 0 { "keep" } else { "skip" };
                let payload = if i < 1_500 {
                    format!(r#"'{{"refId":"msg-{i}","seq":{i}}}'"#)
                } else if i < 1_750 {
                    r#"'{"other":"no_ref"}'"#.to_string()
                } else {
                    "NULL".to_string()
                };
                rows.push(format!("({i}, {payload}, '{kind}')"));
            }
            let sql = format!(
                "INSERT INTO events (bid, payload_json, kind) VALUES {}",
                rows.join(", ")
            );
            runtime.execute_query(&sql).expect("seed events batch");
        }

        reset_expr_equi_join_hash_hits();
        let started = Instant::now();
        let res = runtime
            .execute_query(
                "SELECT a.id AS aid, b.bid AS bid \
                 FROM messages a \
                 JOIN events b ON a.id = JSON_EXTRACT_TEXT(b.payload_json, '$.refId') \
                 ORDER BY b.bid ASC",
            )
            .expect("expression equi-join query");
        let elapsed_ms = started.elapsed().as_millis();

        assert_eq!(
            expr_equi_join_hash_hits(),
            1,
            "expression equi-join must execute via hash join"
        );
        assert_eq!(
            res.result.records.len(),
            1_500,
            "exact 1,500 matches; NULL keys on both sides must never match"
        );
        for (i, rec) in res.result.records.iter().enumerate() {
            assert_eq!(
                rec.get("aid"),
                Some(&Value::text(format!("msg-{i}"))),
                "row {i} aid mismatch"
            );
            assert_eq!(
                rec.get("bid"),
                Some(&Value::Integer(i as i64)),
                "row {i} bid mismatch"
            );
        }
        #[cfg(not(debug_assertions))]
        assert!(
            elapsed_ms < 500,
            "2,000 x 2,000 expression hash join must finish in milliseconds (took {elapsed_ms} ms)"
        );
        #[cfg(debug_assertions)]
        assert!(
            elapsed_ms < 5_000,
            "2,000 x 2,000 expression hash join must not stall O(N*M) (took {elapsed_ms} ms)"
        );

        // Reversed operands + residual AND predicate.
        reset_expr_equi_join_hash_hits();
        let filtered = runtime
            .execute_query(
                "SELECT a.id AS aid, b.bid AS bid \
                 FROM messages a \
                 JOIN events b \
                   ON JSON_EXTRACT_TEXT(b.payload_json, '$.refId') = a.id \
                  AND b.kind = 'keep' \
                 ORDER BY b.bid ASC",
            )
            .expect("reversed expression equi-join with residual predicate");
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
