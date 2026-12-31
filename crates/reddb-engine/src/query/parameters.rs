use crate::query::planning::shape::bind_user_param_query;
use reddb_rql::ast::{
    CreateTableSelect, Expr, HybridQuery, JoinQuery, OnConflictAction, OnConflictClause,
    Projection, QueryExpr, SearchCommand, SelectItem, Span, TableSource, VectorQuery, VectorSource,
    WindowOrderItem, WindowSpec,
};
use reddb_rql::parser::{VectorBindings, VectorParameters};
use reddb_rql::sql_lowering::{constant_value, expr_to_filter};
use reddb_rql::stored_function::FunctionCommand;
use reddb_types::vector_metadata::{MetadataFilter, MetadataValue};
use reddb_types::Value;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ParameterRef {
    pub index: usize,
    pub span: Span,
}

pub use reddb_rql::sql_lowering::expr_contains_parameter;

fn param_at(params: &[Value], index: usize) -> Result<&Value, UserParamError> {
    params.get(index).ok_or(UserParamError::Arity {
        expected: index + 1,
        got: params.len(),
    })
}

fn type_mismatch<T>(slot: &'static str, value: &Value) -> Result<T, UserParamError> {
    Err(UserParamError::TypeMismatch {
        slot,
        got: value_variant_name(value),
    })
}

fn expect_text(value: &Value, slot: &'static str) -> Result<String, UserParamError> {
    match value {
        Value::Text(s) => Ok(s.to_string()),
        other => type_mismatch(slot, other),
    }
}

fn bind_positive_usize(
    params: &[Value],
    param: &mut Option<usize>,
    target: &mut usize,
    slot: &'static str,
    non_pos_slot: &'static str,
) -> Result<(), UserParamError> {
    let Some(idx) = param.take() else {
        return Ok(());
    };
    let value = param_at(params, idx)?;
    *target = match &whole_number(value) {
        Value::Integer(n) | Value::BigInt(n) if *n > 0 => *n as usize,
        Value::UnsignedInteger(n) if *n > 0 => *n as usize,
        Value::Integer(_) | Value::UnsignedInteger(_) | Value::BigInt(_) => {
            return type_mismatch(non_pos_slot, value);
        }
        other => return type_mismatch(slot, other),
    };
    Ok(())
}

fn bind_nonneg_u64(
    params: &[Value],
    param: &mut Option<usize>,
    target: &mut Option<u64>,
    slot: &'static str,
    neg_slot: &'static str,
) -> Result<(), UserParamError> {
    let Some(idx) = param.take() else {
        return Ok(());
    };
    let value = param_at(params, idx)?;
    *target = match &whole_number(value) {
        Value::Null => None,
        Value::Integer(n) | Value::BigInt(n) if *n >= 0 => Some(*n as u64),
        Value::UnsignedInteger(n) => Some(*n),
        Value::Integer(_) | Value::BigInt(_) => return type_mismatch(neg_slot, value),
        other => return type_mismatch(slot, other),
    };
    Ok(())
}

fn substitute_box(expr: Expr, params: &[Value]) -> Result<Box<Expr>, UserParamError> {
    substitute_params_in_expr(expr, params).map(Box::new)
}

fn substitute_exprs(exprs: Vec<Expr>, params: &[Value]) -> Result<Vec<Expr>, UserParamError> {
    exprs
        .into_iter()
        .map(|e| substitute_params_in_expr(e, params))
        .collect()
}

fn substitute_params_in_expr(expr: Expr, params: &[Value]) -> Result<Expr, UserParamError> {
    match expr {
        Expr::Parameter { index, span } => Ok(Expr::Literal {
            value: param_at(params, index)?.clone(),
            span,
        }),
        Expr::Literal { .. } | Expr::Column { .. } => Ok(expr),
        Expr::BinaryOp { op, lhs, rhs, span } => Ok(Expr::BinaryOp {
            op,
            lhs: substitute_box(*lhs, params)?,
            rhs: substitute_box(*rhs, params)?,
            span,
        }),
        Expr::UnaryOp { op, operand, span } => Ok(Expr::UnaryOp {
            op,
            operand: substitute_box(*operand, params)?,
            span,
        }),
        Expr::Cast {
            inner,
            target,
            span,
        } => Ok(Expr::Cast {
            inner: substitute_box(*inner, params)?,
            target,
            span,
        }),
        Expr::FunctionCall { name, args, span } => Ok(Expr::FunctionCall {
            name,
            args: substitute_exprs(args, params)?,
            span,
        }),
        Expr::Case {
            branches,
            else_,
            span,
        } => Ok(Expr::Case {
            branches: branches
                .into_iter()
                .map(|(c, v)| {
                    Ok((
                        substitute_params_in_expr(c, params)?,
                        substitute_params_in_expr(v, params)?,
                    ))
                })
                .collect::<Result<_, UserParamError>>()?,
            else_: else_.map(|e| substitute_box(*e, params)).transpose()?,
            span,
        }),
        Expr::IsNull {
            operand,
            negated,
            span,
        } => Ok(Expr::IsNull {
            operand: substitute_box(*operand, params)?,
            negated,
            span,
        }),
        Expr::InList {
            target,
            values,
            negated,
            span,
        } => Ok(Expr::InList {
            target: substitute_box(*target, params)?,
            values: substitute_exprs(values, params)?,
            negated,
            span,
        }),
        Expr::Between {
            target,
            low,
            high,
            negated,
            span,
        } => Ok(Expr::Between {
            target: substitute_box(*target, params)?,
            low: substitute_box(*low, params)?,
            high: substitute_box(*high, params)?,
            negated,
            span,
        }),
        Expr::Subquery { mut query, span } => {
            query.query = Box::new(bind_available_parameters(&query.query, params)?);
            Ok(Expr::Subquery { query, span })
        }
        Expr::WindowFunctionCall {
            name,
            args,
            window,
            span,
        } => Ok(Expr::WindowFunctionCall {
            name,
            args: substitute_exprs(args, params)?,
            window: WindowSpec {
                partition_by: substitute_exprs(window.partition_by, params)?,
                order_by: window
                    .order_by
                    .into_iter()
                    .map(|o| {
                        Ok(WindowOrderItem {
                            expr: substitute_params_in_expr(o.expr, params)?,
                            ascending: o.ascending,
                            nulls_first: o.nulls_first,
                        })
                    })
                    .collect::<Result<_, UserParamError>>()?,
                frame: window.frame,
            },
            span,
        }),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UserParamError {
    Arity {
        expected: usize,
        got: usize,
    },
    Gap {
        missing: usize,
        max: usize,
    },
    UnsupportedShape,
    TypeMismatch {
        slot: &'static str,
        got: &'static str,
    },
}

impl std::fmt::Display for UserParamError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            UserParamError::Arity { expected, got } => write!(
                f,
                "wrong number of parameters: SQL expects {expected}, got {got}"
            ),
            UserParamError::Gap { missing, max } => write!(
                f,
                "parameter $`{missing}` is missing (max index used is ${max}) — `$N` indices must be contiguous starting at $1"
            ),
            UserParamError::UnsupportedShape => f.write_str(
                "this query shape does not support `$N` parameters in the tracer-bullet slice",
            ),
            UserParamError::TypeMismatch { slot, got } => write!(
                f,
                "parameter type mismatch: {slot} (got {got})"
            ),
        }
    }
}

impl std::error::Error for UserParamError {}

pub type BindError = UserParamError;

pub fn scan_parameters(expr: &QueryExpr) -> Vec<ParameterRef> {
    let mut out = Vec::new();
    visit_query_expr(expr, &mut |e| match e {
        Expr::Parameter { index, span } => out.push(ParameterRef {
            index: *index,
            span: *span,
        }),
        Expr::Subquery { query, .. } => out.extend(scan_parameters(&query.query)),
        _ => {}
    });
    out
}

pub fn collect_indices(expr: &QueryExpr) -> Vec<usize> {
    let mut out: Vec<usize> = scan_parameters(expr)
        .into_iter()
        .map(|param| param.index)
        .collect();
    collect_non_expr_indices(expr, &mut out);
    out
}

#[allow(clippy::collapsible_match)]
fn collect_non_expr_indices(expr: &QueryExpr, out: &mut Vec<usize>) {
    visit_query_expr(expr, &mut |part| {
        if let Expr::Subquery { query, .. } = part {
            collect_non_expr_indices(&query.query, out);
        }
    });
    match expr {
        QueryExpr::CreateTable(table) => {
            if let Some(source) = &table.as_select {
                collect_non_expr_indices(&source.query, out);
            }
        }
        QueryExpr::SearchCommand(cmd) => {
            use SearchCommand as Sc;
            let slots = match cmd {
                Sc::Similar {
                    vector_param,
                    limit_param,
                    min_score_param,
                    text_param,
                    ..
                } => [*vector_param, *limit_param, *min_score_param, *text_param],
                Sc::Text {
                    query_param,
                    limit_param,
                    ..
                } => [*query_param, *limit_param, None, None],
                Sc::Hybrid { limit_param, .. }
                | Sc::SpatialRadius { limit_param, .. }
                | Sc::SpatialBbox { limit_param, .. }
                | Sc::SpatialWithinPolygon { limit_param, .. }
                | Sc::Multimodal { limit_param, .. }
                | Sc::Index { limit_param, .. }
                | Sc::Context { limit_param, .. } => [*limit_param, None, None, None],
                Sc::SpatialNearest { k_param, .. } => [*k_param, None, None, None],
            };
            out.extend(slots.into_iter().flatten());
        }
        QueryExpr::Table(q) => out.extend([q.limit_param, q.offset_param].into_iter().flatten()),
        QueryExpr::Join(q) => {
            out.extend([q.limit_param, q.offset_param].into_iter().flatten());
            collect_non_expr_indices(&q.left, out);
            collect_non_expr_indices(&q.right, out);
        }
        QueryExpr::Vector(q) => collect_vector_indices(q, out),
        QueryExpr::Hybrid(q) => {
            collect_non_expr_indices(&q.structured, out);
            collect_vector_indices(&q.vector, out);
        }
        QueryExpr::Ask(q) => out.extend(q.question_param),
        _ => {}
    }
}

fn collect_vector_indices(query: &VectorQuery, out: &mut Vec<usize>) {
    if let VectorSource::Subquery(inner) = &query.query_vector {
        out.extend(collect_indices(inner));
    }
}

pub fn validate(indices: &[usize], param_count: usize) -> Result<(), UserParamError> {
    let max_used = indices.iter().copied().max();
    let expected = max_used.map_or(0, |m| m + 1);
    crate::bail_if!(
        expected != param_count,
        UserParamError::Arity {
            expected,
            got: param_count,
        }
    );
    if let Some(max) = max_used {
        let mut seen = vec![false; max + 1];
        for &i in indices {
            seen[i] = true;
        }
        for (i, used) in seen.iter().enumerate() {
            crate::bail_if!(
                !used,
                UserParamError::Gap {
                    missing: i + 1,
                    max: max + 1,
                }
            );
        }
    }
    Ok(())
}

pub fn bind(expr: &QueryExpr, params: &[Value]) -> Result<QueryExpr, UserParamError> {
    let indices = collect_indices(expr);
    validate(&indices, params.len())?;
    bind_validated_parameters(expr, params, !indices.is_empty())
}

pub fn bind_with_vectors(
    expr: &QueryExpr,
    vectors: &VectorBindings,
    params: &[Value],
) -> Result<QueryExpr, UserParamError> {
    if vectors.searches().is_empty() {
        return bind(expr, params);
    }
    let mut indices = collect_indices(expr);
    let ordinary = !indices.is_empty();
    indices.extend(vectors.indices());
    validate(&indices, params.len())?;
    let mut bound = bind_validated_parameters(expr, params, ordinary)?;
    let mut searches = vectors.searches().iter();
    fill_searches(&mut bound, &mut searches, params)?;
    crate::bail_if!(searches.next().is_some(), UserParamError::UnsupportedShape);
    Ok(bound)
}

fn fill_searches(
    expr: &mut QueryExpr,
    searches: &mut std::slice::Iter<'_, VectorParameters>,
    params: &[Value],
) -> Result<(), UserParamError> {
    let vector = match expr {
        QueryExpr::Vector(vector) => vector,
        QueryExpr::Hybrid(hybrid) => {
            fill_searches(&mut hybrid.structured, searches, params)?;
            &mut hybrid.vector
        }
        QueryExpr::Join(join) => {
            fill_searches(&mut join.left, searches, params)?;
            return fill_searches(&mut join.right, searches, params);
        }
        _ => return Ok(()),
    };
    if let VectorSource::Subquery(inner) = &mut vector.query_vector {
        fill_searches(inner, searches, params)?;
    }
    let slots = searches.next().ok_or(UserParamError::UnsupportedShape)?;
    fill_vector_parameters(vector, slots, params)
}

pub(super) fn bind_owned(expr: QueryExpr, params: &[Value]) -> Result<QueryExpr, UserParamError> {
    if !params.is_empty() {
        return bind(&expr, params);
    }
    validate(&collect_indices(&expr), 0)?;
    Ok(expr)
}

#[doc(hidden)]
pub fn bind_available_parameters(
    expr: &QueryExpr,
    params: &[Value],
) -> Result<QueryExpr, UserParamError> {
    let indices = collect_indices(expr);
    if let Some(index) = indices.iter().find(|index| **index >= params.len()) {
        return Err(UserParamError::Arity {
            expected: index + 1,
            got: params.len(),
        });
    }
    bind_validated_parameters(expr, params, !indices.is_empty())
}

fn bind_search_command(
    cmd: &SearchCommand,
    params: &[Value],
) -> Result<SearchCommand, UserParamError> {
    use SearchCommand as Sc;
    macro_rules! limit_slot {
        ($target:expr, $param:expr, $prefix:literal) => {
            Some((
                $target,
                $param,
                concat!($prefix, " parameter"),
                concat!($prefix, " parameter (must be > 0)"),
            ))
        };
    }
    let mut bound = cmd.clone();
    let tail_limit = match &mut bound {
        Sc::Similar {
            vector,
            text,
            limit,
            min_score,
            vector_param,
            limit_param,
            min_score_param,
            text_param,
            ..
        } => {
            if let Some(idx) = vector_param.take() {
                *vector = match param_at(params, idx)? {
                    Value::Vector(v) => v.clone(),
                    other => return type_mismatch("SEARCH SIMILAR vector parameter", other),
                };
            }
            bind_positive_usize(
                params,
                limit_param,
                limit,
                "SEARCH SIMILAR LIMIT parameter",
                "SEARCH SIMILAR LIMIT parameter (must be > 0)",
            )?;
            if let Some(idx) = min_score_param.take() {
                *min_score = match param_at(params, idx)? {
                    Value::Float(f) => *f as f32,
                    Value::Integer(n) | Value::BigInt(n) => *n as f32,
                    Value::UnsignedInteger(n) => *n as f32,
                    other => return type_mismatch("SEARCH SIMILAR MIN_SCORE parameter", other),
                };
            }
            if let Some(idx) = text_param.take() {
                *text = Some(expect_text(
                    param_at(params, idx)?,
                    "SEARCH SIMILAR TEXT parameter",
                )?);
            }
            None
        }
        Sc::Text {
            query,
            limit,
            query_param,
            limit_param,
            ..
        } => {
            if let Some(idx) = query_param.take() {
                *query = expect_text(param_at(params, idx)?, "SEARCH TEXT query parameter")?;
            }
            limit_slot!(limit, limit_param, "SEARCH TEXT LIMIT")
        }
        Sc::Hybrid {
            limit, limit_param, ..
        } => limit_slot!(limit, limit_param, "SEARCH HYBRID LIMIT"),
        Sc::SpatialNearest { k, k_param, .. } => {
            limit_slot!(k, k_param, "SEARCH SPATIAL NEAREST K")
        }
        Sc::SpatialRadius {
            limit, limit_param, ..
        } => {
            limit_slot!(limit, limit_param, "SEARCH SPATIAL RADIUS LIMIT")
        }
        Sc::SpatialBbox {
            limit, limit_param, ..
        } => {
            limit_slot!(limit, limit_param, "SEARCH SPATIAL BBOX LIMIT")
        }
        Sc::SpatialWithinPolygon {
            limit, limit_param, ..
        } => {
            limit_slot!(limit, limit_param, "SEARCH SPATIAL WITHIN POLYGON LIMIT")
        }
        Sc::Multimodal {
            limit, limit_param, ..
        } => {
            limit_slot!(limit, limit_param, "SEARCH MULTIMODAL LIMIT")
        }
        Sc::Index {
            limit, limit_param, ..
        } => limit_slot!(limit, limit_param, "SEARCH INDEX LIMIT"),
        Sc::Context {
            limit, limit_param, ..
        } => {
            limit_slot!(limit, limit_param, "SEARCH CONTEXT LIMIT")
        }
    };
    if let Some((target, param, slot, non_pos_slot)) = tail_limit {
        bind_positive_usize(params, param, target, slot, non_pos_slot)?;
    }
    Ok(bound)
}

fn bind_validated_parameters(
    expr: &QueryExpr,
    params: &[Value],
    has_parameters: bool,
) -> Result<QueryExpr, UserParamError> {
    if !has_parameters {
        return Ok(expr.clone());
    }
    match expr {
        QueryExpr::CreateTable(table) if table.as_select.is_some() => {
            let source = table.as_select.as_ref().expect("checked above");
            let mut bound = table.clone();
            bound.as_select = Some(CreateTableSelect {
                query: Box::new(bind_validated_parameters(&source.query, params, true)?),
                sql: source.sql.clone(),
            });
            Ok(QueryExpr::CreateTable(bound))
        }
        QueryExpr::Function(command)
            if matches!(command.as_ref(), FunctionCommand::Call { .. }) =>
        {
            let FunctionCommand::Call { name, arguments } = command.as_ref() else {
                unreachable!()
            };
            Ok(QueryExpr::Function(Box::new(FunctionCommand::Call {
                name: name.clone(),
                arguments: substitute_exprs(arguments.clone(), params)?,
            })))
        }
        QueryExpr::Vector(vector) => Ok(QueryExpr::Vector(bind_vector_subquery(vector, params)?)),
        QueryExpr::Hybrid(hybrid) => Ok(QueryExpr::Hybrid(HybridQuery {
            structured: Box::new(bind_available_parameters(&hybrid.structured, params)?),
            vector: bind_vector_subquery(&hybrid.vector, params)?,
            ..hybrid.clone()
        })),
        QueryExpr::SearchCommand(cmd) => {
            Ok(QueryExpr::SearchCommand(bind_search_command(cmd, params)?))
        }
        QueryExpr::Insert(insert) => {
            let mut bound = insert.clone();
            if let Some(source) = &mut bound.source {
                **source = bind_available_parameters(source, params)?;
            }
            let new_exprs = bound
                .value_exprs
                .into_iter()
                .map(|row| substitute_exprs(row, params))
                .collect::<Result<Vec<_>, _>>()?;
            let new_values = new_exprs
                .iter()
                .map(|row| {
                    row.iter()
                        .cloned()
                        .map(|value| {
                            let cast = matches!(value, Expr::Cast { .. });
                            reddb_rql::sql_lowering::fold_insert_template_value(value).map_err(
                                |_| {
                                    if cast {
                                        UserParamError::TypeMismatch {
                                            slot: "CAST in VALUES",
                                            got: "a value that can't have this type",
                                        }
                                    } else {
                                        UserParamError::UnsupportedShape
                                    }
                                },
                            )
                        })
                        .collect::<Result<Vec<_>, _>>()
                })
                .collect::<Result<Vec<_>, _>>()?;
            if let Some(OnConflictClause {
                target_predicate,
                action,
                ..
            }) = &mut bound.on_conflict
            {
                if let Some(target_pred) = target_predicate {
                    **target_pred = substitute_params_in_expr((**target_pred).clone(), params)?;
                }
                if let OnConflictAction::DoUpdate {
                    assignments,
                    predicate,
                } = action
                {
                    for (_, assignment) in assignments {
                        *assignment = substitute_params_in_expr(assignment.clone(), params)?;
                    }
                    if let Some(predicate) = predicate {
                        *predicate = substitute_params_in_expr(predicate.clone(), params)?;
                    }
                }
            }
            bound.value_exprs = new_exprs;
            bound.values = new_values;
            Ok(QueryExpr::Insert(bound))
        }
        QueryExpr::Update(update) => {
            let mut bound = update.clone();
            let assignment_exprs = bound
                .assignment_exprs
                .into_iter()
                .map(|(column, expr)| Ok((column, substitute_params_in_expr(expr, params)?)))
                .collect::<Result<Vec<_>, UserParamError>>()?;
            let assignments = assignment_exprs
                .iter()
                .zip(bound.compound_assignment_ops.iter())
                .filter_map(|((column, expr), compound_op)| {
                    compound_op
                        .is_none()
                        .then(|| constant_value(expr).map(|value| (column.clone(), value)))
                        .flatten()
                })
                .collect();
            let where_expr = bound
                .where_expr
                .map(|expr| substitute_params_in_expr(expr, params))
                .transpose()?;
            let filter = where_expr.as_ref().map(expr_to_filter);
            for clause in &mut bound.order_by {
                clause.expr = clause
                    .expr
                    .take()
                    .map(|expression| substitute_params_in_expr(expression, params))
                    .transpose()?;
            }
            if let Some(insert) = bound
                .source
                .as_mut()
                .and_then(|source| source.merge_insert.as_mut())
            {
                for value in &mut insert.values {
                    *value = substitute_params_in_expr(value.clone(), params)?;
                }
            }
            bound.assignment_exprs = assignment_exprs;
            bound.assignments = assignments;
            bound.where_expr = where_expr;
            bound.filter = filter;
            Ok(QueryExpr::Update(bound))
        }
        QueryExpr::Delete(delete) => {
            let mut bound = delete.clone();
            bound.where_expr = bound
                .where_expr
                .map(|expr| substitute_params_in_expr(expr, params))
                .transpose()?;
            bound.filter = bound.where_expr.as_ref().map(expr_to_filter);
            Ok(QueryExpr::Delete(bound))
        }
        QueryExpr::Ask(ask) => {
            let mut bound = ask.clone();
            if let Some(idx) = bound.question_param.take() {
                bound.question = expect_text(param_at(params, idx)?, "ASK question parameter")?;
            }
            Ok(QueryExpr::Ask(bound))
        }
        QueryExpr::Join(join) => {
            let expr = QueryExpr::Join(bind_joined_vector_searches(join, params)?);
            let Some(QueryExpr::Join(mut bound)) = bind_user_param_query(&expr, params) else {
                return Err(UserParamError::UnsupportedShape);
            };
            bind_nonneg_u64(
                params,
                &mut bound.limit_param,
                &mut bound.limit,
                "JOIN LIMIT",
                "JOIN LIMIT",
            )?;
            bind_nonneg_u64(
                params,
                &mut bound.offset_param,
                &mut bound.offset,
                "JOIN OFFSET",
                "JOIN OFFSET",
            )?;
            Ok(QueryExpr::Join(bound))
        }
        QueryExpr::Table(table) if table.limit_param.is_some() || table.offset_param.is_some() => {
            let Some(QueryExpr::Table(mut bound)) = bind_user_param_query(expr, params) else {
                return Err(UserParamError::UnsupportedShape);
            };
            for (param, target, slot, neg_slot) in [
                (
                    &mut bound.limit_param,
                    &mut bound.limit,
                    "SELECT LIMIT parameter",
                    "SELECT LIMIT parameter (must be >= 0)",
                ),
                (
                    &mut bound.offset_param,
                    &mut bound.offset,
                    "SELECT OFFSET parameter",
                    "SELECT OFFSET parameter (must be >= 0)",
                ),
            ] {
                bind_nonneg_u64(params, param, target, slot, neg_slot)?;
            }
            Ok(QueryExpr::Table(bound))
        }
        _ => bind_user_param_query(expr, params).ok_or(UserParamError::UnsupportedShape),
    }
}

fn bind_joined_vector_searches(
    join: &JoinQuery,
    params: &[Value],
) -> Result<JoinQuery, UserParamError> {
    let mut bound = join.clone();
    for side in [&mut bound.left, &mut bound.right] {
        match side.as_mut() {
            QueryExpr::Vector(vector) => *vector = bind_vector_subquery(vector, params)?,
            QueryExpr::Join(inner) => *inner = bind_joined_vector_searches(inner, params)?,
            _ => {}
        }
    }
    Ok(bound)
}

fn bind_vector_subquery(
    query: &VectorQuery,
    params: &[Value],
) -> Result<VectorQuery, UserParamError> {
    let mut bound = query.clone();
    if let VectorSource::Subquery(inner) = &mut bound.query_vector {
        **inner = bind_available_parameters(inner, params)?;
    }
    Ok(bound)
}

fn fill_vector_parameters(
    bound: &mut VectorQuery,
    slots: &VectorParameters,
    params: &[Value],
) -> Result<(), UserParamError> {
    if let Some(index) = slots.vector {
        bound.query_vector = match param_at(params, index)? {
            Value::Vector(vector) => VectorSource::Literal(vector.clone()),
            other => {
                return type_mismatch("VECTOR SEARCH SIMILAR TO parameter must be a vector", other)
            }
        };
    }
    if let Some(index) = slots.limit {
        bound.k = match &whole_number(param_at(params, index)?) {
            Value::Integer(n) | Value::BigInt(n) if *n > 0 => *n as usize,
            Value::UnsignedInteger(n) if *n > 0 => *n as usize,
            other => {
                return type_mismatch(
                    "VECTOR SEARCH LIMIT parameter must be a whole number above 0",
                    other,
                )
            }
        };
    }
    if let Some(index) = slots.threshold {
        let raw = param_at(params, index)?;
        bound.threshold = Some(match filter_parameter_value(raw) {
            Ok(MetadataValue::Float(n)) => n as f32,
            Ok(MetadataValue::Integer(n)) => n as f32,
            _ => return type_mismatch("VECTOR SEARCH THRESHOLD parameter must be a number", raw),
        });
    }
    let mut remaining = slots.filter.as_slice();
    if let Some(filter) = &mut bound.filter {
        bind_filter_parameters(filter, &mut 0, &mut remaining, params)?;
    }
    crate::bail_if!(!remaining.is_empty(), UserParamError::UnsupportedShape);
    Ok(())
}

fn bind_filter_parameters(
    filter: &mut MetadataFilter,
    next: &mut usize,
    slots: &mut &[(usize, usize)],
    params: &[Value],
) -> Result<(), UserParamError> {
    let mut parameter = || {
        let position = *next;
        *next += 1;
        let (slot, index) = *slots.first()?;
        if slot != position {
            return None;
        }
        *slots = &slots[1..];
        Some(param_at(params, index))
    };
    match filter {
        MetadataFilter::Eq(_, value)
        | MetadataFilter::Ne(_, value)
        | MetadataFilter::Gt(_, value)
        | MetadataFilter::Gte(_, value)
        | MetadataFilter::Lt(_, value)
        | MetadataFilter::Lte(_, value) => {
            if let Some(given) = parameter() {
                *value = filter_parameter_value(given?)?;
            }
        }
        MetadataFilter::In(_, values) | MetadataFilter::NotIn(_, values) => {
            for value in values {
                if let Some(given) = parameter() {
                    *value = filter_parameter_value(given?)?;
                }
            }
        }
        MetadataFilter::Contains(_, text) => {
            if let Some(given) = parameter() {
                *text = expect_text(given?, "VECTOR SEARCH CONTAINS parameter must be a text")?;
            }
        }
        MetadataFilter::And(filters) | MetadataFilter::Or(filters) => {
            for filter in filters {
                bind_filter_parameters(filter, next, slots, params)?;
            }
        }
        MetadataFilter::Not(filter) => bind_filter_parameters(filter, next, slots, params)?,
        MetadataFilter::StartsWith(..)
        | MetadataFilter::EndsWith(..)
        | MetadataFilter::GeoRadius { .. }
        | MetadataFilter::Exists(_)
        | MetadataFilter::NotExists(_) => {}
    }
    Ok(())
}

fn filter_parameter_value(value: &Value) -> Result<MetadataValue, UserParamError> {
    Ok(match value {
        Value::Text(text) => MetadataValue::String(text.to_string()),
        Value::Integer(n) | Value::BigInt(n) => MetadataValue::Integer(*n),
        Value::UnsignedInteger(n) if i64::try_from(*n).is_ok() => MetadataValue::Integer(*n as i64),
        Value::Float(n) => MetadataValue::Float(*n),
        Value::DecimalText(n) if n.parse::<f64>().is_ok() => {
            MetadataValue::Float(n.parse().unwrap_or_default())
        }
        Value::Boolean(value) => MetadataValue::Bool(*value),
        other => {
            return type_mismatch(
                "VECTOR SEARCH WHERE parameter must be a text, a number or a boolean",
                other,
            )
        }
    })
}

pub fn bind_parameters(expr: &QueryExpr, params: &[Value]) -> Result<QueryExpr, BindError> {
    bind(expr, params)
}

fn whole_number(value: &Value) -> Value {
    match value {
        Value::Float(n) if n.fract() == 0.0 && n.abs() <= (1u64 << f64::MANTISSA_DIGITS) as f64 => {
            Value::Integer(*n as i64)
        }
        other => other.clone(),
    }
}

fn value_variant_name(value: &Value) -> &'static str {
    match value {
        Value::Null => "null",
        Value::Integer(_) => "integer",
        Value::UnsignedInteger(_) => "unsigned integer",
        Value::BigInt(_) => "bigint",
        Value::Float(_) => "float",
        Value::Text(_) => "text",
        Value::Boolean(_) => "boolean",
        Value::Vector(_) => "vector",
        Value::Json(_) => "json",
        Value::Blob(_) => "bytes",
        _ => "other",
    }
}

fn visit_projection_parameters<F: FnMut(&Expr)>(projection: &Projection, visit: &mut F) {
    match projection {
        Projection::Column(column) | Projection::Alias(column, _)
            if column.starts_with(reddb_rql::sql_lowering::PARAMETER_PROJECTION_PREFIX) =>
        {
            if let Some(index) = column
                .strip_prefix(reddb_rql::sql_lowering::PARAMETER_PROJECTION_PREFIX)
                .and_then(|index| index.parse().ok())
            {
                visit(&Expr::Parameter {
                    index,
                    span: Span::synthetic(),
                });
            }
        }
        Projection::Function(_, arguments) => {
            for argument in arguments {
                visit_projection_parameters(argument, visit);
            }
        }
        _ => {
            if let Some((expression, _)) = reddb_rql::sql_lowering::projection_to_expr(projection) {
                visit_expr(&expression, visit);
            }
        }
    }
}

pub fn visit_query_expr<F: FnMut(&Expr)>(expr: &QueryExpr, visit: &mut F) {
    match expr {
        QueryExpr::CreateTable(table) => {
            if let Some(source) = &table.as_select {
                visit_query_expr(&source.query, visit);
            }
        }
        QueryExpr::Function(command) => {
            if let FunctionCommand::Call { arguments, .. } = command.as_ref() {
                arguments.iter().for_each(|a| visit_expr(a, visit));
            }
        }
        QueryExpr::Table(q) => {
            for e in q
                .select_items
                .iter()
                .filter_map(|item| match item {
                    SelectItem::Expr { expr, .. } => Some(expr),
                    _ => None,
                })
                .chain(&q.where_expr)
                .chain(&q.group_by_exprs)
                .chain(&q.distinct_on)
                .chain(q.grouping_sets.iter().flatten())
                .chain(&q.having_expr)
                .chain(q.order_by.iter().filter_map(|c| c.expr.as_ref()))
            {
                visit_expr(e, visit);
            }
            match &q.source {
                Some(TableSource::Subquery(inner)) => visit_query_expr(inner, visit),
                Some(
                    TableSource::SetOperation { left, right, .. }
                    | TableSource::Recursive {
                        anchor: left,
                        term: right,
                        ..
                    },
                ) => {
                    visit_query_expr(left, visit);
                    visit_query_expr(right, visit);
                }
                Some(TableSource::Values { rows, .. }) => {
                    rows.iter().flatten().for_each(|e| visit_expr(e, visit));
                }
                Some(TableSource::Unnest { array, .. }) => visit_expr(array, visit),
                _ => {}
            }
        }
        QueryExpr::Graph(q) => {
            q.return_
                .iter()
                .for_each(|p| visit_projection_parameters(p, visit));
            if let Some(filter) = &q.filter {
                visit_expr(&reddb_rql::sql_lowering::filter_to_expr(filter), visit);
            }
        }
        QueryExpr::Join(q) => {
            visit_query_expr(&q.left, visit);
            visit_query_expr(&q.right, visit);
            if let Some(having) = &q.having {
                visit_expr(having, visit);
            }
            for item in &q.return_items {
                if let SelectItem::Expr { expr, .. } = item {
                    visit_expr(expr, visit);
                }
            }
            q.return_
                .iter()
                .for_each(|p| visit_projection_parameters(p, visit));
            if let Some(filter) = &q.filter {
                visit_expr(&reddb_rql::sql_lowering::filter_to_expr(filter), visit);
            }
            for clause in &q.order_by {
                if let Some(expression) = &clause.expr {
                    visit_expr(expression, visit);
                }
            }
        }
        QueryExpr::Hybrid(q) => visit_query_expr(&q.structured, visit),
        QueryExpr::Insert(q) => {
            if let Some(source) = &q.source {
                visit_query_expr(source, visit);
            }
            q.value_exprs
                .iter()
                .flatten()
                .for_each(|e| visit_expr(e, visit));
            if let Some(OnConflictClause {
                target_predicate,
                action,
                ..
            }) = &q.on_conflict
            {
                if let Some(target_pred) = target_predicate {
                    visit_expr(target_pred.as_ref(), visit);
                }
                if let OnConflictAction::DoUpdate {
                    assignments,
                    predicate,
                } = action
                {
                    assignments
                        .iter()
                        .map(|(_, e)| e)
                        .chain(predicate)
                        .for_each(|e| visit_expr(e, visit));
                }
            }
        }
        QueryExpr::Update(q) => {
            for e in q
                .order_by
                .iter()
                .filter_map(|c| c.expr.as_ref())
                .chain(q.assignment_exprs.iter().map(|(_, e)| e))
                .chain(
                    q.source
                        .as_ref()
                        .and_then(|s| s.merge_insert.as_ref())
                        .into_iter()
                        .flat_map(|i| i.values.iter()),
                )
                .chain(&q.where_expr)
            {
                visit_expr(e, visit);
            }
        }
        QueryExpr::Delete(q) => {
            if let Some(e) = &q.where_expr {
                visit_expr(e, visit);
            }
        }
        _ => {}
    }
}

pub use reddb_rql::ast::visit_expr;

#[cfg(test)]
mod tests {
    use super::*;
    use reddb_rql::ast::TableQuery;
    use reddb_rql::modes::parse_multi;
    fn parse(sql: &str) -> QueryExpr {
        parse_multi(sql).expect("")
    }
    fn bind_sql(sql: &str, params: &[Value]) -> QueryExpr {
        bind(&parse(sql), params).unwrap()
    }
    fn bind_table(sql: &str, params: &[Value]) -> TableQuery {
        let QueryExpr::Table(t) = bind_sql(sql, params) else {
            panic!();
        };
        t
    }
    fn bind_search_cmd(sql: &str, params: &[Value]) -> SearchCommand {
        let QueryExpr::SearchCommand(c) = bind_sql(sql, params) else {
            panic!();
        };
        c
    }
    fn assert_mismatch(sql: &str, params: &[Value], slot: &'static str, got: &'static str) {
        assert_eq!(
            bind(&parse(sql), params).unwrap_err(),
            UserParamError::TypeMismatch { slot, got }
        );
    }
    fn assert_mismatch_slot(sql: &str, params: &[Value], expected_slot: &'static str) {
        assert!(matches!(
            bind(&parse(sql), params).unwrap_err(),
            UserParamError::TypeMismatch { slot, .. } if slot == expected_slot
        ));
    }
    fn where_literals(table: &TableQuery) -> Vec<Value> {
        let mut literals = Vec::new();
        visit_expr(table.where_expr.as_ref().unwrap(), &mut |e| {
            if let Expr::Literal { value, .. } = e {
                literals.push(value.clone());
            }
        });
        literals
    }
    #[test]
    fn collect_indices_select_where() {
        let mut ix = collect_indices(&parse("SELECT * FROM users WHERE id = $1 AND name = $2"));
        ix.sort();
        assert_eq!(ix, vec![0, 1]);
    }
    #[test]
    fn scan_parameters_reports_index_and_span() {
        let sql = "SELECT * FROM users WHERE id = $1 AND name = $2";
        let params = scan_parameters(&parse(sql));
        assert_eq!(
            params.iter().map(|p| p.index).collect::<Vec<_>>(),
            vec![0, 1]
        );
        assert_eq!(
            sql[params[0].span.start.offset as usize..params[0].span.end.offset as usize].trim(),
            "$1"
        );
        assert_eq!(
            sql[params[1].span.start.offset as usize..params[1].span.end.offset as usize].trim(),
            "$2"
        );
    }
    #[test]
    fn validate_ok() {
        assert!(validate(&[0, 1], 2).is_ok());
        assert!(validate(&[0, 1, 0], 2).is_ok());
        assert!(validate(&[], 0).is_ok());
    }
    #[test]
    fn validate_arity_too_few() {
        assert_eq!(
            validate(&[0, 1], 1).unwrap_err(),
            UserParamError::Arity {
                expected: 2,
                got: 1
            }
        );
    }
    #[test]
    fn validate_arity_too_many() {
        assert_eq!(
            validate(&[0], 3).unwrap_err(),
            UserParamError::Arity {
                expected: 1,
                got: 3
            }
        );
    }
    #[test]
    fn validate_gap() {
        assert!(matches!(
            validate(&[0, 2], 3).unwrap_err(),
            UserParamError::Gap { missing: 2, .. }
        ));
    }
    #[test]
    fn bind_substitutes_int_param() {
        let t = bind_table("SELECT * FROM users WHERE id = $1", &[Value::Integer(42)]);
        let Expr::BinaryOp { rhs, .. } = t.where_expr.unwrap() else {
            panic!();
        };
        assert!(matches!(
            *rhs,
            Expr::Literal {
                value: Value::Integer(42),
                ..
            }
        ));
    }
    #[test]
    fn bound_in_subquery_retains_outer_parameter_numbering() {
        let values = [Value::text("rule"), Value::text("account")];
        let bound = bind_sql(
            "SELECT * FROM policy_rules WHERE policy_id IN (SELECT id FROM policies WHERE account_id = $2) AND id = $1",
            &values,
        );
        assert!(collect_indices(&bound).is_empty());
        let mut inspected_subquery = false;
        visit_query_expr(&bound, &mut |expr| {
            if let Expr::Subquery { query, .. } = expr {
                inspected_subquery = true;
                let QueryExpr::Table(table) = query.query.as_ref() else {
                    panic!();
                };
                let Some(Expr::BinaryOp { rhs, .. }) = &table.where_expr else {
                    panic!();
                };
                assert!(matches!(rhs.as_ref(), Expr::Literal { value, .. } if value == &values[1]));
            }
        });
        assert!(inspected_subquery);
    }
    #[test]
    fn failed_in_subquery_bind_rejects_the_query() {
        let query = parse(
            "SELECT * FROM policy_rules WHERE policy_id IN (SELECT id FROM policies LIMIT $1)",
        );
        assert!(bind(&query, &[Value::Boolean(true)]).is_err());
    }
    #[test]
    fn bind_substitutes_question_numbered_param() {
        let literals = where_literals(&bind_table(
            "SELECT * FROM users WHERE id = ?1 AND name = ?2",
            &[Value::Integer(42), Value::text("Alice")],
        ));
        assert!(literals.iter().any(|v| matches!(v, Value::Integer(42))));
        assert!(literals
            .iter()
            .any(|v| matches!(v, Value::Text(s) if s.as_ref() == "Alice")));
    }
    #[test]
    fn bind_substitutes_text_and_null() {
        let literals = where_literals(&bind_table(
            "SELECT * FROM users WHERE name = $1 AND deleted = $2",
            &[Value::text("Alice"), Value::Null],
        ));
        assert!(literals
            .iter()
            .any(|v| matches!(v, Value::Text(s) if s.as_ref() == "Alice")));
        assert!(literals.iter().any(|v| matches!(v, Value::Null)));
    }
    #[test]
    fn bind_search_similar_vector_param() {
        let SearchCommand::Similar {
            vector,
            vector_param,
            collection,
            limit,
            ..
        } = bind_search_cmd(
            "SEARCH SIMILAR $1 COLLECTION embeddings LIMIT 5",
            &[Value::Vector(vec![0.1, 0.2, 0.3])],
        )
        else {
            panic!();
        };
        assert_eq!(vector, vec![0.1f32, 0.2, 0.3]);
        assert_eq!(vector_param, None);
        assert_eq!(collection, "embeddings");
        assert_eq!(limit, 5);
    }
    fn bind_search(sql: &str, params: &[Value]) -> Result<QueryExpr, UserParamError> {
        let (parsed, vectors) = reddb_rql::parser::parse_for_binding(sql).expect(sql);
        bind_with_vectors(&parsed.query, &vectors, params)
    }
    #[test]
    fn vector_search_parameters_give_the_same_query_as_values_in_the_text() {
        let vector = Value::Vector(vec![0.5, -1.0]);
        let cases: [(&str, &str, Vec<Value>); 8] = [
            (
                "VECTOR SEARCH v SIMILAR TO $1",
                "VECTOR SEARCH v SIMILAR TO [0.5, -1.0]",
                vec![vector.clone()],
            ),
            (
                "VECTOR SEARCH v SIMILAR TO ? WHERE a = ? THRESHOLD ? LIMIT ?",
                "VECTOR SEARCH v SIMILAR TO [0.5, -1.0] WHERE a = 'x' THRESHOLD 0.25 LIMIT 3",
                vec![vector.clone(), Value::text("x"), Value::Float(0.25), Value::Integer(3)],
            ),
            (
                "VECTOR SEARCH v SIMILAR TO $3 WHERE (a <> 'k' OR b >= $2) AND c IN (1, $1, $2) AND d CONTAINS $4 K = $1",
                "VECTOR SEARCH v SIMILAR TO [0.5, -1.0] WHERE (a <> 'k' OR b >= 2.5) AND c IN (1, 7, 2.5) AND d CONTAINS 'mid' K = 7",
                vec![Value::Integer(7), Value::Float(2.5), vector.clone(), Value::text("mid")],
            ),
            (
                "VECTOR SEARCH v SIMILAR TO [0.5] WHERE a = $1 AND b NOT IN ($2, 'z') AND c < $1 MODE APPROXIMATE",
                "VECTOR SEARCH v SIMILAR TO [0.5] WHERE a = -4 AND b NOT IN (true, 'z') AND c < -4 MODE APPROXIMATE",
                vec![Value::Integer(-4), Value::Boolean(true)],
            ),
            (
                "VECTOR SEARCH v SIMILAR TO [0.5] WHERE a > $1 THRESHOLD $1",
                "VECTOR SEARCH v SIMILAR TO [0.5] WHERE a > 0.25 THRESHOLD 0.25",
                vec![Value::DecimalText("0.25".into())],
            ),
            (
                "VECTOR SEARCH v SIMILAR TO (SELECT e FROM t WHERE id = $1 LIMIT $2) LIMIT $2",
                "VECTOR SEARCH v SIMILAR TO (SELECT e FROM t WHERE id = 9 LIMIT 1) LIMIT 1",
                vec![Value::Integer(9), Value::Integer(1)],
            ),
            (
                "HYBRID SELECT * FROM t WHERE id = $1 VECTOR SEARCH v SIMILAR TO $2 WHERE a = $3 FUSION RRF(60)",
                "HYBRID SELECT * FROM t WHERE id = 9 VECTOR SEARCH v SIMILAR TO [0.5, -1.0] WHERE a = 'x' FUSION RRF(60)",
                vec![Value::Integer(9), vector.clone(), Value::text("x")],
            ),
            (
                "FROM t JOIN VECTOR SEARCH v SIMILAR TO $1 WHERE a = $2 AS near ON t.id = near.entity_id LIMIT 4",
                "FROM t JOIN VECTOR SEARCH v SIMILAR TO [0.5, -1.0] WHERE a = 'x' AS near ON t.id = near.entity_id LIMIT 4",
                vec![vector.clone(), Value::text("x")],
            ),
        ];
        for (with_parameters, with_values, params) in cases {
            let bound = bind_search(with_parameters, &params).expect(with_parameters);
            let clean = |query: &QueryExpr| strip_spans(&format!("{query:?}"));
            assert_eq!(clean(&bound), clean(&parse(with_values)));
        }
    }
    fn strip_spans(debug: &str) -> String {
        let mut out = String::new();
        let mut rest = debug;
        while let Some(at) = rest.find("Span {") {
            out.push_str(&rest[..at]);
            let mut depth = 0;
            let end = rest[at..]
                .char_indices()
                .find_map(|(i, c)| {
                    depth += i32::from(c == '{') - i32::from(c == '}');
                    (c == '}' && depth == 0).then_some(at + i + 1)
                })
                .expect("");
            rest = &rest[end..];
        }
        out + rest
    }
    #[test]
    fn vector_slots_follow_their_join_source_and_survive_rebinding() {
        let sql = "FROM (VECTOR SEARCH a SIMILAR TO [0.5]) AS x \
                   JOIN VECTOR SEARCH b SIMILAR TO $2 WHERE num = $1 AS y ON x.entity_id = y.entity_id";
        let (parsed, slots) = reddb_rql::parser::parse_for_binding(sql).expect(sql);
        assert_eq!(slots.searches().len(), 2);
        for year in [-2, 3, -4] {
            let values = [Value::Integer(year), Value::Vector(vec![0.75])];
            let bound = bind_with_vectors(&parsed.query, &slots, &values).expect(sql);
            let text = sql.replace("$1", &year.to_string()).replace("$2", "[0.75]");
            assert_eq!(
                strip_spans(&format!("{bound:?}")),
                strip_spans(&format!("{:?}", parse(&text)))
            );
        }
    }
    #[test]
    fn vector_search_refuses_values_of_the_wrong_type() {
        let vector = Value::Vector(vec![0.5]);
        for (sql, params, message) in [
            (
                "VECTOR SEARCH v SIMILAR TO $1",
                vec![Value::Null],
                "SIMILAR TO parameter must be a vector (got null)",
            ),
            (
                "VECTOR SEARCH v SIMILAR TO $1",
                vec![Value::text("[0.5]")],
                "SIMILAR TO parameter must be a vector (got text)",
            ),
            (
                "VECTOR SEARCH v SIMILAR TO $1 LIMIT $2",
                vec![vector.clone(), Value::Integer(0)],
                "LIMIT parameter must be a whole number above 0 (got integer)",
            ),
            (
                "VECTOR SEARCH v SIMILAR TO $1 THRESHOLD $2",
                vec![vector.clone(), Value::text("1")],
                "THRESHOLD parameter must be a number (got text)",
            ),
            (
                "VECTOR SEARCH v SIMILAR TO $1 WHERE a <> $2",
                vec![vector.clone(), Value::Null],
                "WHERE parameter must be a text, a number or a boolean (got null)",
            ),
            (
                "VECTOR SEARCH v SIMILAR TO $1 WHERE a CONTAINS $2",
                vec![vector.clone(), Value::Integer(1)],
                "CONTAINS parameter must be a text (got integer)",
            ),
            (
                "FROM t JOIN VECTOR SEARCH v SIMILAR TO $1 AS near ON t.id = near.entity_id",
                vec![Value::Null],
                "SIMILAR TO parameter must be a vector (got null)",
            ),
            (
                "VECTOR SEARCH v SIMILAR TO $1",
                vec![vector.clone(), Value::Integer(1)],
                "expects 1, got 2",
            ),
            (
                "VECTOR SEARCH v SIMILAR TO $1 LIMIT $2",
                vec![vector.clone()],
                "expects 2, got 1",
            ),
        ] {
            assert!(bind_search(sql, &params)
                .expect_err(sql)
                .to_string()
                .contains(message));
        }
        assert!(parse_multi("VECTOR SEARCH v SIMILAR TO $1 WHERE a = ?").is_err());
        let twice = parse("VECTOR SEARCH v SIMILAR TO [0.5] WHERE a = $1 WHERE b = 2");
        assert_eq!(collect_indices(&twice), Vec::<usize>::new());
    }
    #[test]
    fn bind_search_similar_limit_param() {
        assert!(matches!(
            bind_search_cmd(
                "SEARCH SIMILAR [0.1, 0.2] COLLECTION embeddings LIMIT $1",
                &[Value::Integer(25)],
            ),
            SearchCommand::Similar {
                limit: 25,
                limit_param: None,
                min_score_param: None,
                ..
            }
        ));
    }
    #[test]
    fn a_limit_takes_a_whole_float_only() {
        let q = parse("SELECT * FROM t LIMIT $1 OFFSET $2");
        let bound = bind_table(
            "SELECT * FROM t LIMIT $1 OFFSET $2",
            &[Value::Float(5.0), Value::Float(2.0)],
        );
        assert_eq!((bound.limit, bound.offset), (Some(5), Some(2)));
        assert!(bind(&q, &[Value::Float(5.5), Value::Integer(0)]).is_err());
        assert!(bind(&q, &[Value::Float(-5.0), Value::Integer(0)]).is_err());
        let q = parse("SEARCH SIMILAR [0.1, 0.2] COLLECTION embeddings LIMIT $1");
        assert!(bind(&q, &[Value::Float(5.0)]).is_ok());
        assert!(bind(&q, &[Value::Float(0.5)]).is_err());
    }
    #[test]
    fn bind_search_similar_min_score_param() {
        let SearchCommand::Similar {
            min_score,
            min_score_param,
            ..
        } = bind_search_cmd(
            "SEARCH SIMILAR [0.1, 0.2] COLLECTION embeddings MIN_SCORE $1",
            &[Value::Float(0.42)],
        )
        else {
            panic!();
        };
        assert!((min_score - 0.42_f32).abs() < 1e-6);
        assert_eq!(min_score_param, None);
    }
    #[test]
    fn bind_search_similar_limit_and_min_score_together() {
        let SearchCommand::Similar {
            limit,
            min_score,
            vector,
            vector_param,
            limit_param,
            min_score_param,
            ..
        } = bind_search_cmd(
            "SEARCH SIMILAR $1 COLLECTION embeddings LIMIT $2 MIN_SCORE $3",
            &[
                Value::Vector(vec![0.1, 0.2]),
                Value::Integer(7),
                Value::Float(0.9),
            ],
        )
        else {
            panic!();
        };
        assert_eq!(vector, vec![0.1_f32, 0.2]);
        assert_eq!(limit, 7);
        assert!((min_score - 0.9_f32).abs() < 1e-6);
        assert_eq!(
            (vector_param, limit_param, min_score_param),
            (None, None, None)
        );
    }
    #[test]
    fn bind_ask_question_param() {
        let QueryExpr::Ask(ask) = bind_sql(
            "ASK $1 USING openai LIMIT 1",
            &[Value::text("why did incident FDD-12313 fail?")],
        ) else {
            panic!();
        };
        assert_eq!(ask.question, "why did incident FDD-12313 fail?");
        assert_eq!(ask.question_param, None);
        assert_eq!(ask.provider.as_deref(), Some("openai"));
    }
    macro_rules! mismatch_tests {
        ($($name:ident => $sql:expr, $param:expr, $slot:expr, $got:expr;)*) => {
            $(#[test] fn $name() { assert_mismatch($sql, &[$param], $slot, $got); })*
        };
    }
    macro_rules! search_limit_tests {
        (@one $ok:ident, $zero:ident, $bad:ident, $sql_ok:literal, $sql_err:literal, $n:literal, $var:ident, $f:ident, $p:ident, $slot:literal) => {
            #[test]
            fn $ok() {
                match bind_search_cmd($sql_ok, &[Value::Integer($n)]) {
                    SearchCommand::$var { $f: $n, $p: None, .. } => {}
                    other => panic!("{other:?}"),
                }
            }
            #[test]
            fn $zero() {
                assert_mismatch_slot($sql_err, &[Value::Integer(0)], concat!($slot, " (must be > 0)"));
            }
            #[test]
            fn $bad() {
                assert_mismatch($sql_err, &[Value::text("five")], $slot, "text");
            }
        };
        (@entry $ok:ident, $zero:ident, $bad:ident => $sql:literal; $n:literal, $var:ident, $slot:literal) => {
            search_limit_tests!(@one $ok, $zero, $bad, $sql, $sql, $n, $var, limit, limit_param, $slot);
        };
        (@entry $ok:ident, $zero:ident, $bad:ident => $sql:literal; $n:literal, $var:ident($f:ident, $p:ident), $slot:literal) => {
            search_limit_tests!(@one $ok, $zero, $bad, $sql, $sql, $n, $var, $f, $p, $slot);
        };
        (@entry $ok:ident, $zero:ident, $bad:ident => $sql_ok:literal | $sql_err:literal; $n:literal, $var:ident, $slot:literal) => {
            search_limit_tests!(@one $ok, $zero, $bad, $sql_ok, $sql_err, $n, $var, limit, limit_param, $slot);
        };
        ($({ $($entry:tt)+ })*) => {
            $(search_limit_tests!(@entry $($entry)+);)*
        };
    }
    mismatch_tests! {
        bind_ask_question_param_rejects_non_text => "ASK $1 USING openai LIMIT 1", Value::Integer(42), "ASK question parameter", "integer";
        bind_search_similar_limit_rejects_non_integer => "SEARCH SIMILAR [0.1] COLLECTION e LIMIT $1", Value::text("five"), "SEARCH SIMILAR LIMIT parameter", "text";
        bind_search_similar_min_score_rejects_non_numeric => "SEARCH SIMILAR [0.1] COLLECTION e MIN_SCORE $1", Value::Vector(vec![1.0]), "SEARCH SIMILAR MIN_SCORE parameter", "vector";
        bind_search_similar_rejects_non_vector_param => "SEARCH SIMILAR $1 COLLECTION embeddings", Value::Integer(42), "SEARCH SIMILAR vector parameter", "integer";
        bind_search_text_query_rejects_non_text => "SEARCH TEXT $1 COLLECTION docs LIMIT 10", Value::Integer(42), "SEARCH TEXT query parameter", "integer";
        bind_search_similar_text_rejects_non_text => "SEARCH SIMILAR TEXT $1 COLLECTION docs", Value::Integer(42), "SEARCH SIMILAR TEXT parameter", "integer";
        bind_select_limit_rejects_non_integer => "SELECT * FROM users LIMIT $1", Value::text("ten"), "SELECT LIMIT parameter", "text";
    }
    #[test]
    fn bind_search_similar_limit_rejects_zero_or_negative() {
        for v in [0, -3] {
            assert_mismatch_slot(
                "SEARCH SIMILAR [0.1] COLLECTION e LIMIT $1",
                &[Value::Integer(v)],
                "SEARCH SIMILAR LIMIT parameter (must be > 0)",
            );
        }
    }
    #[test]
    fn bind_search_similar_empty_vector_param() {
        assert!(matches!(
            bind_search_cmd("SEARCH SIMILAR $1 COLLECTION embeddings", &[Value::Vector(vec![])]),
            SearchCommand::Similar { vector, .. } if vector.is_empty()
        ));
    }
    #[test]
    fn bind_parameters_substitutes_all_wire_value_variants() {
        let q = parse(
            "INSERT INTO value_params \
             (n, ok, count, score, name, payload, dense, body, seen_at, ident) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)",
        );
        let params = vec![
            Value::Null,
            Value::Boolean(true),
            Value::Integer(42),
            Value::Float(1.5),
            Value::text("alice"),
            Value::Blob(vec![0, 1, 2]),
            Value::Vector(vec![0.25, 0.5]),
            Value::Json(br#"{"a":1}"#.to_vec()),
            Value::Timestamp(1_700_000_000),
            Value::Uuid([1_u8; 16]),
        ];
        let QueryExpr::Insert(insert) = bind_parameters(&q, &params).unwrap() else {
            panic!();
        };
        assert_eq!(insert.values, vec![params]);
    }
    #[test]
    fn bind_parameters_reuses_duplicate_index() {
        let q = parse("SELECT * FROM users WHERE id = $1 OR manager_id = $1");
        let QueryExpr::Table(table) = bind_parameters(&q, &[Value::Integer(7)]).unwrap() else {
            panic!();
        };
        assert!(table.where_expr.is_some());
        assert_eq!(
            collect_indices(&QueryExpr::Table(table)),
            Vec::<usize>::new()
        );
    }
    search_limit_tests! {
        { bind_search_hybrid_limit_param, bind_search_hybrid_limit_rejects_zero, bind_search_hybrid_limit_rejects_non_integer => "SEARCH HYBRID SIMILAR [0.1, 0.2] TEXT 'q' COLLECTION svc LIMIT $1" | "SEARCH HYBRID TEXT 'q' COLLECTION svc LIMIT $1"; 30, Hybrid, "SEARCH HYBRID LIMIT parameter" }
        { bind_search_spatial_nearest_k_param, bind_search_spatial_nearest_k_rejects_zero, bind_search_spatial_nearest_k_rejects_non_integer => "SEARCH SPATIAL NEAREST 40.7128 74.0060 K $1 COLLECTION sites COLUMN location"; 7, SpatialNearest(k, k_param), "SEARCH SPATIAL NEAREST K parameter" }
        { bind_search_text_limit_param, bind_search_text_limit_rejects_zero, bind_search_text_limit_rejects_non_integer => "SEARCH TEXT 'hello' COLLECTION docs LIMIT $1"; 15, Text, "SEARCH TEXT LIMIT parameter" }
        { bind_search_multimodal_limit_param, bind_search_multimodal_limit_rejects_zero, bind_search_multimodal_limit_rejects_non_integer => "SEARCH MULTIMODAL 'user:123' COLLECTION people LIMIT $1" | "SEARCH MULTIMODAL 'k' COLLECTION people LIMIT $1"; 40, Multimodal, "SEARCH MULTIMODAL LIMIT parameter" }
        { bind_search_index_limit_param, bind_search_index_limit_rejects_zero, bind_search_index_limit_rejects_non_integer => "SEARCH INDEX cpf VALUE '000.000.000-00' COLLECTION people LIMIT $1" | "SEARCH INDEX cpf VALUE 'x' COLLECTION people LIMIT $1"; 50, Index, "SEARCH INDEX LIMIT parameter" }
        { bind_search_context_limit_param, bind_search_context_limit_rejects_zero, bind_search_context_limit_rejects_non_integer => "SEARCH CONTEXT 'hello' COLLECTION docs LIMIT $1"; 60, Context, "SEARCH CONTEXT LIMIT parameter" }
        { bind_search_spatial_radius_limit_param, bind_search_spatial_radius_limit_rejects_zero, bind_search_spatial_radius_limit_rejects_non_integer => "SEARCH SPATIAL RADIUS 48.8566 2.3522 10.0 COLLECTION sites COLUMN location LIMIT $1"; 50, SpatialRadius, "SEARCH SPATIAL RADIUS LIMIT parameter" }
        { bind_search_spatial_bbox_limit_param, bind_search_spatial_bbox_limit_rejects_zero, bind_search_spatial_bbox_limit_rejects_non_integer => "SEARCH SPATIAL BBOX 0.0 0.0 1.0 1.0 COLLECTION sites COLUMN location LIMIT $1"; 50, SpatialBbox, "SEARCH SPATIAL BBOX LIMIT parameter" }
    }
    #[test]
    fn bind_search_hybrid_k_param() {
        assert!(matches!(
            bind_search_cmd(
                "SEARCH HYBRID TEXT 'q' COLLECTION svc K $1",
                &[Value::Integer(7)]
            ),
            SearchCommand::Hybrid {
                limit: 7,
                limit_param: None,
                ..
            }
        ));
    }
    #[test]
    fn bind_search_text_query_param() {
        assert!(matches!(
            bind_search_cmd("SEARCH TEXT $1 COLLECTION docs LIMIT 50", &[Value::text("reddb")]),
            SearchCommand::Text { query, collection, limit: 50, query_param: None, limit_param: None, .. }
                if query == "reddb" && collection.as_deref() == Some("docs")
        ));
    }
    #[test]
    fn bind_search_text_query_and_limit_params() {
        assert!(matches!(
            bind_search_cmd(
                "SEARCH TEXT $1 COLLECTION docs LIMIT $2",
                &[Value::text("passport renewal"), Value::Integer(25)],
            ),
            SearchCommand::Text { query, limit: 25, query_param: None, limit_param: None, .. }
                if query == "passport renewal"
        ));
    }
    #[test]
    fn bind_search_similar_text_param() {
        assert!(matches!(
            bind_search_cmd(
                "SEARCH SIMILAR TEXT $1 COLLECTION docs LIMIT 5 USING openai",
                &[Value::text("find vulnerabilities")],
            ),
            SearchCommand::Similar {
                vector, text, text_param: None, collection, limit: 5, provider, ..
            } if vector.is_empty()
                && text.as_deref() == Some("find vulnerabilities")
                && collection == "docs"
                && provider.as_deref() == Some("openai")
        ));
    }
    #[test]
    fn bind_search_similar_text_with_limit_param() {
        assert!(matches!(
            bind_search_cmd(
                "SEARCH SIMILAR TEXT $1 COLLECTION docs LIMIT $2",
                &[Value::text("hello"), Value::Integer(11)],
            ),
            SearchCommand::Similar {
                text,
                text_param: None,
                limit: 11,
                limit_param: None,
                ..
            } if text.as_deref() == Some("hello")
        ));
    }
    #[test]
    fn bind_insert_values_with_vector_param() {
        let QueryExpr::Insert(insert) = bind_sql(
            "INSERT INTO embeddings (dense, content) VALUES ($1, $2)",
            &[Value::Vector(vec![0.1, 0.2, 0.3]), Value::text("doc text")],
        ) else {
            panic!();
        };
        assert_eq!(insert.values.len(), 1);
        assert_eq!(insert.values[0].len(), 2);
        assert!(
            matches!(insert.values[0][0], Value::Vector(ref v) if v == &vec![0.1f32, 0.2, 0.3])
        );
        assert!(matches!(insert.values[0][1], Value::Text(ref s) if s.as_ref() == "doc text"));
        assert!(matches!(
            &insert.value_exprs[0][0],
            Expr::Literal {
                value: Value::Vector(_),
                ..
            }
        ));
    }
    #[test]
    fn bind_insert_on_conflict_update_assignment_param() {
        let QueryExpr::Insert(insert) = bind_sql(
            "INSERT INTO users (email, name) VALUES ($1, $2) \
             ON CONFLICT (email) DO UPDATE SET name = $3",
            &[
                Value::text("ada@example.com"),
                Value::text("Ada"),
                Value::text("Grace"),
            ],
        ) else {
            panic!();
        };
        let Some(OnConflictClause {
            action: OnConflictAction::DoUpdate { assignments, .. },
            ..
        }) = insert.on_conflict
        else {
            panic!();
        };
        assert!(matches!(
            assignments.as_slice(),
            [(column, Expr::Literal { value: Value::Text(value), .. })]
                if column == "name" && value.as_ref() == "Grace"
        ));
    }
    #[test]
    fn bind_insert_arity_mismatch() {
        assert_eq!(
            bind(
                &parse("INSERT INTO t (a, b) VALUES ($1, $2)"),
                &[Value::Integer(1)]
            )
            .unwrap_err(),
            UserParamError::Arity {
                expected: 2,
                got: 1
            }
        );
    }
    #[test]
    fn bind_update_assignments_and_where_params() {
        let QueryExpr::Update(update) = bind_sql(
            "UPDATE users SET age = $1, active = $2 WHERE name = $3",
            &[
                Value::Integer(31),
                Value::Boolean(true),
                Value::text("Alice"),
            ],
        ) else {
            panic!();
        };
        assert_eq!(update.assignments.len(), 2);
        assert!(matches!(update.assignments[0].1, Value::Integer(31)));
        assert!(matches!(update.assignments[1].1, Value::Boolean(true)));
        assert!(update.where_expr.is_some());
        assert!(update.filter.is_some());
    }
    #[test]
    fn bind_delete_where_param() {
        let QueryExpr::Delete(delete) = bind_sql(
            "DELETE FROM users WHERE active = $1",
            &[Value::Boolean(false)],
        ) else {
            panic!();
        };
        assert!(delete.where_expr.is_some());
        assert!(delete.filter.is_some());
    }
    #[test]
    fn bind_select_limit_param() {
        let t = bind_table("SELECT * FROM users LIMIT $1", &[Value::Integer(7)]);
        assert_eq!(
            (t.limit, t.limit_param, t.offset, t.offset_param),
            (Some(7), None, None, None)
        );
    }
    #[test]
    fn bind_select_offset_param() {
        let t = bind_table(
            "SELECT * FROM users LIMIT 10 OFFSET $1",
            &[Value::Integer(20)],
        );
        assert_eq!(
            (t.limit, t.offset, t.offset_param),
            (Some(10), Some(20), None)
        );
    }
    #[test]
    fn bind_select_limit_and_offset_params_together() {
        let t = bind_table(
            "SELECT * FROM users WHERE id = $1 LIMIT $2 OFFSET $3",
            &[Value::Integer(5), Value::Integer(10), Value::Integer(20)],
        );
        assert_eq!(
            (t.limit, t.offset, t.limit_param, t.offset_param),
            (Some(10), Some(20), None, None)
        );
        assert!(t.where_expr.is_some());
    }
    #[test]
    fn bind_select_offset_zero_is_valid() {
        let t = bind_table(
            "SELECT * FROM users LIMIT 10 OFFSET $1",
            &[Value::Integer(0)],
        );
        assert_eq!(t.offset, Some(0));
    }
    #[test]
    fn bind_select_limit_accepts_zero_and_rejects_negative() {
        assert_eq!(
            bind_table("SELECT * FROM users LIMIT $1", &[Value::Integer(0)]).limit,
            Some(0)
        );
        assert_mismatch_slot(
            "SELECT * FROM users LIMIT $1",
            &[Value::Integer(-1)],
            "SELECT LIMIT parameter (must be >= 0)",
        );
    }
    #[test]
    fn bind_select_offset_rejects_negative() {
        assert_mismatch_slot(
            "SELECT * FROM users LIMIT 10 OFFSET $1",
            &[Value::Integer(-1)],
            "SELECT OFFSET parameter (must be >= 0)",
        );
    }
    #[test]
    fn bind_no_params_is_noop() {
        assert!(matches!(
            bind_sql("SELECT * FROM users", &[]),
            QueryExpr::Table(_)
        ));
    }
}
