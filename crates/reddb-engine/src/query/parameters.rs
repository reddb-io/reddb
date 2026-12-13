//! User-supplied positional parameter binding for `$N` placeholders.
//!
//! Tracer-bullet half of issue #353. The parser emits `Expr::Parameter`
//! nodes when it sees `$N`; this module validates that the indices form
//! a contiguous 0-based range and substitutes the user-provided values
//! into the AST. Type validation is delegated to the existing engine
//! type checker, which runs on the substituted literals downstream.

use crate::query::planning::shape::bind_user_param_query;
use reddb_rql::ast::{Expr, QueryExpr, SearchCommand, Span};
use reddb_rql::sql_lowering::{expr_to_filter, fold_expr_to_value};
use reddb_types::Value;

/// One parameter placeholder found in the parsed query AST.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ParameterRef {
    /// Zero-based index into the caller-supplied parameter slice.
    pub index: usize,
    /// Source span of the placeholder token.
    pub span: Span,
}

/// Recursively check whether `expr` contains any `Expr::Parameter` node.
/// Used by the INSERT parser to know when to defer literal folding to
/// the user_params binder.
///
/// The implementation moved with the parser family into `reddb-io-rql`
/// (#1103, ADR 0053) — it is pure `Expr`-tree walking and depends only on
/// the AST that already lives in the crate. This re-export keeps the
/// historical `storage::query::user_params::expr_contains_parameter` path
/// resolving for the binder's call-sites.
pub use reddb_rql::sql_lowering::expr_contains_parameter;

fn param_at(params: &[Value], index: usize) -> Result<&Value, UserParamError> {
    params.get(index).ok_or(UserParamError::Arity {
        expected: index + 1,
        got: params.len(),
    })
}

fn substitute_exprs(exprs: Vec<Expr>, params: &[Value]) -> Result<Vec<Expr>, UserParamError> {
    exprs
        .into_iter()
        .map(|e| substitute_params_in_expr(e, params))
        .collect()
}

/// Substitute every `Expr::Parameter { index }` in `expr` with
/// `Expr::Literal { value: params[index] }`. Used by INSERT binding,
/// which must hand a fully literal AST to `fold_expr_to_value`.
fn substitute_params_in_expr(expr: Expr, params: &[Value]) -> Result<Expr, UserParamError> {
    match expr {
        Expr::Parameter { index, span } => Ok(Expr::Literal {
            value: param_at(params, index)?.clone(),
            span,
        }),
        Expr::Literal { .. } | Expr::Column { .. } => Ok(expr),
        Expr::BinaryOp { op, lhs, rhs, span } => Ok(Expr::BinaryOp {
            op,
            lhs: Box::new(substitute_params_in_expr(*lhs, params)?),
            rhs: Box::new(substitute_params_in_expr(*rhs, params)?),
            span,
        }),
        Expr::UnaryOp { op, operand, span } => Ok(Expr::UnaryOp {
            op,
            operand: Box::new(substitute_params_in_expr(*operand, params)?),
            span,
        }),
        Expr::Cast {
            inner,
            target,
            span,
        } => Ok(Expr::Cast {
            inner: Box::new(substitute_params_in_expr(*inner, params)?),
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
        } => {
            let new_branches = branches
                .into_iter()
                .map(|(c, v)| {
                    Ok((
                        substitute_params_in_expr(c, params)?,
                        substitute_params_in_expr(v, params)?,
                    ))
                })
                .collect::<Result<Vec<_>, UserParamError>>()?;
            let new_else = else_
                .map(|e| substitute_params_in_expr(*e, params).map(Box::new))
                .transpose()?;
            Ok(Expr::Case {
                branches: new_branches,
                else_: new_else,
                span,
            })
        }
        Expr::IsNull {
            operand,
            negated,
            span,
        } => Ok(Expr::IsNull {
            operand: Box::new(substitute_params_in_expr(*operand, params)?),
            negated,
            span,
        }),
        Expr::InList {
            target,
            values,
            negated,
            span,
        } => Ok(Expr::InList {
            target: Box::new(substitute_params_in_expr(*target, params)?),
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
            target: Box::new(substitute_params_in_expr(*target, params)?),
            low: Box::new(substitute_params_in_expr(*low, params)?),
            high: Box::new(substitute_params_in_expr(*high, params)?),
            negated,
            span,
        }),
        Expr::Subquery { mut query, span } => {
            query.query = Box::new(bind_available_parameters(&query.query, params)?);
            Ok(Expr::Subquery { query, span })
        }
        // Window function calls don't appear in INSERT VALUES contexts, but
        // forward parameter substitution into args / partition / order keys.
        Expr::WindowFunctionCall {
            name,
            args,
            window,
            span,
        } => {
            let new_order = window
                .order_by
                .into_iter()
                .map(|o| {
                    Ok(reddb_rql::ast::WindowOrderItem {
                        expr: substitute_params_in_expr(o.expr, params)?,
                        ascending: o.ascending,
                        nulls_first: o.nulls_first,
                    })
                })
                .collect::<Result<Vec<_>, UserParamError>>()?;
            Ok(Expr::WindowFunctionCall {
                name,
                args: substitute_exprs(args, params)?,
                window: reddb_rql::ast::WindowSpec {
                    partition_by: substitute_exprs(window.partition_by, params)?,
                    order_by: new_order,
                    frame: window.frame,
                },
                span,
            })
        }
    }
}

/// Errors surfaced when binding fails. The wire layer turns these into
/// `QUERY_ERROR` / `INVALID_PARAMS` responses.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum UserParamError {
    /// Caller supplied fewer or more values than the SQL references.
    /// `expected` is the highest `$N` index in the SQL (so a SQL using
    /// `$1` and `$3` reports `expected = 3`).
    #[error("wrong number of parameters: SQL expects {expected}, got {got}")]
    Arity { expected: usize, got: usize },
    /// SQL uses `$1` and `$3` but not `$2` — placeholder indices must
    /// be a contiguous run starting from 1.
    #[error("parameter $`{missing}` is missing (max index used is ${max}) — `$N` indices must be contiguous starting at $1")]
    Gap { missing: usize, max: usize },
    /// The runtime accepts only `QueryExpr` variants supported by the
    /// shape binder (Table / Join / Graph / Path / Vector / Hybrid).
    /// Other shapes (DDL, KV ops, etc.) cannot carry placeholders in
    /// the tracer-bullet scope.
    #[error("this query shape does not support `$N` parameters in the tracer-bullet slice")]
    UnsupportedShape,
    /// A parameter was supplied in a slot that requires a specific type
    /// (e.g. a vector slot received a string). `slot` describes the
    /// context, `got` describes the user-supplied value's variant.
    #[error("parameter type mismatch: {slot} (got {got})")]
    TypeMismatch {
        slot: &'static str,
        got: &'static str,
    },
}

/// Public bind error alias matching the parameter-contract ADR wording.
pub type BindError = UserParamError;

/// Walk `expr`, collecting parameter placeholders that carry source spans.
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

/// Walk `expr`, collect every `Expr::Parameter { index }` encountered.
/// Also picks up parameter slots that live outside the `Expr` tree —
/// today only the vector slot of `SEARCH SIMILAR $N` (see #355).
pub fn collect_indices(expr: &QueryExpr) -> Vec<usize> {
    let mut out: Vec<usize> = scan_parameters(expr).into_iter().map(|p| p.index).collect();
    collect_non_expr_indices(expr, &mut out);
    out
}

/// Parameter slots that live on AST nodes outside the `Expr` tree
/// (e.g. `SearchCommand::Similar { vector_param }`).
fn collect_non_expr_indices(expr: &QueryExpr, out: &mut Vec<usize>) {
    visit_query_expr(expr, &mut |part| {
        if let Expr::Subquery { query, .. } = part {
            collect_non_expr_indices(&query.query, out);
        }
    });
    match expr {
        QueryExpr::SearchCommand(cmd) => match cmd {
            SearchCommand::Similar {
                vector_param,
                limit_param,
                min_score_param,
                text_param,
                ..
            } => out.extend(
                [vector_param, limit_param, min_score_param, text_param]
                    .into_iter()
                    .flatten()
                    .copied(),
            ),
            SearchCommand::Hybrid { limit_param, .. }
            | SearchCommand::SpatialRadius { limit_param, .. }
            | SearchCommand::SpatialBbox { limit_param, .. }
            | SearchCommand::SpatialWithinPolygon { limit_param, .. }
            | SearchCommand::Text { limit_param, .. }
            | SearchCommand::Multimodal { limit_param, .. }
            | SearchCommand::Index { limit_param, .. }
            | SearchCommand::Context { limit_param, .. } => out.extend(*limit_param),
            SearchCommand::SpatialNearest { k_param, .. } => out.extend(*k_param),
        },
        QueryExpr::Table(q) => out.extend([q.limit_param, q.offset_param].into_iter().flatten()),
        QueryExpr::Join(q) => out.extend([q.limit_param, q.offset_param].into_iter().flatten()),
        QueryExpr::Ask(q) => out.extend(q.question_param),
        _ => {}
    }
}

/// Validate that the indices used by the SQL match the caller's
/// supplied params (contiguous from 0, length match).
pub fn validate(indices: &[usize], param_count: usize) -> Result<(), UserParamError> {
    let max_used = indices.iter().copied().max();
    let expected = max_used.map_or(0, |m| m + 1);
    if expected != param_count {
        return Err(UserParamError::Arity {
            expected,
            got: param_count,
        });
    }
    if let Some(max) = max_used {
        let mut seen = vec![false; max + 1];
        for &i in indices {
            seen[i] = true;
        }
        for (i, used) in seen.iter().enumerate() {
            if !used {
                return Err(UserParamError::Gap {
                    missing: i + 1,
                    max: max + 1,
                });
            }
        }
    }
    Ok(())
}

/// One-shot helper: validate arity/gaps then substitute the values.
pub fn bind(expr: &QueryExpr, params: &[Value]) -> Result<QueryExpr, UserParamError> {
    let indices = collect_indices(expr);
    validate(&indices, params.len())?;
    bind_validated_parameters(expr, params, !indices.is_empty())
}

/// A stored-function statement may use only a subset of its function's arguments.
/// The function signature owns arity; individual references still need bounds checks.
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

fn bind_positive_usize(
    target: &mut usize,
    param: &mut Option<usize>,
    params: &[Value],
    slot: &'static str,
    positive_slot: &'static str,
) -> Result<(), UserParamError> {
    let Some(idx) = param.take() else {
        return Ok(());
    };
    let value = param_at(params, idx)?;
    *target = match value {
        Value::Integer(n) if *n > 0 => *n as usize,
        Value::UnsignedInteger(n) if *n > 0 => *n as usize,
        Value::BigInt(n) if *n > 0 => *n as usize,
        Value::Integer(_) | Value::UnsignedInteger(_) | Value::BigInt(_) => {
            return Err(UserParamError::TypeMismatch {
                slot: positive_slot,
                got: value_variant_name(value),
            });
        }
        other => {
            return Err(UserParamError::TypeMismatch {
                slot,
                got: value_variant_name(other),
            });
        }
    };
    Ok(())
}

fn bind_non_negative_u64(
    target: &mut Option<u64>,
    param: &mut Option<usize>,
    params: &[Value],
    slot: &'static str,
    non_negative_slot: &'static str,
) -> Result<(), UserParamError> {
    let Some(idx) = param.take() else {
        return Ok(());
    };
    let value = param_at(params, idx)?;
    *target = match value {
        Value::Null => None,
        Value::Integer(n) | Value::BigInt(n) if *n >= 0 => Some(*n as u64),
        Value::UnsignedInteger(n) => Some(*n),
        Value::Integer(_) | Value::BigInt(_) => {
            return Err(UserParamError::TypeMismatch {
                slot: non_negative_slot,
                got: value_variant_name(value),
            });
        }
        other => {
            return Err(UserParamError::TypeMismatch {
                slot,
                got: value_variant_name(other),
            });
        }
    };
    Ok(())
}

fn bind_search_command(
    cmd: &SearchCommand,
    params: &[Value],
) -> Result<SearchCommand, UserParamError> {
    let mut bound = cmd.clone();
    match &mut bound {
        SearchCommand::Similar {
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
                match param_at(params, idx)? {
                    Value::Vector(v) => *vector = v.clone(),
                    other => {
                        return Err(UserParamError::TypeMismatch {
                            slot: "SEARCH SIMILAR vector parameter",
                            got: value_variant_name(other),
                        });
                    }
                }
            }
            bind_positive_usize(
                limit,
                limit_param,
                params,
                "SEARCH SIMILAR LIMIT parameter",
                "SEARCH SIMILAR LIMIT parameter (must be > 0)",
            )?;
            if let Some(idx) = min_score_param.take() {
                *min_score = match param_at(params, idx)? {
                    Value::Float(f) => *f as f32,
                    Value::Integer(n) => *n as f32,
                    Value::UnsignedInteger(n) => *n as f32,
                    Value::BigInt(n) => *n as f32,
                    other => {
                        return Err(UserParamError::TypeMismatch {
                            slot: "SEARCH SIMILAR MIN_SCORE parameter",
                            got: value_variant_name(other),
                        });
                    }
                };
            }
            if let Some(idx) = text_param.take() {
                match param_at(params, idx)? {
                    Value::Text(s) => *text = Some(s.to_string()),
                    other => {
                        return Err(UserParamError::TypeMismatch {
                            slot: "SEARCH SIMILAR TEXT parameter",
                            got: value_variant_name(other),
                        });
                    }
                }
            }
        }
        SearchCommand::Hybrid {
            limit, limit_param, ..
        } => bind_positive_usize(
            limit,
            limit_param,
            params,
            "SEARCH HYBRID LIMIT parameter",
            "SEARCH HYBRID LIMIT parameter (must be > 0)",
        )?,
        SearchCommand::SpatialNearest { k, k_param, .. } => bind_positive_usize(
            k,
            k_param,
            params,
            "SEARCH SPATIAL NEAREST K parameter",
            "SEARCH SPATIAL NEAREST K parameter (must be > 0)",
        )?,
        SearchCommand::SpatialRadius {
            limit, limit_param, ..
        } => bind_positive_usize(
            limit,
            limit_param,
            params,
            "SEARCH SPATIAL RADIUS LIMIT parameter",
            "SEARCH SPATIAL RADIUS LIMIT parameter (must be > 0)",
        )?,
        SearchCommand::SpatialBbox {
            limit, limit_param, ..
        } => bind_positive_usize(
            limit,
            limit_param,
            params,
            "SEARCH SPATIAL BBOX LIMIT parameter",
            "SEARCH SPATIAL BBOX LIMIT parameter (must be > 0)",
        )?,
        SearchCommand::SpatialWithinPolygon {
            limit, limit_param, ..
        } => bind_positive_usize(
            limit,
            limit_param,
            params,
            "SEARCH SPATIAL WITHIN POLYGON LIMIT parameter",
            "SEARCH SPATIAL WITHIN POLYGON LIMIT parameter (must be > 0)",
        )?,
        SearchCommand::Text {
            limit, limit_param, ..
        } => bind_positive_usize(
            limit,
            limit_param,
            params,
            "SEARCH TEXT LIMIT parameter",
            "SEARCH TEXT LIMIT parameter (must be > 0)",
        )?,
        SearchCommand::Multimodal {
            limit, limit_param, ..
        } => bind_positive_usize(
            limit,
            limit_param,
            params,
            "SEARCH MULTIMODAL LIMIT parameter",
            "SEARCH MULTIMODAL LIMIT parameter (must be > 0)",
        )?,
        SearchCommand::Index {
            limit, limit_param, ..
        } => bind_positive_usize(
            limit,
            limit_param,
            params,
            "SEARCH INDEX LIMIT parameter",
            "SEARCH INDEX LIMIT parameter (must be > 0)",
        )?,
        SearchCommand::Context {
            limit, limit_param, ..
        } => bind_positive_usize(
            limit,
            limit_param,
            params,
            "SEARCH CONTEXT LIMIT parameter",
            "SEARCH CONTEXT LIMIT parameter (must be > 0)",
        )?,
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

    if let QueryExpr::Function(command) = expr {
        if let reddb_rql::stored_function::FunctionCommand::Call { name, arguments } =
            command.as_ref()
        {
            return Ok(QueryExpr::Function(Box::new(
                reddb_rql::stored_function::FunctionCommand::Call {
                    name: name.clone(),
                    arguments: substitute_exprs(arguments.clone(), params)?,
                },
            )));
        }
    }

    if let QueryExpr::SearchCommand(cmd) = expr {
        return Ok(QueryExpr::SearchCommand(bind_search_command(cmd, params)?));
    }

    if let QueryExpr::Insert(insert) = expr {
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
                    .map(reddb_rql::sql_lowering::fold_insert_template_value)
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(|_| UserParamError::UnsupportedShape)
            })
            .collect::<Result<Vec<_>, _>>()?;
        if let Some(reddb_rql::ast::OnConflictClause {
            action:
                reddb_rql::ast::OnConflictAction::DoUpdate {
                    assignments,
                    predicate,
                },
            ..
        }) = &mut bound.on_conflict
        {
            for (_, assignment) in assignments {
                *assignment = substitute_params_in_expr(assignment.clone(), params)?;
            }
            if let Some(predicate) = predicate {
                *predicate = substitute_params_in_expr(predicate.clone(), params)?;
            }
        }
        bound.value_exprs = new_exprs;
        bound.values = new_values;
        return Ok(QueryExpr::Insert(bound));
    }

    if let QueryExpr::Update(update) = expr {
        let mut bound = update.clone();
        let assignment_exprs = bound
            .assignment_exprs
            .into_iter()
            .map(|(column, e)| Ok((column, substitute_params_in_expr(e, params)?)))
            .collect::<Result<Vec<_>, UserParamError>>()?;
        let assignments = assignment_exprs
            .iter()
            .zip(bound.compound_assignment_ops.iter())
            .filter_map(|((column, e), compound_op)| {
                compound_op
                    .is_none()
                    .then(|| {
                        fold_expr_to_value(e.clone())
                            .ok()
                            .map(|v| (column.clone(), v))
                    })
                    .flatten()
            })
            .collect();
        let where_expr = bound
            .where_expr
            .map(|e| substitute_params_in_expr(e, params))
            .transpose()?;
        let filter = where_expr.as_ref().map(expr_to_filter);
        for clause in &mut bound.order_by {
            clause.expr = clause
                .expr
                .take()
                .map(|e| substitute_params_in_expr(e, params))
                .transpose()?;
        }
        if let Some(insert) = bound.source.as_mut().and_then(|s| s.merge_insert.as_mut()) {
            for value in &mut insert.values {
                *value = substitute_params_in_expr(value.clone(), params)?;
            }
        }
        bound.assignment_exprs = assignment_exprs;
        bound.assignments = assignments;
        bound.where_expr = where_expr;
        bound.filter = filter;
        return Ok(QueryExpr::Update(bound));
    }

    if let QueryExpr::Delete(delete) = expr {
        let mut bound = delete.clone();
        let where_expr = bound
            .where_expr
            .map(|e| substitute_params_in_expr(e, params))
            .transpose()?;
        bound.filter = where_expr.as_ref().map(expr_to_filter);
        bound.where_expr = where_expr;
        return Ok(QueryExpr::Delete(bound));
    }

    if let QueryExpr::Ask(ask) = expr {
        let Some(idx) = ask.question_param else {
            return Ok(QueryExpr::Ask(ask.clone()));
        };
        let question = match param_at(params, idx)? {
            Value::Text(s) => s.to_string(),
            other => {
                return Err(UserParamError::TypeMismatch {
                    slot: "ASK question parameter",
                    got: value_variant_name(other),
                });
            }
        };
        let mut bound = ask.clone();
        bound.question = question;
        bound.question_param = None;
        return Ok(QueryExpr::Ask(bound));
    }

    // JOIN / SELECT LIMIT & OFFSET $N live outside the Expr tree; run the
    // Expr-tree bind first, then substitute the non-Expr slots post-hoc.
    if let QueryExpr::Join(join) = expr {
        if join.limit_param.is_some() || join.offset_param.is_some() {
            let Some(QueryExpr::Join(mut bound)) = bind_user_param_query(expr, params) else {
                return Err(UserParamError::UnsupportedShape);
            };
            bind_non_negative_u64(
                &mut bound.limit,
                &mut bound.limit_param,
                params,
                "JOIN LIMIT",
                "JOIN LIMIT",
            )?;
            bind_non_negative_u64(
                &mut bound.offset,
                &mut bound.offset_param,
                params,
                "JOIN OFFSET",
                "JOIN OFFSET",
            )?;
            return Ok(QueryExpr::Join(bound));
        }
    }

    if let QueryExpr::Table(table) = expr {
        if table.limit_param.is_some() || table.offset_param.is_some() {
            let Some(QueryExpr::Table(mut bound)) = bind_user_param_query(expr, params) else {
                return Err(UserParamError::UnsupportedShape);
            };
            bind_non_negative_u64(
                &mut bound.limit,
                &mut bound.limit_param,
                params,
                "SELECT LIMIT parameter",
                "SELECT LIMIT parameter (must be >= 0)",
            )?;
            bind_non_negative_u64(
                &mut bound.offset,
                &mut bound.offset_param,
                params,
                "SELECT OFFSET parameter",
                "SELECT OFFSET parameter (must be >= 0)",
            )?;
            return Ok(QueryExpr::Table(bound));
        }
    }

    bind_user_param_query(expr, params).ok_or(UserParamError::UnsupportedShape)
}

/// One-shot helper matching the parameter-contract ADR wording.
pub fn bind_parameters(expr: &QueryExpr, params: &[Value]) -> Result<QueryExpr, BindError> {
    bind(expr, params)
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

fn visit_projection_parameters<F: FnMut(&Expr)>(
    projection: &reddb_rql::ast::Projection,
    visit: &mut F,
) {
    use reddb_rql::ast::{Projection, Span};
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

/// Visit the expressions carrying input parameters, including nested calls.
pub fn visit_query_expr<F: FnMut(&Expr)>(expr: &QueryExpr, visit: &mut F) {
    match expr {
        QueryExpr::Function(command) => {
            if let reddb_rql::stored_function::FunctionCommand::Call { arguments, .. } =
                command.as_ref()
            {
                arguments.iter().for_each(|arg| visit_expr(arg, visit));
            }
        }
        QueryExpr::Table(q) => {
            for item in &q.select_items {
                if let reddb_rql::ast::SelectItem::Expr { expr, .. } = item {
                    visit_expr(expr, visit);
                }
            }
            for e in q
                .where_expr
                .iter()
                .chain(q.group_by_exprs.iter())
                .chain(q.distinct_on.iter())
                .chain(q.grouping_sets.iter().flatten())
                .chain(q.having_expr.iter())
                .chain(q.order_by.iter().filter_map(|c| c.expr.as_ref()))
            {
                visit_expr(e, visit);
            }
            match &q.source {
                Some(reddb_rql::ast::TableSource::Subquery(inner)) => {
                    visit_query_expr(inner, visit)
                }
                Some(reddb_rql::ast::TableSource::SetOperation { left, right, .. }) => {
                    visit_query_expr(left, visit);
                    visit_query_expr(right, visit);
                }
                Some(reddb_rql::ast::TableSource::Recursive { anchor, term, .. }) => {
                    visit_query_expr(anchor, visit);
                    visit_query_expr(term, visit);
                }
                Some(reddb_rql::ast::TableSource::Values { rows, .. }) => {
                    rows.iter().flatten().for_each(|e| visit_expr(e, visit));
                }
                Some(reddb_rql::ast::TableSource::Unnest { array, .. }) => visit_expr(array, visit),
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
                if let reddb_rql::ast::SelectItem::Expr { expr, .. } = item {
                    visit_expr(expr, visit);
                }
            }
            q.return_
                .iter()
                .for_each(|p| visit_projection_parameters(p, visit));
            if let Some(filter) = &q.filter {
                visit_expr(&reddb_rql::sql_lowering::filter_to_expr(filter), visit);
            }
            q.order_by
                .iter()
                .filter_map(|c| c.expr.as_ref())
                .for_each(|e| visit_expr(e, visit));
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
            if let Some(reddb_rql::ast::OnConflictClause {
                action:
                    reddb_rql::ast::OnConflictAction::DoUpdate {
                        assignments,
                        predicate,
                    },
                ..
            }) = &q.on_conflict
            {
                assignments.iter().for_each(|(_, e)| visit_expr(e, visit));
                if let Some(predicate) = predicate {
                    visit_expr(predicate, visit);
                }
            }
        }
        QueryExpr::Update(q) => {
            q.order_by
                .iter()
                .filter_map(|c| c.expr.as_ref())
                .for_each(|e| visit_expr(e, visit));
            q.assignment_exprs
                .iter()
                .for_each(|(_, e)| visit_expr(e, visit));
            if let Some(insert) = q.source.as_ref().and_then(|s| s.merge_insert.as_ref()) {
                insert.values.iter().for_each(|v| visit_expr(v, visit));
            }
            if let Some(e) = &q.where_expr {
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

/// Visit an expression and its children in the current query scope.
pub fn visit_expr<'a, F: FnMut(&'a Expr)>(expr: &'a Expr, visit: &mut F) {
    visit(expr);
    match expr {
        Expr::Literal { .. }
        | Expr::Column { .. }
        | Expr::Parameter { .. }
        | Expr::Subquery { .. } => {}
        Expr::BinaryOp { lhs, rhs, .. } => {
            visit_expr(lhs, visit);
            visit_expr(rhs, visit);
        }
        Expr::UnaryOp { operand, .. } | Expr::IsNull { operand, .. } => visit_expr(operand, visit),
        Expr::Cast { inner, .. } => visit_expr(inner, visit),
        Expr::FunctionCall { args, .. } => args.iter().for_each(|a| visit_expr(a, visit)),
        Expr::Case {
            branches, else_, ..
        } => {
            for (c, v) in branches {
                visit_expr(c, visit);
                visit_expr(v, visit);
            }
            if let Some(e) = else_ {
                visit_expr(e, visit);
            }
        }
        Expr::InList { target, values, .. } => {
            visit_expr(target, visit);
            values.iter().for_each(|v| visit_expr(v, visit));
        }
        Expr::Between {
            target, low, high, ..
        } => {
            visit_expr(target, visit);
            visit_expr(low, visit);
            visit_expr(high, visit);
        }
        Expr::WindowFunctionCall { args, window, .. } => {
            for e in args
                .iter()
                .chain(window.partition_by.iter())
                .chain(window.order_by.iter().map(|o| &o.expr))
            {
                visit_expr(e, visit);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use reddb_rql::modes::parse_multi;

    fn parse(sql: &str) -> QueryExpr {
        parse_multi(sql).expect("parse")
    }

    fn bind_table(sql: &str, params: &[Value]) -> reddb_rql::ast::TableQuery {
        let QueryExpr::Table(t) = bind(&parse(sql), params).unwrap() else {
            panic!("expected Table");
        };
        t
    }

    fn where_literals(sql: &str, params: &[Value]) -> Vec<Value> {
        let t = bind_table(sql, params);
        let mut literals = Vec::new();
        visit_expr(&t.where_expr.unwrap(), &mut |e| {
            if let Expr::Literal { value, .. } = e {
                literals.push(value.clone());
            }
        });
        literals
    }

    fn assert_mismatch(
        sql: &str,
        params: &[Value],
        expected_slot: &str,
        expected_got: Option<&str>,
    ) {
        let err = bind(&parse(sql), params).unwrap_err();
        match &err {
            UserParamError::TypeMismatch { slot, got } => {
                assert_eq!(*slot, expected_slot, "got {err:?}");
                if let Some(expected_got) = expected_got {
                    assert_eq!(*got, expected_got, "got {err:?}");
                }
            }
            _ => panic!("expected TypeMismatch, got {err:?}"),
        }
    }

    macro_rules! search_limit_tests {
        ($ok_fn:ident, $zero_fn:ident, $non_int_fn:ident, $sql:expr, $val:expr, $variant:ident, $field:ident, $param:ident, $label:expr) => {
            #[test]
            fn $ok_fn() {
                let bound = bind(&parse($sql), &[Value::Integer($val)]).unwrap();
                let QueryExpr::SearchCommand(SearchCommand::$variant { $field, $param, .. }) =
                    bound
                else {
                    panic!("expected SearchCommand::{}", stringify!($variant));
                };
                assert_eq!($field, $val as usize);
                assert_eq!($param, None, "param must be cleared post-bind");
            }
            #[test]
            fn $zero_fn() {
                assert_mismatch(
                    $sql,
                    &[Value::Integer(0)],
                    concat!($label, " (must be > 0)"),
                    None,
                );
            }
            #[test]
            fn $non_int_fn() {
                assert_mismatch($sql, &[Value::text("five")], $label, Some("text"));
            }
        };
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
        for (indices, count) in [(&[0, 1][..], 2), (&[0, 1, 0], 2), (&[], 0)] {
            assert!(validate(indices, count).is_ok());
        }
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
            panic!("expected BinaryOp");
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
        let query = parse("SELECT * FROM policy_rules WHERE policy_id IN (SELECT id FROM policies WHERE account_id = $2) AND id = $1");
        let values = [Value::text("rule"), Value::text("account")];
        let bound = bind(&query, &values).expect("bind outer and inner parameters");
        assert!(collect_indices(&bound).is_empty());
        let mut inspected_subquery = false;
        visit_query_expr(&bound, &mut |expr| {
            if let Expr::Subquery { query, .. } = expr {
                inspected_subquery = true;
                let QueryExpr::Table(table) = query.query.as_ref() else {
                    panic!("expected a table subquery");
                };
                let Some(Expr::BinaryOp { rhs, .. }) = &table.where_expr else {
                    panic!("expected an account predicate");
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
        let literals = where_literals(
            "SELECT * FROM users WHERE id = ?1 AND name = ?2",
            &[Value::Integer(42), Value::text("Alice")],
        );
        assert!(literals.iter().any(|v| matches!(v, Value::Integer(42))));
        assert!(literals
            .iter()
            .any(|v| matches!(v, Value::Text(s) if s.as_ref() == "Alice")));
    }

    #[test]
    fn bind_substitutes_text_and_null() {
        let literals = where_literals(
            "SELECT * FROM users WHERE name = $1 AND deleted = $2",
            &[Value::text("Alice"), Value::Null],
        );
        assert!(literals
            .iter()
            .any(|v| matches!(v, Value::Text(s) if s.as_ref() == "Alice")));
        assert!(literals.iter().any(|v| matches!(v, Value::Null)));
    }

    #[test]
    fn bind_search_similar_vector_param() {
        let bound = bind(
            &parse("SEARCH SIMILAR $1 COLLECTION embeddings LIMIT 5"),
            &[Value::Vector(vec![0.1, 0.2, 0.3])],
        )
        .unwrap();
        let QueryExpr::SearchCommand(SearchCommand::Similar {
            vector,
            vector_param,
            collection,
            limit,
            ..
        }) = bound
        else {
            panic!("expected SearchCommand::Similar");
        };
        assert_eq!(vector, vec![0.1f32, 0.2, 0.3]);
        assert_eq!(
            (vector_param, collection.as_str(), limit),
            (None, "embeddings", 5)
        );
    }

    #[test]
    fn bind_search_similar_limit_param() {
        let bound = bind(
            &parse("SEARCH SIMILAR [0.1, 0.2] COLLECTION embeddings LIMIT $1"),
            &[Value::Integer(25)],
        )
        .unwrap();
        let QueryExpr::SearchCommand(SearchCommand::Similar {
            limit,
            limit_param,
            min_score_param,
            ..
        }) = bound
        else {
            panic!("expected SearchCommand::Similar");
        };
        assert_eq!((limit, limit_param, min_score_param), (25, None, None));
    }

    #[test]
    fn bind_search_similar_min_score_param() {
        let bound = bind(
            &parse("SEARCH SIMILAR [0.1, 0.2] COLLECTION embeddings MIN_SCORE $1"),
            &[Value::Float(0.42)],
        )
        .unwrap();
        let QueryExpr::SearchCommand(SearchCommand::Similar {
            min_score,
            min_score_param,
            ..
        }) = bound
        else {
            panic!("expected SearchCommand::Similar");
        };
        assert!((min_score - 0.42_f32).abs() < 1e-6);
        assert_eq!(min_score_param, None);
    }

    #[test]
    fn bind_search_similar_limit_and_min_score_together() {
        let bound = bind(
            &parse("SEARCH SIMILAR $1 COLLECTION embeddings LIMIT $2 MIN_SCORE $3"),
            &[
                Value::Vector(vec![0.1, 0.2]),
                Value::Integer(7),
                Value::Float(0.9),
            ],
        )
        .unwrap();
        let QueryExpr::SearchCommand(SearchCommand::Similar {
            limit,
            min_score,
            vector,
            vector_param,
            limit_param,
            min_score_param,
            ..
        }) = bound
        else {
            panic!("expected SearchCommand::Similar");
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
        let QueryExpr::Ask(ask) = bind(
            &parse("ASK $1 USING openai LIMIT 1"),
            &[Value::text("why did incident FDD-12313 fail?")],
        )
        .unwrap() else {
            panic!("expected Ask");
        };
        assert_eq!(ask.question, "why did incident FDD-12313 fail?");
        assert_eq!(
            (ask.question_param, ask.provider.as_deref()),
            (None, Some("openai"))
        );
    }

    #[test]
    fn bind_ask_question_param_rejects_non_text() {
        assert_mismatch(
            "ASK $1 USING openai LIMIT 1",
            &[Value::Integer(42)],
            "ASK question parameter",
            Some("integer"),
        );
    }

    #[test]
    fn bind_search_similar_limit_rejects_non_integer() {
        assert_mismatch(
            "SEARCH SIMILAR [0.1] COLLECTION e LIMIT $1",
            &[Value::text("five")],
            "SEARCH SIMILAR LIMIT parameter",
            Some("text"),
        );
    }

    #[test]
    fn bind_search_similar_limit_rejects_zero_or_negative() {
        for v in [0, -3] {
            assert_mismatch(
                "SEARCH SIMILAR [0.1] COLLECTION e LIMIT $1",
                &[Value::Integer(v)],
                "SEARCH SIMILAR LIMIT parameter (must be > 0)",
                None,
            );
        }
    }

    #[test]
    fn bind_search_similar_min_score_rejects_non_numeric() {
        assert_mismatch(
            "SEARCH SIMILAR [0.1] COLLECTION e MIN_SCORE $1",
            &[Value::Vector(vec![1.0])],
            "SEARCH SIMILAR MIN_SCORE parameter",
            Some("vector"),
        );
    }

    #[test]
    fn bind_search_similar_rejects_non_vector_param() {
        assert_mismatch(
            "SEARCH SIMILAR $1 COLLECTION embeddings",
            &[Value::Integer(42)],
            "SEARCH SIMILAR vector parameter",
            Some("integer"),
        );
    }

    #[test]
    fn bind_search_similar_empty_vector_param() {
        let QueryExpr::SearchCommand(SearchCommand::Similar { vector, .. }) = bind(
            &parse("SEARCH SIMILAR $1 COLLECTION embeddings"),
            &[Value::Vector(vec![])],
        )
        .unwrap() else {
            panic!("expected SearchCommand::Similar");
        };
        assert!(vector.is_empty());
    }

    #[test]
    fn bind_parameters_substitutes_all_wire_value_variants() {
        let q = parse("INSERT INTO value_params (n, ok, count, score, name, payload, dense, body, seen_at, ident) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)");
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
            panic!("expected Insert");
        };
        assert_eq!(insert.values, vec![params]);
    }

    #[test]
    fn bind_parameters_reuses_duplicate_index() {
        let QueryExpr::Table(table) = bind_parameters(
            &parse("SELECT * FROM users WHERE id = $1 OR manager_id = $1"),
            &[Value::Integer(7)],
        )
        .unwrap() else {
            panic!("expected Table");
        };
        assert!(table.where_expr.is_some());
        assert!(collect_indices(&QueryExpr::Table(table)).is_empty());
    }

    search_limit_tests!(
        bind_search_hybrid_limit_param,
        bind_search_hybrid_limit_rejects_zero,
        bind_search_hybrid_limit_rejects_non_integer,
        "SEARCH HYBRID SIMILAR [0.1, 0.2] TEXT 'q' COLLECTION svc LIMIT $1",
        30,
        Hybrid,
        limit,
        limit_param,
        "SEARCH HYBRID LIMIT parameter"
    );

    #[test]
    fn bind_search_hybrid_k_param() {
        let QueryExpr::SearchCommand(SearchCommand::Hybrid {
            limit, limit_param, ..
        }) = bind(
            &parse("SEARCH HYBRID TEXT 'q' COLLECTION svc K $1"),
            &[Value::Integer(7)],
        )
        .unwrap()
        else {
            panic!("expected SearchCommand::Hybrid");
        };
        assert_eq!((limit, limit_param), (7, None));
    }

    search_limit_tests!(
        bind_search_spatial_nearest_k_param,
        bind_search_spatial_nearest_k_rejects_zero,
        bind_search_spatial_nearest_k_rejects_non_integer,
        "SEARCH SPATIAL NEAREST 40.7128 74.0060 K $1 COLLECTION sites COLUMN location",
        7,
        SpatialNearest,
        k,
        k_param,
        "SEARCH SPATIAL NEAREST K parameter"
    );
    search_limit_tests!(
        bind_search_text_limit_param,
        bind_search_text_limit_rejects_zero,
        bind_search_text_limit_rejects_non_integer,
        "SEARCH TEXT 'hello' COLLECTION docs LIMIT $1",
        15,
        Text,
        limit,
        limit_param,
        "SEARCH TEXT LIMIT parameter"
    );
    search_limit_tests!(
        bind_search_multimodal_limit_param,
        bind_search_multimodal_limit_rejects_zero,
        bind_search_multimodal_limit_rejects_non_integer,
        "SEARCH MULTIMODAL 'user:123' COLLECTION people LIMIT $1",
        40,
        Multimodal,
        limit,
        limit_param,
        "SEARCH MULTIMODAL LIMIT parameter"
    );
    search_limit_tests!(
        bind_search_index_limit_param,
        bind_search_index_limit_rejects_zero,
        bind_search_index_limit_rejects_non_integer,
        "SEARCH INDEX cpf VALUE '000.000.000-00' COLLECTION people LIMIT $1",
        50,
        Index,
        limit,
        limit_param,
        "SEARCH INDEX LIMIT parameter"
    );
    search_limit_tests!(
        bind_search_context_limit_param,
        bind_search_context_limit_rejects_zero,
        bind_search_context_limit_rejects_non_integer,
        "SEARCH CONTEXT 'hello' COLLECTION docs LIMIT $1",
        60,
        Context,
        limit,
        limit_param,
        "SEARCH CONTEXT LIMIT parameter"
    );
    search_limit_tests!(
        bind_search_spatial_radius_limit_param,
        bind_search_spatial_radius_limit_rejects_zero,
        bind_search_spatial_radius_limit_rejects_non_integer,
        "SEARCH SPATIAL RADIUS 48.8566 2.3522 10.0 COLLECTION sites COLUMN location LIMIT $1",
        50,
        SpatialRadius,
        limit,
        limit_param,
        "SEARCH SPATIAL RADIUS LIMIT parameter"
    );
    search_limit_tests!(
        bind_search_spatial_bbox_limit_param,
        bind_search_spatial_bbox_limit_rejects_zero,
        bind_search_spatial_bbox_limit_rejects_non_integer,
        "SEARCH SPATIAL BBOX 0.0 0.0 1.0 1.0 COLLECTION sites COLUMN location LIMIT $1",
        50,
        SpatialBbox,
        limit,
        limit_param,
        "SEARCH SPATIAL BBOX LIMIT parameter"
    );

    #[test]
    fn bind_search_similar_text_param() {
        let bound = bind(
            &parse("SEARCH SIMILAR TEXT $1 COLLECTION docs LIMIT 5 USING openai"),
            &[Value::text("find vulnerabilities")],
        )
        .unwrap();
        let QueryExpr::SearchCommand(SearchCommand::Similar {
            vector,
            text,
            text_param,
            collection,
            limit,
            provider,
            ..
        }) = bound
        else {
            panic!("expected SearchCommand::Similar");
        };
        assert!(vector.is_empty());
        assert_eq!(
            (
                text.as_deref(),
                text_param,
                collection.as_str(),
                limit,
                provider.as_deref()
            ),
            (
                Some("find vulnerabilities"),
                None,
                "docs",
                5,
                Some("openai")
            )
        );
    }

    #[test]
    fn bind_search_similar_text_rejects_non_text() {
        assert_mismatch(
            "SEARCH SIMILAR TEXT $1 COLLECTION docs",
            &[Value::Integer(42)],
            "SEARCH SIMILAR TEXT parameter",
            Some("integer"),
        );
    }

    #[test]
    fn bind_search_similar_text_with_limit_param() {
        let bound = bind(
            &parse("SEARCH SIMILAR TEXT $1 COLLECTION docs LIMIT $2"),
            &[Value::text("hello"), Value::Integer(11)],
        )
        .unwrap();
        let QueryExpr::SearchCommand(SearchCommand::Similar {
            text,
            text_param,
            limit,
            limit_param,
            ..
        }) = bound
        else {
            panic!("expected SearchCommand::Similar");
        };
        assert_eq!(
            (text.as_deref(), text_param, limit, limit_param),
            (Some("hello"), None, 11, None)
        );
    }

    #[test]
    fn bind_insert_values_with_vector_param() {
        let vec = Value::Vector(vec![0.1, 0.2, 0.3]);
        let QueryExpr::Insert(insert) = bind(
            &parse("INSERT INTO embeddings (dense, content) VALUES ($1, $2)"),
            &[vec, Value::text("doc text")],
        )
        .unwrap() else {
            panic!("expected Insert");
        };
        assert_eq!((insert.values.len(), insert.values[0].len()), (1, 2));
        assert!(matches!(insert.values[0][0], Value::Vector(ref v) if v == &[0.1f32, 0.2, 0.3]));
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
        let query = parse("INSERT INTO users (email, name) VALUES ($1, $2) ON CONFLICT (email) DO UPDATE SET name = $3");
        let QueryExpr::Insert(insert) = bind(
            &query,
            &[
                Value::text("ada@example.com"),
                Value::text("Ada"),
                Value::text("Grace"),
            ],
        )
        .expect("bind conflict") else {
            panic!("expected insert");
        };
        let Some(reddb_rql::ast::OnConflictClause {
            action: reddb_rql::ast::OnConflictAction::DoUpdate { assignments, .. },
            ..
        }) = insert.on_conflict
        else {
            panic!("expected conflict update");
        };
        assert!(matches!(
            assignments.as_slice(),
            [(column, Expr::Literal { value: Value::Text(value), .. })] if column == "name" && value.as_ref() == "Grace"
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
        let QueryExpr::Update(update) = bind(
            &parse("UPDATE users SET age = $1, active = $2 WHERE name = $3"),
            &[
                Value::Integer(31),
                Value::Boolean(true),
                Value::text("Alice"),
            ],
        )
        .unwrap() else {
            panic!("expected Update");
        };
        assert_eq!(update.assignments.len(), 2);
        assert!(matches!(update.assignments[0].1, Value::Integer(31)));
        assert!(matches!(update.assignments[1].1, Value::Boolean(true)));
        assert!(update.where_expr.is_some() && update.filter.is_some());
    }

    #[test]
    fn bind_delete_where_param() {
        let QueryExpr::Delete(delete) = bind(
            &parse("DELETE FROM users WHERE active = $1"),
            &[Value::Boolean(false)],
        )
        .unwrap() else {
            panic!("expected Delete");
        };
        assert!(delete.where_expr.is_some() && delete.filter.is_some());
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
        assert_eq!(
            bind_table(
                "SELECT * FROM users LIMIT 10 OFFSET $1",
                &[Value::Integer(0)]
            )
            .offset,
            Some(0)
        );
    }

    #[test]
    fn bind_select_limit_accepts_zero_and_rejects_negative() {
        assert_eq!(
            bind_table("SELECT * FROM users LIMIT $1", &[Value::Integer(0)]).limit,
            Some(0)
        );
        assert_mismatch(
            "SELECT * FROM users LIMIT $1",
            &[Value::Integer(-1)],
            "SELECT LIMIT parameter (must be >= 0)",
            None,
        );
    }

    #[test]
    fn bind_select_limit_rejects_non_integer() {
        assert_mismatch(
            "SELECT * FROM users LIMIT $1",
            &[Value::text("ten")],
            "SELECT LIMIT parameter",
            Some("text"),
        );
    }

    #[test]
    fn bind_select_offset_rejects_negative() {
        assert_mismatch(
            "SELECT * FROM users LIMIT 10 OFFSET $1",
            &[Value::Integer(-1)],
            "SELECT OFFSET parameter (must be >= 0)",
            None,
        );
    }

    #[test]
    fn bind_no_params_is_noop() {
        assert!(matches!(
            bind(&parse("SELECT * FROM users"), &[]).unwrap(),
            QueryExpr::Table(_)
        ));
    }
}
