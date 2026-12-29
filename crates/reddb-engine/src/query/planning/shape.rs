use crate::query::parameters::bind_available_parameters;
use reddb_rql::ast::{
    BinOp, DeleteQuery, Expr, FusionStrategy, GraphPattern, GraphQuery, HybridQuery, InsertQuery,
    JoinQuery, NodePattern, NodeSelector, OrderByClause, PathQuery, Projection, PropertyFilter,
    QueryExpr, SelectItem, TableQuery, TableSource, UnaryOp, UpdateQuery, VectorQuery,
    VectorSource,
};
use reddb_rql::sql_lowering::{
    expr_to_filter, filter_to_expr, projection_from_literal, PARAMETER_PROJECTION_PREFIX,
};
use reddb_types::vector_metadata::{MetadataFilter, MetadataValue};
use reddb_types::Value;

const PROJECTION_PARAM_PREFIX: &str = "__shape_projection_param__:";
const STRING_PARAM_PREFIX: &str = "__shape_string_param__:";
const VALUE_PARAM_PREFIX: &str = "__shape_value_param__:";
const ROW_SELECTOR_TABLE_PREFIX: &str = "__shape_row_selector__:";
const METADATA_VALUE_PARAM_PREFIX: &str = "__shape_metadata_value_param__:";
const VECTOR_TEXT_PARAM_PREFIX: &str = "__shape_vector_text_param__:";
const VECTOR_REF_ID_PREFIX: &str = "__shape_vector_ref_id__:";
const FLOAT32_PARAM_BITS_BASE: u32 = 0x7fc0_0000;
const FLOAT64_PARAM_BITS_BASE: u64 = 0x7ff8_0000_0000_0000;
const U32_PARAM_BASE: u32 = 0xfff0_0000;

#[derive(Debug, Clone)]
pub struct ParameterizedQuery {
    pub shape: QueryExpr,
    pub parameter_count: usize,
}

pub fn parameterize_query_expr(expr: &QueryExpr) -> Option<ParameterizedQuery> {
    let mut next_index = 0usize;
    let shape = parameterize_query_expr_inner(expr, &mut next_index)?;
    Some(ParameterizedQuery {
        shape,
        parameter_count: next_index,
    })
}

/// Bind user-supplied positional `$N` parameters into a freshly-parsed
/// query expression. Unlike [`bind_parameterized_query`] — which is the
/// other half of the auto-parameterized prepared-statement shape cache —
/// this entry point assumes the parser already emitted `Expr::Parameter`
/// nodes (one per `$N` reference) and just substitutes them in place.
///
/// Validation (arity, gaps) is performed by `user_params::validate`
/// before this call; here we trust the slice indexes match the parser's
/// 0-based slot numbering.
pub fn bind_user_param_query(expr: &QueryExpr, params: &[Value]) -> Option<QueryExpr> {
    bind_query_expr_inner(expr, params)
}

pub fn bind_parameterized_query(
    expr: &QueryExpr,
    binds: &[Value],
    parameter_count: usize,
) -> Option<QueryExpr> {
    if binds.len() != parameter_count {
        return None;
    }
    bind_query_expr_inner(expr, binds)
}

fn parameterize_query_expr_inner(expr: &QueryExpr, next_index: &mut usize) -> Option<QueryExpr> {
    match expr {
        QueryExpr::Table(query) => Some(QueryExpr::Table(parameterize_table_query(
            query, next_index,
        )?)),
        QueryExpr::Join(query) => {
            Some(QueryExpr::Join(parameterize_join_query(query, next_index)?))
        }
        QueryExpr::Graph(query) => Some(QueryExpr::Graph(parameterize_graph_query(
            query, next_index,
        )?)),
        QueryExpr::Path(query) => {
            Some(QueryExpr::Path(parameterize_path_query(query, next_index)?))
        }
        QueryExpr::Vector(query) => Some(QueryExpr::Vector(parameterize_vector_query(
            query, next_index,
        )?)),
        QueryExpr::Hybrid(query) => Some(QueryExpr::Hybrid(parameterize_hybrid_query(
            query, next_index,
        )?)),
        QueryExpr::Insert(query) => Some(QueryExpr::Insert(parameterize_insert_query(
            query, next_index,
        )?)),
        QueryExpr::Update(query) => Some(QueryExpr::Update(parameterize_update_query(
            query, next_index,
        )?)),
        QueryExpr::Delete(query) => Some(QueryExpr::Delete(parameterize_delete_query(
            query, next_index,
        )?)),
        _ => None,
    }
}

fn parameterize_table_query(query: &TableQuery, next_index: &mut usize) -> Option<TableQuery> {
    // DESCRIBE/SHOW CREATE carry the identifier as a synthetic filter literal.
    // It has no matching SQL literal for the cache hit's lexer to rebind, and
    // their catalog readers require that filter, not a parameterized WHERE.
    if [
        "red.describe",
        "__red_schema_describe",
        "red.show_create",
        "__red_schema_show_create",
    ]
    .iter()
    .any(|name| query.table.eq_ignore_ascii_case(name))
    {
        return None;
    }
    let source = match &query.source {
        Some(TableSource::Name(name)) => Some(TableSource::Name(name.clone())),
        Some(other @ (TableSource::Values { .. } | TableSource::Recursive { .. })) => {
            Some(other.clone())
        }
        // The parameters of a FROM expression follow the SELECT arguments
        // in SQL, while this legacy shape walker visits the source first.
        Some(TableSource::Unnest { .. }) => return None,
        Some(TableSource::Subquery(inner)) => Some(TableSource::Subquery(Box::new(
            parameterize_query_expr_inner(inner, next_index)?,
        ))),
        Some(TableSource::SetOperation { .. }) => return None,
        // Table-valued functions have no parameterizable subexpressions
        // (identifier args only); preserve them verbatim (issue #795). The
        // inline-graph form (issue #799) is likewise preserved verbatim — its
        // subquery literals are not lifted into plan parameters.
        Some(other @ (TableSource::Function { .. } | TableSource::InlineGraphFunction { .. })) => {
            Some(other.clone())
        }
        None => None,
    };

    let select_items = query
        .select_items
        .iter()
        .map(|item| parameterize_select_item(item, next_index))
        .collect::<Option<Vec<_>>>()?;

    let where_expr = query
        .where_expr
        .as_ref()
        .map(|expr| parameterize_expr(expr, next_index))
        .or_else(|| {
            query
                .filter
                .as_ref()
                .map(|filter| parameterize_expr(&filter_to_expr(filter), next_index))
        });

    let group_by_exprs = if !query.group_by_exprs.is_empty() {
        query
            .group_by_exprs
            .iter()
            .map(|expr| parameterize_expr(expr, next_index))
            .collect()
    } else {
        Vec::new()
    };

    let having_expr = query
        .having_expr
        .as_ref()
        .map(|expr| parameterize_expr(expr, next_index))
        .or_else(|| {
            query
                .having
                .as_ref()
                .map(|filter| parameterize_expr(&filter_to_expr(filter), next_index))
        });

    let order_by = query
        .order_by
        .iter()
        .map(|clause| parameterize_order_by(clause, next_index))
        .collect::<Option<Vec<_>>>()?;

    Some(TableQuery {
        table: query.table.clone(),
        source,
        alias: query.alias.clone(),
        select_items,
        columns: Vec::new(),
        where_expr,
        filter: None,
        group_by_exprs,
        group_by: Vec::new(),
        having_expr,
        having: None,
        order_by,
        limit: query.limit,
        limit_param: query.limit_param,
        offset: query.offset,
        offset_param: query.offset_param,
        expand: query.expand.clone(),
        as_of: query.as_of.clone(),
        sessionize: query.sessionize.clone(),
        distinct: query.distinct,
        distinct_on: query
            .distinct_on
            .iter()
            .map(|expr| parameterize_expr(expr, next_index))
            .collect(),
        grouping_sets: query
            .grouping_sets
            .iter()
            .map(|set| {
                set.iter()
                    .map(|expr| parameterize_expr(expr, next_index))
                    .collect()
            })
            .collect(),
    })
}

fn parameterize_select_item(item: &SelectItem, next_index: &mut usize) -> Option<SelectItem> {
    match item {
        SelectItem::Wildcard => Some(SelectItem::Wildcard),
        SelectItem::Expr { expr, alias } => Some(SelectItem::Expr {
            expr: parameterize_expr(expr, next_index),
            alias: alias.clone(),
        }),
    }
}

fn parameterize_order_by(clause: &OrderByClause, next_index: &mut usize) -> Option<OrderByClause> {
    Some(OrderByClause {
        field: clause.field.clone(),
        expr: clause
            .expr
            .as_ref()
            .map(|expr| parameterize_expr(expr, next_index)),
        ascending: clause.ascending,
        nulls_first: clause.nulls_first,
    })
}

fn parameterize_expr(expr: &Expr, next_index: &mut usize) -> Expr {
    match expr {
        Expr::Literal { value, span } => {
            let index = *next_index;
            *next_index += 1;
            let param = Expr::Parameter { index, span: *span };
            // `normalize_cache_key` / `normalize_and_extract` keep unary `-` in
            // the cache key (`-?`) and bind only the unsigned positive literal.
            // Parsers that fold `-5` into `Expr::Literal(-5)` (such as
            // `parse_filter` and `parse_between_bound`) would otherwise lose the
            // minus sign on warm plan-cache hits and bind `+9` for `-9`.
            let folded_negative = matches!(
                value,
                Value::Integer(n) if *n < 0
            ) || matches!(
                value,
                Value::BigInt(n) if *n < 0
            ) || matches!(
                value,
                Value::Float(f) if f.is_sign_negative()
            );
            if folded_negative {
                Expr::UnaryOp {
                    op: UnaryOp::Neg,
                    operand: Box::new(param),
                    span: *span,
                }
            } else {
                param
            }
        }
        Expr::Column { .. } | Expr::Parameter { .. } => expr.clone(),
        // The parser writes a condition such as `x IN (SELECT ...)` as
        // `(x IN (SELECT ...)) = TRUE`. That TRUE is not in the statement's
        // text, so it must not take one of the values from the text (B-353).
        Expr::BinaryOp {
            op: BinOp::Eq,
            lhs,
            rhs,
            span,
        } if is_condition(lhs) && is_true(rhs) => Expr::BinaryOp {
            op: BinOp::Eq,
            lhs: Box::new(parameterize_expr(lhs, next_index)),
            rhs: rhs.clone(),
            span: *span,
        },
        Expr::BinaryOp { op, lhs, rhs, span } => Expr::BinaryOp {
            op: *op,
            lhs: Box::new(parameterize_expr(lhs, next_index)),
            rhs: Box::new(parameterize_expr(rhs, next_index)),
            span: *span,
        },
        Expr::UnaryOp { op, operand, span } => Expr::UnaryOp {
            op: *op,
            operand: Box::new(parameterize_expr(operand, next_index)),
            span: *span,
        },
        Expr::Cast {
            inner,
            target,
            span,
        } => Expr::Cast {
            inner: Box::new(parameterize_expr(inner, next_index)),
            target: *target,
            span: *span,
        },
        Expr::FunctionCall { name, args, span } => Expr::FunctionCall {
            name: name.clone(),
            args: args
                .iter()
                .enumerate()
                .map(|(index, arg)| match arg {
                    _ if index == 0
                        && matches!(
                            name.as_str(),
                            reddb_types::sql_array::ARRAY_CONSTRUCTOR
                                | reddb_types::sql_array::ARRAY_CAST
                        ) =>
                    {
                        arg.clone()
                    }
                    Expr::Subquery { query, span } if name == reddb_rql::ast::EXISTS_EXPR => {
                        parameterize_query_expr_inner(&query.query, next_index)
                            .map(|query| Expr::Subquery {
                                query: reddb_rql::ast::ExprSubquery {
                                    query: Box::new(query),
                                },
                                span: *span,
                            })
                            .unwrap_or_else(|| arg.clone())
                    }
                    _ => parameterize_expr(arg, next_index),
                })
                .collect(),
            span: *span,
        },
        Expr::Case {
            branches,
            else_,
            span,
        } => Expr::Case {
            branches: branches
                .iter()
                .map(|(cond, value)| {
                    (
                        parameterize_expr(cond, next_index),
                        parameterize_expr(value, next_index),
                    )
                })
                .collect(),
            else_: else_
                .as_ref()
                .map(|expr| Box::new(parameterize_expr(expr, next_index))),
            span: *span,
        },
        Expr::IsNull {
            operand,
            negated,
            span,
        } => Expr::IsNull {
            operand: Box::new(parameterize_expr(operand, next_index)),
            negated: *negated,
            span: *span,
        },
        Expr::InList {
            target,
            values,
            negated,
            span,
        } => Expr::InList {
            target: Box::new(parameterize_expr(target, next_index)),
            values: values
                .iter()
                .map(|value| parameterize_expr(value, next_index))
                .collect(),
            negated: *negated,
            span: *span,
        },
        Expr::Between {
            target,
            low,
            high,
            negated,
            span,
        } => Expr::Between {
            target: Box::new(parameterize_expr(target, next_index)),
            low: Box::new(parameterize_expr(low, next_index)),
            high: Box::new(parameterize_expr(high, next_index)),
            negated: *negated,
            span: *span,
        },
        Expr::Subquery { .. } => expr.clone(),
        // Slice 7a (#589): preserve WindowFunctionCall shape unchanged
        // for parameterization. The slice only ships parser/AST, so
        // there are no parameter substitutions to thread through yet.
        Expr::WindowFunctionCall { .. } => expr.clone(),
    }
}

fn is_true(expr: &Expr) -> bool {
    matches!(
        expr,
        Expr::Literal {
            value: Value::Boolean(true),
            ..
        }
    )
}

fn is_null_literal(expr: &Expr) -> bool {
    matches!(
        expr,
        Expr::Literal {
            value: Value::Null,
            ..
        }
    )
}

fn is_condition(expr: &Expr) -> bool {
    match expr {
        Expr::InList { .. } | Expr::IsNull { .. } | Expr::Between { .. } => true,
        Expr::UnaryOp { op, .. } => *op == UnaryOp::Not,
        Expr::BinaryOp { op, .. } => matches!(
            op,
            BinOp::Eq
                | BinOp::Ne
                | BinOp::Lt
                | BinOp::Le
                | BinOp::Gt
                | BinOp::Ge
                | BinOp::And
                | BinOp::Or
        ),
        _ => false,
    }
}

fn bind_query_expr_inner(expr: &QueryExpr, binds: &[Value]) -> Option<QueryExpr> {
    match expr {
        QueryExpr::Table(query) => Some(QueryExpr::Table(bind_table_query(query, binds)?)),
        QueryExpr::Join(query) => Some(QueryExpr::Join(bind_join_query(query, binds)?)),
        QueryExpr::Graph(query) => Some(QueryExpr::Graph(bind_graph_query(query, binds)?)),
        QueryExpr::Path(query) => Some(QueryExpr::Path(bind_path_query(query, binds)?)),
        QueryExpr::Vector(query) => Some(QueryExpr::Vector(bind_vector_query(query, binds)?)),
        QueryExpr::Hybrid(query) => Some(QueryExpr::Hybrid(bind_hybrid_query(query, binds)?)),
        QueryExpr::Insert(query) => Some(QueryExpr::Insert(bind_insert_query(query, binds)?)),
        QueryExpr::Update(query) => Some(QueryExpr::Update(bind_update_query(query, binds)?)),
        QueryExpr::Delete(query) => Some(QueryExpr::Delete(bind_delete_query(query, binds)?)),
        _ => None,
    }
}

fn parameterize_insert_query(query: &InsertQuery, next_index: &mut usize) -> Option<InsertQuery> {
    // Only parameterize single-row INSERTs without extra literal-bearing
    // clauses (SELECT source, ON CONFLICT, RETURNING, TTL, EXPIRES AT,
    // METADATA, AUTO_EMBED) so lexical literal order matches
    // `normalize_and_extract` 1:1.
    if query.source.is_some()
        || query.on_conflict.is_some()
        || query.returning.is_some()
        || query.ttl_ms.is_some()
        || query.expires_at_ms.is_some()
        || !query.with_metadata.is_empty()
        || query.auto_embed.is_some()
        || query.values.len() > 1
        || query.value_exprs.len() > 1
    {
        return None;
    }
    let parameterized_row: Vec<Expr> = if let Some(expr_row) = query.value_exprs.first() {
        if expr_row.is_empty() {
            return None;
        }
        expr_row
            .iter()
            .map(|expr| parameterize_expr(expr, next_index))
            .collect()
    } else if let Some(val_row) = query.values.first() {
        if val_row.is_empty() {
            return None;
        }
        val_row
            .iter()
            .map(|val| {
                parameterize_expr(
                    &Expr::Literal {
                        value: val.clone(),
                        span: Default::default(),
                    },
                    next_index,
                )
            })
            .collect()
    } else {
        return None;
    };
    Some(InsertQuery {
        table: query.table.clone(),
        entity_type: query.entity_type,
        columns: query.columns.clone(),
        value_exprs: vec![parameterized_row],
        values: Vec::new(),
        source: None,
        on_conflict: None,
        returning: None,
        keyword_names: query.keyword_names.clone(),
        ttl_ms: None,
        expires_at_ms: None,
        with_metadata: Vec::new(),
        auto_embed: None,
        suppress_events: query.suppress_events,
    })
}

fn bind_insert_query(query: &InsertQuery, binds: &[Value]) -> Option<InsertQuery> {
    let expr_row = query.value_exprs.first()?;
    let mut bound_exprs = Vec::with_capacity(expr_row.len());
    let mut all_literals = true;
    for expr in expr_row {
        let bound = bind_expr(expr, binds)?;
        if !matches!(bound, Expr::Literal { .. }) {
            all_literals = false;
        }
        bound_exprs.push(bound);
    }
    let values = if all_literals {
        vec![bound_exprs
            .iter()
            .map(|expr| match expr {
                Expr::Literal { value, .. } => value.clone(),
                _ => unreachable!(),
            })
            .collect()]
    } else {
        Vec::new()
    };
    Some(InsertQuery {
        table: query.table.clone(),
        entity_type: query.entity_type,
        columns: query.columns.clone(),
        value_exprs: vec![bound_exprs],
        values,
        source: None,
        on_conflict: None,
        returning: None,
        keyword_names: query.keyword_names.clone(),
        ttl_ms: None,
        expires_at_ms: None,
        with_metadata: Vec::new(),
        auto_embed: None,
        suppress_events: query.suppress_events,
    })
}

fn parameterize_update_query(query: &UpdateQuery, next_index: &mut usize) -> Option<UpdateQuery> {
    // Only parameterize simple single-table UPDATEs without extra literal-bearing
    // clauses (FROM, TTL, EXPIRES AT, METADATA, RETURNING, CLAIM, ORDER BY, LIMIT)
    // so lexical literal order matches `normalize_and_extract` 1:1.
    if query.source.is_some()
        || query.ttl_ms.is_some()
        || query.expires_at_ms.is_some()
        || !query.with_metadata.is_empty()
        || query.returning.is_some()
        || query.claim_limit.is_some()
        || !query.order_by.is_empty()
        || query.limit.is_some()
        || query.assignment_exprs.is_empty()
    {
        return None;
    }
    let assignment_exprs = query
        .assignment_exprs
        .iter()
        .map(|(col, expr)| (col.clone(), parameterize_expr(expr, next_index)))
        .collect();
    let where_expr = query
        .where_expr
        .as_ref()
        .map(|expr| parameterize_expr(expr, next_index))
        .or_else(|| {
            query
                .filter
                .as_ref()
                .map(|filter| parameterize_expr(&filter_to_expr(filter), next_index))
        });
    Some(UpdateQuery {
        table: query.table.clone(),
        source: None,
        target: query.target,
        assignment_exprs,
        compound_assignment_ops: query.compound_assignment_ops.clone(),
        assignments: Vec::new(),
        where_expr,
        filter: None,
        ttl_ms: None,
        expires_at_ms: None,
        with_metadata: Vec::new(),
        returning: None,
        keyword_names: query.keyword_names.clone(),
        claim_limit: None,
        claim_exact: false,
        order_by: Vec::new(),
        limit: None,
        suppress_events: query.suppress_events,
    })
}

fn bind_update_query(query: &UpdateQuery, binds: &[Value]) -> Option<UpdateQuery> {
    let mut assignment_exprs = Vec::with_capacity(query.assignment_exprs.len());
    let mut assignments = Vec::with_capacity(query.assignment_exprs.len());
    let mut all_literal = true;
    for (col, expr) in &query.assignment_exprs {
        let bound = bind_expr(expr, binds)?;
        if let Expr::Literal { value, .. } = &bound {
            assignments.push((col.clone(), value.clone()));
        } else {
            all_literal = false;
        }
        assignment_exprs.push((col.clone(), bound));
    }
    if !all_literal {
        assignments.clear();
    }
    let where_expr = bind_optional_expr(query.where_expr.as_ref(), binds)?;
    let filter = where_expr.as_ref().map(expr_to_filter);
    Some(UpdateQuery {
        table: query.table.clone(),
        source: None,
        target: query.target,
        assignment_exprs,
        compound_assignment_ops: query.compound_assignment_ops.clone(),
        assignments,
        where_expr,
        filter,
        ttl_ms: None,
        expires_at_ms: None,
        with_metadata: Vec::new(),
        returning: None,
        keyword_names: query.keyword_names.clone(),
        claim_limit: None,
        claim_exact: false,
        order_by: Vec::new(),
        limit: None,
        suppress_events: query.suppress_events,
    })
}

fn parameterize_delete_query(query: &DeleteQuery, next_index: &mut usize) -> Option<DeleteQuery> {
    if query.source.is_some() || query.returning.is_some() {
        return None;
    }
    let where_expr = query
        .where_expr
        .as_ref()
        .map(|expr| parameterize_expr(expr, next_index))
        .or_else(|| {
            query
                .filter
                .as_ref()
                .map(|filter| parameterize_expr(&filter_to_expr(filter), next_index))
        });
    Some(DeleteQuery {
        table: query.table.clone(),
        source: None,
        where_expr,
        filter: None,
        returning: None,
        keyword_names: query.keyword_names.clone(),
        suppress_events: query.suppress_events,
    })
}

fn bind_delete_query(query: &DeleteQuery, binds: &[Value]) -> Option<DeleteQuery> {
    let where_expr = bind_optional_expr(query.where_expr.as_ref(), binds)?;
    let filter = where_expr.as_ref().map(expr_to_filter);
    Some(DeleteQuery {
        table: query.table.clone(),
        source: None,
        where_expr,
        filter,
        returning: None,
        keyword_names: query.keyword_names.clone(),
        suppress_events: query.suppress_events,
    })
}

fn parameterize_vector_query(query: &VectorQuery, next_index: &mut usize) -> Option<VectorQuery> {
    Some(VectorQuery {
        mode: query.mode,
        alias: query.alias.clone(),
        collection: query.collection.clone(),
        query_vector: parameterize_vector_source(&query.query_vector, next_index)?,
        k: query.k,
        filter: query
            .filter
            .as_ref()
            .map(|filter| parameterize_metadata_filter(filter, next_index)),
        metric: query.metric,
        include_vectors: query.include_vectors,
        include_metadata: query.include_metadata,
        threshold: query
            .threshold
            .map(|_| encode_f32_placeholder(allocate_param_index(next_index))),
    })
}

fn bind_vector_query(query: &VectorQuery, binds: &[Value]) -> Option<VectorQuery> {
    Some(VectorQuery {
        mode: query.mode,
        alias: query.alias.clone(),
        collection: query.collection.clone(),
        query_vector: bind_vector_source(&query.query_vector, binds)?,
        k: query.k,
        filter: query
            .filter
            .as_ref()
            .and_then(|filter| bind_metadata_filter(filter, binds)),
        metric: query.metric,
        include_vectors: query.include_vectors,
        include_metadata: query.include_metadata,
        threshold: query
            .threshold
            .and_then(|value| bind_placeholder_f32(value, binds)),
    })
}

fn parameterize_hybrid_query(query: &HybridQuery, next_index: &mut usize) -> Option<HybridQuery> {
    Some(HybridQuery {
        alias: query.alias.clone(),
        structured: Box::new(parameterize_query_expr_inner(
            &query.structured,
            next_index,
        )?),
        vector: parameterize_vector_query(&query.vector, next_index)?,
        fusion: parameterize_fusion_strategy(&query.fusion, next_index),
        limit: query.limit,
    })
}

fn bind_hybrid_query(query: &HybridQuery, binds: &[Value]) -> Option<HybridQuery> {
    Some(HybridQuery {
        alias: query.alias.clone(),
        structured: Box::new(bind_query_expr_inner(&query.structured, binds)?),
        vector: bind_vector_query(&query.vector, binds)?,
        fusion: bind_fusion_strategy(&query.fusion, binds)?,
        limit: query.limit,
    })
}

fn parameterize_vector_source(
    source: &VectorSource,
    next_index: &mut usize,
) -> Option<VectorSource> {
    match source {
        VectorSource::Literal(values) => Some(VectorSource::Literal(
            values
                .iter()
                .map(|_| encode_f32_placeholder(allocate_param_index(next_index)))
                .collect(),
        )),
        VectorSource::Text(_) => Some(VectorSource::Text(format!(
            "{VECTOR_TEXT_PARAM_PREFIX}{}",
            allocate_param_index(next_index)
        ))),
        VectorSource::Reference { collection, .. } => Some(VectorSource::Reference {
            collection: format!(
                "{VECTOR_REF_ID_PREFIX}{}:{collection}",
                allocate_param_index(next_index)
            ),
            vector_id: 0,
        }),
        VectorSource::Subquery(expr) => Some(VectorSource::Subquery(Box::new(
            parameterize_query_expr_inner(expr, next_index)?,
        ))),
    }
}

fn bind_vector_source(source: &VectorSource, binds: &[Value]) -> Option<VectorSource> {
    match source {
        VectorSource::Literal(values) => Some(VectorSource::Literal(
            values
                .iter()
                .map(|value| bind_placeholder_f32(*value, binds))
                .collect::<Option<Vec<_>>>()?,
        )),
        VectorSource::Text(text) => {
            if let Some(index) = parse_placeholder_index(text, VECTOR_TEXT_PARAM_PREFIX) {
                Some(VectorSource::Text(bind_value_to_string(binds.get(index)?)?))
            } else {
                Some(VectorSource::Text(text.clone()))
            }
        }
        VectorSource::Reference {
            collection,
            vector_id,
        } => {
            if let Some((index, original_collection)) =
                parse_prefixed_index_with_suffix(collection, VECTOR_REF_ID_PREFIX)
            {
                Some(VectorSource::Reference {
                    collection: original_collection.to_string(),
                    vector_id: bind_value_to_u64(binds.get(index)?)?,
                })
            } else {
                Some(VectorSource::Reference {
                    collection: collection.clone(),
                    vector_id: *vector_id,
                })
            }
        }
        VectorSource::Subquery(expr) => Some(VectorSource::Subquery(Box::new(
            bind_query_expr_inner(expr, binds)?,
        ))),
    }
}

fn parameterize_fusion_strategy(fusion: &FusionStrategy, next_index: &mut usize) -> FusionStrategy {
    match fusion {
        FusionStrategy::Rerank { .. } => FusionStrategy::Rerank {
            weight: encode_f32_placeholder(allocate_param_index(next_index)),
        },
        FusionStrategy::FilterThenSearch => FusionStrategy::FilterThenSearch,
        FusionStrategy::SearchThenFilter => FusionStrategy::SearchThenFilter,
        FusionStrategy::RRF { .. } => FusionStrategy::RRF {
            k: encode_u32_placeholder(allocate_param_index(next_index)),
        },
        FusionStrategy::Intersection => FusionStrategy::Intersection,
        FusionStrategy::Union { .. } => FusionStrategy::Union {
            structured_weight: encode_f32_placeholder(allocate_param_index(next_index)),
            vector_weight: encode_f32_placeholder(allocate_param_index(next_index)),
        },
    }
}

fn bind_fusion_strategy(fusion: &FusionStrategy, binds: &[Value]) -> Option<FusionStrategy> {
    match fusion {
        FusionStrategy::Rerank { weight } => Some(FusionStrategy::Rerank {
            weight: bind_placeholder_f32(*weight, binds)?,
        }),
        FusionStrategy::FilterThenSearch => Some(FusionStrategy::FilterThenSearch),
        FusionStrategy::SearchThenFilter => Some(FusionStrategy::SearchThenFilter),
        FusionStrategy::RRF { k } => Some(FusionStrategy::RRF {
            k: bind_placeholder_u32(*k, binds)?,
        }),
        FusionStrategy::Intersection => Some(FusionStrategy::Intersection),
        FusionStrategy::Union {
            structured_weight,
            vector_weight,
        } => Some(FusionStrategy::Union {
            structured_weight: bind_placeholder_f32(*structured_weight, binds)?,
            vector_weight: bind_placeholder_f32(*vector_weight, binds)?,
        }),
    }
}

fn parameterize_metadata_filter(filter: &MetadataFilter, next_index: &mut usize) -> MetadataFilter {
    match filter {
        MetadataFilter::Eq(key, value) => {
            MetadataFilter::Eq(key.clone(), parameterize_metadata_value(value, next_index))
        }
        MetadataFilter::Ne(key, value) => {
            MetadataFilter::Ne(key.clone(), parameterize_metadata_value(value, next_index))
        }
        MetadataFilter::Gt(key, value) => {
            MetadataFilter::Gt(key.clone(), parameterize_metadata_value(value, next_index))
        }
        MetadataFilter::Gte(key, value) => {
            MetadataFilter::Gte(key.clone(), parameterize_metadata_value(value, next_index))
        }
        MetadataFilter::Lt(key, value) => {
            MetadataFilter::Lt(key.clone(), parameterize_metadata_value(value, next_index))
        }
        MetadataFilter::Lte(key, value) => {
            MetadataFilter::Lte(key.clone(), parameterize_metadata_value(value, next_index))
        }
        MetadataFilter::In(key, values) => MetadataFilter::In(
            key.clone(),
            values
                .iter()
                .map(|value| parameterize_metadata_value(value, next_index))
                .collect(),
        ),
        MetadataFilter::NotIn(key, values) => MetadataFilter::NotIn(
            key.clone(),
            values
                .iter()
                .map(|value| parameterize_metadata_value(value, next_index))
                .collect(),
        ),
        MetadataFilter::Contains(_, _) => MetadataFilter::Contains(
            match filter {
                MetadataFilter::Contains(key, _) => key.clone(),
                _ => unreachable!(),
            },
            format!("{STRING_PARAM_PREFIX}{}", allocate_param_index(next_index)),
        ),
        MetadataFilter::StartsWith(_, _) => MetadataFilter::StartsWith(
            match filter {
                MetadataFilter::StartsWith(key, _) => key.clone(),
                _ => unreachable!(),
            },
            format!("{STRING_PARAM_PREFIX}{}", allocate_param_index(next_index)),
        ),
        MetadataFilter::EndsWith(_, _) => MetadataFilter::EndsWith(
            match filter {
                MetadataFilter::EndsWith(key, _) => key.clone(),
                _ => unreachable!(),
            },
            format!("{STRING_PARAM_PREFIX}{}", allocate_param_index(next_index)),
        ),
        MetadataFilter::GeoRadius {
            key,
            center_lat,
            center_lon,
            radius_km,
        } => MetadataFilter::GeoRadius {
            key: key.clone(),
            center_lat: parameterize_f64(*center_lat, next_index),
            center_lon: parameterize_f64(*center_lon, next_index),
            radius_km: parameterize_f64(*radius_km, next_index),
        },
        MetadataFilter::Exists(key) => MetadataFilter::Exists(key.clone()),
        MetadataFilter::NotExists(key) => MetadataFilter::NotExists(key.clone()),
        MetadataFilter::And(filters) => MetadataFilter::And(
            filters
                .iter()
                .map(|filter| parameterize_metadata_filter(filter, next_index))
                .collect(),
        ),
        MetadataFilter::Or(filters) => MetadataFilter::Or(
            filters
                .iter()
                .map(|filter| parameterize_metadata_filter(filter, next_index))
                .collect(),
        ),
        MetadataFilter::Not(inner) => {
            MetadataFilter::Not(Box::new(parameterize_metadata_filter(inner, next_index)))
        }
    }
}

fn bind_metadata_filter(filter: &MetadataFilter, binds: &[Value]) -> Option<MetadataFilter> {
    match filter {
        MetadataFilter::Eq(key, value) => Some(MetadataFilter::Eq(
            key.clone(),
            bind_metadata_value(value, binds)?,
        )),
        MetadataFilter::Ne(key, value) => Some(MetadataFilter::Ne(
            key.clone(),
            bind_metadata_value(value, binds)?,
        )),
        MetadataFilter::Gt(key, value) => Some(MetadataFilter::Gt(
            key.clone(),
            bind_metadata_value(value, binds)?,
        )),
        MetadataFilter::Gte(key, value) => Some(MetadataFilter::Gte(
            key.clone(),
            bind_metadata_value(value, binds)?,
        )),
        MetadataFilter::Lt(key, value) => Some(MetadataFilter::Lt(
            key.clone(),
            bind_metadata_value(value, binds)?,
        )),
        MetadataFilter::Lte(key, value) => Some(MetadataFilter::Lte(
            key.clone(),
            bind_metadata_value(value, binds)?,
        )),
        MetadataFilter::In(key, values) => Some(MetadataFilter::In(
            key.clone(),
            values
                .iter()
                .map(|value| bind_metadata_value(value, binds))
                .collect::<Option<Vec<_>>>()?,
        )),
        MetadataFilter::NotIn(key, values) => Some(MetadataFilter::NotIn(
            key.clone(),
            values
                .iter()
                .map(|value| bind_metadata_value(value, binds))
                .collect::<Option<Vec<_>>>()?,
        )),
        MetadataFilter::Contains(key, value) => Some(MetadataFilter::Contains(
            key.clone(),
            bind_placeholder_string(value, binds)?.unwrap_or_default(),
        )),
        MetadataFilter::StartsWith(key, value) => Some(MetadataFilter::StartsWith(
            key.clone(),
            bind_placeholder_string(value, binds)?.unwrap_or_default(),
        )),
        MetadataFilter::EndsWith(key, value) => Some(MetadataFilter::EndsWith(
            key.clone(),
            bind_placeholder_string(value, binds)?.unwrap_or_default(),
        )),
        MetadataFilter::GeoRadius {
            key,
            center_lat,
            center_lon,
            radius_km,
        } => Some(MetadataFilter::GeoRadius {
            key: key.clone(),
            center_lat: bind_placeholder_f64(*center_lat, binds)?,
            center_lon: bind_placeholder_f64(*center_lon, binds)?,
            radius_km: bind_placeholder_f64(*radius_km, binds)?,
        }),
        MetadataFilter::Exists(key) => Some(MetadataFilter::Exists(key.clone())),
        MetadataFilter::NotExists(key) => Some(MetadataFilter::NotExists(key.clone())),
        MetadataFilter::And(filters) => Some(MetadataFilter::And(
            filters
                .iter()
                .map(|filter| bind_metadata_filter(filter, binds))
                .collect::<Option<Vec<_>>>()?,
        )),
        MetadataFilter::Or(filters) => Some(MetadataFilter::Or(
            filters
                .iter()
                .map(|filter| bind_metadata_filter(filter, binds))
                .collect::<Option<Vec<_>>>()?,
        )),
        MetadataFilter::Not(inner) => Some(MetadataFilter::Not(Box::new(bind_metadata_filter(
            inner, binds,
        )?))),
    }
}

fn parameterize_metadata_value(_value: &MetadataValue, next_index: &mut usize) -> MetadataValue {
    MetadataValue::String(format!(
        "{METADATA_VALUE_PARAM_PREFIX}{}",
        allocate_param_index(next_index)
    ))
}

fn bind_metadata_value(value: &MetadataValue, binds: &[Value]) -> Option<MetadataValue> {
    match value {
        MetadataValue::String(text) => {
            if let Some(index) = parse_placeholder_index(text, METADATA_VALUE_PARAM_PREFIX) {
                Some(bind_value_to_metadata_value(binds.get(index)?)?)
            } else {
                Some(MetadataValue::String(text.clone()))
            }
        }
        other => Some(other.clone()),
    }
}

fn parameterize_join_query(query: &JoinQuery, next_index: &mut usize) -> Option<JoinQuery> {
    Some(JoinQuery {
        left: Box::new(parameterize_query_expr_inner(&query.left, next_index)?),
        right: Box::new(parameterize_query_expr_inner(&query.right, next_index)?),
        join_type: query.join_type,
        lateral: query.lateral,
        using_columns: query.using_columns.clone(),
        on: query.on.clone(),
        group_by: query.group_by.clone(),
        having: query
            .having
            .as_ref()
            .map(|expr| parameterize_expr(expr, next_index)),
        filter: query
            .filter
            .as_ref()
            .map(|filter| parameterize_filter(filter, next_index)),
        order_by: query
            .order_by
            .iter()
            .map(|clause| parameterize_order_by(clause, next_index))
            .collect::<Option<Vec<_>>>()?,
        limit: query.limit,
        offset: query.offset,
        limit_param: query.limit_param,
        offset_param: query.offset_param,
        return_items: query
            .return_items
            .iter()
            .map(|item| parameterize_select_item(item, next_index))
            .collect::<Option<Vec<_>>>()?,
        return_: query
            .return_
            .iter()
            .map(|projection| parameterize_projection(projection, next_index))
            .collect::<Option<Vec<_>>>()?,
    })
}

fn bind_join_query(query: &JoinQuery, binds: &[Value]) -> Option<JoinQuery> {
    Some(JoinQuery {
        left: Box::new(bind_query_expr_inner(&query.left, binds)?),
        right: Box::new(bind_query_expr_inner(&query.right, binds)?),
        join_type: query.join_type,
        lateral: query.lateral,
        using_columns: query.using_columns.clone(),
        on: query.on.clone(),
        group_by: query.group_by.clone(),
        having: match &query.having {
            Some(expr) => Some(bind_expr(expr, binds)?),
            None => None,
        },
        filter: match &query.filter {
            Some(filter) => Some(bind_filter(filter, binds)?),
            None => None,
        },
        order_by: query
            .order_by
            .iter()
            .map(|clause| bind_order_by(clause, binds))
            .collect::<Option<Vec<_>>>()?,
        limit: query.limit,
        offset: query.offset,
        limit_param: query.limit_param,
        offset_param: query.offset_param,
        return_items: query
            .return_items
            .iter()
            .map(|item| bind_select_item(item, binds))
            .collect::<Option<Vec<_>>>()?,
        return_: query
            .return_
            .iter()
            .map(|projection| bind_projection(projection, binds))
            .collect::<Option<Vec<_>>>()?,
    })
}

fn parameterize_graph_query(query: &GraphQuery, next_index: &mut usize) -> Option<GraphQuery> {
    Some(GraphQuery {
        alias: query.alias.clone(),
        pattern: parameterize_graph_pattern(&query.pattern, next_index),
        filter: query
            .filter
            .as_ref()
            .map(|filter| parameterize_filter(filter, next_index)),
        return_: query
            .return_
            .iter()
            .map(|projection| parameterize_projection(projection, next_index))
            .collect::<Option<Vec<_>>>()?,
        limit: query.limit,
    })
}

fn bind_graph_query(query: &GraphQuery, binds: &[Value]) -> Option<GraphQuery> {
    Some(GraphQuery {
        alias: query.alias.clone(),
        pattern: bind_graph_pattern(&query.pattern, binds)?,
        filter: query
            .filter
            .as_ref()
            .and_then(|filter| bind_filter(filter, binds)),
        return_: query
            .return_
            .iter()
            .map(|projection| bind_projection(projection, binds))
            .collect::<Option<Vec<_>>>()?,
        limit: query.limit,
    })
}

fn parameterize_path_query(query: &PathQuery, next_index: &mut usize) -> Option<PathQuery> {
    Some(PathQuery {
        alias: query.alias.clone(),
        from: parameterize_node_selector(&query.from, next_index),
        to: parameterize_node_selector(&query.to, next_index),
        via: query.via.clone(),
        max_length: query.max_length,
        filter: query
            .filter
            .as_ref()
            .map(|filter| parameterize_filter(filter, next_index)),
        return_: query
            .return_
            .iter()
            .map(|projection| parameterize_projection(projection, next_index))
            .collect::<Option<Vec<_>>>()?,
    })
}

fn bind_path_query(query: &PathQuery, binds: &[Value]) -> Option<PathQuery> {
    Some(PathQuery {
        alias: query.alias.clone(),
        from: bind_node_selector(&query.from, binds)?,
        to: bind_node_selector(&query.to, binds)?,
        via: query.via.clone(),
        max_length: query.max_length,
        filter: query
            .filter
            .as_ref()
            .and_then(|filter| bind_filter(filter, binds)),
        return_: query
            .return_
            .iter()
            .map(|projection| bind_projection(projection, binds))
            .collect::<Option<Vec<_>>>()?,
    })
}

fn parameterize_filter(
    filter: &reddb_rql::ast::Filter,
    next_index: &mut usize,
) -> reddb_rql::ast::Filter {
    expr_to_filter(&parameterize_expr(&filter_to_expr(filter), next_index))
}

fn bind_filter(filter: &reddb_rql::ast::Filter, binds: &[Value]) -> Option<reddb_rql::ast::Filter> {
    Some(expr_to_filter(&bind_expr(&filter_to_expr(filter), binds)?))
}

fn parameterize_projection(projection: &Projection, next_index: &mut usize) -> Option<Projection> {
    match projection {
        Projection::All => Some(Projection::All),
        Projection::Column(column) => {
            Some(parameterize_projection_column(column, None, next_index))
        }
        Projection::Alias(column, alias) => Some(parameterize_projection_column(
            column,
            Some(alias.as_str()),
            next_index,
        )),
        Projection::Function(name, args) => Some(Projection::Function(
            name.clone(),
            args.iter()
                .map(|arg| parameterize_projection(arg, next_index))
                .collect::<Option<Vec<_>>>()?,
        )),
        Projection::Expression(filter, alias) => Some(Projection::Expression(
            Box::new(parameterize_filter(filter, next_index)),
            alias.clone(),
        )),
        Projection::Field(field, alias) => Some(Projection::Field(field.clone(), alias.clone())),
        // Slice 7a (#589): window projections are preserved verbatim;
        // they don't carry parameter slots yet.
        Projection::Window { .. } => Some(projection.clone()),
    }
}

fn bind_projection(projection: &Projection, binds: &[Value]) -> Option<Projection> {
    match projection {
        Projection::All => Some(Projection::All),
        Projection::Column(column) => bind_projection_column(column, None, binds),
        Projection::Alias(column, alias) => {
            bind_projection_column(column, Some(alias.as_str()), binds)
        }
        Projection::Function(name, args) => Some(Projection::Function(
            name.clone(),
            args.iter()
                .map(|arg| bind_projection(arg, binds))
                .collect::<Option<Vec<_>>>()?,
        )),
        Projection::Expression(filter, alias) => Some(Projection::Expression(
            Box::new(bind_filter(filter, binds)?),
            alias.clone(),
        )),
        Projection::Field(field, alias) => Some(Projection::Field(field.clone(), alias.clone())),
        Projection::Window { .. } => Some(projection.clone()),
    }
}

fn parameterize_projection_column(
    column: &str,
    alias: Option<&str>,
    next_index: &mut usize,
) -> Projection {
    if column.starts_with("LIT:") {
        let index = *next_index;
        *next_index += 1;
        let placeholder = format!("{PROJECTION_PARAM_PREFIX}{index}");
        if let Some(alias) = alias {
            Projection::Alias(placeholder, alias.to_string())
        } else {
            Projection::Column(placeholder)
        }
    } else if let Some(alias) = alias {
        Projection::Alias(column.to_string(), alias.to_string())
    } else {
        Projection::Column(column.to_string())
    }
}

fn bind_projection_column(
    column: &str,
    alias: Option<&str>,
    binds: &[Value],
) -> Option<Projection> {
    if let Some(index) = parse_placeholder_index(column, PROJECTION_PARAM_PREFIX) {
        let projection = projection_from_literal(binds.get(index)?)?;
        Some(attach_projection_alias(projection, alias))
    } else if let Some(index) = parse_placeholder_index(column, PARAMETER_PROJECTION_PREFIX) {
        let projection = projection_from_literal(binds.get(index)?)?;
        Some(attach_projection_alias(projection, alias))
    } else if let Some(alias) = alias {
        Some(Projection::Alias(column.to_string(), alias.to_string()))
    } else {
        Some(Projection::Column(column.to_string()))
    }
}

fn parameterize_graph_pattern(pattern: &GraphPattern, next_index: &mut usize) -> GraphPattern {
    GraphPattern {
        nodes: pattern
            .nodes
            .iter()
            .map(|node| parameterize_node_pattern(node, next_index))
            .collect(),
        edges: pattern.edges.clone(),
    }
}

fn bind_graph_pattern(pattern: &GraphPattern, binds: &[Value]) -> Option<GraphPattern> {
    Some(GraphPattern {
        nodes: pattern
            .nodes
            .iter()
            .map(|node| bind_node_pattern(node, binds))
            .collect::<Option<Vec<_>>>()?,
        edges: pattern.edges.clone(),
    })
}

fn parameterize_node_pattern(node: &NodePattern, next_index: &mut usize) -> NodePattern {
    NodePattern {
        alias: node.alias.clone(),
        node_label: node.node_label.clone(),
        properties: node
            .properties
            .iter()
            .map(|property| parameterize_property_filter(property, next_index))
            .collect(),
    }
}

fn bind_node_pattern(node: &NodePattern, binds: &[Value]) -> Option<NodePattern> {
    Some(NodePattern {
        alias: node.alias.clone(),
        node_label: node.node_label.clone(),
        properties: node
            .properties
            .iter()
            .map(|property| bind_property_filter(property, binds))
            .collect::<Option<Vec<_>>>()?,
    })
}

fn parameterize_property_filter(filter: &PropertyFilter, next_index: &mut usize) -> PropertyFilter {
    PropertyFilter {
        name: filter.name.clone(),
        op: filter.op,
        value: parameterize_value_placeholder(next_index),
    }
}

fn bind_property_filter(filter: &PropertyFilter, binds: &[Value]) -> Option<PropertyFilter> {
    Some(PropertyFilter {
        name: filter.name.clone(),
        op: filter.op,
        value: bind_value_placeholder(&filter.value, binds)?,
    })
}

fn parameterize_node_selector(selector: &NodeSelector, next_index: &mut usize) -> NodeSelector {
    match selector {
        NodeSelector::ById(_) => {
            let index = *next_index;
            *next_index += 1;
            NodeSelector::ById(format!("{STRING_PARAM_PREFIX}{index}"))
        }
        NodeSelector::ByType { node_label, filter } => NodeSelector::ByType {
            node_label: node_label.clone(),
            filter: filter
                .as_ref()
                .map(|filter| parameterize_property_filter(filter, next_index)),
        },
        NodeSelector::ByRow { table, .. } => {
            let index = *next_index;
            *next_index += 1;
            NodeSelector::ByRow {
                table: format!("{ROW_SELECTOR_TABLE_PREFIX}{index}:{table}"),
                row_id: 0,
            }
        }
    }
}

fn bind_node_selector(selector: &NodeSelector, binds: &[Value]) -> Option<NodeSelector> {
    match selector {
        NodeSelector::ById(id) => {
            if let Some(index) = parse_placeholder_index(id, STRING_PARAM_PREFIX) {
                Some(NodeSelector::ById(bind_value_to_string(binds.get(index)?)?))
            } else {
                Some(NodeSelector::ById(id.clone()))
            }
        }
        NodeSelector::ByType { node_label, filter } => Some(NodeSelector::ByType {
            node_label: node_label.clone(),
            filter: filter
                .as_ref()
                .and_then(|filter| bind_property_filter(filter, binds)),
        }),
        NodeSelector::ByRow { table, row_id } => {
            if let Some((index, original_table)) = parse_row_selector_placeholder(table) {
                Some(NodeSelector::ByRow {
                    table: original_table.to_string(),
                    row_id: bind_value_to_u64(binds.get(index)?)?,
                })
            } else {
                Some(NodeSelector::ByRow {
                    table: table.clone(),
                    row_id: *row_id,
                })
            }
        }
    }
}

fn parameterize_value_placeholder(next_index: &mut usize) -> Value {
    let index = *next_index;
    *next_index += 1;
    Value::text(format!("{VALUE_PARAM_PREFIX}{index}"))
}

fn bind_value_placeholder(value: &Value, binds: &[Value]) -> Option<Value> {
    match value {
        Value::Text(text) => {
            if let Some(index) = parse_placeholder_index(text, VALUE_PARAM_PREFIX) {
                binds.get(index).cloned()
            } else {
                Some(value.clone())
            }
        }
        _ => Some(value.clone()),
    }
}

fn attach_projection_alias(projection: Projection, alias: Option<&str>) -> Projection {
    let Some(alias) = alias else {
        return projection;
    };
    match projection {
        Projection::Field(field, _) => Projection::Field(field, Some(alias.to_string())),
        Projection::Expression(filter, _) => {
            Projection::Expression(filter, Some(alias.to_string()))
        }
        Projection::Function(name, args) => {
            if name.contains(':') {
                Projection::Function(name, args)
            } else {
                Projection::Function(format!("{name}:{alias}"), args)
            }
        }
        Projection::Column(column) => Projection::Alias(column, alias.to_string()),
        Projection::Alias(column, _) => Projection::Alias(column, alias.to_string()),
        Projection::All => Projection::All,
        Projection::Window {
            name, args, window, ..
        } => Projection::Window {
            name,
            args,
            window,
            alias: Some(alias.to_string()),
        },
    }
}

fn bind_value_to_string(value: &Value) -> Option<String> {
    match value {
        Value::Null => None,
        _ => Some(value.to_string()),
    }
}

fn bind_placeholder_string(value: &str, binds: &[Value]) -> Option<Option<String>> {
    if let Some(index) = parse_placeholder_index(value, STRING_PARAM_PREFIX) {
        Some(bind_value_to_string(binds.get(index)?))
    } else {
        Some(Some(value.to_string()))
    }
}

fn bind_value_to_u64(value: &Value) -> Option<u64> {
    match value {
        Value::UnsignedInteger(value) => Some(*value),
        Value::Integer(value) if *value >= 0 => Some(*value as u64),
        Value::BigInt(value) if *value >= 0 => Some(*value as u64),
        Value::Text(value) => value.parse().ok(),
        _ => None,
    }
}

fn parse_placeholder_index(value: &str, prefix: &str) -> Option<usize> {
    value.strip_prefix(prefix)?.parse().ok()
}

fn parse_prefixed_index_with_suffix<'a>(value: &'a str, prefix: &str) -> Option<(usize, &'a str)> {
    let rest = value.strip_prefix(prefix)?;
    let (index, suffix) = rest.split_once(':')?;
    Some((index.parse().ok()?, suffix))
}

fn parse_row_selector_placeholder(value: &str) -> Option<(usize, &str)> {
    let rest = value.strip_prefix(ROW_SELECTOR_TABLE_PREFIX)?;
    let (index, table) = rest.split_once(':')?;
    Some((index.parse().ok()?, table))
}

fn allocate_param_index(next_index: &mut usize) -> usize {
    let index = *next_index;
    *next_index += 1;
    index
}

fn encode_f32_placeholder(index: usize) -> f32 {
    f32::from_bits(FLOAT32_PARAM_BITS_BASE | (index as u32 & 0x003f_ffff))
}

fn decode_f32_placeholder(value: f32) -> Option<usize> {
    let bits = value.to_bits();
    if bits & FLOAT32_PARAM_BITS_BASE == FLOAT32_PARAM_BITS_BASE {
        Some((bits & 0x003f_ffff) as usize)
    } else {
        None
    }
}

fn bind_placeholder_f32(value: f32, binds: &[Value]) -> Option<f32> {
    if let Some(index) = decode_f32_placeholder(value) {
        bind_value_to_f32(binds.get(index)?)
    } else {
        Some(value)
    }
}

fn parameterize_f64(value: f64, next_index: &mut usize) -> f64 {
    if value.is_finite() {
        encode_f64_placeholder(allocate_param_index(next_index))
    } else {
        value
    }
}

fn encode_f64_placeholder(index: usize) -> f64 {
    f64::from_bits(FLOAT64_PARAM_BITS_BASE | (index as u64 & 0x0007_ffff_ffff_ffff))
}

fn decode_f64_placeholder(value: f64) -> Option<usize> {
    let bits = value.to_bits();
    if bits & FLOAT64_PARAM_BITS_BASE == FLOAT64_PARAM_BITS_BASE {
        Some((bits & 0x0007_ffff_ffff_ffff) as usize)
    } else {
        None
    }
}

fn bind_placeholder_f64(value: f64, binds: &[Value]) -> Option<f64> {
    if let Some(index) = decode_f64_placeholder(value) {
        bind_value_to_f64(binds.get(index)?)
    } else {
        Some(value)
    }
}

fn encode_u32_placeholder(index: usize) -> u32 {
    U32_PARAM_BASE | (index as u32 & 0x000f_ffff)
}

fn decode_u32_placeholder(value: u32) -> Option<usize> {
    if value & 0xfff0_0000 == U32_PARAM_BASE {
        Some((value & 0x000f_ffff) as usize)
    } else {
        None
    }
}

fn bind_placeholder_u32(value: u32, binds: &[Value]) -> Option<u32> {
    if let Some(index) = decode_u32_placeholder(value) {
        bind_value_to_u64(binds.get(index)?).and_then(|value| u32::try_from(value).ok())
    } else {
        Some(value)
    }
}

fn bind_value_to_f32(value: &Value) -> Option<f32> {
    match value {
        Value::Float(value) => Some(*value as f32),
        Value::Integer(value) => Some(*value as f32),
        Value::UnsignedInteger(value) => Some(*value as f32),
        Value::BigInt(value) => Some(*value as f32),
        Value::Text(value) => value.parse().ok(),
        _ => None,
    }
}

fn bind_value_to_f64(value: &Value) -> Option<f64> {
    match value {
        Value::Float(value) => Some(*value),
        Value::Integer(value) => Some(*value as f64),
        Value::UnsignedInteger(value) => Some(*value as f64),
        Value::BigInt(value) => Some(*value as f64),
        Value::Text(value) => value.parse().ok(),
        _ => None,
    }
}

fn bind_value_to_metadata_value(value: &Value) -> Option<MetadataValue> {
    match value {
        Value::Text(value) => Some(MetadataValue::String(value.to_string())),
        Value::Integer(value) => Some(MetadataValue::Integer(*value)),
        Value::UnsignedInteger(value) => i64::try_from(*value).ok().map(MetadataValue::Integer),
        Value::BigInt(value) => Some(MetadataValue::Integer(*value)),
        Value::Float(value) => Some(MetadataValue::Float(*value)),
        Value::Boolean(value) => Some(MetadataValue::Bool(*value)),
        Value::Null => Some(MetadataValue::Null),
        _ => None,
    }
}

fn bind_table_query(query: &TableQuery, binds: &[Value]) -> Option<TableQuery> {
    let source = match &query.source {
        Some(TableSource::Name(name)) => Some(TableSource::Name(name.clone())),
        Some(TableSource::Subquery(inner)) => Some(TableSource::Subquery(Box::new(
            bind_query_expr_inner(inner, binds)?,
        ))),
        Some(TableSource::SetOperation {
            left,
            right,
            operator,
        }) => Some(TableSource::SetOperation {
            left: Box::new(bind_available_parameters(left, binds).ok()?),
            right: Box::new(bind_available_parameters(right, binds).ok()?),
            operator: *operator,
        }),
        Some(TableSource::Recursive {
            name,
            columns,
            anchor,
            term,
        }) => Some(TableSource::Recursive {
            name: name.clone(),
            columns: columns.clone(),
            anchor: Box::new(bind_query_expr_inner(anchor, binds)?),
            term: Box::new(bind_query_expr_inner(term, binds)?),
        }),
        Some(TableSource::Values { columns, rows }) => Some(TableSource::Values {
            columns: columns.clone(),
            rows: rows
                .iter()
                .map(|row| row.iter().map(|expr| bind_expr(expr, binds)).collect())
                .collect::<Option<_>>()?,
        }),
        Some(TableSource::Unnest {
            column,
            array,
            ordinality,
        }) => Some(TableSource::Unnest {
            column: column.clone(),
            ordinality: ordinality.clone(),
            array: Box::new(bind_expr(array, binds)?),
        }),
        // Table-valued functions take identifier args only — nothing to bind;
        // preserve them verbatim (issue #795). The inline-graph form (issue
        // #799) is preserved verbatim for the same reason (no plan params).
        Some(other @ (TableSource::Function { .. } | TableSource::InlineGraphFunction { .. })) => {
            Some(other.clone())
        }
        None => None,
    };

    // Like the parser, fill both forms of the WHERE clause. Code that reads only
    // `filter`, such as the view rewrite, would otherwise lose it (B-357).
    let where_expr = bind_optional_expr(query.where_expr.as_ref(), binds)?;
    let filter = where_expr.as_ref().map(expr_to_filter);
    Some(TableQuery {
        table: query.table.clone(),
        source,
        alias: query.alias.clone(),
        select_items: query
            .select_items
            .iter()
            .map(|item| bind_select_item(item, binds))
            .collect::<Option<Vec<_>>>()?,
        columns: query
            .columns
            .iter()
            .map(|projection| bind_projection(projection, binds))
            .collect::<Option<Vec<_>>>()?,
        where_expr,
        filter,
        group_by_exprs: query
            .group_by_exprs
            .iter()
            .map(|expr| bind_expr(expr, binds))
            .collect::<Option<Vec<_>>>()?,
        group_by: Vec::new(),
        having_expr: bind_optional_expr(query.having_expr.as_ref(), binds)?,
        having: None,
        order_by: query
            .order_by
            .iter()
            .map(|clause| bind_order_by(clause, binds))
            .collect::<Option<Vec<_>>>()?,
        limit: query.limit,
        limit_param: query.limit_param,
        offset: query.offset,
        offset_param: query.offset_param,
        expand: query.expand.clone(),
        as_of: query.as_of.clone(),
        sessionize: query.sessionize.clone(),
        distinct: query.distinct,
        distinct_on: query
            .distinct_on
            .iter()
            .map(|expr| bind_expr(expr, binds))
            .collect::<Option<Vec<_>>>()?,
        grouping_sets: query
            .grouping_sets
            .iter()
            .map(|set| {
                set.iter()
                    .map(|expr| bind_expr(expr, binds))
                    .collect::<Option<Vec<_>>>()
            })
            .collect::<Option<Vec<_>>>()?,
    })
}

fn bind_select_item(item: &SelectItem, binds: &[Value]) -> Option<SelectItem> {
    match item {
        SelectItem::Wildcard => Some(SelectItem::Wildcard),
        SelectItem::Expr { expr, alias } => Some(SelectItem::Expr {
            expr: bind_expr(expr, binds)?,
            alias: alias.clone(),
        }),
    }
}

fn bind_order_by(clause: &OrderByClause, binds: &[Value]) -> Option<OrderByClause> {
    Some(OrderByClause {
        field: clause.field.clone(),
        expr: bind_optional_expr(clause.expr.as_ref(), binds)?,
        ascending: clause.ascending,
        nulls_first: clause.nulls_first,
    })
}

fn bind_optional_expr(expr: Option<&Expr>, binds: &[Value]) -> Option<Option<Expr>> {
    match expr {
        Some(expr) => bind_expr(expr, binds).map(Some),
        None => Some(None),
    }
}

fn bind_expr(expr: &Expr, binds: &[Value]) -> Option<Expr> {
    match expr {
        Expr::Literal { .. } | Expr::Column { .. } => Some(expr.clone()),
        Expr::Parameter { index, span } => Some(Expr::Literal {
            value: binds.get(*index)?.clone(),
            span: *span,
        }),
        Expr::BinaryOp { op, lhs, rhs, span } => Some(Expr::BinaryOp {
            op: *op,
            lhs: Box::new(bind_expr(lhs, binds)?),
            rhs: Box::new(bind_expr(rhs, binds)?),
            span: *span,
        }),
        Expr::UnaryOp { op, operand, span } => {
            let mut bound_operand = bind_expr(operand, binds)?;
            if *op == UnaryOp::Neg {
                if let Expr::Literal { value, .. } = &bound_operand {
                    match value {
                        Value::Integer(n) => {
                            if let Some(neg) = n.checked_neg() {
                                return Some(Expr::Literal {
                                    value: Value::Integer(neg),
                                    span: *span,
                                });
                            }
                        }
                        Value::BigInt(n) => {
                            if let Some(neg) = n.checked_neg() {
                                return Some(Expr::Literal {
                                    value: Value::BigInt(neg),
                                    span: *span,
                                });
                            }
                        }
                        Value::UnsignedInteger(n) if *n == i64::MIN.unsigned_abs() => {
                            return Some(Expr::Literal {
                                value: Value::Integer(i64::MIN),
                                span: *span,
                            });
                        }
                        Value::Float(f) => {
                            return Some(Expr::Literal {
                                value: Value::Float(-f),
                                span: *span,
                            });
                        }
                        _ => {}
                    }
                }
            }
            // `x NOT IN (1, NULL)` is never true. The parser keeps the NOT in
            // the list for that, and does so only when it sees the NULL.
            if *op == UnaryOp::Not {
                if let Expr::InList {
                    values, negated, ..
                } = &mut bound_operand
                {
                    if !*negated && values.iter().any(is_null_literal) {
                        *negated = true;
                        return Some(Expr::BinaryOp {
                            op: BinOp::Eq,
                            lhs: Box::new(bound_operand),
                            rhs: Box::new(Expr::lit(Value::Boolean(true))),
                            span: *span,
                        });
                    }
                }
            }
            Some(Expr::UnaryOp {
                op: *op,
                operand: Box::new(bound_operand),
                span: *span,
            })
        }
        Expr::Cast {
            inner,
            target,
            span,
        } => Some(Expr::Cast {
            inner: Box::new(bind_expr(inner, binds)?),
            target: *target,
            span: *span,
        }),
        Expr::FunctionCall { name, args, span } => Some(Expr::FunctionCall {
            name: name.clone(),
            args: args
                .iter()
                .map(|arg| match arg {
                    Expr::Subquery { query, span } if name == reddb_rql::ast::EXISTS_EXPR => {
                        Some(Expr::Subquery {
                            query: reddb_rql::ast::ExprSubquery {
                                query: Box::new(bind_query_expr_inner(&query.query, binds)?),
                            },
                            span: *span,
                        })
                    }
                    _ => bind_expr(arg, binds),
                })
                .collect::<Option<Vec<_>>>()?,
            span: *span,
        }),
        Expr::Case {
            branches,
            else_,
            span,
        } => Some(Expr::Case {
            branches: branches
                .iter()
                .map(|(cond, value)| Some((bind_expr(cond, binds)?, bind_expr(value, binds)?)))
                .collect::<Option<Vec<_>>>()?,
            else_: bind_optional_expr(else_.as_deref(), binds)?.map(Box::new),
            span: *span,
        }),
        Expr::IsNull {
            operand,
            negated,
            span,
        } => Some(Expr::IsNull {
            operand: Box::new(bind_expr(operand, binds)?),
            negated: *negated,
            span: *span,
        }),
        Expr::InList {
            target,
            values,
            negated,
            span,
        } => Some(Expr::InList {
            target: Box::new(bind_expr(target, binds)?),
            values: values
                .iter()
                .map(|value| bind_expr(value, binds))
                .collect::<Option<Vec<_>>>()?,
            negated: *negated,
            span: *span,
        }),
        Expr::Between {
            target,
            low,
            high,
            negated,
            span,
        } => Some(Expr::Between {
            target: Box::new(bind_expr(target, binds)?),
            low: Box::new(bind_expr(low, binds)?),
            high: Box::new(bind_expr(high, binds)?),
            negated: *negated,
            span: *span,
        }),
        Expr::Subquery { query, span } => Some(Expr::Subquery {
            query: reddb_rql::ast::ExprSubquery {
                // A scalar or IN subquery uses the parent statement's parameter
                // numbers and may reference only a subset of that statement's binds.
                query: Box::new(bind_available_parameters(&query.query, binds).ok()?),
            },
            span: *span,
        }),
        Expr::WindowFunctionCall { .. } => Some(expr.clone()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use reddb_rql::ast::{BinOp, FieldRef, SelectItem, TableQuery};
    use reddb_rql::modes::parse_multi;

    #[test]
    fn table_shape_round_trips_with_new_binds() {
        let query = QueryExpr::Table(TableQuery {
            table: "users".to_string(),
            source: None,
            alias: None,
            select_items: vec![SelectItem::Expr {
                expr: Expr::Column {
                    field: FieldRef::TableColumn {
                        table: String::new(),
                        column: "name".to_string(),
                    },
                    span: reddb_rql::ast::Span::synthetic(),
                },
                alias: None,
            }],
            columns: Vec::new(),
            where_expr: Some(Expr::BinaryOp {
                op: BinOp::Eq,
                lhs: Box::new(Expr::Column {
                    field: FieldRef::TableColumn {
                        table: String::new(),
                        column: "age".to_string(),
                    },
                    span: reddb_rql::ast::Span::synthetic(),
                }),
                rhs: Box::new(Expr::Literal {
                    value: Value::Integer(18),
                    span: reddb_rql::ast::Span::synthetic(),
                }),
                span: reddb_rql::ast::Span::synthetic(),
            }),
            filter: None,
            group_by_exprs: Vec::new(),
            group_by: Vec::new(),
            having_expr: None,
            having: None,
            order_by: Vec::new(),
            limit: None,
            limit_param: None,
            offset: None,
            offset_param: None,
            expand: None,
            as_of: None,
            sessionize: None,
            distinct: false,
            distinct_on: Vec::new(),
            grouping_sets: Vec::new(),
        });

        let prepared = parameterize_query_expr(&query).unwrap();
        assert_eq!(prepared.parameter_count, 1);

        let rebound = bind_parameterized_query(
            &prepared.shape,
            &[Value::Integer(42)],
            prepared.parameter_count,
        )
        .unwrap();

        let QueryExpr::Table(bound_table) = rebound else {
            panic!("expected table query");
        };
        match bound_table.where_expr.unwrap() {
            Expr::BinaryOp { rhs, .. } => match *rhs {
                Expr::Literal { value, .. } => assert_eq!(value, Value::Integer(42)),
                other => panic!("expected rebound literal, got {other:?}"),
            },
            other => panic!("expected binary op, got {other:?}"),
        }
    }

    #[test]
    fn user_param_binding_preserves_literal_projection_columns() {
        let query = parse_multi("SELECT $1").unwrap();
        let rebound = bind_user_param_query(&query, &[Value::Integer(42)]).unwrap();
        let QueryExpr::Table(bound_table) = rebound else {
            panic!("expected table query");
        };
        assert_eq!(
            bound_table.columns,
            vec![Projection::Column("LIT:42".into())]
        );
    }

    #[test]
    fn folded_negative_literals_preserve_sign_on_rebind() {
        let update = parse_multi("UPDATE ledger SET delta = -5 WHERE amount = -10").unwrap();
        let prepared = parameterize_query_expr(&update).expect("parameterize update");
        assert_eq!(prepared.parameter_count, 2);
        // `normalize_and_extract` leaves `-` in the cache key (`-?`) and binds
        // positive magnitudes `[9, 25]`.
        let rebound = bind_parameterized_query(
            &prepared.shape,
            &[Value::Integer(9), Value::Integer(25)],
            prepared.parameter_count,
        )
        .expect("rebind update");
        let QueryExpr::Update(bound) = rebound else {
            panic!("expected update query");
        };
        assert_eq!(
            bound.assignments,
            vec![("delta".to_string(), Value::Integer(-9))]
        );
        assert_eq!(
            bound.where_expr,
            Some(Expr::BinaryOp {
                op: BinOp::Eq,
                lhs: Box::new(Expr::Column {
                    field: FieldRef::TableColumn {
                        table: String::new(),
                        column: "amount".to_string(),
                    },
                    span: reddb_rql::ast::Span::synthetic(),
                }),
                rhs: Box::new(Expr::Literal {
                    value: Value::Integer(-25),
                    span: reddb_rql::ast::Span::synthetic(),
                }),
                span: reddb_rql::ast::Span::synthetic(),
            })
        );
    }
}
