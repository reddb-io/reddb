use crate::query::parameters::bind_available_parameters;
use reddb_rql::ast::{
    DeleteQuery, Expr, FusionStrategy, GraphPattern, GraphQuery, HybridQuery, InsertQuery,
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
/// query expression. Validation (arity, gaps) is performed by
/// `user_params::validate` before this call.
pub fn bind_user_param_query(expr: &QueryExpr, params: &[Value]) -> Option<QueryExpr> {
    bind_query_expr_inner(expr, params)
}

pub fn bind_parameterized_query(
    expr: &QueryExpr,
    binds: &[Value],
    parameter_count: usize,
) -> Option<QueryExpr> {
    (binds.len() == parameter_count).then(|| bind_query_expr_inner(expr, binds))?
}

fn parameterize_query_expr_inner(expr: &QueryExpr, next_index: &mut usize) -> Option<QueryExpr> {
    match expr {
        QueryExpr::Table(q) => Some(QueryExpr::Table(parameterize_table_query(q, next_index)?)),
        QueryExpr::Join(q) => Some(QueryExpr::Join(parameterize_join_query(q, next_index)?)),
        QueryExpr::Graph(q) => Some(QueryExpr::Graph(parameterize_graph_query(q, next_index)?)),
        QueryExpr::Path(q) => Some(QueryExpr::Path(parameterize_path_query(q, next_index)?)),
        QueryExpr::Vector(q) => Some(QueryExpr::Vector(parameterize_vector_query(q, next_index)?)),
        QueryExpr::Hybrid(q) => Some(QueryExpr::Hybrid(parameterize_hybrid_query(q, next_index)?)),
        QueryExpr::Insert(q) => Some(QueryExpr::Insert(parameterize_insert_query(q, next_index)?)),
        QueryExpr::Update(q) => Some(QueryExpr::Update(parameterize_update_query(q, next_index)?)),
        QueryExpr::Delete(q) => Some(QueryExpr::Delete(parameterize_delete_query(q, next_index)?)),
        _ => None,
    }
}

fn bind_query_expr_inner(expr: &QueryExpr, binds: &[Value]) -> Option<QueryExpr> {
    match expr {
        QueryExpr::Table(q) => Some(QueryExpr::Table(bind_table_query(q, binds)?)),
        QueryExpr::Join(q) => Some(QueryExpr::Join(bind_join_query(q, binds)?)),
        QueryExpr::Graph(q) => Some(QueryExpr::Graph(bind_graph_query(q, binds)?)),
        QueryExpr::Path(q) => Some(QueryExpr::Path(bind_path_query(q, binds)?)),
        QueryExpr::Vector(q) => Some(QueryExpr::Vector(bind_vector_query(q, binds)?)),
        QueryExpr::Hybrid(q) => Some(QueryExpr::Hybrid(bind_hybrid_query(q, binds)?)),
        QueryExpr::Insert(q) => Some(QueryExpr::Insert(bind_insert_query(q, binds)?)),
        QueryExpr::Update(q) => Some(QueryExpr::Update(bind_update_query(q, binds)?)),
        QueryExpr::Delete(q) => Some(QueryExpr::Delete(bind_delete_query(q, binds)?)),
        _ => None,
    }
}

fn parameterize_optional_filter(
    expr: Option<&Expr>,
    filter: Option<&reddb_rql::ast::Filter>,
    next_index: &mut usize,
) -> Option<Expr> {
    expr.map(|e| parameterize_expr(e, next_index))
        .or_else(|| filter.map(|f| parameterize_expr(&filter_to_expr(f), next_index)))
}

fn map_opt<T, U>(items: &[T], mut f: impl FnMut(&T) -> Option<U>) -> Option<Vec<U>> {
    items.iter().map(&mut f).collect()
}

fn parameterize_table_query(query: &TableQuery, next_index: &mut usize) -> Option<TableQuery> {
    // DESCRIBE/SHOW CREATE carry the identifier as a synthetic filter literal.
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
        Some(TableSource::Unnest { .. } | TableSource::SetOperation { .. }) => return None,
        Some(TableSource::Subquery(inner)) => Some(TableSource::Subquery(Box::new(
            parameterize_query_expr_inner(inner, next_index)?,
        ))),
        Some(other) => Some(other.clone()),
        None => None,
    };
    Some(TableQuery {
        table: query.table.clone(),
        source,
        alias: query.alias.clone(),
        select_items: map_opt(&query.select_items, |i| {
            parameterize_select_item(i, next_index)
        })?,
        columns: Vec::new(),
        where_expr: parameterize_optional_filter(
            query.where_expr.as_ref(),
            query.filter.as_ref(),
            next_index,
        ),
        filter: None,
        group_by_exprs: query
            .group_by_exprs
            .iter()
            .map(|e| parameterize_expr(e, next_index))
            .collect(),
        group_by: Vec::new(),
        having_expr: parameterize_optional_filter(
            query.having_expr.as_ref(),
            query.having.as_ref(),
            next_index,
        ),
        having: None,
        order_by: map_opt(&query.order_by, |c| parameterize_order_by(c, next_index))?,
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
            .map(|e| parameterize_expr(e, next_index))
            .collect(),
        grouping_sets: query
            .grouping_sets
            .iter()
            .map(|set| {
                set.iter()
                    .map(|e| parameterize_expr(e, next_index))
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
            .map(|e| parameterize_expr(e, next_index)),
        ascending: clause.ascending,
        nulls_first: clause.nulls_first,
    })
}

fn parameterize_expr(expr: &Expr, next_index: &mut usize) -> Expr {
    match expr {
        Expr::Literal { value, span } => {
            let param = Expr::Parameter {
                index: allocate_param_index(next_index),
                span: *span,
            };
            // Parsers that fold `-5` into `Expr::Literal(-5)` would lose the
            // minus sign on warm plan-cache hits unless wrapped in `UnaryOp::Neg`.
            let folded_negative = matches!(value, Value::Integer(n) | Value::BigInt(n) if *n < 0)
                || matches!(value, Value::Float(f) if f.is_sign_negative());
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
        Expr::Column { .. }
        | Expr::Parameter { .. }
        | Expr::Subquery { .. }
        | Expr::WindowFunctionCall { .. } => expr.clone(),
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
                .map(|(c, v)| {
                    (
                        parameterize_expr(c, next_index),
                        parameterize_expr(v, next_index),
                    )
                })
                .collect(),
            else_: else_
                .as_ref()
                .map(|e| Box::new(parameterize_expr(e, next_index))),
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
                .map(|v| parameterize_expr(v, next_index))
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
    }
}

fn simple_insert(
    query: &InsertQuery,
    value_exprs: Vec<Vec<Expr>>,
    values: Vec<Vec<Value>>,
) -> InsertQuery {
    InsertQuery {
        table: query.table.clone(),
        entity_type: query.entity_type,
        columns: query.columns.clone(),
        value_exprs,
        values,
        source: None,
        on_conflict: None,
        returning: None,
        ttl_ms: None,
        expires_at_ms: None,
        with_metadata: Vec::new(),
        auto_embed: None,
        suppress_events: query.suppress_events,
    }
}

fn parameterize_insert_query(query: &InsertQuery, next_index: &mut usize) -> Option<InsertQuery> {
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
        (!expr_row.is_empty()).then(|| {
            expr_row
                .iter()
                .map(|e| parameterize_expr(e, next_index))
                .collect::<Vec<_>>()
        })?
    } else if let Some(val_row) = query.values.first() {
        (!val_row.is_empty()).then(|| {
            val_row
                .iter()
                .map(|v| {
                    parameterize_expr(
                        &Expr::Literal {
                            value: v.clone(),
                            span: Default::default(),
                        },
                        next_index,
                    )
                })
                .collect::<Vec<_>>()
        })?
    } else {
        return None;
    };
    Some(simple_insert(query, vec![parameterized_row], Vec::new()))
}

fn bind_insert_query(query: &InsertQuery, binds: &[Value]) -> Option<InsertQuery> {
    let expr_row = query.value_exprs.first()?;
    let bound_exprs = map_opt(expr_row, |e| bind_expr(e, binds))?;
    let values = bound_exprs
        .iter()
        .map(|e| match e {
            Expr::Literal { value, .. } => Some(value.clone()),
            _ => None,
        })
        .collect::<Option<Vec<_>>>()
        .map(|row| vec![row])
        .unwrap_or_default();
    Some(simple_insert(query, vec![bound_exprs], values))
}

fn simple_update(
    query: &UpdateQuery,
    assignment_exprs: Vec<(String, Expr)>,
    assignments: Vec<(String, Value)>,
    where_expr: Option<Expr>,
    filter: Option<reddb_rql::ast::Filter>,
) -> UpdateQuery {
    UpdateQuery {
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
        claim_limit: None,
        claim_exact: false,
        order_by: Vec::new(),
        limit: None,
        suppress_events: query.suppress_events,
    }
}

fn parameterize_update_query(query: &UpdateQuery, next_index: &mut usize) -> Option<UpdateQuery> {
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
        .map(|(col, e)| (col.clone(), parameterize_expr(e, next_index)))
        .collect();
    let where_expr =
        parameterize_optional_filter(query.where_expr.as_ref(), query.filter.as_ref(), next_index);
    Some(simple_update(
        query,
        assignment_exprs,
        Vec::new(),
        where_expr,
        None,
    ))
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
    Some(simple_update(
        query,
        assignment_exprs,
        assignments,
        where_expr,
        filter,
    ))
}

fn parameterize_delete_query(query: &DeleteQuery, next_index: &mut usize) -> Option<DeleteQuery> {
    if query.source.is_some() || query.returning.is_some() {
        return None;
    }
    Some(DeleteQuery {
        table: query.table.clone(),
        source: None,
        where_expr: parameterize_optional_filter(
            query.where_expr.as_ref(),
            query.filter.as_ref(),
            next_index,
        ),
        filter: None,
        returning: None,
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
            .map(|f| parameterize_metadata_filter(f, next_index)),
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
            .and_then(|f| bind_metadata_filter(f, binds)),
        metric: query.metric,
        include_vectors: query.include_vectors,
        include_metadata: query.include_metadata,
        threshold: query.threshold.and_then(|v| bind_placeholder_f32(v, binds)),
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
        VectorSource::Literal(values) => Some(VectorSource::Literal(map_opt(values, |v| {
            bind_placeholder_f32(*v, binds)
        })?)),
        VectorSource::Text(text) => Some(VectorSource::Text(
            if let Some(index) = parse_placeholder_index(text, VECTOR_TEXT_PARAM_PREFIX) {
                bind_value_to_string(binds.get(index)?)?
            } else {
                text.clone()
            },
        )),
        VectorSource::Reference {
            collection,
            vector_id,
        } => {
            if let Some((index, orig)) =
                parse_prefixed_index_with_suffix(collection, VECTOR_REF_ID_PREFIX)
            {
                Some(VectorSource::Reference {
                    collection: orig.to_string(),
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
        FusionStrategy::RRF { .. } => FusionStrategy::RRF {
            k: encode_u32_placeholder(allocate_param_index(next_index)),
        },
        FusionStrategy::Union { .. } => FusionStrategy::Union {
            structured_weight: encode_f32_placeholder(allocate_param_index(next_index)),
            vector_weight: encode_f32_placeholder(allocate_param_index(next_index)),
        },
        other => other.clone(),
    }
}

fn bind_fusion_strategy(fusion: &FusionStrategy, binds: &[Value]) -> Option<FusionStrategy> {
    match fusion {
        FusionStrategy::Rerank { weight } => Some(FusionStrategy::Rerank {
            weight: bind_placeholder_f32(*weight, binds)?,
        }),
        FusionStrategy::RRF { k } => Some(FusionStrategy::RRF {
            k: bind_placeholder_u32(*k, binds)?,
        }),
        FusionStrategy::Union {
            structured_weight,
            vector_weight,
        } => Some(FusionStrategy::Union {
            structured_weight: bind_placeholder_f32(*structured_weight, binds)?,
            vector_weight: bind_placeholder_f32(*vector_weight, binds)?,
        }),
        other => Some(other.clone()),
    }
}

fn parameterize_metadata_filter(filter: &MetadataFilter, next_index: &mut usize) -> MetadataFilter {
    let val = |v: &MetadataValue, idx: &mut usize| parameterize_metadata_value(v, idx);
    let str_param = |idx: &mut usize| format!("{STRING_PARAM_PREFIX}{}", allocate_param_index(idx));
    match filter {
        MetadataFilter::Eq(k, v) => MetadataFilter::Eq(k.clone(), val(v, next_index)),
        MetadataFilter::Ne(k, v) => MetadataFilter::Ne(k.clone(), val(v, next_index)),
        MetadataFilter::Gt(k, v) => MetadataFilter::Gt(k.clone(), val(v, next_index)),
        MetadataFilter::Gte(k, v) => MetadataFilter::Gte(k.clone(), val(v, next_index)),
        MetadataFilter::Lt(k, v) => MetadataFilter::Lt(k.clone(), val(v, next_index)),
        MetadataFilter::Lte(k, v) => MetadataFilter::Lte(k.clone(), val(v, next_index)),
        MetadataFilter::In(k, vs) => {
            MetadataFilter::In(k.clone(), vs.iter().map(|v| val(v, next_index)).collect())
        }
        MetadataFilter::NotIn(k, vs) => {
            MetadataFilter::NotIn(k.clone(), vs.iter().map(|v| val(v, next_index)).collect())
        }
        MetadataFilter::Contains(k, _) => {
            MetadataFilter::Contains(k.clone(), str_param(next_index))
        }
        MetadataFilter::StartsWith(k, _) => {
            MetadataFilter::StartsWith(k.clone(), str_param(next_index))
        }
        MetadataFilter::EndsWith(k, _) => {
            MetadataFilter::EndsWith(k.clone(), str_param(next_index))
        }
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
        MetadataFilter::Exists(k) => MetadataFilter::Exists(k.clone()),
        MetadataFilter::NotExists(k) => MetadataFilter::NotExists(k.clone()),
        MetadataFilter::And(fs) => MetadataFilter::And(
            fs.iter()
                .map(|f| parameterize_metadata_filter(f, next_index))
                .collect(),
        ),
        MetadataFilter::Or(fs) => MetadataFilter::Or(
            fs.iter()
                .map(|f| parameterize_metadata_filter(f, next_index))
                .collect(),
        ),
        MetadataFilter::Not(inner) => {
            MetadataFilter::Not(Box::new(parameterize_metadata_filter(inner, next_index)))
        }
    }
}

fn bind_metadata_filter(filter: &MetadataFilter, binds: &[Value]) -> Option<MetadataFilter> {
    let bind_str = |s: &str| Some(bind_placeholder_string(s, binds)?.unwrap_or_default());
    match filter {
        MetadataFilter::Eq(k, v) => Some(MetadataFilter::Eq(
            k.clone(),
            bind_metadata_value(v, binds)?,
        )),
        MetadataFilter::Ne(k, v) => Some(MetadataFilter::Ne(
            k.clone(),
            bind_metadata_value(v, binds)?,
        )),
        MetadataFilter::Gt(k, v) => Some(MetadataFilter::Gt(
            k.clone(),
            bind_metadata_value(v, binds)?,
        )),
        MetadataFilter::Gte(k, v) => Some(MetadataFilter::Gte(
            k.clone(),
            bind_metadata_value(v, binds)?,
        )),
        MetadataFilter::Lt(k, v) => Some(MetadataFilter::Lt(
            k.clone(),
            bind_metadata_value(v, binds)?,
        )),
        MetadataFilter::Lte(k, v) => Some(MetadataFilter::Lte(
            k.clone(),
            bind_metadata_value(v, binds)?,
        )),
        MetadataFilter::In(k, vs) => Some(MetadataFilter::In(
            k.clone(),
            map_opt(vs, |v| bind_metadata_value(v, binds))?,
        )),
        MetadataFilter::NotIn(k, vs) => Some(MetadataFilter::NotIn(
            k.clone(),
            map_opt(vs, |v| bind_metadata_value(v, binds))?,
        )),
        MetadataFilter::Contains(k, v) => Some(MetadataFilter::Contains(k.clone(), bind_str(v)?)),
        MetadataFilter::StartsWith(k, v) => {
            Some(MetadataFilter::StartsWith(k.clone(), bind_str(v)?))
        }
        MetadataFilter::EndsWith(k, v) => Some(MetadataFilter::EndsWith(k.clone(), bind_str(v)?)),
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
        MetadataFilter::Exists(k) => Some(MetadataFilter::Exists(k.clone())),
        MetadataFilter::NotExists(k) => Some(MetadataFilter::NotExists(k.clone())),
        MetadataFilter::And(fs) => Some(MetadataFilter::And(map_opt(fs, |f| {
            bind_metadata_filter(f, binds)
        })?)),
        MetadataFilter::Or(fs) => Some(MetadataFilter::Or(map_opt(fs, |f| {
            bind_metadata_filter(f, binds)
        })?)),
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
            match parse_placeholder_index(text, METADATA_VALUE_PARAM_PREFIX) {
                Some(index) => bind_value_to_metadata_value(binds.get(index)?),
                None => Some(MetadataValue::String(text.clone())),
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
            .map(|e| parameterize_expr(e, next_index)),
        filter: query
            .filter
            .as_ref()
            .map(|f| parameterize_filter(f, next_index)),
        order_by: map_opt(&query.order_by, |c| parameterize_order_by(c, next_index))?,
        limit: query.limit,
        offset: query.offset,
        limit_param: query.limit_param,
        offset_param: query.offset_param,
        return_items: map_opt(&query.return_items, |i| {
            parameterize_select_item(i, next_index)
        })?,
        return_: map_opt(&query.return_, |p| parameterize_projection(p, next_index))?,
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
        having: bind_optional_expr(query.having.as_ref(), binds)?,
        filter: query
            .filter
            .as_ref()
            .map_or(Some(None), |f| bind_filter(f, binds).map(Some))?,
        order_by: map_opt(&query.order_by, |c| bind_order_by(c, binds))?,
        limit: query.limit,
        offset: query.offset,
        limit_param: query.limit_param,
        offset_param: query.offset_param,
        return_items: map_opt(&query.return_items, |i| bind_select_item(i, binds))?,
        return_: map_opt(&query.return_, |p| bind_projection(p, binds))?,
    })
}

fn parameterize_graph_query(query: &GraphQuery, next_index: &mut usize) -> Option<GraphQuery> {
    Some(GraphQuery {
        alias: query.alias.clone(),
        pattern: parameterize_graph_pattern(&query.pattern, next_index),
        filter: query
            .filter
            .as_ref()
            .map(|f| parameterize_filter(f, next_index)),
        return_: map_opt(&query.return_, |p| parameterize_projection(p, next_index))?,
        limit: query.limit,
    })
}

fn bind_graph_query(query: &GraphQuery, binds: &[Value]) -> Option<GraphQuery> {
    Some(GraphQuery {
        alias: query.alias.clone(),
        pattern: bind_graph_pattern(&query.pattern, binds)?,
        filter: query.filter.as_ref().and_then(|f| bind_filter(f, binds)),
        return_: map_opt(&query.return_, |p| bind_projection(p, binds))?,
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
            .map(|f| parameterize_filter(f, next_index)),
        return_: map_opt(&query.return_, |p| parameterize_projection(p, next_index))?,
    })
}

fn bind_path_query(query: &PathQuery, binds: &[Value]) -> Option<PathQuery> {
    Some(PathQuery {
        alias: query.alias.clone(),
        from: bind_node_selector(&query.from, binds)?,
        to: bind_node_selector(&query.to, binds)?,
        via: query.via.clone(),
        max_length: query.max_length,
        filter: query.filter.as_ref().and_then(|f| bind_filter(f, binds)),
        return_: map_opt(&query.return_, |p| bind_projection(p, binds))?,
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
        Projection::All | Projection::Field(_, _) | Projection::Window { .. } => {
            Some(projection.clone())
        }
        Projection::Column(col) => Some(parameterize_projection_column(col, None, next_index)),
        Projection::Alias(col, alias) => {
            Some(parameterize_projection_column(col, Some(alias), next_index))
        }
        Projection::Function(name, args) => Some(Projection::Function(
            name.clone(),
            map_opt(args, |a| parameterize_projection(a, next_index))?,
        )),
        Projection::Expression(filter, alias) => Some(Projection::Expression(
            Box::new(parameterize_filter(filter, next_index)),
            alias.clone(),
        )),
    }
}

fn bind_projection(projection: &Projection, binds: &[Value]) -> Option<Projection> {
    match projection {
        Projection::All | Projection::Field(_, _) | Projection::Window { .. } => {
            Some(projection.clone())
        }
        Projection::Column(col) => bind_projection_column(col, None, binds),
        Projection::Alias(col, alias) => bind_projection_column(col, Some(alias), binds),
        Projection::Function(name, args) => Some(Projection::Function(
            name.clone(),
            map_opt(args, |a| bind_projection(a, binds))?,
        )),
        Projection::Expression(filter, alias) => Some(Projection::Expression(
            Box::new(bind_filter(filter, binds)?),
            alias.clone(),
        )),
    }
}

fn parameterize_projection_column(
    column: &str,
    alias: Option<&str>,
    next_index: &mut usize,
) -> Projection {
    let col = if column.starts_with("LIT:") {
        format!(
            "{PROJECTION_PARAM_PREFIX}{}",
            allocate_param_index(next_index)
        )
    } else {
        column.to_string()
    };
    match alias {
        Some(alias) => Projection::Alias(col, alias.to_string()),
        None => Projection::Column(col),
    }
}

fn bind_projection_column(
    column: &str,
    alias: Option<&str>,
    binds: &[Value],
) -> Option<Projection> {
    if let Some(index) = parse_placeholder_index(column, PROJECTION_PARAM_PREFIX)
        .or_else(|| parse_placeholder_index(column, PARAMETER_PROJECTION_PREFIX))
    {
        let projection = projection_from_literal(binds.get(index)?)?;
        Some(attach_projection_alias(projection, alias))
    } else {
        Some(match alias {
            Some(alias) => Projection::Alias(column.to_string(), alias.to_string()),
            None => Projection::Column(column.to_string()),
        })
    }
}

fn parameterize_graph_pattern(pattern: &GraphPattern, next_index: &mut usize) -> GraphPattern {
    GraphPattern {
        nodes: pattern
            .nodes
            .iter()
            .map(|n| parameterize_node_pattern(n, next_index))
            .collect(),
        edges: pattern.edges.clone(),
    }
}

fn bind_graph_pattern(pattern: &GraphPattern, binds: &[Value]) -> Option<GraphPattern> {
    Some(GraphPattern {
        nodes: map_opt(&pattern.nodes, |n| bind_node_pattern(n, binds))?,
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
            .map(|p| parameterize_property_filter(p, next_index))
            .collect(),
    }
}

fn bind_node_pattern(node: &NodePattern, binds: &[Value]) -> Option<NodePattern> {
    Some(NodePattern {
        alias: node.alias.clone(),
        node_label: node.node_label.clone(),
        properties: map_opt(&node.properties, |p| bind_property_filter(p, binds))?,
    })
}

fn parameterize_property_filter(filter: &PropertyFilter, next_index: &mut usize) -> PropertyFilter {
    PropertyFilter {
        name: filter.name.clone(),
        op: filter.op,
        value: Value::text(format!(
            "{VALUE_PARAM_PREFIX}{}",
            allocate_param_index(next_index)
        )),
    }
}

fn bind_property_filter(filter: &PropertyFilter, binds: &[Value]) -> Option<PropertyFilter> {
    let value = match &filter.value {
        Value::Text(text) => match parse_placeholder_index(text, VALUE_PARAM_PREFIX) {
            Some(index) => binds.get(index)?.clone(),
            None => filter.value.clone(),
        },
        _ => filter.value.clone(),
    };
    Some(PropertyFilter {
        name: filter.name.clone(),
        op: filter.op,
        value,
    })
}

fn parameterize_node_selector(selector: &NodeSelector, next_index: &mut usize) -> NodeSelector {
    match selector {
        NodeSelector::ById(_) => NodeSelector::ById(format!(
            "{STRING_PARAM_PREFIX}{}",
            allocate_param_index(next_index)
        )),
        NodeSelector::ByType { node_label, filter } => NodeSelector::ByType {
            node_label: node_label.clone(),
            filter: filter
                .as_ref()
                .map(|f| parameterize_property_filter(f, next_index)),
        },
        NodeSelector::ByRow { table, .. } => NodeSelector::ByRow {
            table: format!(
                "{ROW_SELECTOR_TABLE_PREFIX}{}:{table}",
                allocate_param_index(next_index)
            ),
            row_id: 0,
        },
    }
}

fn bind_node_selector(selector: &NodeSelector, binds: &[Value]) -> Option<NodeSelector> {
    match selector {
        NodeSelector::ById(id) => Some(NodeSelector::ById(
            if let Some(index) = parse_placeholder_index(id, STRING_PARAM_PREFIX) {
                bind_value_to_string(binds.get(index)?)?
            } else {
                id.clone()
            },
        )),
        NodeSelector::ByType { node_label, filter } => Some(NodeSelector::ByType {
            node_label: node_label.clone(),
            filter: filter.as_ref().and_then(|f| bind_property_filter(f, binds)),
        }),
        NodeSelector::ByRow { table, row_id } => {
            if let Some((index, orig)) =
                parse_prefixed_index_with_suffix(table, ROW_SELECTOR_TABLE_PREFIX)
            {
                Some(NodeSelector::ByRow {
                    table: orig.to_string(),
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
            let name = if name.contains(':') {
                name
            } else {
                format!("{name}:{alias}")
            };
            Projection::Function(name, args)
        }
        Projection::Column(column) | Projection::Alias(column, _) => {
            Projection::Alias(column, alias.to_string())
        }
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
    (!matches!(value, Value::Null)).then(|| value.to_string())
}

fn bind_placeholder_string(value: &str, binds: &[Value]) -> Option<Option<String>> {
    match parse_placeholder_index(value, STRING_PARAM_PREFIX) {
        Some(index) => Some(bind_value_to_string(binds.get(index)?)),
        None => Some(Some(value.to_string())),
    }
}

fn bind_value_to_u64(value: &Value) -> Option<u64> {
    match value {
        Value::UnsignedInteger(v) => Some(*v),
        Value::Integer(v) | Value::BigInt(v) if *v >= 0 => Some(*v as u64),
        Value::Text(v) => v.parse().ok(),
        _ => None,
    }
}

fn parse_placeholder_index(value: &str, prefix: &str) -> Option<usize> {
    value.strip_prefix(prefix)?.parse().ok()
}

fn parse_prefixed_index_with_suffix<'a>(value: &'a str, prefix: &str) -> Option<(usize, &'a str)> {
    let (index, suffix) = value.strip_prefix(prefix)?.split_once(':')?;
    Some((index.parse().ok()?, suffix))
}

fn allocate_param_index(next_index: &mut usize) -> usize {
    let index = *next_index;
    *next_index += 1;
    index
}

fn encode_f32_placeholder(index: usize) -> f32 {
    f32::from_bits(FLOAT32_PARAM_BITS_BASE | (index as u32 & 0x003f_ffff))
}

fn bind_placeholder_f32(value: f32, binds: &[Value]) -> Option<f32> {
    let bits = value.to_bits();
    if bits & FLOAT32_PARAM_BITS_BASE == FLOAT32_PARAM_BITS_BASE {
        bind_value_to_f32(binds.get((bits & 0x003f_ffff) as usize)?)
    } else {
        Some(value)
    }
}

fn parameterize_f64(value: f64, next_index: &mut usize) -> f64 {
    if value.is_finite() {
        f64::from_bits(
            FLOAT64_PARAM_BITS_BASE
                | (allocate_param_index(next_index) as u64 & 0x0007_ffff_ffff_ffff),
        )
    } else {
        value
    }
}

fn bind_placeholder_f64(value: f64, binds: &[Value]) -> Option<f64> {
    let bits = value.to_bits();
    if bits & FLOAT64_PARAM_BITS_BASE == FLOAT64_PARAM_BITS_BASE {
        bind_value_to_f64(binds.get((bits & 0x0007_ffff_ffff_ffff) as usize)?)
    } else {
        Some(value)
    }
}

fn encode_u32_placeholder(index: usize) -> u32 {
    U32_PARAM_BASE | (index as u32 & 0x000f_ffff)
}

fn bind_placeholder_u32(value: u32, binds: &[Value]) -> Option<u32> {
    if value & 0xfff0_0000 == U32_PARAM_BASE {
        bind_value_to_u64(binds.get((value & 0x000f_ffff) as usize)?)
            .and_then(|v| u32::try_from(v).ok())
    } else {
        Some(value)
    }
}

fn bind_value_to_f32(value: &Value) -> Option<f32> {
    match value {
        Value::Float(v) => Some(*v as f32),
        Value::Integer(v) | Value::BigInt(v) => Some(*v as f32),
        Value::UnsignedInteger(v) => Some(*v as f32),
        Value::Text(v) => v.parse().ok(),
        _ => None,
    }
}

fn bind_value_to_f64(value: &Value) -> Option<f64> {
    match value {
        Value::Float(v) => Some(*v),
        Value::Integer(v) | Value::BigInt(v) => Some(*v as f64),
        Value::UnsignedInteger(v) => Some(*v as f64),
        Value::Text(v) => v.parse().ok(),
        _ => None,
    }
}

fn bind_value_to_metadata_value(value: &Value) -> Option<MetadataValue> {
    match value {
        Value::Text(v) => Some(MetadataValue::String(v.to_string())),
        Value::Integer(v) | Value::BigInt(v) => Some(MetadataValue::Integer(*v)),
        Value::UnsignedInteger(v) => i64::try_from(*v).ok().map(MetadataValue::Integer),
        Value::Float(v) => Some(MetadataValue::Float(*v)),
        Value::Boolean(v) => Some(MetadataValue::Bool(*v)),
        Value::Null => Some(MetadataValue::Null),
        _ => None,
    }
}

fn bind_table_query(query: &TableQuery, binds: &[Value]) -> Option<TableQuery> {
    let source = match &query.source {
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
            rows: map_opt(rows, |row| map_opt(row, |e| bind_expr(e, binds)))?,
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
        Some(other) => Some(other.clone()),
        None => None,
    };
    Some(TableQuery {
        table: query.table.clone(),
        source,
        alias: query.alias.clone(),
        select_items: map_opt(&query.select_items, |i| bind_select_item(i, binds))?,
        columns: map_opt(&query.columns, |p| bind_projection(p, binds))?,
        where_expr: bind_optional_expr(query.where_expr.as_ref(), binds)?,
        filter: None,
        group_by_exprs: map_opt(&query.group_by_exprs, |e| bind_expr(e, binds))?,
        group_by: Vec::new(),
        having_expr: bind_optional_expr(query.having_expr.as_ref(), binds)?,
        having: None,
        order_by: map_opt(&query.order_by, |c| bind_order_by(c, binds))?,
        limit: query.limit,
        limit_param: query.limit_param,
        offset: query.offset,
        offset_param: query.offset_param,
        expand: query.expand.clone(),
        as_of: query.as_of.clone(),
        sessionize: query.sessionize.clone(),
        distinct: query.distinct,
        distinct_on: map_opt(&query.distinct_on, |e| bind_expr(e, binds))?,
        grouping_sets: map_opt(&query.grouping_sets, |set| {
            map_opt(set, |e| bind_expr(e, binds))
        })?,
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
    expr.map_or(Some(None), |e| bind_expr(e, binds).map(Some))
}

fn bind_expr(expr: &Expr, binds: &[Value]) -> Option<Expr> {
    match expr {
        Expr::Literal { .. } | Expr::Column { .. } | Expr::WindowFunctionCall { .. } => {
            Some(expr.clone())
        }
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
            let bound_operand = bind_expr(operand, binds)?;
            if *op == UnaryOp::Neg {
                if let Expr::Literal { value, .. } = &bound_operand {
                    let negated = match value {
                        Value::Integer(n) => n.checked_neg().map(Value::Integer),
                        Value::BigInt(n) => n.checked_neg().map(Value::BigInt),
                        Value::UnsignedInteger(n) if *n == i64::MIN.unsigned_abs() => {
                            Some(Value::Integer(i64::MIN))
                        }
                        Value::Float(f) => Some(Value::Float(-f)),
                        _ => None,
                    };
                    if let Some(value) = negated {
                        return Some(Expr::Literal { value, span: *span });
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
            args: map_opt(args, |arg| match arg {
                Expr::Subquery { query, span } if name == reddb_rql::ast::EXISTS_EXPR => {
                    Some(Expr::Subquery {
                        query: reddb_rql::ast::ExprSubquery {
                            query: Box::new(bind_query_expr_inner(&query.query, binds)?),
                        },
                        span: *span,
                    })
                }
                _ => bind_expr(arg, binds),
            })?,
            span: *span,
        }),
        Expr::Case {
            branches,
            else_,
            span,
        } => Some(Expr::Case {
            branches: map_opt(branches, |(c, v)| {
                Some((bind_expr(c, binds)?, bind_expr(v, binds)?))
            })?,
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
            values: map_opt(values, |v| bind_expr(v, binds))?,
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
                query: Box::new(bind_available_parameters(&query.query, binds).ok()?),
            },
            span: *span,
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use reddb_rql::ast::{BinOp, FieldRef, SelectItem, Span, TableQuery};
    use reddb_rql::modes::parse_multi;

    fn col(column: &str) -> Expr {
        Expr::Column {
            field: FieldRef::TableColumn {
                table: String::new(),
                column: column.to_string(),
            },
            span: Span::synthetic(),
        }
    }

    #[test]
    fn table_shape_round_trips_with_new_binds() {
        let query = QueryExpr::Table(TableQuery {
            table: "users".to_string(),
            source: None,
            alias: None,
            select_items: vec![SelectItem::Expr {
                expr: col("name"),
                alias: None,
            }],
            columns: Vec::new(),
            where_expr: Some(Expr::BinaryOp {
                op: BinOp::Eq,
                lhs: Box::new(col("age")),
                rhs: Box::new(Expr::Literal {
                    value: Value::Integer(18),
                    span: Span::synthetic(),
                }),
                span: Span::synthetic(),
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
        let QueryExpr::Table(bound_table) = bind_parameterized_query(
            &prepared.shape,
            &[Value::Integer(42)],
            prepared.parameter_count,
        )
        .unwrap() else {
            panic!("expected table query");
        };
        assert!(matches!(
            bound_table.where_expr.unwrap(),
            Expr::BinaryOp { rhs, .. } if matches!(*rhs, Expr::Literal { value: Value::Integer(42), .. })
        ));
    }

    #[test]
    fn user_param_binding_preserves_literal_projection_columns() {
        let QueryExpr::Table(bound_table) =
            bind_user_param_query(&parse_multi("SELECT $1").unwrap(), &[Value::Integer(42)])
                .unwrap()
        else {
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
        let QueryExpr::Update(bound) = bind_parameterized_query(
            &prepared.shape,
            &[Value::Integer(9), Value::Integer(25)],
            prepared.parameter_count,
        )
        .expect("rebind update") else {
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
                lhs: Box::new(col("amount")),
                rhs: Box::new(Expr::Literal {
                    value: Value::Integer(-25),
                    span: Span::synthetic()
                }),
                span: Span::synthetic(),
            })
        );
    }
}
