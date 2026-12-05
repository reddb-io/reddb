//! Native source-free SELECT classification, validation and projection.
use super::aggregation::has_aggregate_projections;
use crate::query::{
    labels::projection_name,
    unified::{UnifiedRecord, UnifiedResult},
};
use reddb_rql::ast::{Expr, Projection, SelectItem, TableQuery};
use reddb_rql::sql_lowering::{
    effective_table_group_by_exprs, effective_table_having_filter, effective_table_projections,
};
use reddb_types::Value;

/// A source-free scalar SELECT (no `FROM`) parses to the synthetic `any`
/// table with only source-free scalar projections (literals, session
/// functions like `CURRENT_USER()`, `CONFIG(...)`, ...). It reads no user
/// table, so table-read authorization must not gate it — the authz layer
/// consults this to skip projection checks for such queries.
pub fn table_query_is_implicit_scalar_select(query: &TableQuery) -> bool {
    query.table == "any"
        && query.alias.is_none()
        && query.source.is_none()
        && !query.select_items.is_empty()
        && query
            .select_items
            .iter()
            .all(select_item_is_source_free_scalar)
}

/// Exact storage-free branch used by scalar evaluation and authorization.
pub fn table_query_is_storage_free(query: &TableQuery) -> bool {
    table_query_is_implicit_scalar_select(query)
        && !has_aggregate_projections(&effective_table_projections(query))
        && effective_table_group_by_exprs(query).is_empty()
        && effective_table_having_filter(query).is_none()
}

fn select_item_is_source_free_scalar(item: &SelectItem) -> bool {
    match item {
        SelectItem::Wildcard => false,
        SelectItem::Expr { expr, .. } => expr_is_source_free(expr),
    }
}

fn expr_is_source_free(expr: &Expr) -> bool {
    match expr {
        Expr::Literal { .. } | Expr::Parameter { .. } => true,
        Expr::Column { .. } => false,
        Expr::UnaryOp { operand, .. } => expr_is_source_free(operand),
        Expr::BinaryOp { lhs, rhs, .. } => expr_is_source_free(lhs) && expr_is_source_free(rhs),
        Expr::Cast { inner, .. } => expr_is_source_free(inner),
        Expr::FunctionCall { name, args, .. } => {
            if name.eq_ignore_ascii_case("CONFIG") {
                return (1..=2).contains(&args.len())
                    && expr_is_path_like(&args[0])
                    && args.get(1).is_none_or(|expr| {
                        matches!(expr, Expr::Column { .. }) || expr_is_source_free(expr)
                    });
            }
            if name.eq_ignore_ascii_case("KV") {
                return (2..=3).contains(&args.len())
                    && expr_is_path_like(&args[0])
                    && expr_is_path_like(&args[1])
                    && args.get(2).is_none_or(|expr| {
                        matches!(expr, Expr::Column { .. }) || expr_is_source_free(expr)
                    });
            }
            args.iter().all(expr_is_source_free)
        }
        Expr::Case {
            branches, else_, ..
        } => {
            branches
                .iter()
                .all(|(cond, value)| expr_is_source_free(cond) && expr_is_source_free(value))
                && else_.as_deref().is_none_or(expr_is_source_free)
        }
        Expr::IsNull { operand, .. } => expr_is_source_free(operand),
        Expr::InList { target, values, .. } => {
            expr_is_source_free(target) && values.iter().all(expr_is_source_free)
        }
        Expr::Between {
            target, low, high, ..
        } => expr_is_source_free(target) && expr_is_source_free(low) && expr_is_source_free(high),
        Expr::Subquery { .. } => false,
        Expr::WindowFunctionCall { .. } => false,
    }
}

fn expr_is_path_like(expr: &Expr) -> bool {
    matches!(expr, Expr::Literal { .. } | Expr::Column { .. })
}

/// Run the native source-free SELECT branch after binding and predicate evaluation.
/// The host resolves each expression with its session and secret policy.
pub fn execute_with_host<E>(
    query: &TableQuery,
    projections: &[Projection],
    filter_matches: bool,
    mut value: impl FnMut(&Expr, &Projection, &str) -> Result<Value, E>,
) -> Result<UnifiedResult, E> {
    let columns: Vec<_> = projections.iter().map(projection_name).collect();
    let mut records = Vec::new();
    if filter_matches {
        let mut row = UnifiedRecord::new();
        for ((item, projection), label) in query.select_items.iter().zip(projections).zip(&columns)
        {
            if let SelectItem::Expr { expr, .. } = item {
                row.set(label, value(expr, projection, label)?);
            }
        }
        if query.offset.unwrap_or(0) == 0 && query.limit != Some(0) {
            records.push(row);
        }
    }
    Ok(UnifiedResult {
        columns,
        records,
        ..Default::default()
    })
}

pub fn validate_projection_functions(items: &[SelectItem]) -> Result<(), String> {
    for item in items {
        let SelectItem::Expr { expr, .. } = item else {
            continue;
        };
        let mut unknown = None;
        crate::query::parameters::visit_expr(expr, &mut |expr| {
            if unknown.is_some() {
                return;
            }
            if let Expr::FunctionCall { name, .. } = expr {
                if !is_projection_function(name) {
                    unknown = Some(name.to_ascii_lowercase());
                }
            }
        });
        if let Some(name) = unknown {
            return Err(format!("function {name} does not exist"));
        }
    }
    Ok(())
}

fn is_projection_function(name: &str) -> bool {
    if name == reddb_rql::sql_lowering::AGGREGATE_FILTER
        || reddb_types::function_catalog::FUNCTION_CATALOG
            .iter()
            .any(|entry| entry.name.eq_ignore_ascii_case(name))
    {
        return true;
    }

    let name = name.to_ascii_uppercase();
    super::aggregation::is_aggregate_function(&name)
        // Legacy scalar dispatch and native contextual calls outside the signature catalog.
        || matches!(
            name.as_str(),
            "ADD" | "SUB" | "MUL" | "DIV" | "MOD" | "CASE" | "CAST"
                | "CURRENT_TIME" | "USER" | "GEO_DISTANCE_VINCENTY" | "GEO_MIDPOINT"
                | "CRON_OCCURRENCES" | "CONFIG" | "KV" | "__SECRET_REF" | "__KV_REF"
                | "PG_ADVISORY_LOCK" | "PG_TRY_ADVISORY_LOCK"
                | "PG_ADVISORY_UNLOCK" | "PG_ADVISORY_UNLOCK_ALL"
                | "EMBED" | "ML_CLASSIFY" | "ML_PREDICT_PROBA"
                | "SEMANTIC_CACHE_GET" | "SEMANTIC_CACHE_PUT"
                | "CA_REGISTER" | "CA_DROP" | "CA_STATE" | "CA_LIST" | "CA_REFRESH" | "CA_QUERY"
                | "LIST_HYPERTABLES" | "SHOW_HYPERTABLES" | "LIST_MODELS" | "SHOW_MODELS"
                | "HYPERTABLE_PRUNE_CHUNKS" | "HYPERTABLE_DROP_CHUNKS_BEFORE"
                | "HYPERTABLE_SWEEP_EXPIRED" | "HYPERTABLE_SHOW_CHUNKS"
                | "HYPERTABLE_SWEEP_ALL_EXPIRED" | "HYPERTABLE_SET_TTL"
                | "HYPERTABLE_GET_TTL" | "HYPERTABLE_CHUNKS_EXPIRING_WITHIN"
                | "MODEL_REGISTER" | "MODEL_DROP" | "RED.LCA"
        )
}
