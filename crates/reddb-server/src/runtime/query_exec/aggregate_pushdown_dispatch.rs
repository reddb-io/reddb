use super::aggregate_planner::{
    AggregateExpr, AggregateOp, AggregateQueryAst, AggregateQueryPlanner, PlanError,
};
use super::filter_compiled::{
    classify_field, resolve_kind, CompiledEntityFilter, CompiledEntityFilterDecision,
    EntityFieldKind,
};
use crate::api::{RedDBError, RedDBResult};
use crate::storage::query::unified::{UnifiedRecord, UnifiedResult};
use crate::RedDB;
use reddb_rql::ast::{Expr, FieldRef, Projection};
use reddb_rql::sql_lowering::{
    effective_table_group_by_exprs, effective_table_having_filter, effective_table_projections,
};
use reddb_types::Value;
use std::sync::Arc;

use super::TableQuery;

pub(super) fn try_execute_pushdown_aggregate(
    db: &RedDB,
    query: &TableQuery,
) -> RedDBResult<Option<UnifiedResult>> {
    if query.expand.is_some() {
        return Ok(None);
    }
    if !query.order_by.is_empty() {
        return Ok(None);
    }
    if effective_table_having_filter(query).is_some() {
        return Ok(None);
    }

    let group_by = effective_table_group_by_exprs(query);
    if group_by.len() != 1 {
        return Ok(None);
    }
    let Some(group_column) = simple_column_group_by(&group_by[0]) else {
        return Ok(None);
    };

    let projections = effective_table_projections(query);
    let Some(plan_pieces) = lower_projections(&projections, group_column) else {
        return Ok(None);
    };

    let table_name = query.table.as_str();
    let table_alias = query.alias.as_deref().unwrap_or(table_name);

    let group_field = FieldRef::TableColumn {
        table: String::new(),
        column: group_column.to_owned(),
    };
    let group_kind = classify_field(&group_field, table_name, table_alias);
    if !is_fast_kind(&group_kind) {
        return Ok(None);
    }

    let mut aggregates = Vec::with_capacity(plan_pieces.aggregates.len());
    let mut input_kinds = Vec::new();
    for mut piece in plan_pieces.aggregates {
        if let Some(column) = piece.input_column {
            let field = FieldRef::TableColumn {
                table: String::new(),
                column,
            };
            let kind = classify_field(&field, table_name, table_alias);
            if !is_fast_kind(&kind) {
                return Ok(None);
            }
            piece.expr.input_index = input_kinds.len();
            input_kinds.push(kind);
        }
        aggregates.push(piece.expr);
    }

    let ast = AggregateQueryAst {
        group_by_output_name: group_column.to_owned(),
        aggregates,
    };

    let manager = db
        .store()
        .get_collection(query.table.as_str())
        .ok_or_else(|| RedDBError::NotFound(query.table.clone()))?;

    let compiled_filter = super::bound_table_filter(db, query)
        .as_ref()
        .map(|f| CompiledEntityFilter::compile(f, table_name, table_alias));
    if compiled_filter
        .as_ref()
        .is_some_and(CompiledEntityFilter::has_fallback)
    {
        return Ok(None);
    }

    let groups_max = crate::runtime::materialization_limit::max_materialized_rows(db)?;
    let mut planner = AggregateQueryPlanner::new(&ast, groups_max).map_err(planner_error)?;
    let mut agg_inputs = Vec::with_capacity(input_kinds.len());
    let snapshot = crate::runtime::impl_core::capture_current_snapshot();

    let mut elastic_handled = false;
    if manager.has_backing()
        && compiled_filter.is_none()
        && !db.collection_has_timed_visibility(table_name)
        && !crate::runtime::masking::active_table_has_masking(table_name)
    {
        if let Some(rt) = db.runtime.get().and_then(|weak| weak.upgrade()) {
            if !rt.is_rls_enabled(table_name) {
                fn row_col_name(kind: &EntityFieldKind) -> Option<&str> {
                    match kind {
                        EntityFieldKind::RowField(name) => Some(name.as_str()),
                        EntityFieldKind::RowFieldFast { name, .. } => Some(name.as_str()),
                        _ => None,
                    }
                }
                let schema_cols = manager.column_schema();
                let col_idx = |name: &str| -> Option<usize> {
                    schema_cols
                        .as_ref()
                        .and_then(|cols| cols.iter().position(|c| c == name))
                };
                if let Some(g_name) = row_col_name(&group_kind) {
                    let mut agg_names: Vec<&str> = Vec::with_capacity(input_kinds.len());
                    let mut agg_indices: Vec<Option<usize>> = Vec::with_capacity(input_kinds.len());
                    let mut input_to_slot: Vec<usize> = Vec::with_capacity(input_kinds.len());
                    let mut all_row_cols = true;
                    for kind in &input_kinds {
                        if let Some(name) = row_col_name(kind) {
                            if let Some(existing) = agg_names.iter().position(|&n| n == name) {
                                input_to_slot.push(existing);
                            } else {
                                input_to_slot.push(agg_names.len());
                                agg_names.push(name);
                                agg_indices.push(col_idx(name));
                            }
                        } else {
                            all_row_cols = false;
                            break;
                        }
                    }
                    if all_row_cols
                        && agg_names.len()
                            <= crate::storage::elastic_projection::MAX_ELASTIC_AGG_SLOTS
                    {
                        let proj_cache =
                            Arc::clone(&rt.inner.memory_accounting).elastic_sql_projections();
                        let req = crate::storage::elastic_projection::ElasticProjectionRequest {
                            collection: table_name,
                            group_col_name: g_name,
                            group_col_idx: col_idx(g_name),
                            agg_col_names: &agg_names,
                            agg_col_indices: &agg_indices,
                            schema_fingerprint:
                                crate::storage::elastic_projection::schema_fingerprint(
                                    schema_cols.as_deref().map(|cols| cols.as_slice()),
                                ),
                            ddl_epoch: rt.ddl_epoch(),
                        };
                        let budget_active = crate::runtime::function_budget::active();
                        if budget_active {
                            crate::runtime::function_budget::charge(0)?;
                        }
                        let cancel =
                            crate::runtime::query_budget::QueryCancellationHandle::capture();
                        let mut scanned = 0u32;
                        let mut elastic_planner =
                            AggregateQueryPlanner::new(&ast, groups_max).map_err(planner_error)?;
                        if matches!(
                            proj_cache.try_scan_projected(
                                &manager,
                                snapshot.as_ref(),
                                &req,
                                |row| {
                                    if budget_active {
                                        crate::runtime::function_budget::charge(1)?;
                                    }
                                    if cancel.is_active() && (scanned & 255) == 0 {
                                        cancel.check()?;
                                    }
                                    scanned = scanned.wrapping_add(1);
                                    let group_key = match row.group_value {
                                        reddb_file::native_value::BorrowedGroupValue::Null => Value::Null,
                                        reddb_file::native_value::BorrowedGroupValue::Bool(b) => Value::Boolean(b),
                                        reddb_file::native_value::BorrowedGroupValue::Int(n) => Value::Integer(n),
                                        reddb_file::native_value::BorrowedGroupValue::BigInt(n) => Value::BigInt(n),
                                        reddb_file::native_value::BorrowedGroupValue::UInt(u) => Value::UnsignedInteger(u),
                                        reddb_file::native_value::BorrowedGroupValue::Text(s) => Value::Text(Arc::from(s)),
                                        _ => return Ok(false),
                                    };
                                    agg_inputs.clear();
                                    for &slot in &input_to_slot {
                                        agg_inputs.push(row.raw.agg_as_value(slot));
                                    }
                                    elastic_planner
                                        .push_inputs(group_key, &agg_inputs)
                                        .map_err(planner_error)?;
                                    Ok(true)
                                },
                            )?,
                            crate::storage::elastic_projection::ElasticProjectionScanOutcome::Handled(())
                        ) {
                            if budget_active {
                                crate::runtime::function_budget::charge(0)?;
                            }
                            planner = elastic_planner;
                            elastic_handled = true;
                        }
                    }
                }
            }
        }
    }

    if !elastic_handled {
        let stored = crate::runtime::record_search::StoredRows::of(db, table_name);
        crate::runtime::function_budget::try_scan_result(
            |visit| manager.try_scan_for_each(snapshot.as_ref(), usize::MAX, visit),
            |entity| {
                if !db.entity_visible_at_read(table_name, entity) {
                    return Ok(true);
                }
                let row = stored.read(entity);
                let entity = row.as_ref();
                if let Some(f) = compiled_filter.as_ref() {
                    if f.try_evaluate(entity)? != CompiledEntityFilterDecision::Match {
                        return Ok(true);
                    }
                }
                let group_key = match resolve_kind(&group_kind, entity) {
                    Some(v) => v.into_owned(),
                    None => Value::Null,
                };
                agg_inputs.clear();
                for kind in &input_kinds {
                    let value = match resolve_kind(kind, entity) {
                        Some(v) => v.into_owned(),
                        None => Value::Null,
                    };
                    agg_inputs.push(value);
                }
                planner
                    .push_inputs(group_key, &agg_inputs)
                    .map_err(planner_error)?;
                Ok(true)
            },
        )?;
    }

    let mut columns: Vec<String> = Vec::with_capacity(1 + ast.aggregates.len());
    columns.push(group_column.to_owned());
    for agg in &ast.aggregates {
        columns.push(agg.output_name.clone());
    }

    let key_shadowed = columns[1..].iter().any(|column| column == group_column);
    let schema = Arc::new(
        columns[usize::from(key_shadowed)..]
            .iter()
            .map(|name| Arc::<str>::from(name.as_str()))
            .collect::<Vec<_>>(),
    );
    let mut records = planner.finish_with(|key, aggregates| {
        let mut values = Vec::with_capacity(schema.len());
        if !key_shadowed {
            values.push(key);
        }
        values.extend(aggregates);
        UnifiedRecord::with_schema(Arc::clone(&schema), values)
    });

    if let Some(offset) = query.offset {
        let offset = offset as usize;
        if offset >= records.len() {
            records.clear();
        } else {
            records.drain(..offset);
        }
    }
    if let Some(limit) = query.limit {
        records.truncate(limit as usize);
    }

    Ok(Some(UnifiedResult {
        columns,
        records,
        stats: Default::default(),
        pre_serialized_json: None,
    }))
}

struct LoweredPiece {
    expr: AggregateExpr,
    input_column: Option<String>,
}

struct LoweredPlan {
    aggregates: Vec<LoweredPiece>,
}

fn lower_projections(projections: &[Projection], group_column: &str) -> Option<LoweredPlan> {
    let mut aggregates: Vec<LoweredPiece> = Vec::new();
    let mut saw_group_column = false;

    for proj in projections {
        match proj {
            Projection::Column(name) if name == group_column => {
                saw_group_column = true;
            }
            Projection::Alias(name, alias) if name == group_column && alias == group_column => {
                saw_group_column = true;
            }
            Projection::Field(field, alias) => {
                match field {
                    FieldRef::TableColumn { column, .. }
                        if column == group_column
                            && alias.as_deref().is_none_or(|a| a == group_column) =>
                    {
                        saw_group_column = true;
                        continue;
                    }
                    _ => {}
                }
                return None;
            }
            Projection::Function(name, args) => {
                let lowered = lower_aggregate_function(name, args)?;
                aggregates.push(lowered);
            }
            _ => return None,
        }
    }

    if !saw_group_column {
        return None;
    }
    if aggregates.is_empty() {
        return None;
    }

    Some(LoweredPlan { aggregates })
}

fn lower_aggregate_function(name: &str, args: &[Projection]) -> Option<LoweredPiece> {
    if reddb_rql::sql_lowering::aggregate_filter_projection(args).is_some() {
        return None;
    }
    let base = name.split(':').next().unwrap_or(name);
    let upper = base.to_ascii_uppercase();
    let op = match upper.as_str() {
        "COUNT" => match args.first() {
            None => AggregateOp::CountStar,
            Some(Projection::All) => AggregateOp::CountStar,
            Some(Projection::Column(c)) if c == "*" => AggregateOp::CountStar,
            Some(_) => AggregateOp::CountColumn,
        },
        "SUM" => AggregateOp::Sum,
        "AVG" => AggregateOp::Avg,
        "MIN" => AggregateOp::Min,
        "MAX" => AggregateOp::Max,
        _ => return None,
    };

    let input_column = match op {
        AggregateOp::CountStar => None,
        _ => simple_column_arg(args.first()?)?,
    };
    if matches!(op, AggregateOp::CountColumn) {
        input_column.as_ref()?;
    }

    let output_name = name
        .split_once(':')
        .map(|(_, alias)| alias.to_string())
        .unwrap_or_else(|| render_aggregate_label(&upper, args));
    Some(LoweredPiece {
        expr: AggregateExpr {
            op,
            input_index: 0,
            output_name,
        },
        input_column,
    })
}

fn simple_column_arg(arg: &Projection) -> Option<Option<String>> {
    match arg {
        Projection::Column(c) if c != "*" && !c.starts_with("LIT:") => Some(Some(c.clone())),
        Projection::Field(FieldRef::TableColumn { column, .. }, _) => Some(Some(column.clone())),
        _ => None,
    }
}

fn render_aggregate_label(name: &str, args: &[Projection]) -> String {
    let arg_str = match args.first() {
        None => "*".to_string(),
        Some(Projection::All) => "*".to_string(),
        Some(Projection::Column(c)) => c.clone(),
        Some(Projection::Field(FieldRef::TableColumn { column, .. }, _)) => column.clone(),
        Some(_) => "?".to_string(),
    };
    format!("{name}({arg_str})")
}

fn simple_column_group_by(expr: &Expr) -> Option<&str> {
    match expr {
        Expr::Column {
            field: FieldRef::TableColumn { column, .. },
            ..
        } => Some(column),
        _ => None,
    }
}

fn is_fast_kind(kind: &EntityFieldKind) -> bool {
    !matches!(
        kind,
        EntityFieldKind::DocumentPath(_) | EntityFieldKind::Unknown
    )
}

fn planner_error(error: PlanError) -> RedDBError {
    match error {
        PlanError::GroupLimitExceeded { limit, current } => {
            RedDBError::MaterializationLimitExceeded {
                executor: "aggregation",
                limit,
                current,
            }
        }
        other => RedDBError::Query(format!("aggregate push-down planner: {other}")),
    }
}
