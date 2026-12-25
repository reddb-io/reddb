//! Canonical record projection and sensitivity traversal over admitted records.
use super::field_resolution::{legacy_runtime_system_alias, resolve_runtime_field};
use crate::query::{evaluator::EvalError, unified::UnifiedRecord};
use reddb_rql::ast::{Expr, FieldRef, Filter, Projection};
use reddb_types::Value;
use std::collections::HashSet;
use std::sync::Arc;

/// Hosts own expression effects, legacy fallback, literal decoding, error
/// conversion/redaction and secret output policy. Visibility and authorization
/// must be enforced before projection; SELECT * retains native secret wrappers.
pub trait ProjectionHost {
    type Error;
    /// Retain canonical SELECT expressions instead of reconstructing legacy forms.
    /// Each expression must describe the same indexed projection and sensitivity.
    fn canonical_expression(&self, _projection_index: usize) -> Option<&Expr> {
        None
    }
    fn evaluate_expression(
        &self,
        expression: &Expr,
        source: &UnifiedRecord,
    ) -> Result<Value, EvalError>;
    fn evaluate_filter(&self, filter: &Filter, source: &UnifiedRecord) -> bool;
    fn evaluate_function(
        &self,
        name: &str,
        arguments: &[Projection],
        source: &UnifiedRecord,
    ) -> Option<Value>;
    fn try_evaluate_filter(
        &self,
        filter: &Filter,
        source: &UnifiedRecord,
    ) -> Result<bool, Self::Error> {
        Ok(self.evaluate_filter(filter, source))
    }
    fn try_evaluate_function(
        &self,
        name: &str,
        arguments: &[Projection],
        source: &UnifiedRecord,
    ) -> Result<Option<Value>, Self::Error> {
        Ok(self.evaluate_function(name, arguments, source))
    }
    fn evaluate_literal(&self, column: &str, source: &UnifiedRecord) -> Option<Value>;
    fn evaluation_error(&self, error: EvalError, sensitive: bool) -> Self::Error;
    fn secret_query_output(&self, value: Value) -> Result<Value, Self::Error>;
}

pub fn project_runtime_record_with_host<H: ProjectionHost>(
    host: &H,
    source: &UnifiedRecord,
    projections: &[Projection],
    table_name: Option<&str>,
    table_alias: Option<&str>,
    document_projection: bool,
    entity_projection: bool,
) -> Result<UnifiedRecord, H::Error> {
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
        for key in visible_value_keys(source) {
            if let Some(value) = source.get(key.as_str()) {
                let cloned = value.clone();
                record.set_arc(std::sync::Arc::from(key), cloned);
            }
        }
    }

    for (projection_index, projection) in projections.iter().enumerate() {
        if matches!(projection, Projection::All) {
            continue;
        }

        let label = projection_name(projection);
        let sensitive = projection_uses_secret(projection, source, table_name, table_alias);
        if let Some(expression) = host.canonical_expression(projection_index) {
            let value = host
                .evaluate_expression(expression, source)
                .map_err(|error| host.evaluation_error(error, sensitive))?;
            let value = if sensitive {
                host.secret_query_output(value)?
            } else {
                value
            };
            record.set_arc(std::sync::Arc::from(label), value);
            continue;
        }
        let value = match projection {
            Projection::Column(column) => resolve_runtime_projection_value(
                host,
                source,
                column,
                table_name,
                table_alias,
                document_projection,
                entity_projection,
            ),
            Projection::Alias(column, _) => resolve_runtime_projection_value(
                host,
                source,
                column,
                table_name,
                table_alias,
                document_projection,
                entity_projection,
            ),
            Projection::Field(field, _) => {
                resolve_runtime_field(source, field, table_name, table_alias)
            }
            Projection::Expression(filter, _) => {
                // Route through typed evaluator; fall back to filter-boolean path for
                // shapes the evaluator doesn't cover (CONFIG / KV / ML_* references).
                if let Some((expr, _)) = reddb_rql::sql_lowering::projection_to_expr(projection) {
                    match host.evaluate_expression(&expr, source) {
                        Ok(value) => Some(value),
                        // A shape the typed evaluator does not cover (unknown
                        // function, or an unresolved reference such as a CAST
                        // target type lowered to a `TYPE:*` pseudo-column) falls
                        // back to the legacy path. Genuine data errors (JSON
                        // parse failure, overflow, …) still propagate.
                        Err(EvalError::UnknownFunction { .. })
                        | Err(EvalError::UnknownColumn(_)) => {
                            Some(Value::Boolean(host.try_evaluate_filter(filter, source)?))
                        }
                        Err(err) => return Err(host.evaluation_error(err, sensitive)),
                    }
                } else {
                    Some(Value::Boolean(host.try_evaluate_filter(filter, source)?))
                }
            }
            Projection::Function(ref name, ref args) => {
                // Route catalog-resolvable functions through the typed evaluator.
                // Falls back to the legacy dispatcher for CONFIG/KV/ML_*/geo/time
                // and any shape where argument resolution fails via evaluator.
                if let Some((expr, _)) = reddb_rql::sql_lowering::projection_to_expr(projection) {
                    match host.evaluate_expression(&expr, source) {
                        Ok(value) => Some(value),
                        // A shape the typed evaluator does not cover (unknown
                        // function, or an unresolved reference such as a CAST
                        // target type lowered to a `TYPE:*` pseudo-column) falls
                        // back to the legacy dispatcher. Genuine data errors
                        // (JSON parse failure, overflow, …) still propagate.
                        Err(EvalError::UnknownFunction { .. })
                        | Err(EvalError::UnknownColumn(_)) => {
                            host.try_evaluate_function(name, args, source)?
                        }
                        Err(err) => return Err(host.evaluation_error(err, sensitive)),
                    }
                } else {
                    host.try_evaluate_function(name, args, source)?
                }
            }
            Projection::All => None,
            // Slice 7b (#590): the window phase has already
            // materialised this column onto `source` under the
            // projection's output label; just read it back.
            Projection::Window { name, alias, .. } => {
                let label: String = alias.clone().unwrap_or_else(|| name.clone());
                source.get(label.as_str()).cloned()
            }
        };

        let value = value.unwrap_or(Value::Null);
        let value = if sensitive {
            host.secret_query_output(value)?
        } else {
            value
        };
        record.set_arc(std::sync::Arc::from(label), value);
    }

    Ok(record)
}

pub fn resolve_runtime_projection_value<H: ProjectionHost>(
    host: &H,
    source: &UnifiedRecord,
    column: &str,
    table_name: Option<&str>,
    table_alias: Option<&str>,
    document_projection: bool,
    entity_projection: bool,
) -> Option<Value> {
    if column.starts_with("LIT:") {
        return host.evaluate_literal(column, source);
    }
    source
        .get(column)
        .cloned()
        .or_else(|| {
            // Explicit `SELECT entity_id` / `red_collection` /
            // `red_kind` resolves to the rid-envelope field even on the
            // lean fast paths that don't pre-materialize the legacy alias
            // column. `SELECT *` never names these, so the envelope stays
            // clean.
            legacy_runtime_system_alias(column).and_then(|canonical| source.get(canonical).cloned())
        })
        .or_else(|| {
            if document_projection || entity_projection {
                let field = FieldRef::TableColumn {
                    table: table_alias.or(table_name).unwrap_or_default().to_string(),
                    column: column.to_string(),
                };
                resolve_runtime_field(source, &field, table_name, table_alias)
            } else {
                None
            }
        })
}

pub fn projected_columns(records: &[UnifiedRecord], projections: &[Projection]) -> Vec<String> {
    if projections.is_empty()
        || projections
            .iter()
            .any(|item| matches!(item, Projection::All))
    {
        return collect_visible_columns(records);
    }

    projections
        .iter()
        .filter(|projection| !matches!(projection, Projection::All))
        .map(projection_name)
        .collect()
}

/// How many lists of names `collect_visible_columns` recognizes.
const KNOWN_LISTS: usize = 8;

/// The columns of `SELECT *`: every one that some record has.
pub fn collect_visible_columns(records: &[UnifiedRecord]) -> Vec<String> {
    let mut seen: HashSet<&str> = HashSet::new();
    let mut known: Vec<&Arc<Vec<Arc<str>>>> = Vec::with_capacity(KNOWN_LISTS);
    let mut oldest = 0;
    for record in records {
        // The records of a scan share a few lists of names, so most of them need
        // no look at the single names.
        if let Some(schema) = record.columnar_schema() {
            if !known.iter().any(|list| Arc::ptr_eq(list, schema)) {
                seen.extend(schema.iter().map(|name| &**name));
                if known.len() < KNOWN_LISTS {
                    known.push(schema);
                } else {
                    known[oldest] = schema;
                    oldest = (oldest + 1) % KNOWN_LISTS;
                }
            }
        }
        seen.extend(
            record
                .overflow()
                .iter()
                .flat_map(|more| more.keys())
                .map(|name| &**name),
        );
    }
    let mut columns: Vec<String> = seen
        .into_iter()
        .filter(|name| !name.starts_with('_'))
        .map(str::to_owned)
        .collect();
    columns.sort();
    columns
}

pub fn visible_value_keys(record: &UnifiedRecord) -> Vec<String> {
    let mut keys: Vec<String> = record
        .iter_fields()
        .filter_map(|(key, _)| {
            let k: &str = key;
            if k.starts_with('_') {
                None
            } else {
                Some(k.to_string())
            }
        })
        .collect();
    keys.sort();
    keys
}

pub use crate::query::labels::{field_ref_name, projection_name};

/// Sensitivity is determined from the complete expression, including untaken
/// CASE branches. A projected transformation never turns a secret public.
pub fn expression_uses_secret(
    expression: &reddb_rql::ast::Expr,
    source: &UnifiedRecord,
    table_name: Option<&str>,
    table_alias: Option<&str>,
) -> bool {
    use reddb_rql::ast::Expr;
    let mut pending = vec![expression];
    while let Some(expression) = pending.pop() {
        match expression {
            Expr::Literal {
                value: Value::Secret(_),
                ..
            } => return true,
            Expr::Column { field, .. }
                if resolve_runtime_field(source, field, table_name, table_alias)
                    .is_some_and(|value| matches!(value, Value::Secret(_))) =>
            {
                return true;
            }
            Expr::FunctionCall { name, args, .. } => {
                if name.eq_ignore_ascii_case("__SECRET_REF") {
                    return true;
                }
                pending.extend(args);
            }
            Expr::WindowFunctionCall { args, window, .. } => {
                pending.extend(args);
                pending.extend(&window.partition_by);
                pending.extend(window.order_by.iter().map(|clause| &clause.expr));
            }
            Expr::UnaryOp { operand, .. } | Expr::IsNull { operand, .. } => pending.push(operand),
            Expr::Cast { inner, .. } => pending.push(inner),
            Expr::BinaryOp { lhs, rhs, .. } => {
                pending.push(lhs);
                pending.push(rhs);
            }
            Expr::Case {
                branches, else_, ..
            } => {
                for (condition, value) in branches {
                    pending.push(condition);
                    pending.push(value);
                }
                if let Some(value) = else_ {
                    pending.push(value);
                }
            }
            Expr::InList { target, values, .. } => {
                pending.push(target);
                pending.extend(values);
            }
            Expr::Between {
                target, low, high, ..
            } => {
                pending.extend([target.as_ref(), low.as_ref(), high.as_ref()]);
            }
            Expr::Subquery { .. } => {}
            _ => {}
        }
    }
    false
}

pub fn projection_uses_secret(
    projection: &Projection,
    source: &UnifiedRecord,
    table_name: Option<&str>,
    table_alias: Option<&str>,
) -> bool {
    if let Some((expression, _)) = reddb_rql::sql_lowering::projection_to_expr(projection) {
        return expression_uses_secret(&expression, source, table_name, table_alias);
    }
    match projection {
        Projection::Function(name, args) => {
            name.eq_ignore_ascii_case("__SECRET_REF")
                || args
                    .iter()
                    .any(|arg| projection_uses_secret(arg, source, table_name, table_alias))
        }
        _ => false,
    }
}

pub fn filter_uses_secret(
    filter: &Filter,
    source: &UnifiedRecord,
    table_name: Option<&str>,
    table_alias: Option<&str>,
) -> bool {
    let mut pending = vec![filter];
    while let Some(filter) = pending.pop() {
        match filter {
            Filter::CompareExpr { lhs, rhs, .. } => {
                if expression_uses_secret(lhs, source, table_name, table_alias)
                    || expression_uses_secret(rhs, source, table_name, table_alias)
                {
                    return true;
                }
            }
            Filter::And(left, right) | Filter::Or(left, right) => {
                pending.push(left);
                pending.push(right);
            }
            Filter::Not(inner) => pending.push(inner),
            Filter::Compare { field, .. }
            | Filter::In { field, .. }
            | Filter::Between { field, .. }
            | Filter::Like { field, .. }
            | Filter::Contains { field, .. }
            | Filter::StartsWith { field, .. }
            | Filter::EndsWith { field, .. }
            | Filter::IsNull(field)
            | Filter::IsNotNull(field) => {
                if resolve_runtime_field(source, field, table_name, table_alias)
                    .is_some_and(|value| matches!(value, Value::Secret(_)))
                {
                    return true;
                }
            }
            Filter::CompareFields { left, right, .. } => {
                if [left, right].iter().any(|field| {
                    resolve_runtime_field(source, field, table_name, table_alias)
                        .is_some_and(|value| matches!(value, Value::Secret(_)))
                }) {
                    return true;
                }
            }
        }
    }
    false
}
