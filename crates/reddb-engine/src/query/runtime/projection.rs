use super::field_resolution::{
    legacy_runtime_system_alias, resolve_runtime_field, runtime_table_context_matches,
};
use crate::query::{evaluator::EvalError, unified::UnifiedRecord};
use reddb_rql::ast::{Expr, FieldRef, Filter, Projection};
use reddb_types::Value;
use std::sync::Arc;

pub trait ProjectionHost {
    type Error;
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
                if let Some((expr, _)) = reddb_rql::sql_lowering::projection_to_expr(projection) {
                    match host.evaluate_expression(&expr, source) {
                        Ok(value) => Some(value),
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
                if let Some((expr, _)) = reddb_rql::sql_lowering::projection_to_expr(projection) {
                    match host.evaluate_expression(&expr, source) {
                        Ok(value) => Some(value),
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

pub struct ProjectionBatchConfig<'a> {
    pub table_name: Option<&'a str>,
    pub table_alias: Option<&'a str>,
    pub document_projection: bool,
    pub entity_projection: bool,
    pub preserve_keys: &'a [Arc<str>],
}

pub fn project_runtime_records_with_host<H: ProjectionHost>(
    host: &H,
    sources: &[UnifiedRecord],
    projections: &[Projection],
    table_name: Option<&str>,
    table_alias: Option<&str>,
    document_projection: bool,
    entity_projection: bool,
) -> Result<Vec<UnifiedRecord>, H::Error> {
    project_runtime_records_with_config(
        host,
        sources,
        projections,
        ProjectionBatchConfig {
            table_name,
            table_alias,
            document_projection,
            entity_projection,
            preserve_keys: &[],
        },
    )
}

pub fn project_runtime_records_with_config<H: ProjectionHost>(
    host: &H,
    sources: &[UnifiedRecord],
    projections: &[Projection],
    config: ProjectionBatchConfig<'_>,
) -> Result<Vec<UnifiedRecord>, H::Error> {
    if sources.is_empty() {
        return Ok(Vec::new());
    }
    let select_all = projections.is_empty()
        || projections
            .iter()
            .any(|item| matches!(item, Projection::All));
    if select_all {
        let has_extra = projections
            .iter()
            .any(|item| !matches!(item, Projection::All));
        if !has_extra {
            if let Some(uniform_schema) = uniform_columnar_source_schema(sources) {
                return Ok(project_select_all_uniform(
                    sources,
                    uniform_schema,
                    config.preserve_keys,
                ));
            }
        }
        return project_rows_fallback(host, sources, projections, &config);
    }
    project_explicit_batch(host, sources, projections, config)
}

fn uniform_columnar_source_schema(sources: &[UnifiedRecord]) -> Option<&Arc<Vec<Arc<str>>>> {
    let first = sources.first()?;
    let schema = first.columnar_schema()?;
    if first.overflow().is_some() || first.schema_values().len() != schema.len() {
        return None;
    }
    let uniform = sources[1..].iter().all(|record| {
        record.overflow().is_none()
            && record
                .columnar_schema()
                .is_some_and(|candidate| Arc::ptr_eq(candidate, schema))
            && record.schema_values().len() == schema.len()
    });
    uniform.then_some(schema)
}

fn build_projected_record(
    schema: Arc<Vec<Arc<str>>>,
    values: Vec<Value>,
    source: &UnifiedRecord,
) -> UnifiedRecord {
    assert_eq!(
        schema.len(),
        values.len(),
        "invariant: projected schema and value count must match"
    );
    let mut record = UnifiedRecord::with_schema(schema, values);
    if !source.nodes.is_empty() {
        record.nodes = source.nodes.clone();
    }
    if !source.edges.is_empty() {
        record.edges = source.edges.clone();
    }
    if !source.paths.is_empty() {
        record.paths = source.paths.clone();
    }
    if !source.vector_results.is_empty() {
        record.vector_results = source.vector_results.clone();
    }
    record
}

fn project_rows_fallback<H: ProjectionHost>(
    host: &H,
    sources: &[UnifiedRecord],
    projections: &[Projection],
    config: &ProjectionBatchConfig<'_>,
) -> Result<Vec<UnifiedRecord>, H::Error> {
    let mut out = Vec::with_capacity(sources.len());
    for source in sources {
        let mut projected = project_runtime_record_with_host(
            host,
            source,
            projections,
            config.table_name,
            config.table_alias,
            config.document_projection,
            config.entity_projection,
        )?;
        for key in config.preserve_keys {
            if projected.get(key.as_ref()).is_none() {
                if let Some(value) = source.get(key.as_ref()) {
                    projected.set_arc(Arc::clone(key), value.clone());
                }
            }
        }
        out.push(projected);
    }
    Ok(out)
}

fn project_select_all_uniform(
    sources: &[UnifiedRecord],
    uniform_schema: &[Arc<str>],
    preserve_keys: &[Arc<str>],
) -> Vec<UnifiedRecord> {
    let mut visible: Vec<(&Arc<str>, usize)> = uniform_schema
        .iter()
        .enumerate()
        .filter(|(_, name)| !name.starts_with('_'))
        .map(|(idx, name)| (name, idx))
        .collect();
    visible.sort_by(|a, b| a.0.as_ref().cmp(b.0.as_ref()).then_with(|| a.1.cmp(&b.1)));
    let mut out_names: Vec<Arc<str>> = Vec::with_capacity(visible.len());
    let mut src_slots: Vec<usize> = Vec::with_capacity(visible.len());
    for (name, idx) in visible {
        if out_names
            .last()
            .is_some_and(|prev| prev.as_ref() == name.as_ref())
        {
            *src_slots
                .last_mut()
                .expect("invariant: src_slots mirrors out_names") = idx;
        } else {
            out_names.push(Arc::clone(name));
            src_slots.push(idx);
        }
    }
    for key in preserve_keys {
        if !out_names.iter().any(|name| name.as_ref() == key.as_ref()) {
            if let Some(idx) = uniform_schema
                .iter()
                .rposition(|col| col.as_ref() == key.as_ref())
            {
                out_names.push(Arc::clone(key));
                src_slots.push(idx);
            }
        }
    }
    let out_schema = Arc::new(out_names);
    let mut out = Vec::with_capacity(sources.len());
    for source in sources {
        let src_vals = source.schema_values();
        let mut values = Vec::with_capacity(src_slots.len());
        for &slot in &src_slots {
            values.push(src_vals[slot].clone());
        }
        out.push(build_projected_record(
            Arc::clone(&out_schema),
            values,
            source,
        ));
    }
    out
}

enum SecretPlan {
    Never,
    Always,
    SourceSlot(usize),
    SourceSlots(Vec<usize>),
    Fields(Vec<FieldRef>),
}

enum CompiledStep<'a> {
    CanonicalExpr(&'a Expr),
    SourceSlot(usize),
    ConstantNull,
    Literal(&'a str),
    ColumnFallback(&'a str),
    Field(&'a FieldRef),
    Expression {
        filter: &'a Filter,
        lowered: Option<Expr>,
    },
    Function {
        name: &'a str,
        args: &'a [Projection],
        lowered: Option<Expr>,
    },
    WindowLookup(&'a str),
}

struct CompiledProjection<'a> {
    out_slot: usize,
    step: CompiledStep<'a>,
    secret: SecretPlan,
}

fn project_explicit_batch<H: ProjectionHost>(
    host: &H,
    sources: &[UnifiedRecord],
    projections: &[Projection],
    config: ProjectionBatchConfig<'_>,
) -> Result<Vec<UnifiedRecord>, H::Error> {
    let uniform_schema = uniform_columnar_source_schema(sources).map(|s| s.as_slice());
    let mut out_names: Vec<Arc<str>> =
        Vec::with_capacity(projections.len() + config.preserve_keys.len());
    let mut out_slots: Vec<usize> = Vec::with_capacity(projections.len());
    for projection in projections {
        let label = projection_name(projection);
        if let Some(existing) = out_names
            .iter()
            .position(|name| name.as_ref() == label.as_str())
        {
            out_slots.push(existing);
        } else {
            let slot = out_names.len();
            out_names.push(Arc::from(label));
            out_slots.push(slot);
        }
    }
    let unique_proj_count = out_names.len();
    let has_duplicate_labels = unique_proj_count < projections.len();
    let mut missing_preserve_keys: Vec<Arc<str>> = Vec::new();
    let mut preserved_src_slots: Vec<usize> = Vec::new();
    for key in config.preserve_keys {
        if out_names.iter().any(|name| name.as_ref() == key.as_ref()) {
            continue;
        }
        if let Some(src_schema) = uniform_schema {
            if let Some(idx) = src_schema
                .iter()
                .rposition(|col| col.as_ref() == key.as_ref())
            {
                out_names.push(Arc::clone(key));
                preserved_src_slots.push(idx);
            }
        } else {
            missing_preserve_keys.push(Arc::clone(key));
        }
    }
    let out_schema = Arc::new(out_names);
    let steps = compile_projection_steps(host, projections, &out_slots, uniform_schema, &config);
    let mut out = Vec::with_capacity(sources.len());
    for source in sources {
        let mut values = if has_duplicate_labels {
            vec![Value::Null; out_schema.len()]
        } else {
            Vec::with_capacity(out_schema.len())
        };
        for compiled in &steps {
            let value = evaluate_compiled_projection(host, compiled, source, &config)?;
            if has_duplicate_labels {
                values[compiled.out_slot] = value;
            } else {
                values.push(value);
            }
        }
        if !preserved_src_slots.is_empty() {
            let src_vals = source.schema_values();
            for (offset, &src_idx) in preserved_src_slots.iter().enumerate() {
                let value = src_vals[src_idx].clone();
                if has_duplicate_labels {
                    values[unique_proj_count + offset] = value;
                } else {
                    values.push(value);
                }
            }
        }
        let mut record = build_projected_record(Arc::clone(&out_schema), values, source);
        for key in &missing_preserve_keys {
            if let Some(value) = source.get(key.as_ref()) {
                record.set_arc(Arc::clone(key), value.clone());
            }
        }
        out.push(record);
    }
    Ok(out)
}

fn compile_projection_steps<'a, H: ProjectionHost>(
    host: &'a H,
    projections: &'a [Projection],
    out_slots: &[usize],
    uniform_schema: Option<&[Arc<str>]>,
    config: &ProjectionBatchConfig<'_>,
) -> Vec<CompiledProjection<'a>> {
    let mut steps = Vec::with_capacity(projections.len());
    for (projection_index, (projection, &out_slot)) in
        projections.iter().zip(out_slots.iter()).enumerate()
    {
        let lowered = reddb_rql::sql_lowering::projection_to_expr(projection).map(|(expr, _)| expr);
        let secret = compile_secret_plan(
            projection,
            lowered.as_ref(),
            uniform_schema,
            config.table_name,
            config.table_alias,
        );
        let step = if let Some(expression) = host.canonical_expression(projection_index) {
            CompiledStep::CanonicalExpr(expression)
        } else {
            compile_projection_step(projection, lowered, uniform_schema, config)
        };
        steps.push(CompiledProjection {
            out_slot,
            step,
            secret,
        });
    }
    steps
}

fn compile_projection_step<'a>(
    projection: &'a Projection,
    lowered: Option<Expr>,
    uniform_schema: Option<&[Arc<str>]>,
    config: &ProjectionBatchConfig<'_>,
) -> CompiledStep<'a> {
    match projection {
        Projection::Column(column) | Projection::Alias(column, _) => {
            if column.starts_with("LIT:") {
                return CompiledStep::Literal(column.as_str());
            }
            if let Some(src_schema) = uniform_schema {
                if let Some(idx) = src_schema
                    .iter()
                    .rposition(|name| name.as_ref() == column.as_str())
                    .or_else(|| {
                        legacy_runtime_system_alias(column).and_then(|canonical| {
                            src_schema
                                .iter()
                                .rposition(|name| name.as_ref() == canonical)
                        })
                    })
                {
                    return CompiledStep::SourceSlot(idx);
                }
                if !config.document_projection && !config.entity_projection {
                    return CompiledStep::ConstantNull;
                }
            }
            CompiledStep::ColumnFallback(column.as_str())
        }
        Projection::Field(field, _) => {
            if let Some(src_schema) = uniform_schema {
                match resolve_uniform_field_slot(
                    src_schema,
                    field,
                    config.table_name,
                    config.table_alias,
                ) {
                    Some(Some(idx)) => return CompiledStep::SourceSlot(idx),
                    Some(None) => return CompiledStep::ConstantNull,
                    None => {}
                }
            }
            CompiledStep::Field(field)
        }
        Projection::Expression(filter, _) => CompiledStep::Expression { filter, lowered },
        Projection::Function(name, args) => CompiledStep::Function {
            name: name.as_str(),
            args: args.as_slice(),
            lowered,
        },
        Projection::Window { name, alias, .. } => {
            let label = alias.as_deref().unwrap_or(name.as_str());
            if let Some(src_schema) = uniform_schema {
                return src_schema
                    .iter()
                    .rposition(|col| col.as_ref() == label)
                    .map_or(CompiledStep::ConstantNull, CompiledStep::SourceSlot);
            }
            CompiledStep::WindowLookup(label)
        }
        Projection::All => unreachable!("invariant: Projection::All handled before explicit batch"),
    }
}

fn evaluate_compiled_projection<H: ProjectionHost>(
    host: &H,
    compiled: &CompiledProjection<'_>,
    source: &UnifiedRecord,
    config: &ProjectionBatchConfig<'_>,
) -> Result<Value, H::Error> {
    if let (CompiledStep::SourceSlot(idx), SecretPlan::SourceSlot(secret_idx)) =
        (&compiled.step, &compiled.secret)
    {
        if idx == secret_idx {
            let value = source.schema_values()[*idx].clone();
            return if matches!(value, Value::Secret(_)) {
                host.secret_query_output(value)
            } else {
                Ok(value)
            };
        }
    }
    let sensitive = secret_plan_matches(
        &compiled.secret,
        source,
        config.table_name,
        config.table_alias,
    );
    let value = match &compiled.step {
        CompiledStep::CanonicalExpr(expression) => host
            .evaluate_expression(expression, source)
            .map_err(|error| host.evaluation_error(error, sensitive))?,
        CompiledStep::SourceSlot(idx) => source.schema_values()[*idx].clone(),
        CompiledStep::ConstantNull => Value::Null,
        CompiledStep::Literal(column) => {
            host.evaluate_literal(column, source).unwrap_or(Value::Null)
        }
        CompiledStep::ColumnFallback(column) => resolve_runtime_projection_value(
            host,
            source,
            column,
            config.table_name,
            config.table_alias,
            config.document_projection,
            config.entity_projection,
        )
        .unwrap_or(Value::Null),
        CompiledStep::Field(field) => {
            resolve_runtime_field(source, field, config.table_name, config.table_alias)
                .unwrap_or(Value::Null)
        }
        CompiledStep::Expression { filter, lowered } => {
            if let Some(expr) = lowered {
                match host.evaluate_expression(expr, source) {
                    Ok(value) => value,
                    Err(EvalError::UnknownFunction { .. }) | Err(EvalError::UnknownColumn(_)) => {
                        Value::Boolean(host.try_evaluate_filter(filter, source)?)
                    }
                    Err(err) => return Err(host.evaluation_error(err, sensitive)),
                }
            } else {
                Value::Boolean(host.try_evaluate_filter(filter, source)?)
            }
        }
        CompiledStep::Function {
            name,
            args,
            lowered,
        } => {
            let result = if let Some(expr) = lowered {
                match host.evaluate_expression(expr, source) {
                    Ok(value) => Some(value),
                    Err(EvalError::UnknownFunction { .. }) | Err(EvalError::UnknownColumn(_)) => {
                        host.try_evaluate_function(name, args, source)?
                    }
                    Err(err) => return Err(host.evaluation_error(err, sensitive)),
                }
            } else {
                host.try_evaluate_function(name, args, source)?
            };
            result.unwrap_or(Value::Null)
        }
        CompiledStep::WindowLookup(label) => source.get(label).cloned().unwrap_or(Value::Null),
    };
    if sensitive {
        host.secret_query_output(value)
    } else {
        Ok(value)
    }
}

fn resolve_uniform_field_slot(
    src_schema: &[Arc<str>],
    field: &FieldRef,
    table_name: Option<&str>,
    table_alias: Option<&str>,
) -> Option<Option<usize>> {
    let FieldRef::TableColumn { table, column } = field else {
        return None;
    };
    if column.contains('.') || column.contains('[') {
        return None;
    }
    if !table.is_empty() {
        let qualified = format!("{table}.{column}");
        if let Some(idx) = src_schema
            .iter()
            .rposition(|name| name.as_ref() == qualified.as_str())
        {
            return Some(Some(idx));
        }
        if !runtime_table_context_matches(table.as_str(), table_name, table_alias) {
            if table_name.is_none() && table_alias.is_none() {
                if let Some(idx) = src_schema
                    .iter()
                    .rposition(|name| name.as_ref() == column.as_str())
                {
                    return Some(Some(idx));
                }
            }
            return None;
        }
    }
    let idx = src_schema
        .iter()
        .rposition(|name| name.as_ref() == column.as_str())
        .or_else(|| {
            legacy_runtime_system_alias(column).and_then(|canonical| {
                src_schema
                    .iter()
                    .rposition(|name| name.as_ref() == canonical)
            })
        });
    Some(idx)
}

fn compile_secret_plan(
    projection: &Projection,
    lowered: Option<&Expr>,
    uniform_schema: Option<&[Arc<str>]>,
    table_name: Option<&str>,
    table_alias: Option<&str>,
) -> SecretPlan {
    let mut fields = Vec::new();
    let always = if let Some(expr) = lowered {
        collect_expr_secret_inputs(expr, &mut fields)
    } else {
        collect_projection_secret_inputs(projection, &mut fields)
    };
    if always {
        return SecretPlan::Always;
    }
    if fields.is_empty() {
        return SecretPlan::Never;
    }
    if let Some(src_schema) = uniform_schema {
        let mut slots: Vec<usize> = Vec::with_capacity(fields.len());
        let mut all_resolved = true;
        for field in &fields {
            match resolve_uniform_field_slot(src_schema, field, table_name, table_alias) {
                Some(Some(idx)) => {
                    if !slots.contains(&idx) {
                        slots.push(idx);
                    }
                }
                Some(None) => {}
                None => {
                    all_resolved = false;
                    break;
                }
            }
        }
        if all_resolved {
            return match slots.as_slice() {
                [] => SecretPlan::Never,
                [only] => SecretPlan::SourceSlot(*only),
                _ => SecretPlan::SourceSlots(slots),
            };
        }
    }
    SecretPlan::Fields(fields)
}

fn collect_expr_secret_inputs(expression: &Expr, fields: &mut Vec<FieldRef>) -> bool {
    let mut pending = vec![expression];
    while let Some(expr) = pending.pop() {
        match expr {
            Expr::Literal {
                value: Value::Secret(_),
                ..
            } => return true,
            Expr::Column { field, .. } => fields.push(field.clone()),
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

fn collect_projection_secret_inputs(projection: &Projection, fields: &mut Vec<FieldRef>) -> bool {
    if let Some((expression, _)) = reddb_rql::sql_lowering::projection_to_expr(projection) {
        return collect_expr_secret_inputs(&expression, fields);
    }
    match projection {
        Projection::Function(name, args) => {
            if name.eq_ignore_ascii_case("__SECRET_REF") {
                return true;
            }
            args.iter()
                .any(|arg| collect_projection_secret_inputs(arg, fields))
        }
        _ => false,
    }
}

fn secret_plan_matches(
    plan: &SecretPlan,
    source: &UnifiedRecord,
    table_name: Option<&str>,
    table_alias: Option<&str>,
) -> bool {
    match plan {
        SecretPlan::Never => false,
        SecretPlan::Always => true,
        SecretPlan::SourceSlot(idx) => matches!(source.schema_values()[*idx], Value::Secret(_)),
        SecretPlan::SourceSlots(slots) => {
            let values = source.schema_values();
            slots
                .iter()
                .any(|&idx| matches!(values[idx], Value::Secret(_)))
        }
        SecretPlan::Fields(fields) => fields.iter().any(|field| {
            resolve_runtime_field(source, field, table_name, table_alias)
                .is_some_and(|value| matches!(value, Value::Secret(_)))
        }),
    }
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

pub fn collect_visible_columns(records: &[UnifiedRecord]) -> Vec<String> {
    let mut columns = UnifiedRecord::names_of_all(records);
    columns.retain(|name| !name.starts_with('_'));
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

#[cfg(test)]
mod batch_projection_tests {
    use super::*;
    use crate::query::unified::{sys_key_rcollection, sys_key_rid};
    use reddb_rql::ast::{BinOp, CompareOp, Span};

    struct TestHost {
        deny_secret: bool,
    }

    impl ProjectionHost for TestHost {
        type Error = String;
        fn evaluate_expression(
            &self,
            expression: &Expr,
            source: &UnifiedRecord,
        ) -> Result<Value, EvalError> {
            match expression {
                Expr::Literal { value, .. } => Ok(value.clone()),
                Expr::Column { field, .. } => {
                    Ok(
                        resolve_runtime_field(source, field, Some("items"), Some("i"))
                            .unwrap_or(Value::Null),
                    )
                }
                Expr::BinaryOp {
                    op: BinOp::Add,
                    lhs,
                    rhs,
                    ..
                } => {
                    let left = self.evaluate_expression(lhs, source)?;
                    let right = self.evaluate_expression(rhs, source)?;
                    match (left, right) {
                        (Value::Integer(a), Value::Integer(b)) => Ok(Value::Integer(a + b)),
                        _ => Err(EvalError::InvalidTextFunctionArgument("expected integers")),
                    }
                }
                Expr::FunctionCall { name, args, .. } => {
                    if name.eq_ignore_ascii_case("FAIL_ON_ZERO") {
                        let arg = self.evaluate_expression(&args[0], source)?;
                        if arg == Value::Integer(0) {
                            return Err(EvalError::DivisionByZero);
                        }
                        return Ok(arg);
                    }
                    if name.eq_ignore_ascii_case("DOUBLE_IT") {
                        let arg = self.evaluate_expression(&args[0], source)?;
                        if let Value::Integer(n) = arg {
                            return Ok(Value::Integer(n * 2));
                        }
                        return Ok(Value::Null);
                    }
                    Err(EvalError::UnknownFunction {
                        name: name.clone(),
                        args: Vec::new(),
                    })
                }
                _ => Err(EvalError::UnknownColumn(FieldRef::column(
                    "",
                    "unsupported",
                ))),
            }
        }
        fn evaluate_filter(&self, filter: &Filter, source: &UnifiedRecord) -> bool {
            match filter {
                Filter::Compare {
                    field,
                    op: CompareOp::Gt,
                    value,
                } => resolve_runtime_field(source, field, Some("items"), Some("i")).is_some_and(
                    |v| match (v, value) {
                        (Value::Integer(a), Value::Integer(b)) => a > *b,
                        _ => false,
                    },
                ),
                _ => false,
            }
        }
        fn evaluate_function(
            &self,
            name: &str,
            arguments: &[Projection],
            source: &UnifiedRecord,
        ) -> Option<Value> {
            let bare = name.split_once(':').map_or(name, |(func, _)| func);
            if bare.eq_ignore_ascii_case("__SECRET_REF") {
                return Some(Value::text("leaked-ref"));
            }
            if bare.eq_ignore_ascii_case("TAG") {
                if let Some(Projection::Column(col)) = arguments.first() {
                    return source.get(col).cloned();
                }
            }
            None
        }
        fn evaluate_literal(&self, column: &str, _source: &UnifiedRecord) -> Option<Value> {
            super::super::projection_value::decode_projection_literal(column)
        }
        fn evaluation_error(&self, error: EvalError, sensitive: bool) -> Self::Error {
            if sensitive {
                "secret error".to_string()
            } else {
                error.to_string()
            }
        }
        fn secret_query_output(&self, value: Value) -> Result<Value, Self::Error> {
            if self.deny_secret {
                return Err("secret output blocked".to_string());
            }
            Ok(match value {
                Value::Secret(_) => Value::text("[REDACTED]"),
                other => other,
            })
        }
    }

    fn record_map(record: &UnifiedRecord) -> std::collections::BTreeMap<String, Value> {
        let mut map = std::collections::BTreeMap::new();
        for (k, v) in record.iter_fields() {
            map.insert(k.to_string(), v.clone());
        }
        map
    }

    fn assert_uniform_columnar(records: &[UnifiedRecord]) {
        assert!(!records.is_empty());
        let first_schema = records[0]
            .columnar_schema()
            .expect("invariant: projected batch record has columnar schema");
        for record in records {
            assert!(
                record.overflow().is_none(),
                "projected batch record must not allocate overflow"
            );
            let schema = record
                .columnar_schema()
                .expect("invariant: every record has columnar schema");
            assert!(
                Arc::ptr_eq(schema, first_schema),
                "projected batch records must share one Arc schema"
            );
            assert_eq!(record.schema_values().len(), schema.len());
        }
    }

    fn sample_rows() -> Vec<UnifiedRecord> {
        let schema: Arc<Vec<Arc<str>>> = Arc::new(vec![
            Arc::from("id"),
            Arc::from("score"),
            Arc::from("name"),
            Arc::from("rid"),
            Arc::from("collection"),
            Arc::from("rcollection"),
            Arc::from("_internal"),
        ]);
        vec![
            UnifiedRecord::with_schema(
                Arc::clone(&schema),
                vec![
                    Value::Integer(1),
                    Value::Integer(10),
                    Value::text("alpha"),
                    Value::UnsignedInteger(101),
                    Value::text("items"),
                    Value::text("items"),
                    Value::Integer(999),
                ],
            ),
            UnifiedRecord::with_schema(
                Arc::clone(&schema),
                vec![
                    Value::Integer(2),
                    Value::Integer(25),
                    Value::Null,
                    Value::UnsignedInteger(102),
                    Value::text("items"),
                    Value::text("items"),
                    Value::Integer(888),
                ],
            ),
            UnifiedRecord::with_schema(
                Arc::clone(&schema),
                vec![
                    Value::Integer(3),
                    Value::Integer(0),
                    Value::text("gamma"),
                    Value::UnsignedInteger(103),
                    Value::text("items"),
                    Value::text("items"),
                    Value::Integer(777),
                ],
            ),
        ]
    }

    #[test]
    fn batch_projection_shares_schema_with_no_overflow_and_matches_single_row_parity() {
        let host = TestHost { deny_secret: false };
        let sources = sample_rows();
        let projections = vec![
            Projection::Column("id".into()),
            Projection::Alias("score".into(), "pts".into()),
            Projection::Field(
                FieldRef::TableColumn {
                    table: "i".into(),
                    column: "name".into(),
                },
                Some("label".into()),
            ),
            Projection::Column("missing_col".into()),
            Projection::Column("entity_id".into()),
            Projection::Column("red_collection".into()),
            Projection::Function(
                "DOUBLE_IT:doubled".into(),
                vec![Projection::Column("score".into())],
            ),
            Projection::Expression(
                Box::new(Filter::Compare {
                    field: FieldRef::column("items", "score"),
                    op: CompareOp::Gt,
                    value: Value::Integer(15),
                }),
                Some("high_score".into()),
            ),
            Projection::Column("LIT:42".into()),
        ];

        let batch = project_runtime_records_with_host(
            &host,
            &sources,
            &projections,
            Some("items"),
            Some("i"),
            false,
            false,
        )
        .expect("invariant: batch projection succeeds");
        assert_uniform_columnar(&batch);
        assert_eq!(batch.len(), sources.len());

        for (source, got) in sources.iter().zip(batch.iter()) {
            let expected = project_runtime_record_with_host(
                &host,
                source,
                &projections,
                Some("items"),
                Some("i"),
                false,
                false,
            )
            .expect("invariant: single projection succeeds");
            assert_eq!(record_map(got), record_map(&expected));
        }
    }

    #[test]
    fn batch_projection_handles_duplicate_labels_last_wins_and_preserves_errors() {
        let host = TestHost { deny_secret: false };
        let sources = sample_rows();
        let dup_projections = vec![
            Projection::Alias("id".into(), "x".into()),
            Projection::Alias("score".into(), "x".into()),
            Projection::Column("name".into()),
        ];
        let batch = project_runtime_records_with_host(
            &host,
            &sources,
            &dup_projections,
            Some("items"),
            Some("i"),
            false,
            false,
        )
        .expect("invariant: duplicate-label projection succeeds");
        assert_uniform_columnar(&batch);
        assert_eq!(
            batch[0]
                .columnar_schema()
                .expect("invariant: columnar schema")
                .iter()
                .map(|s| s.as_ref())
                .collect::<Vec<_>>(),
            vec!["x", "name"]
        );
        for (source, got) in sources.iter().zip(batch.iter()) {
            let expected = project_runtime_record_with_host(
                &host,
                source,
                &dup_projections,
                Some("items"),
                Some("i"),
                false,
                false,
            )
            .expect("invariant: single projection succeeds");
            assert_eq!(record_map(got), record_map(&expected));
        }

        let err_on_overwritten = vec![
            Projection::Function(
                "FAIL_ON_ZERO:x".into(),
                vec![Projection::Column("score".into())],
            ),
            Projection::Alias("id".into(), "x".into()),
        ];
        assert!(project_runtime_records_with_host(
            &host,
            &sources,
            &err_on_overwritten,
            Some("items"),
            Some("i"),
            false,
            false,
        )
        .is_err());
    }

    #[test]
    fn batch_projection_handles_select_all_preserve_keys_and_empty_input() {
        let host = TestHost { deny_secret: false };
        let sources = sample_rows();

        let empty = project_runtime_records_with_host(
            &host,
            &[],
            &[Projection::Column("id".into())],
            Some("items"),
            Some("i"),
            false,
            false,
        )
        .expect("invariant: empty batch succeeds");
        assert!(empty.is_empty());

        let star_batch = project_runtime_records_with_host(
            &host,
            &sources,
            &[Projection::All],
            Some("items"),
            Some("i"),
            false,
            false,
        )
        .expect("invariant: select * succeeds");
        assert_uniform_columnar(&star_batch);
        assert!(star_batch[0].get("_internal").is_none());
        for (source, got) in sources.iter().zip(star_batch.iter()) {
            let expected = project_runtime_record_with_host(
                &host,
                source,
                &[Projection::All],
                Some("items"),
                Some("i"),
                false,
                false,
            )
            .expect("invariant: single select * succeeds");
            assert_eq!(record_map(got), record_map(&expected));
        }

        let preserved = [sys_key_rid(), sys_key_rcollection()];
        let with_env = project_runtime_records_with_config(
            &host,
            &sources,
            &[Projection::Column("id".into())],
            ProjectionBatchConfig {
                table_name: Some("items"),
                table_alias: Some("i"),
                document_projection: false,
                entity_projection: false,
                preserve_keys: &preserved,
            },
        )
        .expect("invariant: preserve_keys succeeds");
        assert_uniform_columnar(&with_env);
        assert_eq!(with_env[0].get("rid"), Some(&Value::UnsignedInteger(101)));
        assert_eq!(with_env[0].get("rcollection"), Some(&Value::text("items")));
    }

    #[test]
    fn batch_projection_enforces_secret_output_per_row_and_for_secret_ref() {
        let schema: Arc<Vec<Arc<str>>> = Arc::new(vec![Arc::from("id"), Arc::from("token")]);
        let sources = vec![
            UnifiedRecord::with_schema(
                Arc::clone(&schema),
                vec![Value::Integer(1), Value::text("plain")],
            ),
            UnifiedRecord::with_schema(
                Arc::clone(&schema),
                vec![Value::Integer(2), Value::Secret(vec![1, 2, 3])],
            ),
        ];
        let projections = vec![
            Projection::Column("id".into()),
            Projection::Column("token".into()),
        ];

        let redact_host = TestHost { deny_secret: false };
        let redacted = project_runtime_records_with_host(
            &redact_host,
            &sources,
            &projections,
            Some("items"),
            None,
            false,
            false,
        )
        .expect("invariant: redacting secret host succeeds");
        assert_uniform_columnar(&redacted);
        assert_eq!(redacted[0].get("token"), Some(&Value::text("plain")));
        assert_eq!(redacted[1].get("token"), Some(&Value::text("[REDACTED]")));

        let deny_host = TestHost { deny_secret: true };
        assert!(project_runtime_records_with_host(
            &deny_host,
            &sources,
            &projections,
            Some("items"),
            None,
            false,
            false,
        )
        .is_err());

        let secret_ref_proj = vec![Projection::Function(
            "__SECRET_REF:s".into(),
            vec![Projection::Column("id".into())],
        )];
        assert!(project_runtime_records_with_host(
            &deny_host,
            &sources[..1],
            &secret_ref_proj,
            Some("items"),
            None,
            false,
            false,
        )
        .is_err());

        let literal_secret_expr = Expr::Literal {
            value: Value::Secret(vec![9, 9]),
            span: Span::synthetic(),
        };
        let mut collected = Vec::new();
        assert!(collect_expr_secret_inputs(
            &literal_secret_expr,
            &mut collected
        ));
    }
}
