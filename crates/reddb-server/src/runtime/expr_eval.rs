//! Runtime evaluator for the Fase 2 `ast::Expr` tree.
//!
//! This module evaluates a parsed `Expr` against a concrete
//! `UnifiedRecord`, returning `Option<Value>` where `None` means
//! "unresolvable" (null / missing field / unsupported op). The
//! evaluator intentionally mirrors the semantics of the legacy
//! `evaluate_runtime_filter` / `evaluate_scalar_function` paths so
//! call sites can swap in `evaluate_runtime_expr` without behavioural
//! drift.
//!
//! Scope today (Week 3):
//! - `OrderByClause.expr` — sort key evaluation for ORDER BY expr.
//!
//! Scope tomorrow (Week 3 continuation):
//! - `Filter::Compare` RHS once the variant grows an `Expr` slot.
//! - `Projection::Expression` once the planner flips from Filter
//!   to Expr for scalar projection bodies.

use super::authz::privilege::semantic_cache_scope;
use super::function_access::{
    check_function_access, is_checked, readable_names, sweepable_hypertables,
};
use super::join_filter::resolve_runtime_field;
use std::cell::Cell;
use std::collections::{HashMap, HashSet};

use crate::storage::query::unified::UnifiedRecord;
use crate::storage::RedDB;
use reddb_rql::ast::{Expr, FieldRef};
use reddb_types::conditional::ConditionalFunction;
use reddb_types::Value;

/// Evaluate typed scalar-subquery literals without changing the original AST.
/// Its encrypted values remain available to sensitivity checks and plan caches;
/// the plaintext copy exists only for this evaluator call.
pub(super) fn evaluate_typed_expr_with_secret_literals(
    expression: &Expr,
    row: &dyn crate::storage::query::evaluator::Row,
) -> Result<Value, crate::storage::query::evaluator::EvalError> {
    if !expression_contains_secret_literal(expression) {
        return crate::storage::query::evaluator::evaluate(expression, row);
    }
    crate::storage::query::evaluator::evaluate_with_literal_decoder(expression, row, &|value| {
        super::execution_context::try_secret_query_input(value.clone())
            .map(|value| value.unwrap_or(Value::Null))
            .map_err(
                |limit| crate::storage::query::evaluator::EvalError::ReadLimitExceeded {
                    required_bytes: limit.required_bytes,
                    limit_bytes: limit.limit_bytes,
                },
            )
    })
}

pub(super) fn expression_contains_secret_literal(expression: &Expr) -> bool {
    let mut pending = vec![expression];
    while let Some(expression) = pending.pop() {
        match expression {
            Expr::Literal {
                value: Value::Secret(_),
                ..
            } => return true,
            Expr::UnaryOp { operand, .. } | Expr::IsNull { operand, .. } => pending.push(operand),
            Expr::Cast { inner, .. } => pending.push(inner),
            Expr::BinaryOp { lhs, rhs, .. } => pending.extend([lhs.as_ref(), rhs.as_ref()]),
            Expr::FunctionCall { args, .. } => pending.extend(args),
            Expr::WindowFunctionCall { args, window, .. } => {
                pending.extend(args);
                pending.extend(&window.partition_by);
                pending.extend(window.order_by.iter().map(|clause| &clause.expr));
            }
            Expr::Case {
                branches, else_, ..
            } => {
                for (condition, value) in branches {
                    pending.extend([condition, value]);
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
            _ => {}
        }
    }
    false
}

/// Evaluate an `Expr` against a record and return its resulting
/// `Value`, or `None` if the expression cannot be resolved (missing
/// column, type mismatch, unsupported feature for this phase).
pub(super) fn evaluate_runtime_expr(
    expr: &Expr,
    record: &UnifiedRecord,
    table_name: Option<&str>,
    table_alias: Option<&str>,
) -> Option<Value> {
    evaluate_runtime_expr_with_db(None, expr, record, table_name, table_alias)
}

pub(super) fn evaluate_runtime_expr_with_db(
    db: Option<&RedDB>,
    expr: &Expr,
    record: &UnifiedRecord,
    table_name: Option<&str>,
    table_alias: Option<&str>,
) -> Option<Value> {
    reddb_engine::query::runtime::expression::evaluate_runtime_expr_with_host(
        &NativeExpressionHost {
            db,
            record,
            table_name,
            table_alias,
            in_condition: false,
            wrong_type: Cell::new(false),
        },
        expr,
    )
}

pub(super) fn try_evaluate_projection_function(
    db: Option<&RedDB>,
    name: &str,
    arguments: &[reddb_rql::ast::Projection],
    source: &UnifiedRecord,
    tables: TableNames<'_>,
) -> crate::RedDBResult<Option<Value>> {
    if is_embed(name) {
        return super::join_filter::try_evaluate_embed(arguments, source);
    }
    let projection = reddb_rql::ast::Projection::Function(
        name.split(':').next().unwrap_or(name).to_string(),
        arguments.to_vec(),
    );
    if let Some((expression, _)) = reddb_rql::sql_lowering::projection_to_expr(&projection) {
        if expression_requires_fallible_evaluation(&expression)
            || matches!(
                name.split(':')
                    .next()
                    .unwrap_or(name)
                    .to_ascii_uppercase()
                    .as_str(),
                "CRON"
                    | "CRON_NEXT"
                    | "CRON_OVERLAPS"
                    | "HISTOGRAM_QUANTILE"
                    | "HISTOGRAM_MEAN"
                    | "HISTOGRAM_COUNT"
            )
        {
            return try_evaluate_runtime_expr_with_db(db, &expression, source, tables.0, tables.1);
        }
        refuse_numeric_overflow(db, &expression, source)?;
    }
    super::join_filter::try_evaluate_scalar_function_with_db(db, name, arguments, source)
}

/// Whether a select-list function, which may carry its label, is `EMBED`.
pub(super) fn is_embed(name: &str) -> bool {
    name.split(':')
        .next()
        .is_some_and(|name| name.eq_ignore_ascii_case("EMBED"))
}

/// The scalar functions give `NULL` for a result that doesn't fit. Calculate it
/// here first, where it is an error.
fn refuse_numeric_overflow(
    db: Option<&RedDB>,
    expression: &Expr,
    source: &UnifiedRecord,
) -> crate::RedDBResult<()> {
    match expression {
        Expr::Literal { .. } | Expr::Column { .. } => Ok(()),
        _ if reddb_engine::query::runtime::expression::only_calculates(expression) => {
            try_evaluate_runtime_expr_with_db(db, expression, source, None, None).map(|_| ())
        }
        Expr::FunctionCall { args, .. } => args
            .iter()
            .try_for_each(|argument| refuse_numeric_overflow(db, argument, source)),
        _ => Ok(()),
    }
}

fn expression_requires_fallible_evaluation(expression: &Expr) -> bool {
    let mut pending = vec![expression];
    while let Some(expression) = pending.pop() {
        match expression {
            Expr::FunctionCall { name, args, .. } => {
                if matches!(
                    name.to_ascii_uppercase().as_str(),
                    "CONFIG"
                        | "KV"
                        | "__SECRET_REF"
                        | "__KV_REF"
                        | "CHR"
                        | "SPLIT_PART"
                        | "EMBED"
                        | "JSON_BUILD_OBJECT"
                        | "JSON_BUILD_ARRAY"
                        | "JSONB_TYPEOF"
                        | "JSON_EXTRACT_PATH_TEXT"
                        | "JSONB_EXTRACT_PATH_TEXT"
                        | "HISTOGRAM_QUANTILE"
                        | "HISTOGRAM_MEAN"
                        | "HISTOGRAM_COUNT"
                ) || (args.len() > 1 && name.eq_ignore_ascii_case("ROUND"))
                    || ConditionalFunction::from_name(name).is_some()
                    || reddb_types::sql_array::is_array_function(name)
                {
                    return true;
                }
                pending.extend(args);
            }
            Expr::UnaryOp { operand, .. } | Expr::IsNull { operand, .. } => pending.push(operand),
            Expr::Cast { inner, .. } => pending.push(inner),
            Expr::BinaryOp { lhs, rhs, .. } => pending.extend([lhs.as_ref(), rhs.as_ref()]),
            Expr::Case {
                branches, else_, ..
            } => {
                for (condition, value) in branches {
                    pending.extend([condition, value]);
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
            } => pending.extend([target.as_ref(), low.as_ref(), high.as_ref()]),
            _ => {}
        }
    }
    false
}

pub(super) fn try_evaluate_runtime_expr_with_db(
    db: Option<&RedDB>,
    expr: &Expr,
    record: &UnifiedRecord,
    table_name: Option<&str>,
    table_alias: Option<&str>,
) -> crate::RedDBResult<Option<Value>> {
    reddb_engine::query::runtime::expression::try_evaluate_runtime_expr_with_host(
        &NativeExpressionHost {
            db,
            record,
            table_name,
            table_alias,
            in_condition: false,
            wrong_type: Cell::new(false),
        },
        expr,
    )
}

/// The name and the alias of a table.
pub(super) type TableNames<'a> = (Option<&'a str>, Option<&'a str>);

/// The value of an expression in a condition over `tables`, of which the first
/// names the columns without a table. `None` means unknown: a NULL, a column
/// that the row doesn't have, or a document field of a wrong type. Anything
/// else that can't be evaluated is an error, so that NOT around it doesn't
/// accept every row.
pub(super) fn try_evaluate_condition_expr_with_db(
    db: Option<&RedDB>,
    expr: &Expr,
    record: &UnifiedRecord,
    tables: &[TableNames],
) -> crate::RedDBResult<Option<Value>> {
    let (table_name, table_alias) = tables.first().copied().unwrap_or_default();
    let host = NativeExpressionHost {
        db,
        record,
        table_name,
        table_alias,
        in_condition: true,
        wrong_type: Cell::new(false),
    };
    let value =
        reddb_engine::query::runtime::expression::try_evaluate_runtime_expr_with_host(&host, expr);
    if value.is_err() && host.wrong_type.get() && has_odd_value(db, expr, record, tables) {
        return Ok(None);
    }
    value
}

/// Whether a wrong type in `expr` can come from a stored value whose type
/// nobody declared: a document field, or a field inside a JSON column. One such
/// row must not stop a statement over the whole collection.
pub(super) fn has_odd_value(
    db: Option<&RedDB>,
    expr: &Expr,
    record: &UnifiedRecord,
    tables: &[TableNames],
) -> bool {
    let Some(db) = db else {
        return false;
    };
    let mut odd = false;
    reddb_engine::query::parameters::visit_expr(expr, &mut |part| {
        let Expr::Column { field, .. } = part else {
            return;
        };
        let has_value = tables.iter().any(|(name, alias)| {
            resolve_runtime_field(record, field, *name, *alias)
                .is_some_and(|value| !value.is_null())
        });
        let is_declared = || {
            tables.iter().any(|(name, alias)| {
                let name = name.unwrap_or_default();
                super::text_comparison::ColumnTypes::new(db, name, alias.unwrap_or(name))
                    .get(field)
                    .is_some_and(|declared| declared != reddb_types::DataType::Json)
            })
        };
        odd |= has_value && !is_declared();
    });
    odd && reddb_engine::query::runtime::expression::constants_can_fit(expr)
}

impl reddb_engine::query::runtime::expression::FallibleRuntimeExpressionHost
    for NativeExpressionHost<'_>
{
    fn document_source(
        &self,
    ) -> Option<reddb_engine::query::runtime::field_resolution::DocumentSource<'_>> {
        Some(
            reddb_engine::query::runtime::field_resolution::DocumentSource {
                record: self.record,
                table_name: self.table_name,
                table_alias: self.table_alias,
            },
        )
    }
    type Error = crate::RedDBError;
    fn unevaluated(
        &self,
        by_value: bool,
        what: std::fmt::Arguments<'_>,
    ) -> crate::RedDBResult<Option<Value>> {
        if self.in_condition {
            self.wrong_type.set(by_value);
            return Err(crate::RedDBError::Query(format!(
                "a condition cannot be evaluated: {what}"
            )));
        }
        Ok(None)
    }
    fn secret_query_input(&self, value: Value) -> crate::RedDBResult<Option<Value>> {
        super::execution_context::try_secret_query_input(value).map_err(Into::into)
    }
    fn resolve_field(&self, field: &FieldRef) -> crate::RedDBResult<Option<Value>> {
        Ok(resolve_runtime_field(
            self.record,
            field,
            self.table_name,
            self.table_alias,
        ))
    }
    fn evaluate_special_function(
        &self,
        name: &str,
        args: &[Expr],
        evaluate: &dyn Fn(&Expr) -> crate::RedDBResult<Option<Value>>,
    ) -> crate::RedDBResult<Option<Value>> {
        match name {
            "CONFIG" => try_evaluate_runtime_config_function(self.db, args, evaluate),
            "KV" => try_evaluate_runtime_kv_function(self.db, args, evaluate),
            "__SECRET_REF" => {
                let Some(key) = args.first().and_then(expr_path_text) else {
                    return Ok(None);
                };
                Ok(super::execution_context::try_current_secret_value(&key)?.or(Some(Value::Null)))
            }
            "__KV_REF" => {
                let Some(key) = args.first().and_then(expr_path_text) else {
                    return Ok(None);
                };
                Ok(super::execution_context::current_kv_value(&key)
                    .map(Value::text)
                    .or(Some(Value::Null)))
            }
            _ => Ok(None),
        }
    }
    fn evaluate_function(&self, name: &str, args: &[Value]) -> crate::RedDBResult<Option<Value>> {
        if reddb_types::sql_array::is_array_function(name) {
            return reddb_types::sql_array::evaluate_array_function(name, args)
                .map(Some)
                .map_err(|message| {
                    self.wrong_type.set(true);
                    crate::RedDBError::Query(message.into())
                });
        }
        if matches!(name, "TIME_BUCKET_GAPFILL" | "LOCF" | "INTERPOLATE") {
            return Err(crate::RedDBError::Query(format!(
                "{name} requires a grouped time_bucket_gapfill projection"
            )));
        }
        if name == "CRON_OCCURRENCES" {
            return Err(crate::RedDBError::Query(
                "cron_occurrences requires a top-level SELECT projection".into(),
            ));
        }
        if matches!(name, "CRON" | "CRON_NEXT" | "CRON_OVERLAPS") {
            return reddb_engine::query::runtime::value_functions::evaluate_cron_function(
                name, args,
            )
            .map(Some)
            .map_err(crate::RedDBError::Query);
        }
        if matches!(
            name,
            "HISTOGRAM_QUANTILE" | "HISTOGRAM_MEAN" | "HISTOGRAM_COUNT"
        ) {
            return reddb_engine::query::runtime::value_functions::evaluate_histogram_function(
                name, args,
            )
            .map(Some)
            .map_err(|message| {
                self.wrong_type
                    .set(!matches!(args.first(), Some(Value::Blob(_) | Value::Null)));
                crate::RedDBError::Query(message)
            });
        }
        if name == "REGEXP_LIKE" {
            use crate::storage::query::evaluator::EvalError;
            return match reddb_engine::query::runtime::text::regexp_like(args) {
                Ok(Some(value)) => Ok(Some(value)),
                Ok(None) => {
                    self.wrong_type.set(true);
                    Err(EvalError::RegexArgumentType)
                }
                Err(_) => Err(EvalError::InvalidRegularExpression),
            }
            .map_err(|error| crate::RedDBError::Query(error.to_string()));
        }
        if name == "EMBED" {
            let text = args.first().ok_or_else(|| {
                crate::RedDBError::Query("EMBED needs a text as its first argument".into())
            })?;
            return embed_text(text, args.get(1)).map(Some);
        }
        if let Some(result) = reddb_types::rounding::evaluate(name, args) {
            return result.map(Some).map_err(|message| {
                self.wrong_type
                    .set(message != reddb_types::rounding::OUT_OF_RANGE);
                crate::RedDBError::Query(message.into())
            });
        }
        if matches!(name, "CHR" | "SPLIT_PART") {
            return reddb_engine::query::runtime::text::postgres_text_function(name, args)
                .map_err(|message| crate::RedDBError::Query(message.into()));
        }
        if let (Some(db), true) = (self.db, is_checked(name)) {
            return try_dispatch_checked_function(db, name, args);
        }
        if let Some(function) = ConditionalFunction::from_name(name) {
            return function.evaluate(args).map(Some).ok_or_else(|| {
                self.wrong_type.set(true);
                let argument_types: Vec<_> = args.iter().map(Value::data_type).collect();
                crate::RedDBError::Query(format!(
                    "{name} cannot compare arguments of types {argument_types:?}",
                ))
            });
        }
        let result =
            reddb_engine::query::runtime::expression::RuntimeExpressionHost::evaluate_function(
                self, name, args,
            );
        if result.is_none() {
            let message = match name {
                "JSON_BUILD_OBJECT" => {
                    "JSON_BUILD_OBJECT requires non-null scalar keys and valid JSON values"
                }
                "JSON_EXTRACT_PATH_TEXT" | "JSONB_EXTRACT_PATH_TEXT" => {
                    self.wrong_type.set(
                        args.iter()
                            .skip(1)
                            .all(|value| value.is_null() || value.as_text().is_some()),
                    );
                    "JSON path extraction requires a JSON value and text path segments"
                }
                _ => return Ok(result),
            };
            return Err(crate::RedDBError::Query(message.into()));
        }
        Ok(result)
    }
    fn numeric_overflow(&self, operation: &str) -> crate::RedDBResult<Option<Value>> {
        Err(crate::RedDBError::Query(format!(
            "numeric overflow in {operation}"
        )))
    }
}

fn try_evaluate_runtime_config_function(
    db: Option<&RedDB>,
    args: &[Expr],
    evaluate: &dyn Fn(&Expr) -> crate::RedDBResult<Option<Value>>,
) -> crate::RedDBResult<Option<Value>> {
    let Some(key) = args.first().and_then(expr_path_text) else {
        return Ok(None);
    };
    if let Some(value) = super::execution_context::try_current_config_value(&key)? {
        return Ok(Some(value));
    }
    if let Some(db) = db {
        if super::execution_context::config_read_permitted(&key) {
            let bare = key.strip_prefix("red.config/").unwrap_or(&key);
            for candidate in [key.as_str(), bare] {
                if let Some(value) = try_lookup_latest_kv_value(db, "red.config", candidate)? {
                    return Ok(Some(value));
                }
            }
        }
    }
    match args.get(1) {
        Some(expression) => {
            Ok(try_special_default_expr_value(expression, evaluate)?.or(Some(Value::Null)))
        }
        None => Ok(Some(Value::Null)),
    }
}

fn try_evaluate_runtime_kv_function(
    db: Option<&RedDB>,
    args: &[Expr],
    evaluate: &dyn Fn(&Expr) -> crate::RedDBResult<Option<Value>>,
) -> crate::RedDBResult<Option<Value>> {
    let Some(collection) = args.first().and_then(expr_path_text) else {
        return Ok(None);
    };
    let Some(key) = args.get(1).and_then(expr_path_text) else {
        return Ok(None);
    };
    if let Some(db) = db {
        if let Some(value) = try_kv_function_value(db, &collection, &key)? {
            return Ok(Some(value));
        }
    }
    match args.get(2) {
        Some(expression) => {
            Ok(try_special_default_expr_value(expression, evaluate)?.or(Some(Value::Null)))
        }
        None => Ok(Some(Value::Null)),
    }
}

fn try_special_default_expr_value(
    expr: &Expr,
    evaluate: &dyn Fn(&Expr) -> crate::RedDBResult<Option<Value>>,
) -> crate::RedDBResult<Option<Value>> {
    match expr {
        Expr::Column { field, .. } => Ok(field_ref_path_text(field).map(Value::text)),
        _ => evaluate(expr),
    }
}

struct NativeExpressionHost<'a> {
    db: Option<&'a RedDB>,
    record: &'a UnifiedRecord,
    table_name: Option<&'a str>,
    table_alias: Option<&'a str>,
    in_condition: bool,
    /// Whether the error is that a value has a wrong type.
    wrong_type: Cell<bool>,
}
impl reddb_engine::query::runtime::expression::RuntimeExpressionHost for NativeExpressionHost<'_> {
    fn document_source(
        &self,
    ) -> Option<reddb_engine::query::runtime::field_resolution::DocumentSource<'_>> {
        Some(
            reddb_engine::query::runtime::field_resolution::DocumentSource {
                record: self.record,
                table_name: self.table_name,
                table_alias: self.table_alias,
            },
        )
    }

    fn secret_query_input(&self, value: Value) -> Option<Value> {
        super::execution_context::secret_query_input(value)
    }
    fn resolve_field(&self, field: &FieldRef) -> Option<Value> {
        resolve_runtime_field(self.record, field, self.table_name, self.table_alias)
    }
    fn evaluate_special_function(
        &self,
        name: &str,
        args: &[Expr],
        evaluate: &dyn Fn(&Expr) -> Option<Value>,
    ) -> Option<Value> {
        match name {
            "CONFIG" => evaluate_runtime_config_function(self.db, args, evaluate),
            "KV" => evaluate_runtime_kv_function(self.db, args, evaluate),
            "__SECRET_REF" => {
                let key = expr_path_text(args.first()?)?.to_ascii_lowercase();
                crate::runtime::impl_core::current_secret_value(&key).or(Some(Value::Null))
            }
            "__KV_REF" => {
                let key = expr_path_text(args.first()?)?.to_ascii_lowercase();
                crate::runtime::impl_core::current_kv_value(&key)
                    .map(Value::text)
                    .or(Some(Value::Null))
            }
            _ => None,
        }
    }
    fn evaluate_function(&self, name: &str, args: &[Value]) -> Option<Value> {
        if let (Some(db), true) = (self.db, is_checked(name)) {
            return try_dispatch_checked_function(db, name, args).unwrap_or(Some(Value::Null));
        }
        // ML and semantic-cache scalars live on the `RedDB` handle
        // (model registry, shared cache). Route them before the
        // db-less builtin dispatcher so the values land with full
        // context.
        if matches!(
            name,
            "ML_CLASSIFY"
                | "ML_PREDICT_PROBA"
                | "SEMANTIC_CACHE_GET"
                | "SEMANTIC_CACHE_PUT"
                | "EMBED"
        ) {
            if let Some(db) = self.db {
                return dispatch_ml_function(db, name, args);
            }
            return None;
        }
        if matches!(
            name,
            "CA_REGISTER" | "CA_DROP" | "CA_STATE" | "CA_LIST" | "CA_REFRESH" | "CA_QUERY"
        ) {
            if let Some(db) = self.db {
                return dispatch_ca_function(db, name, args);
            }
            return None;
        }
        if matches!(
            name,
            "TS_ADAPTIVE_STATS" | "TS_ADAPTIVE_RESET" | "TS_ADAPTIVE_WINDOW" | "TS_HLL_MERGE_EVAL"
        ) {
            if let Some(db) = self.db {
                return dispatch_ts_adaptive_function(db, name, args);
            }
            return None;
        }
        if matches!(
            name,
            "LIST_HYPERTABLES" | "LIST_MODELS" | "SHOW_HYPERTABLES" | "SHOW_MODELS"
        ) {
            if let Some(db) = self.db {
                return dispatch_introspection_function(db, name);
            }
            return None;
        }
        if name == "HYPERTABLE_PRUNE_CHUNKS" {
            if let Some(db) = self.db {
                return dispatch_hypertable_prune(db, args);
            }
            return None;
        }
        if matches!(
            name,
            "HYPERTABLE_DROP_CHUNKS_BEFORE"
                | "HYPERTABLE_SWEEP_EXPIRED"
                | "HYPERTABLE_SHOW_CHUNKS"
                | "HYPERTABLE_SWEEP_ALL_EXPIRED"
                | "HYPERTABLE_SET_TTL"
                | "HYPERTABLE_GET_TTL"
                | "HYPERTABLE_CHUNKS_EXPIRING_WITHIN"
        ) {
            if let Some(db) = self.db {
                return dispatch_hypertable_retention(db, name, args);
            }
            return None;
        }
        if matches!(name, "MODEL_REGISTER" | "MODEL_DROP") {
            if let Some(db) = self.db {
                return dispatch_model_function(db, name, args);
            }
            return None;
        }
        if name == "RED.LCA" {
            if let Some(db) = self.db {
                return dispatch_vcs_lca_function(db, args);
            }
            return None;
        }
        // The shared walk has already uppercased the function name.
        dispatch_builtin_function(name, args)
    }
}

/// Run a function that reads or changes what an argument names, if the caller
/// may. Every call of a checked function must come through here.
pub(super) fn try_dispatch_checked_function(
    db: &RedDB,
    name: &str,
    args: &[Value],
) -> crate::RedDBResult<Option<Value>> {
    check_function_access(db, name, args)?;
    let value = match name {
        "TS_ADAPTIVE_WINDOW" | "TS_ADAPTIVE_RESET" => dispatch_ts_adaptive_function(db, name, args),
        "MODEL_REGISTER" | "MODEL_DROP" => dispatch_model_function(db, name, args),
        "HYPERTABLE_PRUNE_CHUNKS" => dispatch_hypertable_prune(db, args),
        "LIST_HYPERTABLES" | "SHOW_HYPERTABLES" => dispatch_introspection_function(db, name)
            .map(|names| readable_names(db, name, names))
            .transpose()?,
        "CA_LIST" => dispatch_ca_function(db, name, args)
            .map(|names| readable_names(db, name, names))
            .transpose()?,
        name if name.starts_with("CA_") => dispatch_ca_function(db, name, args),
        name => dispatch_hypertable_retention(db, name, args),
    };
    if let Some(Value::Text(object)) = args.first() {
        match name {
            "CA_REGISTER" | "CA_DROP" => db.save_aggregate(object)?,
            "MODEL_REGISTER" | "MODEL_DROP" => db.save_model(object)?,
            _ => {}
        }
    }
    Ok(value)
}

pub(super) fn kv_function_value(db: &RedDB, collection: &str, key: &str) -> Option<Value> {
    try_kv_function_value(db, collection, key).ok().flatten()
}

/// The value of `KV(collection, key)` for the user who runs the statement.
fn try_kv_function_value(
    db: &RedDB,
    collection: &str,
    key: &str,
) -> crate::RedDBResult<Option<Value>> {
    use super::execution_context::{
        begin_universal_source_read, kv_read_permitted, row_policies_limit_caller,
    };

    // #1743 — `KV('red.config', …)` is the same leak surface as `$config`, so
    // it needs `config:read`. Other collections need SELECT.
    if !kv_read_permitted(collection, key) {
        return Ok(None);
    }
    if crate::storage::UnifiedStore::canonical_collection(collection) == "red.config" {
        return try_lookup_latest_kv_value(db, collection, key);
    }
    match begin_universal_source_read() {
        // Lowercase for the reason given in `try_lookup_latest_kv_value`.
        Some(runtime) => {
            super::kv_read::sql_function_value(&runtime, collection, &key.to_ascii_lowercase())
        }
        None if !row_policies_limit_caller() => try_lookup_latest_kv_value(db, collection, key),
        None => Ok(None),
    }
}

pub(super) fn lookup_latest_kv_value(db: &RedDB, collection: &str, key: &str) -> Option<Value> {
    try_lookup_latest_kv_value(db, collection, key)
        .ok()
        .flatten()
}

pub(super) fn try_lookup_latest_kv_value(
    db: &RedDB,
    collection: &str,
    key: &str,
) -> crate::RedDBResult<Option<Value>> {
    if db
        .collection_contract(collection)
        .is_some_and(|contract| contract.declared_model == crate::catalog::CollectionModel::VAULT)
    {
        return Ok(None);
    }
    let Some(manager) = db.store().get_collection(collection) else {
        return Ok(None);
    };
    let mut latest_id: u64 = 0;
    let mut latest_value: Option<Value> = None;
    // The parser rebuilds dotted paths by concatenating token display
    // strings; any segment that collides with a SQL keyword (DEFAULT,
    // LEFT, IN, …) comes back uppercase, but SET CONFIG stores keys
    // lowercase. Normalise here so CONFIG(ai.default.provider)
    // matches the key persisted by SET CONFIG.
    let key_lc = key.to_ascii_lowercase();
    super::function_budget::try_scan(
        |visit| manager.try_for_each_key_entity(&key_lc, visit),
        |entity| {
            let Some(row) = entity.data.as_row() else {
                return true;
            };
            let entry_key = row.get_field("key").and_then(|value| match value {
                Value::Text(text) => Some(text.as_ref()),
                _ => None,
            });
            if entry_key == Some(key_lc.as_str()) && entity.id.raw() >= latest_id {
                latest_id = entity.id.raw();
                latest_value = Some(row.get_field("value").cloned().unwrap_or(Value::Null));
            }
            true
        },
    )?;
    Ok(latest_value)
}

fn evaluate_runtime_config_function(
    db: Option<&RedDB>,
    args: &[Expr],
    evaluate: &dyn Fn(&Expr) -> Option<Value>,
) -> Option<Value> {
    let key = expr_path_text(args.first()?)?;
    if let Some(value) = crate::runtime::impl_core::current_config_value(&key) {
        return Some(value);
    }
    if let Some(db) = db {
        // #1743 — gate the raw `red.config` fallback on `config:read`; without
        // it a principal denied by `current_config_value` would leak the value
        // through this bypass path.
        if crate::runtime::impl_core::config_read_permitted(&key) {
            // `$config.<path>` desugars to CONFIG("red.config/<path>") but SET CONFIG
            // stores under the bare key — so try the stripped key too (#1370).
            let key_str: &str = key.as_ref();
            let bare = key_str.strip_prefix("red.config/").unwrap_or(key_str);
            if let Some(value) = lookup_latest_kv_value(db, "red.config", &key)
                .or_else(|| lookup_latest_kv_value(db, "red.config", bare))
            {
                return Some(value);
            }
        }
    }
    args.get(1)
        .and_then(|expr| special_default_expr_value(expr, evaluate))
        .or(Some(Value::Null))
}

fn evaluate_runtime_kv_function(
    db: Option<&RedDB>,
    args: &[Expr],
    evaluate: &dyn Fn(&Expr) -> Option<Value>,
) -> Option<Value> {
    let collection = expr_path_text(args.first()?)?;
    let key = expr_path_text(args.get(1)?)?;
    if let Some(db) = db {
        if let Some(value) = kv_function_value(db, &collection, &key) {
            return Some(value);
        }
    }
    args.get(2)
        .and_then(|expr| special_default_expr_value(expr, evaluate))
        .or(Some(Value::Null))
}

fn special_default_expr_value(
    expr: &Expr,
    evaluate: &dyn Fn(&Expr) -> Option<Value>,
) -> Option<Value> {
    match expr {
        Expr::Column { field, .. } => field_ref_path_text(field).map(Value::text),
        _ => evaluate(expr),
    }
}

pub(super) fn expr_path_text(expr: &Expr) -> Option<String> {
    match expr {
        Expr::Column { field, .. } => field_ref_path_text(field),
        Expr::Literal { value, .. } => literal_path_text(value),
        _ => None,
    }
}

fn field_ref_path_text(field: &FieldRef) -> Option<String> {
    match field {
        FieldRef::TableColumn { table, column } => Some(if table.is_empty() {
            column.clone()
        } else {
            format!("{table}.{column}")
        }),
        FieldRef::NodeProperty { alias, property } => Some(format!("{alias}.{property}")),
        FieldRef::EdgeProperty { alias, property } => Some(format!("{alias}.{property}")),
        FieldRef::NodeId { alias } => Some(format!("{alias}.id")),
    }
}

fn literal_path_text(value: &Value) -> Option<String> {
    match value {
        Value::Null => None,
        Value::Text(text) => Some(text.to_string()),
        _ => Some(value.display_string()),
    }
}

/// Minimal built-in function dispatcher used by `Expr::FunctionCall`.
/// For Week 3 we cover only the pure-scalar functions that can be
/// evaluated from a `&[Value]` argument list — the geo / time-bucket
/// functions that require row-level access stay on the legacy
/// Projection::Function path for now. Week 4 folds them into a
/// proper registry keyed on Expr.
fn feature_vector_from_value(value: &Value) -> Option<Vec<f32>> {
    match value {
        Value::Vector(v) => Some(v.clone()),
        Value::Array(items) => {
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                let n = match item {
                    Value::Integer(n) | Value::BigInt(n) => *n as f32,
                    Value::UnsignedInteger(n) => *n as f32,
                    Value::Float(f) => *f as f32,
                    _ => return None,
                };
                out.push(n);
            }
            Some(out)
        }
        _ => None,
    }
}

fn model_kind_from_json(hyperparams_json: &str) -> String {
    crate::serde_json::from_str::<crate::serde_json::Value>(hyperparams_json)
        .ok()
        .as_ref()
        .and_then(|v| v.get("kind"))
        .and_then(|k| k.as_str())
        .unwrap_or("logreg")
        .to_ascii_lowercase()
}

fn dispatch_ml_function(db: &RedDB, name: &str, args: &[Value]) -> Option<Value> {
    match name {
        "ML_CLASSIFY" | "ML_PREDICT_PROBA" => {
            let model_name = match args.first()? {
                Value::Text(s) => s.to_string(),
                _ => return Some(Value::Null),
            };
            let features = feature_vector_from_value(args.get(1)?)?;

            let version = db.ml_runtime().registry().get_active(&model_name).ok()??;
            let kind = model_kind_from_json(&version.hyperparams_json);
            let weights_json = std::str::from_utf8(&version.weights_blob).ok()?;

            use crate::storage::ml::classifier::IncrementalClassifier;
            let (class, probs) = match kind.as_str() {
                "nb" | "naive_bayes" => {
                    let m = crate::storage::ml::classifier::MultinomialNaiveBayes::from_json(
                        weights_json,
                    )?;
                    (m.predict(&features), m.predict_proba(&features))
                }
                _ => {
                    let m = crate::storage::ml::classifier::LogisticRegression::from_json(
                        weights_json,
                    )?;
                    (m.predict(&features), m.predict_proba(&features))
                }
            };

            if name == "ML_PREDICT_PROBA" {
                Some(Value::Array(
                    probs.into_iter().map(|p| Value::Float(p as f64)).collect(),
                ))
            } else {
                Some(
                    class
                        .map(|c| Value::Integer(c as i64))
                        .unwrap_or(Value::Null),
                )
            }
        }
        "SEMANTIC_CACHE_GET" => {
            let scope = semantic_cache_scope(args.first()?);
            let embedding = feature_vector_from_value(args.get(1)?)?;
            Some(match db.semantic_cache().lookup(&scope, &embedding) {
                Some(resp) => Value::text(resp),
                None => Value::Null,
            })
        }
        "SEMANTIC_CACHE_PUT" => {
            let scope = semantic_cache_scope(args.first()?);
            let prompt = match args.get(1)? {
                Value::Text(s) => s.to_string(),
                other => format!("{:?}", other),
            };
            let response = match args.get(2)? {
                Value::Text(s) => s.to_string(),
                other => format!("{:?}", other),
            };
            let embedding = feature_vector_from_value(args.get(3)?)?;
            db.semantic_cache()
                .insert(scope, prompt, response, embedding, None);
            Some(Value::Boolean(true))
        }
        // Only `ORDER BY` and the conditions of a `JOIN` get here. They can't
        // return an error yet, so a failure counts as `NULL` there.
        "EMBED" => embed_text(args.first()?, args.get(1)).ok(),
        _ => None,
    }
}

/// `EMBED(text [, provider])`. It uses the same provider, key and permission
/// lookup as `ASK` and `AUTO EMBED`, and reports every failure: a stored `NULL`
/// would look like a row without text. Empty text has no embedding.
pub(super) fn embed_text(text: &Value, provider: Option<&Value>) -> crate::RedDBResult<Value> {
    if let Some(embedding) = super::execution_context::kept_embedding(text, provider) {
        return Ok(embedding);
    }
    let text = match text {
        Value::Null => return Ok(Value::Null),
        Value::Text(text) => text.to_string(),
        other => other.display_string(),
    };
    if text.trim().is_empty() {
        return Ok(Value::Null);
    }
    let provider = match provider {
        None | Some(Value::Null) => "",
        Some(Value::Text(name)) => name.as_ref(),
        Some(_) => {
            return Err(crate::RedDBError::Query(
                "EMBED: the provider must be a text".into(),
            ))
        }
    };
    let runtime = super::execution_context::statement_runtime()
        .ok_or_else(|| crate::RedDBError::Query("EMBED requires an active statement".into()))?;
    let provider = crate::ai::resolve_embeddings_provider_from_runtime(&runtime, provider)?;
    super::ai::provider_gate::enforce(&runtime, &provider)?;
    if !provider.is_openai_compatible() {
        return Err(crate::RedDBError::Query(format!(
            "EMBED doesn't support the provider '{}'; use WITH AUTO EMBED",
            provider.token()
        )));
    }
    let crate::ai::AiConnection { api_key, api_base } =
        crate::ai::resolve_connection_from_runtime(&provider, None, &runtime)?;
    let request = crate::ai::OpenAiEmbeddingRequest {
        api_key,
        model: crate::ai::resolve_embeddings_model_from_runtime(&runtime, &provider, None),
        inputs: vec![text],
        dimensions: None,
        api_base,
    };
    let transport = crate::runtime::ai::transport::AiTransport::new(
        crate::runtime::ai::transport::AiTransportConfig::default(),
    );
    let response = crate::runtime::ai::block_on_ai(async move {
        crate::ai::openai_embeddings_async(&transport, request).await
    })
    .and_then(|result| result)?;
    response
        .embeddings
        .into_iter()
        .next()
        .map(Value::Vector)
        .ok_or_else(|| crate::RedDBError::Query("EMBED: the provider sent no embedding".into()))
}

pub(super) fn dispatch_model_function_public(
    db: &RedDB,
    name: &str,
    args: &[Value],
) -> Option<Value> {
    dispatch_model_function(db, name, args)
}

/// `MODEL_REGISTER(name, kind, weights_json [, hyperparams_json, metrics_json])` —
/// appends a new version to the model registry and activates it.
/// `kind` is `'logreg'` or `'nb'` and is stored inside
/// `hyperparams_json` for ML_CLASSIFY to decode.
///
/// `MODEL_DROP(name)` — archives every version and clears activation.
fn dispatch_model_function(db: &RedDB, name: &str, args: &[Value]) -> Option<Value> {
    use crate::storage::ml::ModelVersion;

    match name {
        "MODEL_REGISTER" => {
            let model_name = match args.first()? {
                Value::Text(s) => s.to_string(),
                _ => return Some(Value::Null),
            };
            let kind = match args.get(1)? {
                Value::Text(s) => s.to_ascii_lowercase(),
                _ => return Some(Value::Null),
            };
            let weights_json = match args.get(2)? {
                Value::Text(s) => s.to_string(),
                _ => return Some(Value::Null),
            };
            let hyperparams_json = match args.get(3) {
                Some(Value::Text(s)) => {
                    // Caller-supplied hyperparams; stamp `kind` in if
                    // not already there so downstream decoding picks
                    // the right classifier.
                    if s.contains("\"kind\"") {
                        s.to_string()
                    } else if s.trim() == "{}" || s.trim().is_empty() {
                        format!("{{\"kind\":\"{kind}\"}}")
                    } else {
                        let trimmed = s.trim_start_matches('{').to_string();
                        format!("{{\"kind\":\"{kind}\",{trimmed}")
                    }
                }
                _ => format!("{{\"kind\":\"{kind}\"}}"),
            };
            let metrics_json = match args.get(4) {
                Some(Value::Text(s)) => s.to_string(),
                _ => "{}".to_string(),
            };

            let version = ModelVersion {
                model: model_name.clone(),
                version: 0,
                weights_blob: weights_json.into_bytes(),
                hyperparams_json,
                metrics_json,
                training_data_hash: None,
                training_sql: None,
                parent_version: None,
                created_at_ms: 0,
                created_by: None,
                archived: false,
            };
            let v = db
                .ml_runtime()
                .registry()
                .register_version(model_name, version, /*make_active=*/ true)
                .ok()?;
            Some(Value::Integer(v as i64))
        }
        "MODEL_DROP" => {
            let model_name = match args.first()? {
                Value::Text(s) => s.to_string(),
                _ => return Some(Value::Null),
            };
            let reg = db.ml_runtime().registry();
            let versions = reg.list_versions(&model_name).ok()?;
            for v in versions {
                let _ = reg.archive_version(&model_name, v.version);
            }
            Some(Value::Boolean(true))
        }
        _ => None,
    }
}

pub(super) fn dispatch_introspection_function_public(db: &RedDB, name: &str) -> Option<Value> {
    dispatch_introspection_function(db, name)
}

/// `HYPERTABLE_PRUNE_CHUNKS(name, lo_ns, hi_ns)` — returns the chunk
/// start timestamps that overlap `[lo_ns, hi_ns)` for the given
/// hypertable. Exposes the partition-pruning primitive over real
/// allocated chunks. Uses RANGE semantics (the only kind hypertables
/// have today).
pub(super) fn dispatch_hypertable_prune_public(db: &RedDB, args: &[Value]) -> Option<Value> {
    dispatch_hypertable_prune(db, args)
}

pub(super) fn dispatch_hypertable_retention_public(
    db: &RedDB,
    name: &str,
    args: &[Value],
) -> Option<Value> {
    dispatch_hypertable_retention(db, name, args)
}

/// Retention + introspection scalars on top of HypertableRegistry.
///
/// * `HYPERTABLE_SHOW_CHUNKS(name)` — array of `"name:start_ns"` for
///   every chunk of the hypertable.
/// * `HYPERTABLE_DROP_CHUNKS_BEFORE(name, cutoff_ns)` — drops every
///   chunk whose `max_ts_ns <= cutoff`. Returns the drop count.
/// * `HYPERTABLE_SWEEP_EXPIRED(name [, now_ns])` — drops every chunk
///   whose effective TTL has fired. Returns the count.
fn dispatch_hypertable_retention(db: &RedDB, name: &str, args: &[Value]) -> Option<Value> {
    let registry = db.hypertables();

    // HYPERTABLE_SWEEP_ALL_EXPIRED takes an optional now_ns and
    // doesn't need a hypertable name — handle before the per-name
    // dispatch path.
    if name == "HYPERTABLE_SWEEP_ALL_EXPIRED" {
        if db.is_replica_role() {
            return Some(Value::Integer(0));
        }
        let now_ns = args
            .first()
            .and_then(|v| match v {
                Value::Integer(n) | Value::BigInt(n) => Some(*n as u64),
                Value::UnsignedInteger(n) => Some(*n),
                _ => None,
            })
            .unwrap_or_else(|| {
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|d| d.as_nanos() as u64)
                    .unwrap_or(0)
            });
        let dropped: usize = sweepable_hypertables(db)
            .ok()?
            .iter()
            .map(|table| registry.sweep_expired(table, now_ns).len())
            .sum();
        return Some(Value::Integer(dropped as i64));
    }

    let ht_name = match args.first()? {
        Value::Text(s) => s.to_string(),
        _ => return Some(Value::Null),
    };
    match name {
        "HYPERTABLE_SHOW_CHUNKS" => Some(Value::Array(
            registry
                .show_chunks(&ht_name)
                .into_iter()
                .map(|c| Value::text(format!("{}:{}", c.id.hypertable, c.id.start_ns)))
                .collect(),
        )),
        "HYPERTABLE_DROP_CHUNKS_BEFORE" => {
            if db.is_replica_role() {
                return Some(Value::Integer(0));
            }
            let cutoff = match args.get(1)? {
                Value::Integer(n) | Value::BigInt(n) => *n as u64,
                Value::UnsignedInteger(n) => *n,
                _ => return Some(Value::Null),
            };
            let dropped = registry.drop_chunks_before(&ht_name, cutoff).len();
            Some(Value::Integer(dropped as i64))
        }
        "HYPERTABLE_SWEEP_EXPIRED" => {
            if db.is_replica_role() {
                return Some(Value::Integer(0));
            }
            let now_ns = args
                .get(1)
                .and_then(|v| match v {
                    Value::Integer(n) | Value::BigInt(n) => Some(*n as u64),
                    Value::UnsignedInteger(n) => Some(*n),
                    _ => None,
                })
                .unwrap_or_else(|| {
                    std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .map(|d| d.as_nanos() as u64)
                        .unwrap_or(0)
                });
            let dropped = registry.sweep_expired(&ht_name, now_ns).len();
            Some(Value::Integer(dropped as i64))
        }
        "HYPERTABLE_SET_TTL" => {
            if db.is_replica_role() {
                return Some(Value::Boolean(false));
            }
            // HYPERTABLE_SET_TTL(name, duration | null)
            let ttl_ns = match args.get(1)? {
                Value::Null => None,
                Value::Text(s) => {
                    Some(crate::storage::timeseries::retention::parse_duration_ns(s)?)
                }
                Value::Integer(n) | Value::BigInt(n) if *n >= 0 => Some(*n as u64),
                Value::UnsignedInteger(n) => Some(*n),
                _ => return Some(Value::Null),
            };
            Some(Value::Boolean(
                registry.set_default_ttl_ns(&ht_name, ttl_ns),
            ))
        }
        "HYPERTABLE_GET_TTL" => {
            let spec = registry.get(&ht_name)?;
            Some(match spec.default_ttl_ns {
                Some(n) => Value::Integer(n as i64),
                None => Value::Null,
            })
        }
        "HYPERTABLE_CHUNKS_EXPIRING_WITHIN" => {
            // HYPERTABLE_CHUNKS_EXPIRING_WITHIN(name, now_ns, horizon_ns)
            let now_ns = match args.get(1)? {
                Value::Integer(n) | Value::BigInt(n) => *n as u64,
                Value::UnsignedInteger(n) => *n,
                _ => return Some(Value::Null),
            };
            let horizon_ns = match args.get(2)? {
                Value::Integer(n) | Value::BigInt(n) => *n as u64,
                Value::UnsignedInteger(n) => *n,
                _ => return Some(Value::Null),
            };
            let expiring = registry.chunks_expiring_within(&ht_name, now_ns, horizon_ns);
            Some(Value::Array(
                expiring
                    .into_iter()
                    .map(|c| Value::text(format!("{}:{}", c.id.hypertable, c.id.start_ns)))
                    .collect(),
            ))
        }
        _ => None,
    }
}

fn dispatch_hypertable_prune(db: &RedDB, args: &[Value]) -> Option<Value> {
    use crate::storage::query::planner::partition_pruning::{
        prune_range, PruneKind, PruneOp, PrunePartitioning, PrunePredicate, PruneValue, RangeChild,
    };

    let ht_name = match args.first()? {
        Value::Text(s) => s.to_string(),
        _ => return Some(Value::Null),
    };
    let lo = match args.get(1)? {
        Value::Integer(n) | Value::BigInt(n) => *n as u64,
        Value::UnsignedInteger(n) => *n,
        _ => return Some(Value::Null),
    };
    let hi = match args.get(2)? {
        Value::Integer(n) | Value::BigInt(n) => *n as u64,
        Value::UnsignedInteger(n) => *n,
        _ => return Some(Value::Null),
    };

    let registry = db.hypertables();
    let spec = registry.get(&ht_name)?;
    let chunks = registry.show_chunks(&ht_name);

    // Build RangeChild list — one per chunk — then feed the predicate
    // `spec.time_column >= lo AND spec.time_column < hi` to the
    // existing pruner primitive.
    let children: Vec<RangeChild> = chunks
        .iter()
        .map(|c| RangeChild {
            name: format!("{}:{}", c.id.hypertable, c.id.start_ns),
            low: Some(PruneValue::Int(c.id.start_ns as i64)),
            high_exclusive: Some(PruneValue::Int(c.end_ns_exclusive as i64)),
        })
        .collect();

    let partitioning = PrunePartitioning {
        kind: PruneKind::Range,
        column: spec.time_column.clone(),
    };
    let pred = PrunePredicate::And(vec![
        PrunePredicate::Compare {
            column: spec.time_column.clone(),
            op: PruneOp::GtEq,
            value: PruneValue::Int(lo as i64),
        },
        PrunePredicate::Compare {
            column: spec.time_column.clone(),
            op: PruneOp::Lt,
            value: PruneValue::Int(hi as i64),
        },
    ]);
    let kept = prune_range(&partitioning, &children, &pred);
    Some(Value::Array(kept.into_iter().map(Value::text).collect()))
}

fn dispatch_introspection_function(db: &RedDB, name: &str) -> Option<Value> {
    match name {
        "LIST_HYPERTABLES" | "SHOW_HYPERTABLES" => {
            let names: Vec<Value> = db
                .hypertables()
                .list()
                .into_iter()
                .map(|s| Value::text(s.name))
                .collect();
            Some(Value::Array(names))
        }
        "LIST_MODELS" | "SHOW_MODELS" => {
            let summaries = db.ml_runtime().registry().summaries().ok()?;
            Some(Value::Array(
                summaries.into_iter().map(|s| Value::text(s.name)).collect(),
            ))
        }
        _ => None,
    }
}

pub(super) fn dispatch_ca_function_public(db: &RedDB, name: &str, args: &[Value]) -> Option<Value> {
    dispatch_ca_function(db, name, args)
}

fn ca_row_field<'a>(
    row: &'a crate::storage::unified::entity::RowData,
    schema: Option<&[String]>,
    name: &str,
) -> Option<&'a Value> {
    if let Some(val) = row.get_field(name) {
        return Some(val);
    }
    let idx = schema?.iter().position(|c| c == name)?;
    row.columns.get(idx)
}

fn ca_value_as_u64_ts(val: &Value) -> Option<u64> {
    match val {
        Value::Integer(n) | Value::BigInt(n) | Value::Timestamp(n) => u64::try_from(*n).ok(),
        Value::UnsignedInteger(n) => Some(*n),
        _ => None,
    }
}

fn ca_value_as_f64(val: &Value) -> Option<f64> {
    match val {
        Value::Integer(n) | Value::BigInt(n) => Some(*n as f64),
        Value::UnsignedInteger(n) => Some(*n as f64),
        Value::Float(f) => Some(*f),
        _ => None,
    }
}

/// Extract the nanosecond event timestamp from either a native
/// `EntityData::TimeSeries` point or an `EntityData::Row` table/hypertable row
/// (`"ts"` takes precedence over `"timestamp"` for backward compatibility).
fn ca_entity_timestamp_ns(
    entity: &crate::storage::unified::entity::UnifiedEntity,
    schema: Option<&[String]>,
) -> Option<u64> {
    match &entity.data {
        crate::storage::unified::entity::EntityData::TimeSeries(ts) => Some(ts.timestamp_ns),
        crate::storage::unified::entity::EntityData::Row(row) => ca_row_field(row, schema, "ts")
            .or_else(|| ca_row_field(row, schema, "timestamp"))
            .and_then(ca_value_as_u64_ts),
        _ => None,
    }
}

/// Extract a numeric aggregate source value from either a native
/// `EntityData::TimeSeries` point (`value`, `timestamp`/`ts`, or `fields`) or
/// an `EntityData::Row` table/hypertable row.
fn ca_entity_numeric_field(
    entity: &crate::storage::unified::entity::UnifiedEntity,
    schema: Option<&[String]>,
    source_column: &str,
) -> Option<f64> {
    match &entity.data {
        crate::storage::unified::entity::EntityData::TimeSeries(ts) => {
            if source_column == "*" {
                Some(1.0)
            } else if source_column.eq_ignore_ascii_case("value") {
                Some(ts.value)
            } else if source_column.eq_ignore_ascii_case("timestamp")
                || source_column.eq_ignore_ascii_case("ts")
            {
                Some(ts.timestamp_ns as f64)
            } else {
                ts.fields
                    .get(source_column)
                    .or_else(|| {
                        ts.fields
                            .iter()
                            .find(|(k, _)| k.eq_ignore_ascii_case(source_column))
                            .map(|(_, v)| v)
                    })
                    .and_then(ca_value_as_f64)
            }
        }
        crate::storage::unified::entity::EntityData::Row(row) => {
            if source_column == "*" {
                Some(1.0)
            } else {
                ca_row_field(row, schema, source_column).and_then(ca_value_as_f64)
            }
        }
        _ => None,
    }
}

/// The aggregate that the arguments of `CA_REGISTER` describe: `None` when one
/// is missing or unknown, `Some(None)` when one has the wrong type.
pub(super) fn aggregate_from_args(
    args: &[Value],
) -> Option<Option<crate::storage::timeseries::continuous_aggregate::ContinuousAggregateSpec>> {
    use crate::storage::timeseries::continuous_aggregate::{
        ContinuousAggregateColumn, ContinuousAggregateSpec,
    };
    use crate::storage::timeseries::AggregationType;

    // CA_REGISTER(name, source, bucket_duration, alias, agg, field
    //             [, refresh_lag, max_interval])
    let ca_name = match args.first()? {
        Value::Text(s) => s.to_string(),
        _ => return Some(None),
    };
    let source = match args.get(1)? {
        Value::Text(s) => s.to_string(),
        _ => return Some(None),
    };
    let bucket = match args.get(2)? {
        Value::Text(s) => s.to_string(),
        _ => return Some(None),
    };
    let alias = match args.get(3)? {
        Value::Text(s) => s.to_string(),
        _ => return Some(None),
    };
    let agg = match args.get(4)? {
        Value::Text(s) => AggregationType::from_str(s)?,
        _ => return Some(None),
    };
    let field = match args.get(5)? {
        Value::Text(s) => s.to_string(),
        _ => return Some(None),
    };
    let lag = args
        .get(6)
        .and_then(|v| match v {
            Value::Text(s) => Some(s.to_string()),
            _ => None,
        })
        .unwrap_or_else(|| "0s".to_string());
    let max_interval = args
        .get(7)
        .and_then(|v| match v {
            Value::Text(s) => Some(s.to_string()),
            _ => None,
        })
        .unwrap_or_else(|| "365d".to_string());

    ContinuousAggregateSpec::from_durations(
        ca_name,
        source,
        &bucket,
        vec![ContinuousAggregateColumn {
            alias,
            source_column: field,
            agg,
        }],
        &lag,
        &max_interval,
    )
    .map(Some)
}

fn can_publish_ca_lookback(db: &RedDB, source: &str) -> bool {
    use super::execution_context as context;

    let (Some(runtime), Some(view)) = (
        db.runtime.get().and_then(|owner| owner.upgrade()),
        context::capture_current_snapshot(),
    ) else {
        return false;
    };
    if runtime.current_xid().is_some()
        || !view.own_xids.is_empty()
        || view.requires_index_fallback
        || view.branch.is_some()
        || view.serializable_reader.is_some()
        || context::current_tenant().is_some()
        || context::has_scope_override_active()
        || runtime.is_rls_enabled(source)
        || runtime.has_active_masking_for(source)
        || !std::sync::Arc::ptr_eq(&view.manager, &runtime.snapshot_manager())
    {
        return false;
    }
    let latest = view.manager.fresh_read_snapshot();
    view.snapshot.xid == latest.xid && view.snapshot.in_progress == latest.in_progress
}

fn dispatch_ca_function(db: &RedDB, name: &str, args: &[Value]) -> Option<Value> {
    use crate::storage::timeseries::continuous_aggregate::ContinuousAggregateSpec;

    let engine = db.continuous_aggregates();

    match name {
        "CA_REGISTER" => {
            let Some(spec) = aggregate_from_args(args)? else {
                return Some(Value::Null);
            };
            engine.register(spec);
            if let Some(rt) = db.runtime.get().and_then(|w| w.upgrade()) {
                rt.invalidate_result_cache();
            }
            Some(Value::Boolean(true))
        }
        "CA_DROP" => {
            let ca_name = match args.first()? {
                Value::Text(s) => s.to_string(),
                _ => return Some(Value::Null),
            };
            engine.drop_aggregate(&ca_name);
            if let Some(rt) = db.runtime.get().and_then(|w| w.upgrade()) {
                rt.invalidate_result_cache();
            }
            Some(Value::Boolean(true))
        }
        "CA_STATE" => {
            // Returns a JSON-ish summary — buckets count + last refreshed,
            // reading metadata directly without cloning bucket history.
            let ca_name = match args.first()? {
                Value::Text(s) => s.to_string(),
                _ => return Some(Value::Null),
            };
            match engine.summary(&ca_name) {
                Some((last_refreshed_bucket_ns, bucket_count)) => Some(Value::text(format!(
                    "{{\"last_refreshed_bucket_ns\":{},\"bucket_count\":{}}}",
                    last_refreshed_bucket_ns, bucket_count
                ))),
                None => Some(Value::Null),
            }
        }
        "CA_LIST" => {
            let names: Vec<Value> = engine
                .list()
                .into_iter()
                .map(|s| Value::text(s.name))
                .collect();
            Some(Value::Array(names))
        }
        "CA_REFRESH" => {
            // CA_REFRESH(name [, now_ns]) — forward watermark refresh.
            // CA_REFRESH(name, start_ns, end_ns) — explicit late-data window
            // recomputation that replaces overlapping buckets without
            // double-counting.
            let ca_name = match args.first()? {
                Value::Text(s) => s.to_string(),
                _ => return Some(Value::Null),
            };
            let parse_ts_arg = |val: &Value| -> Option<u64> {
                match val {
                    Value::Integer(n) | Value::BigInt(n) => u64::try_from(*n).ok(),
                    Value::UnsignedInteger(n) => Some(*n),
                    _ => None,
                }
            };
            let lookback_ns = match args {
                [_, Value::Text(duration)] | [_, _, Value::Text(duration)] => {
                    if args.len() == 3 && args.get(1).and_then(parse_ts_arg).is_none() {
                        return Some(Value::Null);
                    }
                    match reddb_types::duration::parse_duration_ns(duration) {
                        Some(ns) if ns > 0 => ns,
                        _ => return Some(Value::Null),
                    }
                }
                _ => 0,
            };
            let store = db.store();
            let read_limit = 16 * 1024 * 1024usize;
            let cancel = crate::runtime::query_budget::QueryCancellationHandle::capture();
            if cancel.check().is_err() {
                return Some(Value::Null);
            }
            let scan_source = |spec: &ContinuousAggregateSpec,
                               start: u64,
                               end: u64|
             -> Result<
                Vec<crate::storage::timeseries::continuous_aggregate::RefreshPoint>,
                (),
            > {
                let mut out = Vec::new();
                let Some(mgr) = store.get_collection(&spec.source) else {
                    return Ok(out);
                };
                let schema = mgr.column_schema();
                let schema_slice = schema.as_deref().map(Vec::as_slice);
                let mut seen = 0u64;
                let mut cancelled = false;
                let scan_res = mgr.try_for_each_entity(read_limit, |entity| {
                    if cancel.is_active() && (seen & 1023) == 0 && cancel.check().is_err() {
                        cancelled = true;
                        return false;
                    }
                    seen += 1;
                    if !crate::runtime::execution_context::entity_visible_under_current_snapshot(
                        entity,
                    ) {
                        return true;
                    }
                    let Some(ts) = ca_entity_timestamp_ns(entity, schema_slice) else {
                        return true;
                    };
                    if ts < start || ts >= end {
                        return true;
                    }
                    let mut values = std::collections::HashMap::new();
                    for col in &spec.columns {
                        if let Some(f) =
                            ca_entity_numeric_field(entity, schema_slice, &col.source_column)
                        {
                            values.insert(col.alias.clone(), f);
                        }
                    }
                    out.push(
                        crate::storage::timeseries::continuous_aggregate::RefreshPoint {
                            ts_ns: ts,
                            values,
                        },
                    );
                    true
                });
                if cancelled || scan_res.is_err() {
                    return Err(());
                }
                Ok(out)
            };

            if args.len() >= 3 && lookback_ns == 0 {
                let Some(start_ns) = args.get(1).and_then(parse_ts_arg) else {
                    return Some(Value::Null);
                };
                let Some(end_ns) = args.get(2).and_then(parse_ts_arg) else {
                    return Some(Value::Null);
                };
                match engine.try_refresh_window_with_spec(&ca_name, start_ns, end_ns, scan_source) {
                    Ok(absorbed) => {
                        if let Some(rt) = db.runtime.get().and_then(|w| w.upgrade()) {
                            rt.invalidate_result_cache();
                        }
                        Some(Value::Integer(absorbed as i64))
                    }
                    Err(()) => Some(Value::Null),
                }
            } else {
                let now_ns = args.get(1).and_then(parse_ts_arg).unwrap_or_else(|| {
                    std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .map(|d| d.as_nanos() as u64)
                        .unwrap_or(0)
                });
                let earliest_ts_probe =
                    |spec: &ContinuousAggregateSpec| -> Result<Option<u64>, ()> {
                        let Some(mgr) = store.get_collection(&spec.source) else {
                            return Ok(None);
                        };
                        let schema = mgr.column_schema();
                        let schema_slice = schema.as_deref().map(Vec::as_slice);
                        let mut min_ts: Option<u64> = None;
                        let mut seen = 0u64;
                        let mut cancelled = false;
                        let scan_res = mgr.try_for_each_entity(read_limit, |entity| {
                        if cancel.is_active() && (seen & 1023) == 0 && cancel.check().is_err() {
                            cancelled = true;
                            return false;
                        }
                        seen += 1;
                        if !crate::runtime::execution_context::entity_visible_under_current_snapshot(
                            entity,
                        ) {
                            return true;
                        }
                        let Some(ts) = ca_entity_timestamp_ns(entity, schema_slice) else {
                            return true;
                        };
                        min_ts = Some(min_ts.map_or(ts, |prev| prev.min(ts)));
                        true
                    });
                        if cancelled || scan_res.is_err() {
                            return Err(());
                        }
                        Ok(min_ts)
                    };
                match engine.try_refresh_with_lookback(
                    &ca_name,
                    now_ns,
                    lookback_ns,
                    Some(earliest_ts_probe),
                    scan_source,
                    |spec| can_publish_ca_lookback(db, &spec.source),
                ) {
                    Ok(Some(absorbed)) => {
                        if let Some(rt) = db.runtime.get().and_then(|w| w.upgrade()) {
                            rt.invalidate_result_cache();
                        }
                        Some(Value::Integer(absorbed as i64))
                    }
                    Ok(None) | Err(()) => Some(Value::Null),
                }
            }
        }
        "CA_QUERY" => {
            // CA_QUERY(name, bucket_start_ns, alias) — returns the
            // aggregated value for a single bucket without cloning bucket
            // history or scanning every registered spec.
            let ca_name = match args.first()? {
                Value::Text(s) => s.to_string(),
                _ => return Some(Value::Null),
            };
            let bucket_start = match args.get(1)? {
                Value::Integer(n) | Value::BigInt(n) => match u64::try_from(*n) {
                    Ok(v) => v,
                    Err(_) => return Some(Value::Null),
                },
                Value::UnsignedInteger(n) => *n,
                _ => return Some(Value::Null),
            };
            let alias = match args.get(2)? {
                Value::Text(s) => s.to_string(),
                _ => return Some(Value::Null),
            };
            Some(
                engine
                    .query_bucket(&ca_name, bucket_start, &alias)
                    .map_or(Value::Null, Value::Float),
            )
        }
        _ => None,
    }
}

fn parse_u64_items_arg(arg: &Value) -> Option<Vec<u64>> {
    match arg {
        Value::Array(items) => {
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                match item {
                    Value::Integer(n) | Value::BigInt(n) => out.push(u64::try_from(*n).ok()?),
                    Value::UnsignedInteger(n) => out.push(*n),
                    Value::Text(s) => out.push(s.trim().parse::<u64>().ok()?),
                    _ => return None,
                }
            }
            Some(out)
        }
        Value::Text(raw) => {
            let trimmed = raw.trim();
            if trimmed.is_empty() || trimmed == "[]" {
                return Some(Vec::new());
            }
            if trimmed.starts_with('[') {
                let parsed: Vec<u64> = crate::serde_json::from_str(trimmed).ok()?;
                return Some(parsed);
            }
            let mut out = Vec::new();
            for part in trimmed.split(',') {
                let tok = part.trim();
                if tok.is_empty() {
                    continue;
                }
                out.push(tok.parse::<u64>().ok()?);
            }
            Some(out)
        }
        Value::Null => Some(Vec::new()),
        _ => None,
    }
}

pub(super) fn dispatch_ts_adaptive_function_public(
    db: &RedDB,
    name: &str,
    args: &[Value],
) -> Option<Value> {
    dispatch_ts_adaptive_function(db, name, args)
}

fn dispatch_ts_adaptive_function(db: &RedDB, name: &str, args: &[Value]) -> Option<Value> {
    use crate::storage::timeseries::adaptive_regions::{
        evaluate_hll_merge_probe, evaluate_window, reset_for_db, stats_snapshot_for_db,
        AdaptiveWindowKind, AdaptiveWindowQuery, SeriesFilterValue, DEFAULT_DENSE_HLL_PRECISION,
    };

    match name {
        "TS_ADAPTIVE_STATS" => {
            let snap = stats_snapshot_for_db(db);
            Some(Value::text(snap.to_json_value().to_string()))
        }
        "TS_ADAPTIVE_RESET" => {
            reset_for_db(db);
            if let Some(rt) = db.runtime.get().and_then(|w| w.upgrade()) {
                rt.invalidate_result_cache();
            }
            Some(Value::Boolean(true))
        }
        "TS_ADAPTIVE_WINDOW" => {
            // TS_ADAPTIVE_WINDOW(table, ts_col, series_col, series_val, val_col, start_ns, end_ns [, kind [, precision]])
            let table = match args.first()? {
                Value::Text(s) => s.to_string(),
                _ => return Some(Value::Null),
            };
            let ts_column = match args.get(1)? {
                Value::Text(s) => s.to_string(),
                _ => return Some(Value::Null),
            };
            let (series_column, series_value) = match (args.get(2)?, args.get(3)?) {
                (Value::Null, _) => (None, None),
                (Value::Text(s), _) if s.is_empty() => (None, None),
                (Value::Text(s), val) => {
                    let Some(sv) = SeriesFilterValue::from_value(val) else {
                        return Some(Value::Null);
                    };
                    (Some(s.to_string()), Some(sv))
                }
                _ => return Some(Value::Null),
            };
            let value_column = match args.get(4)? {
                Value::Text(s) => s.to_string(),
                _ => return Some(Value::Null),
            };
            let parse_u64 = |v: &Value| -> Option<u64> {
                match v {
                    Value::Integer(n) | Value::BigInt(n) => u64::try_from(*n).ok(),
                    Value::UnsignedInteger(n) => Some(*n),
                    _ => None,
                }
            };
            let Some(start_ns) = args.get(5).and_then(parse_u64) else {
                return Some(Value::Null);
            };
            let Some(end_ns) = args.get(6).and_then(parse_u64) else {
                return Some(Value::Null);
            };
            let kind = match args.get(7) {
                None | Some(Value::Null) => AdaptiveWindowKind::Numeric,
                Some(Value::Text(k)) => match k.trim().to_ascii_lowercase().as_str() {
                    "numeric" => AdaptiveWindowKind::Numeric,
                    "hll" | "dense_hll" => {
                        let precision = args
                            .get(8)
                            .and_then(parse_u64)
                            .and_then(|p| u8::try_from(p).ok())
                            .unwrap_or(DEFAULT_DENSE_HLL_PRECISION);
                        AdaptiveWindowKind::DenseHll { precision }
                    }
                    _ => return Some(Value::Null),
                },
                _ => return Some(Value::Null),
            };
            let req = AdaptiveWindowQuery {
                table,
                tenant: crate::runtime::impl_core::current_tenant(),
                ts_column,
                series_column,
                series_value,
                value_column,
                start_ns,
                end_ns,
                kind,
            };
            match evaluate_window(db, &req) {
                Ok(Some(outcome)) => Some(Value::text(outcome.to_json_value().to_string())),
                _ => Some(Value::Null),
            }
        }
        "TS_HLL_MERGE_EVAL" => {
            // TS_HLL_MERGE_EVAL(a_items, b_items, precision)
            let a = parse_u64_items_arg(args.first()?)?;
            let b = parse_u64_items_arg(args.get(1)?)?;
            let precision = match args.get(2)? {
                Value::Integer(n) | Value::BigInt(n) => u8::try_from(*n).ok()?,
                Value::UnsignedInteger(n) => u8::try_from(*n).ok()?,
                _ => return Some(Value::Null),
            };
            evaluate_hll_merge_probe(&a, &b, precision)
                .map(|json| Value::text(json.to_string()))
                .or(Some(Value::Null))
        }
        _ => None,
    }
}

/// Crate-local shim that exposes `dispatch_builtin_function` to the
/// scalar evaluator without making the dispatcher itself part of the
/// runtime API. Once the evaluator owns the dispatch table this shim
/// disappears.
pub(super) fn scalar_dispatch_builtin(name: &str, args: &[Value]) -> Option<Value> {
    dispatch_builtin_function(name, args)
}

fn dispatch_vcs_lca_function(db: &RedDB, args: &[Value]) -> Option<Value> {
    if args.len() != 2 {
        return Some(Value::Null);
    }
    let a = text_arg(args.first()?)?;
    let b = text_arg(args.get(1)?)?;
    vcs_lca_from_store(db, a, b)
        .map(Value::text)
        .or(Some(Value::Null))
}

pub(super) fn dispatch_vcs_lca_function_public(db: &RedDB, args: &[Value]) -> Option<Value> {
    dispatch_vcs_lca_function(db, args)
}

fn text_arg(value: &Value) -> Option<&str> {
    match value {
        Value::Text(text) => Some(text.as_ref()),
        _ => None,
    }
}

fn vcs_lca_from_store(db: &RedDB, a: &str, b: &str) -> Option<String> {
    let commits = vcs_commit_index(db);
    let mut a_ancestors = HashSet::new();
    collect_vcs_ancestors(a, &commits, &mut a_ancestors);

    let mut visited = HashSet::new();
    let mut stack = vec![b.to_string()];
    let mut best: Option<(u64, String)> = None;
    while let Some(hash) = stack.pop() {
        if !visited.insert(hash.clone()) {
            continue;
        }
        if a_ancestors.contains(&hash) {
            let height = commits.get(&hash).map(|commit| commit.height).unwrap_or(0);
            match &best {
                Some((best_height, _)) if *best_height >= height => {}
                _ => best = Some((height, hash.clone())),
            }
            continue;
        }
        if let Some(commit) = commits.get(&hash) {
            for parent in &commit.parents {
                if !visited.contains(parent) {
                    stack.push(parent.clone());
                }
            }
        }
    }
    best.map(|(_, hash)| hash)
}

#[derive(Clone)]
struct VcsCommitNode {
    parents: Vec<String>,
    height: u64,
}

fn vcs_commit_index(db: &RedDB) -> HashMap<String, VcsCommitNode> {
    let Some(manager) = db
        .store()
        .get_collection(crate::application::vcs_collections::COMMITS)
    else {
        return HashMap::new();
    };
    let mut commits = HashMap::new();
    let read = manager.try_for_each_entity(usize::MAX, |entity| {
        let Some(row) = entity.data.as_row() else {
            return true;
        };
        if let Some(hash) = row_text_field(row, "id") {
            commits.insert(
                hash,
                VcsCommitNode {
                    parents: row_string_list_field(row, "parents"),
                    height: row_u64_field(row, "height").unwrap_or(0),
                },
            );
        }
        true
    });
    if let Err(error) = read {
        // Without every commit, a wrong ancestor would look like the right one.
        tracing::warn!(%error, "the commits cannot be read");
        return HashMap::new();
    }
    commits
}

fn collect_vcs_ancestors(
    hash: &str,
    commits: &HashMap<String, VcsCommitNode>,
    out: &mut HashSet<String>,
) {
    if !out.insert(hash.to_string()) {
        return;
    }
    if let Some(commit) = commits.get(hash) {
        for parent in &commit.parents {
            collect_vcs_ancestors(parent, commits, out);
        }
    }
}

fn row_text_field(row: &crate::storage::unified::entity::RowData, field: &str) -> Option<String> {
    match row.get_field(field)? {
        Value::Text(value) => Some(value.to_string()),
        _ => None,
    }
}

fn row_u64_field(row: &crate::storage::unified::entity::RowData, field: &str) -> Option<u64> {
    match row.get_field(field)? {
        Value::UnsignedInteger(value) => Some(*value),
        Value::Integer(value) if *value >= 0 => Some(*value as u64),
        _ => None,
    }
}

fn row_string_list_field(
    row: &crate::storage::unified::entity::RowData,
    field: &str,
) -> Vec<String> {
    match row.get_field(field) {
        Some(Value::Array(items)) => items
            .iter()
            .filter_map(|value| match value {
                Value::Text(text) => Some(text.to_string()),
                _ => None,
            })
            .collect(),
        _ => Vec::new(),
    }
}

fn dispatch_builtin_function(name: &str, args: &[Value]) -> Option<Value> {
    reddb_engine::query::runtime::value_functions::evaluate_value_function_with_host(
        &NativeValueFunctionHost,
        name,
        args,
    )
}

struct NativeValueFunctionHost;
impl reddb_engine::query::runtime::value_functions::ValueFunctionHost for NativeValueFunctionHost {
    fn current_unix_ms(&self) -> i64 {
        super::sql_transaction_timestamp_ms()
    }
    fn fallback_function(&self, name: &str, args: &[Value]) -> Option<Value> {
        match name {
            "PG_ADVISORY_LOCK" => {
                let key = value_as_i64(args.first()?)?;
                // Without the lock, the statement fails at its next check.
                crate::auth::locks::global().acquire(
                    key,
                    crate::runtime::impl_core::current_connection_id(),
                    || crate::runtime::query_budget::charge(0).is_ok(),
                );
                Some(Value::Null)
            }
            "PG_TRY_ADVISORY_LOCK" => {
                let key = value_as_i64(args.first()?)?;
                Some(Value::Boolean(crate::auth::locks::global().try_acquire(
                    key,
                    crate::runtime::impl_core::current_connection_id(),
                )))
            }
            "PG_ADVISORY_UNLOCK" => {
                let key = value_as_i64(args.first()?)?;
                Some(Value::Boolean(crate::auth::locks::global().release(
                    key,
                    crate::runtime::impl_core::current_connection_id(),
                )))
            }
            "PG_ADVISORY_UNLOCK_ALL" => {
                let dropped = crate::auth::locks::global()
                    .release_all(crate::runtime::impl_core::current_connection_id());
                Some(Value::Integer(dropped as i64))
            }
            // Phase 2.5.3 multi-tenancy: reads the thread-local session
            // tenant installed by `SET TENANT 'id'` or transport
            // middleware. Returns NULL when no tenant is bound so RLS
            // policies like `USING (tenant_id = CURRENT_TENANT())` deny
            // every row for unauthenticated / unscoped sessions.
            "CURRENT_TENANT" => Some(
                crate::runtime::impl_core::current_tenant()
                    .map(Value::text)
                    .unwrap_or(Value::Null),
            ),
            // Session identity scalars — `WITHIN ... USER '<u>' AS ROLE '<r>'`
            // overrides win over the transport-installed thread-local.
            // Anonymous callers with no override get NULL.
            "CURRENT_USER" | "SESSION_USER" | "USER" => Some(
                crate::runtime::impl_core::current_user_projected()
                    .map(Value::text)
                    .unwrap_or(Value::Null),
            ),
            "CURRENT_ROLE" => Some(
                crate::runtime::impl_core::current_role_projected()
                    .map(Value::text)
                    .unwrap_or(Value::Null),
            ),
            // ── H3 hexagonal index scalars (PRD #1574 slice 1, #1575) ──
            // Pure wrappers over `crate::geo::h3`; the engine stays
            // h3o-agnostic. Cell ids are u64 → Value::UnsignedInteger.
            "H3_INDEX" => {
                let lat = value_as_f64(args.first()?)?;
                let lon = value_as_f64(args.get(1)?)?;
                let res = value_as_i64(args.get(2)?)?.clamp(0, 15) as u8;
                Some(Value::UnsignedInteger(crate::geo::h3::lat_lng_to_cell(
                    lat, lon, res,
                )))
            }
            "H3_CELL" => {
                let Some((lat, lon)) = geo_point(args.first()?) else {
                    return Some(Value::Null);
                };
                let res_value = value_as_i64(args.get(1)?)?;
                let Some(res) = crate::geo::h3::valid_resolution(res_value) else {
                    return Some(Value::Null);
                };
                let cell = crate::geo::h3::lat_lng_to_cell(lat, lon, res);
                if cell == 0 {
                    Some(Value::Null)
                } else {
                    Some(Value::UnsignedInteger(cell))
                }
            }
            "H3_PARENT" => {
                let cell = value_as_u64(args.first()?)?;
                let res_value = value_as_i64(args.get(1)?)?;
                let Some(res) = crate::geo::h3::valid_resolution(res_value) else {
                    return Some(Value::Null);
                };
                let parent = crate::geo::h3::cell_to_parent(cell, res);
                if parent == 0 {
                    Some(Value::Null)
                } else {
                    Some(Value::UnsignedInteger(parent))
                }
            }
            "H3_TO_LATLNG" => {
                let cell = value_as_u64(args.first()?)?;
                let (lat, lon) = crate::geo::h3::cell_to_lat_lng(cell);
                Some(Value::Array(vec![Value::Float(lat), Value::Float(lon)]))
            }
            "H3_RING" => {
                let cell = value_as_u64(args.first()?)?;
                let k = value_as_i64(args.get(1)?)?.max(0) as u32;
                Some(Value::Array(
                    crate::geo::h3::grid_disk(cell, k)
                        .into_iter()
                        .map(Value::UnsignedInteger)
                        .collect(),
                ))
            }
            "VERIFY_PASSWORD" => {
                let stored = args.first()?;
                let candidate = args.get(1)?;
                let hash: &str = match stored {
                    Value::Password(hash) => hash.as_str(),
                    Value::Text(hash) => hash.as_ref(),
                    Value::Null => return Some(Value::Boolean(false)),
                    _ => return None,
                };
                let plain: &str = match candidate {
                    Value::Text(plain) => plain.as_ref(),
                    Value::Null => return Some(Value::Boolean(false)),
                    _ => return None,
                };
                Some(Value::Boolean(crate::auth::store::verify_password(
                    plain, hash,
                )))
            }
            _ => None,
        }
    }
}

use reddb_engine::query::runtime::{
    value_functions::{geo_point, value_as_f64},
    values::{value_as_i64, value_as_u64},
};

#[cfg(test)]
mod tests {
    use super::dispatch_builtin_function;
    use reddb_types::Value;

    #[test]
    fn shared_value_functions_bound_json_growth_and_signed_abs() {
        assert_eq!(
            dispatch_builtin_function("ABS", &[Value::Integer(i64::MIN)]),
            None
        );
        for path in ["$[4294967296]", "$[18446744073709551615]"] {
            let json = Value::Json(b"[]".to_vec());
            assert_eq!(
                dispatch_builtin_function("JSON_EXTRACT", &[json.clone(), Value::text(path)]),
                Some(Value::Null)
            );
            assert_eq!(
                dispatch_builtin_function(
                    "JSON_SET",
                    &[json, Value::text(path), Value::Integer(1)]
                ),
                Some(Value::Null)
            );
        }
    }

    #[test]
    fn shared_runtime_expression_host_preserves_defaults_and_depth() {
        use reddb_rql::ast::{BinOp, Expr, FieldRef, Span};
        let mut record = crate::storage::query::unified::UnifiedRecord::new();
        record.set("quantity", Value::Integer(3));
        let quantity = Expr::Column {
            field: FieldRef::TableColumn {
                table: "o".into(),
                column: "quantity".into(),
            },
            span: Span::synthetic(),
        };
        let call = |name: &str, args| Expr::FunctionCall {
            name: name.into(),
            args,
            span: Span::synthetic(),
        };
        let missing = || Expr::lit(Value::text("__browser_expression_fixture_missing__"));
        let expression = call("config", vec![missing(), quantity.clone()]);
        assert_eq!(
            super::evaluate_runtime_expr(&expression, &record, Some("orders"), Some("o")),
            Some(Value::text("o.quantity")),
            "a bare special default remains path text"
        );
        let expression = call(
            "kv",
            vec![
                missing(),
                missing(),
                Expr::BinaryOp {
                    op: BinOp::Add,
                    lhs: Box::new(quantity),
                    rhs: Box::new(Expr::lit(Value::Integer(2))),
                    span: Span::synthetic(),
                },
            ],
        );
        assert_eq!(
            super::evaluate_runtime_expr(&expression, &record, Some("orders"), Some("o")),
            Some(Value::Integer(5))
        );
        let mut expression = Expr::lit(Value::Integer(7));
        for _ in 0..=reddb_rql::limits::JSON_LITERAL_MAX_DEPTH {
            expression = call("CONFIG", vec![missing(), expression]);
        }
        assert_eq!(
            super::evaluate_runtime_expr(&expression, &record, Some("orders"), Some("o")),
            Some(Value::Null),
            "special defaults must not reset the visited depth"
        );
    }

    #[test]
    fn test_shared_time_bucket_conversion_and_overflow() {
        for (args, expected) in [
            (
                vec![Value::text("5ms"), Value::TimestampMs(17)],
                Some(Value::UnsignedInteger(15_000_000)),
            ),
            (
                vec![Value::Integer(5), Value::Integer(17)],
                Some(Value::UnsignedInteger(15)),
            ),
            (
                vec![Value::text("raw"), Value::Integer(17)],
                Some(Value::UnsignedInteger(17)),
            ),
            (vec![Value::text("5ms"), Value::TimestampMs(i64::MAX)], None),
            (
                vec![Value::text("18446744073709551615s"), Value::Integer(17)],
                None,
            ),
        ] {
            assert_eq!(dispatch_builtin_function("TIME_BUCKET", &args), expected);
        }
    }

    #[test]
    fn test_shared_text_bounds_and_regex() {
        assert_eq!(
            dispatch_builtin_function(
                "SUBSTRING",
                &[
                    Value::text("aé🦀z"),
                    Value::Integer(2),
                    Value::Integer(4_294_967_296),
                ]
            ),
            Some(Value::text("é🦀z"))
        );
        assert_eq!(
            dispatch_builtin_function(
                "SUBSTRING",
                &[Value::text("aé🦀z"), Value::Integer(i64::MAX),]
            ),
            Some(Value::text(""))
        );
        assert_eq!(
            dispatch_builtin_function("RIGHT", &[Value::text("aé🦀z"), Value::Integer(i64::MIN),]),
            Some(Value::text(""))
        );
        assert_eq!(
            dispatch_builtin_function(
                "SUBSTRING",
                &[Value::text("é42z"), Value::text("é([0-9]+)z"),]
            ),
            Some(Value::text("42"))
        );
        assert_eq!(
            dispatch_builtin_function("SUBSTRING", &[Value::text("b"), Value::text("(a)?b"),]),
            Some(Value::Null)
        );
    }

    #[test]
    fn test_money_constructor_two_args() {
        let value = dispatch_builtin_function(
            "MONEY",
            &[
                Value::AssetCode("BTC".to_string()),
                Value::text("0.125".to_string()),
            ],
        )
        .unwrap();
        assert_eq!(value, Value::money("BTC", 125, 3));
    }

    #[test]
    fn test_money_extractors() {
        let money = Value::money("USDT", 12345, 2);
        assert_eq!(
            dispatch_builtin_function("MONEY_ASSET", std::slice::from_ref(&money)).unwrap(),
            Value::AssetCode("USDT".to_string())
        );
        assert_eq!(
            dispatch_builtin_function("MONEY_MINOR", std::slice::from_ref(&money)).unwrap(),
            Value::BigInt(12345)
        );
        assert_eq!(
            dispatch_builtin_function("MONEY_SCALE", std::slice::from_ref(&money)).unwrap(),
            Value::Integer(2)
        );
    }

    // ─────────────────────────────────────────────────────────────
    // JSON functions (Phase 1.4 PG parity)
    // ─────────────────────────────────────────────────────────────

    fn json_text(s: &str) -> Value {
        Value::text(s.to_string())
    }

    #[test]
    fn json_extract_scalar_and_nested() {
        let doc = json_text(r#"{"a":1,"b":{"c":"hello","d":[10,20,30]}}"#);
        // Top-level scalar.
        assert_eq!(
            dispatch_builtin_function("JSON_EXTRACT", &[doc.clone(), json_text("$.a")]).unwrap(),
            Value::text("1".to_string())
        );
        // Nested string (quoted for JSON_EXTRACT).
        assert_eq!(
            dispatch_builtin_function("JSON_EXTRACT", &[doc.clone(), json_text("$.b.c")]).unwrap(),
            Value::text("\"hello\"".to_string())
        );
        // Unquoted via JSON_EXTRACT_TEXT.
        assert_eq!(
            dispatch_builtin_function("JSON_EXTRACT_TEXT", &[doc.clone(), json_text("$.b.c")])
                .unwrap(),
            Value::text("hello".to_string())
        );
        // Array index.
        assert_eq!(
            dispatch_builtin_function("JSON_EXTRACT_TEXT", &[doc.clone(), json_text("$.b.d[1]")])
                .unwrap(),
            Value::text("20".to_string())
        );
        // Missing path → Null.
        assert_eq!(
            dispatch_builtin_function("JSON_EXTRACT", &[doc, json_text("$.missing")]).unwrap(),
            Value::Null
        );
    }

    #[test]
    fn json_array_length_and_typeof() {
        let arr = json_text(r#"[1,2,3,4]"#);
        assert_eq!(
            dispatch_builtin_function("JSON_ARRAY_LENGTH", &[arr.clone()]).unwrap(),
            Value::Integer(4)
        );
        assert_eq!(
            dispatch_builtin_function("JSON_TYPEOF", &[arr]).unwrap(),
            Value::text("array".to_string())
        );
        assert_eq!(
            dispatch_builtin_function("JSON_TYPEOF", &[json_text(r#"{"k":1}"#)]).unwrap(),
            Value::text("object".to_string())
        );
        assert_eq!(
            dispatch_builtin_function("JSON_TYPEOF", &[json_text("null")]).unwrap(),
            Value::text("null".to_string())
        );
    }

    #[test]
    fn json_valid_accepts_and_rejects() {
        assert_eq!(
            dispatch_builtin_function("JSON_VALID", &[json_text(r#"{"a":1}"#)]).unwrap(),
            Value::Boolean(true)
        );
        assert_eq!(
            dispatch_builtin_function("JSON_VALID", &[json_text("not json")]).unwrap(),
            Value::Boolean(false)
        );
    }

    #[test]
    fn json_array_and_object_builders() {
        // JSON_ARRAY(1, "x", true) → [1,"x",true]
        let arr = dispatch_builtin_function(
            "JSON_ARRAY",
            &[
                Value::Integer(1),
                Value::text("x".to_string()),
                Value::Boolean(true),
            ],
        )
        .unwrap();
        if let Value::Json(bytes) = arr {
            let text = String::from_utf8(bytes).unwrap();
            assert_eq!(text, r#"[1,"x",true]"#);
        } else {
            panic!("expected Json value");
        }

        // JSON_OBJECT("k1", 1, "k2", "v") → {"k1":1,"k2":"v"}
        let obj = dispatch_builtin_function(
            "JSON_OBJECT",
            &[
                Value::text("k1".to_string()),
                Value::Integer(1),
                Value::text("k2".to_string()),
                Value::text("v".to_string()),
            ],
        )
        .unwrap();
        if let Value::Json(bytes) = obj {
            let text = String::from_utf8(bytes).unwrap();
            // Map keeps insertion order via BTreeMap (sorted alphabetically).
            assert_eq!(text, r#"{"k1":1,"k2":"v"}"#);
        } else {
            panic!("expected Json value");
        }
    }

    #[test]
    fn json_set_updates_existing_and_creates_new() {
        let doc = json_text(r#"{"a":1,"b":{"c":"x"}}"#);

        // Update existing nested field.
        let out = dispatch_builtin_function(
            "JSON_SET",
            &[
                doc.clone(),
                json_text("$.b.c"),
                Value::text("new".to_string()),
            ],
        )
        .unwrap();
        if let Value::Json(bytes) = out {
            let text = String::from_utf8(bytes).unwrap();
            // JSON_EXTRACT_TEXT on result must return "new".
            let extracted = dispatch_builtin_function(
                "JSON_EXTRACT_TEXT",
                &[Value::text(text), json_text("$.b.c")],
            )
            .unwrap();
            assert_eq!(extracted, Value::text("new".to_string()));
        } else {
            panic!("expected Json");
        }

        // Create a new nested path.
        let out = dispatch_builtin_function(
            "JSON_SET",
            &[doc, json_text("$.new.deep"), Value::Integer(42)],
        )
        .unwrap();
        if let Value::Json(bytes) = out {
            let text = String::from_utf8(bytes).unwrap();
            let extracted = dispatch_builtin_function(
                "JSON_EXTRACT_TEXT",
                &[Value::text(text), json_text("$.new.deep")],
            )
            .unwrap();
            assert_eq!(extracted, Value::text("42".to_string()));
        } else {
            panic!("expected Json");
        }
    }

    fn single_scalar(rt: &crate::RedDBRuntime, sql: &str) -> Value {
        let res = rt.execute_query(sql).expect(sql).result;
        assert_eq!(res.records.len(), 1, "expected 1 row for `{sql}`");
        let col = &res.columns[0];
        res.records[0].get(col).cloned().unwrap_or(Value::Null)
    }

    #[test]
    fn ca_lookback_refuses_a_stale_statement_or_tenant_scope() {
        use crate::runtime::execution_context::SessionTenantGuard;
        use crate::runtime::statement_frame::{StatementExecutionFrame, StatementIdentity};

        let rt =
            crate::RedDBRuntime::with_options(crate::RedDBOptions::in_memory()).expect("runtime");
        for sql in [
            "CREATE TABLE readings (ts BIGINT, val FLOAT)",
            "INSERT INTO readings (ts, val) VALUES (1000000000, 1.0)",
        ] {
            rt.execute_query(sql).expect(sql);
        }
        assert_eq!(
            single_scalar(
                &rt,
                "SELECT CA_REGISTER('total', 'readings', '1m', 's', 'sum', 'val')"
            ),
            Value::Boolean(true)
        );
        let refresh = "SELECT CA_REFRESH('total', 60000000000, '1m')";
        let stale =
            StatementExecutionFrame::build(&rt, StatementIdentity::Text(refresh)).expect("frame");
        rt.execute_query("INSERT INTO readings (ts, val) VALUES (2000000000, 2.0)")
            .expect("committed sample");
        assert_eq!(single_scalar(&rt, refresh), Value::Integer(2));
        let state = single_scalar(&rt, "SELECT CA_STATE('total')");
        {
            let _guards = stale.install(&rt);
            let expr = reddb_rql::parser::parse(refresh).expect("refresh").query;
            let result = rt.execute_query_expr(expr).expect("nested refresh").result;
            assert_eq!(result.records.len(), 1);
            assert_eq!(
                result.records[0]
                    .get(&result.columns[0])
                    .cloned()
                    .unwrap_or(Value::Null),
                Value::Null
            );
        }
        {
            let _tenant = SessionTenantGuard::install(Some("tenant_a".into()));
            assert_eq!(single_scalar(&rt, refresh), Value::Null);
        }
        assert_eq!(single_scalar(&rt, "SELECT CA_STATE('total')"), state);
        assert_eq!(
            single_scalar(&rt, "SELECT CA_QUERY('total', 0, 's')"),
            Value::Float(3.0)
        );
    }

    #[test]
    fn b77_sql_ca_concurrent_refresh_and_query_parity() {
        use std::sync::{Arc, Barrier};

        let rt = Arc::new(
            crate::RedDBRuntime::with_options(crate::RedDBOptions::in_memory()).expect("runtime"),
        );
        rt.execute_query("SET CONFIG runtime.result_cache.enabled = false")
            .expect("disable result cache");
        rt.execute_query(
            "CREATE TABLE ca_metrics (id INTEGER PRIMARY KEY, ts BIGINT NOT NULL, val DOUBLE PRECISION NOT NULL)",
        )
        .expect("create metrics");
        rt.execute_query("INSERT INTO ca_metrics (id, ts, val) VALUES (1, 5000000000, 10.0)")
            .expect("insert point");
        assert_eq!(
            single_scalar(
                &rt,
                "SELECT CA_REGISTER('ca_sum', 'ca_metrics', '1m', 'v', 'sum', 'val', '0s', '1h')"
            ),
            Value::Boolean(true)
        );

        let barrier = Arc::new(Barrier::new(4));
        let absorbed_total: i64 = std::thread::scope(|s| {
            let handles: Vec<_> = (0..4)
                .map(|_| {
                    let b = Arc::clone(&barrier);
                    let r = Arc::clone(&rt);
                    s.spawn(move || {
                        b.wait();
                        match single_scalar(&r, "SELECT CA_REFRESH('ca_sum', 120000000000)") {
                            Value::Integer(n) => n,
                            other => panic!("expected Integer absorbed, got {other:?}"),
                        }
                    })
                })
                .collect();
            handles.into_iter().map(|h| h.join().unwrap()).sum()
        });

        assert_eq!(
            absorbed_total, 1,
            "concurrent SQL CA_REFRESH must absorb the point exactly once"
        );
        assert_eq!(
            single_scalar(&rt, "SELECT CA_QUERY('ca_sum', 0, 'v')"),
            Value::Float(10.0)
        );
        assert_eq!(
            single_scalar(&rt, "SELECT CA_STATE('ca_sum')"),
            Value::text("{\"last_refreshed_bucket_ns\":120000000000,\"bucket_count\":1}")
        );

        // Late data into closed bucket 0: explicit 3-arg window recompute replaces
        // bucket 0 cleanly -> 17.0 (never 27.0).
        rt.execute_query("INSERT INTO ca_metrics (id, ts, val) VALUES (2, 15000000000, 7.0)")
            .expect("insert late point");
        assert_eq!(
            single_scalar(&rt, "SELECT CA_REFRESH('ca_sum', 0, 60000000000)"),
            Value::Integer(2)
        );
        assert_eq!(
            single_scalar(&rt, "SELECT CA_QUERY('ca_sum', 0, 'v')"),
            Value::Float(17.0)
        );

        // Drop removes state cleanly and subsequent refresh never resurrects it.
        assert_eq!(
            single_scalar(&rt, "SELECT CA_DROP('ca_sum')"),
            Value::Boolean(true)
        );
        assert_eq!(single_scalar(&rt, "SELECT CA_STATE('ca_sum')"), Value::Null);
        assert_eq!(
            single_scalar(&rt, "SELECT CA_QUERY('ca_sum', 0, 'v')"),
            Value::Null
        );
        assert_eq!(
            single_scalar(&rt, "SELECT CA_REFRESH('ca_sum', 180000000000)"),
            Value::Integer(0)
        );
        assert_eq!(single_scalar(&rt, "SELECT CA_STATE('ca_sum')"), Value::Null);
    }

    #[test]
    fn b77_unix_2026_timestamp_cold_start_does_not_waste_57_empty_refreshes() {
        const MINUTE_NS: u64 = 60_000_000_000;
        // 2026-12-19T23:59:00Z and 2026-12-20T00:00:00Z in Unix nanoseconds.
        const TS_2026_12_19_2359: u64 = 1_797_724_740_000_000_000;
        const TS_2026_12_20_0000: u64 = 1_797_724_800_000_000_000;
        const TS_2026_12_20_0001: u64 = TS_2026_12_20_0000 + MINUTE_NS;

        // 1. Deterministic event-clock test via `refresh_with_bootstrap`.
        let engine =
            crate::storage::timeseries::continuous_aggregate::ContinuousAggregateEngine::new();
        engine.register(
            crate::storage::timeseries::continuous_aggregate::ContinuousAggregateSpec::from_durations(
                "evt_ca",
                "evt_src",
                "1m",
                vec![
                    crate::storage::timeseries::continuous_aggregate::ContinuousAggregateColumn {
                        alias: "v".into(),
                        source_column: "val".into(),
                        agg: crate::storage::timeseries::AggregationType::Sum,
                    },
                ],
                "0s",
                "365d",
            )
            .unwrap(),
        );
        let source: crate::storage::timeseries::continuous_aggregate::ContinuousAggregateSource =
            std::sync::Arc::new(move |_, start, end| {
                if start <= TS_2026_12_19_2359 + 5_000_000_000
                    && TS_2026_12_19_2359 + 5_000_000_000 < end
                {
                    vec![
                        crate::storage::timeseries::continuous_aggregate::RefreshPoint {
                            ts_ns: TS_2026_12_19_2359 + 5_000_000_000,
                            values: [("v".into(), 10.0)].into(),
                        },
                    ]
                } else {
                    Vec::new()
                }
            });
        // Must absorb on the VERY FIRST refresh (not refresh #58!).
        let absorbed = engine.refresh_with_bootstrap(
            "evt_ca",
            TS_2026_12_20_0000,
            |_| Some(TS_2026_12_19_2359 + 5_000_000_000),
            &source,
        );
        assert_eq!(absorbed, 1, "cold start must absorb on refresh #1");
        assert_eq!(
            engine.query_bucket("evt_ca", TS_2026_12_19_2359, "v"),
            Some(10.0)
        );
        assert_eq!(engine.summary("evt_ca"), Some((TS_2026_12_20_0000, 1)));

        // 2. Real SQL `CA_REGISTER` / `CA_REFRESH` with persistent checkpoint +
        //    reopen parity AND cancellation non-mutation!
        let dir = tempfile::tempdir().expect("tempdir");
        let options = crate::RedDBOptions::persistent(dir.path().join("b77_unix2026.rdb"))
            .with_memory_budget(128 * 1024 * 1024)
            .with_storage_profile(
                crate::storage::profile::StorageDeployPreset::PrimaryReplicaDev.selection(),
            )
            .expect("profile");
        let seed = crate::RedDBRuntime::with_options(options.clone()).expect("seed");
        seed.execute_query(
            "CREATE TABLE ts_2026 (id INTEGER PRIMARY KEY, ts BIGINT NOT NULL, val DOUBLE PRECISION NOT NULL)",
        )
        .expect("create ts_2026");
        seed.execute_query(&format!(
            "INSERT INTO ts_2026 (id, ts, val) VALUES (1, {}, 10.0), (2, {}, 25.0)",
            TS_2026_12_19_2359 + 5_000_000_000,
            TS_2026_12_20_0000 + 5_000_000_000
        ))
        .expect("insert 2026 rows");
        seed.checkpoint().expect("checkpoint");
        drop(seed);

        // Reopen with cold disk residency (`has_backing == true`) and verify
        // SQL `CA_REFRESH` reads cold paged-out rows on refresh #1!
        let reopened = crate::storage::RedDB::with_disk_residency_for_qualification(|| {
            crate::RedDBRuntime::with_options(options.clone())
        })
        .expect("reopen");
        assert_eq!(
            single_scalar(
                &reopened,
                "SELECT CA_REGISTER('ca_2026', 'ts_2026', '1m', 'v', 'sum', 'val', '0s', '365d')"
            ),
            Value::Boolean(true)
        );

        // Cancelled refresh must NOT advance watermark or mutate state.
        let cancelled = reopened
            .db()
            .continuous_aggregates()
            .try_refresh_with_spec_bootstrap(
            "ca_2026",
            TS_2026_12_20_0000,
            Some(
                |_: &crate::storage::timeseries::continuous_aggregate::ContinuousAggregateSpec| {
                    Err("cancelled")
                },
            ),
            |_, _, _| Ok(Vec::new()),
        );
        assert_eq!(cancelled, Err("cancelled"));
        assert_eq!(
            single_scalar(&reopened, "SELECT CA_STATE('ca_2026')"),
            Value::text("{\"last_refreshed_bucket_ns\":0,\"bucket_count\":0}")
        );

        // Refresh #1 at 2026-12-20T00:00Z absorbs row 1 immediately (NOT 57 empty refreshes!).
        assert_eq!(
            single_scalar(
                &reopened,
                &format!("SELECT CA_REFRESH('ca_2026', {TS_2026_12_20_0000})")
            ),
            Value::Integer(1)
        );
        assert_eq!(
            single_scalar(
                &reopened,
                &format!("SELECT CA_QUERY('ca_2026', {TS_2026_12_19_2359}, 'v')")
            ),
            Value::Float(10.0)
        );
        // Refresh #2 at 2026-12-20T00:01Z advances only the next minute bucket and absorbs row 2.
        assert_eq!(
            single_scalar(
                &reopened,
                &format!("SELECT CA_REFRESH('ca_2026', {TS_2026_12_20_0001})")
            ),
            Value::Integer(1)
        );
        assert_eq!(
            single_scalar(
                &reopened,
                &format!("SELECT CA_QUERY('ca_2026', {TS_2026_12_20_0000}, 'v')")
            ),
            Value::Float(25.0)
        );
    }

    #[test]
    fn b77b_native_timeseries_ca_refresh_bootstrap_window_and_reopen_parity() {
        const MINUTE_NS: u64 = 60_000_000_000;
        const B0: u64 = 1_797_724_740_000_000_000; // aligned 1m bucket
        const B1: u64 = B0 + MINUTE_NS;
        const B2: u64 = B1 + MINUTE_NS;

        let dir = tempfile::tempdir().expect("tempdir");
        let options = crate::RedDBOptions::persistent(dir.path().join("b77b_native_ts.rdb"))
            .with_bounded_disk_residency(true);
        let rt = crate::RedDBRuntime::with_options(options.clone()).expect("open paged runtime");
        rt.execute_query("CREATE TIMESERIES ticks")
            .expect("create native timeseries");

        // Bucket B0: 4 points (`value`: 10, 20, 30, 40 -> count=4, sum=100, avg=25, min=10, max=40;
        //                       `units`: 2, 4, 6, 8   -> count=4, sum=20,  avg=5,  min=2,  max=8).
        // Bucket B1: 2 points (`value`: 50, 70 -> sum=120; `units`: 10, 14 -> sum=24).
        for (idx, (ts, val, units)) in [
            (B0 + 1_000_000_000, 10.0, 2i64),
            (B0 + 10_000_000_000, 20.0, 4),
            (B0 + 25_000_000_000, 30.0, 6),
            (B0 + 45_000_000_000, 40.0, 8),
            (B1 + 5_000_000_000, 50.0, 10),
            (B1 + 35_000_000_000, 70.0, 14),
        ]
        .into_iter()
        .enumerate()
        {
            rt.execute_query(&format!(
                "INSERT INTO ticks (metric, value, timestamp, units) VALUES ('cpu_{idx}', {val}, {ts}, {units})"
            ))
            .expect("insert native ts point");
        }

        // Register CAs for COUNT/SUM/AVG/MIN/MAX across both `value` and extra numeric field `units`.
        for (name, alias, agg, field) in [
            ("ca_val_cnt", "c", "count", "value"),
            ("ca_val_sum", "s", "sum", "value"),
            ("ca_val_avg", "a", "avg", "value"),
            ("ca_val_min", "lo", "min", "value"),
            ("ca_val_max", "hi", "max", "value"),
            ("ca_units_sum", "us", "sum", "units"),
            ("ca_units_avg", "ua", "avg", "units"),
            ("ca_units_min", "ulo", "min", "units"),
            ("ca_units_max", "uhi", "max", "units"),
            ("ca_units_cnt", "uc", "count", "units"),
        ] {
            assert_eq!(
                single_scalar(
                    &rt,
                    &format!(
                        "SELECT CA_REGISTER('{name}', 'ticks', '1m', '{alias}', '{agg}', '{field}', '0s', '365d')"
                    )
                ),
                Value::Boolean(true),
                "register {name}"
            );
        }

        // 1. Bootstrap 2-arg CA_REFRESH through B2 absorbs all 6 native TimeSeries points!
        for name in [
            "ca_val_cnt",
            "ca_val_sum",
            "ca_val_avg",
            "ca_val_min",
            "ca_val_max",
            "ca_units_sum",
            "ca_units_avg",
            "ca_units_min",
            "ca_units_max",
            "ca_units_cnt",
        ] {
            assert_eq!(
                single_scalar(&rt, &format!("SELECT CA_REFRESH('{name}', {B2})")),
                Value::Integer(6),
                "bootstrap 2-arg CA_REFRESH for {name} must absorb all 6 native TS points"
            );
        }

        let assert_b0_and_b1 = |runtime: &crate::RedDBRuntime, label: &str| {
            for (name, alias, expected_b0, expected_b1) in [
                ("ca_val_cnt", "c", 4.0, 2.0),
                ("ca_val_sum", "s", 100.0, 120.0),
                ("ca_val_avg", "a", 25.0, 60.0),
                ("ca_val_min", "lo", 10.0, 50.0),
                ("ca_val_max", "hi", 40.0, 70.0),
                ("ca_units_cnt", "uc", 4.0, 2.0),
                ("ca_units_sum", "us", 20.0, 24.0),
                ("ca_units_avg", "ua", 5.0, 12.0),
                ("ca_units_min", "ulo", 2.0, 10.0),
                ("ca_units_max", "uhi", 8.0, 14.0),
            ] {
                assert_eq!(
                    single_scalar(
                        runtime,
                        &format!("SELECT CA_QUERY('{name}', {B0}, '{alias}')")
                    ),
                    Value::Float(expected_b0),
                    "{label}: B0 mismatch for {name}"
                );
                assert_eq!(
                    single_scalar(
                        runtime,
                        &format!("SELECT CA_QUERY('{name}', {B1}, '{alias}')")
                    ),
                    Value::Float(expected_b1),
                    "{label}: B1 mismatch for {name}"
                );
            }
        };
        assert_b0_and_b1(&rt, "live bootstrap");

        // 2. Late point in B0 + explicit 3-arg window CA_REFRESH replaces B0 cleanly without double-counting.
        rt.execute_query(&format!(
            "INSERT INTO ticks (metric, value, timestamp, units) VALUES ('cpu_late', 50.0, {}, 10)",
            B0 + 50_000_000_000
        ))
        .expect("insert late point");
        assert_eq!(
            single_scalar(&rt, &format!("SELECT CA_REFRESH('ca_val_sum', {B0}, {B1})")),
            Value::Integer(5),
            "explicit 3-arg window CA_REFRESH must absorb 5 points in B0"
        );
        assert_eq!(
            single_scalar(&rt, &format!("SELECT CA_QUERY('ca_val_sum', {B0}, 's')")),
            Value::Float(150.0)
        );
        assert_eq!(
            single_scalar(
                &rt,
                &format!("SELECT CA_REFRESH('ca_units_sum', {B0}, {B1})")
            ),
            Value::Integer(5)
        );
        assert_eq!(
            single_scalar(&rt, &format!("SELECT CA_QUERY('ca_units_sum', {B0}, 'us')")),
            Value::Float(30.0)
        );

        // 3. Checkpoint + cold reopen retains all native TimeSeries points and CA_REFRESH parity.
        rt.checkpoint().expect("checkpoint");
        drop(rt);

        let reopened = crate::RedDBRuntime::with_options(options).expect("cold reopen");
        assert_eq!(
            single_scalar(
                &reopened,
                "SELECT CA_REGISTER('ca_reopen_sum', 'ticks', '1m', 's', 'sum', 'value', '0s', '365d')"
            ),
            Value::Boolean(true)
        );
        assert_eq!(
            single_scalar(
                &reopened,
                "SELECT CA_REGISTER('ca_reopen_units', 'ticks', '1m', 'us', 'sum', 'units', '0s', '365d')"
            ),
            Value::Boolean(true)
        );
        assert_eq!(
            single_scalar(
                &reopened,
                &format!("SELECT CA_REFRESH('ca_reopen_sum', {B2})")
            ),
            Value::Integer(7)
        );
        assert_eq!(
            single_scalar(
                &reopened,
                &format!("SELECT CA_REFRESH('ca_reopen_units', {B2})")
            ),
            Value::Integer(7)
        );
        assert_eq!(
            single_scalar(
                &reopened,
                &format!("SELECT CA_QUERY('ca_reopen_sum', {B0}, 's')")
            ),
            Value::Float(150.0)
        );
        assert_eq!(
            single_scalar(
                &reopened,
                &format!("SELECT CA_QUERY('ca_reopen_sum', {B1}, 's')")
            ),
            Value::Float(120.0)
        );
        assert_eq!(
            single_scalar(
                &reopened,
                &format!("SELECT CA_QUERY('ca_reopen_units', {B0}, 'us')")
            ),
            Value::Float(30.0)
        );
        assert_eq!(
            single_scalar(
                &reopened,
                &format!("SELECT CA_QUERY('ca_reopen_units', {B1}, 'us')")
            ),
            Value::Float(24.0)
        );
    }

    #[test]
    fn b77b_table_with_timestamp_column_and_ts_precedence_ca_refresh() {
        const MINUTE_NS: u64 = 60_000_000_000;
        const B0: u64 = 1_797_724_740_000_000_000;
        const B1: u64 = B0 + MINUTE_NS;

        let rt = crate::RedDBRuntime::in_memory().expect("in-memory runtime");
        // Mutable CREATE TABLE using `timestamp` (no `ts` column).
        rt.execute_query(
            "CREATE TABLE sensor_events (id INTEGER PRIMARY KEY, timestamp BIGINT NOT NULL, reading DOUBLE PRECISION NOT NULL)",
        )
        .expect("create sensor_events");
        rt.execute_query(&format!(
            "INSERT INTO sensor_events (id, timestamp, reading) VALUES (1, {}, 12.5), (2, {}, 27.5)",
            B0 + 5_000_000_000,
            B0 + 20_000_000_000
        ))
        .expect("insert sensor_events");

        assert_eq!(
            single_scalar(
                &rt,
                "SELECT CA_REGISTER('ca_sensor_sum', 'sensor_events', '1m', 'total', 'sum', 'reading', '0s', '365d')"
            ),
            Value::Boolean(true)
        );
        assert_eq!(
            single_scalar(&rt, &format!("SELECT CA_REFRESH('ca_sensor_sum', {B1})")),
            Value::Integer(2),
            "table with `timestamp` column must absorb all rows"
        );
        assert_eq!(
            single_scalar(
                &rt,
                &format!("SELECT CA_QUERY('ca_sensor_sum', {B0}, 'total')")
            ),
            Value::Float(40.0)
        );
        assert_eq!(
            single_scalar(
                &rt,
                &format!("SELECT CA_REFRESH('ca_sensor_sum', {B0}, {B1})")
            ),
            Value::Integer(2)
        );
        assert_eq!(
            single_scalar(
                &rt,
                &format!("SELECT CA_QUERY('ca_sensor_sum', {B0}, 'total')")
            ),
            Value::Float(40.0)
        );
    }
}

#[cfg(test)]
mod kv_function_tests {
    use crate::runtime::execution_context::{
        clear_current_connection_id, set_current_connection_id,
    };
    use crate::{RedDBOptions, RedDBRuntime};
    use reddb_types::Value;
    use std::sync::Arc;

    fn select(rt: &RedDBRuntime, sql: &str) -> Value {
        let result = rt
            .execute_query(sql)
            .unwrap_or_else(|err| panic!("{sql}: {err}"));
        assert_eq!(result.result.records.len(), 1, "{sql}");
        result.result.records[0].get("v").expect("v").clone()
    }

    const NEW: &str = "SELECT KV('items', 'fresh') AS v";
    const OLD: &str = "SELECT KV('items', 'prior') AS v";
    const DEFAULT: &str = "SELECT KV('items', 'fresh', 'missing') AS v";

    #[test]
    fn kv_function_denied_collection_returns_null_after_an_authorized_read() {
        use crate::auth::enforcement_mode::PolicyEnforcementMode;
        use crate::auth::policies::Policy;
        use crate::auth::store::PrincipalRef;
        use crate::auth::{AuthConfig, AuthStore, Role, UserId};
        use crate::runtime::execution_context::{with_snapshot_bundle, SnapshotBundle};

        let rt = RedDBRuntime::in_memory().unwrap();
        rt.execute_query("CREATE KV items").unwrap();
        rt.execute_query("KV PUT items.fresh = 'visible'").unwrap();
        assert_eq!(select(&rt, NEW), Value::text("visible"));
        let auth = Arc::new(AuthStore::new(AuthConfig {
            enabled: true,
            require_auth: true,
            ..AuthConfig::default()
        }));
        auth.create_user("reader", "pw", Role::Write).unwrap();
        let policy = r#"{"id":"scoped","version":1,"statements":[
            {"effect":"allow","actions":["*"],"resources":["*"]},
            {"effect":"deny","actions":["*"],"resources":["collection:items"]}
        ]}"#;
        auth.put_policy(Policy::from_json_str(policy).unwrap())
            .unwrap();
        auth.attach_policy(PrincipalRef::User(UserId::platform("reader")), "scoped")
            .unwrap();
        auth.set_enforcement_mode(PolicyEnforcementMode::PolicyOnly);
        rt.set_auth_store(auth);
        let bundle = SnapshotBundle {
            anonymous: false,
            snapshot: None,
            auth: Some(("reader".to_owned(), Role::Write)),
            auth_principal: Some(UserId::platform("reader")),
            tenant: None,
            peer: Default::default(),
        };
        with_snapshot_bundle(&bundle, || assert_eq!(select(&rt, NEW), Value::Null));
    }

    #[test]
    fn kv_function_own_writes_are_private_and_rollback_restores_the_previous_value() {
        let rt = RedDBRuntime::in_memory().unwrap();
        rt.execute_query("CREATE KV items").unwrap();
        rt.execute_query("KV PUT items.prior = 'committed'")
            .unwrap();
        set_current_connection_id(901);
        rt.execute_query("BEGIN").unwrap();
        rt.execute_query("KV PUT items.fresh = 'new'").unwrap();
        rt.execute_query("KV PUT items.prior = 'updated'").unwrap();
        assert_eq!(select(&rt, NEW), Value::text("new"));
        assert_eq!(select(&rt, OLD), Value::text("updated"));
        assert_eq!(select(&rt, DEFAULT), Value::text("new"));

        // Join the reader before ending the transaction. No timing assumptions.
        std::thread::scope(|scope| {
            scope
                .spawn(|| {
                    set_current_connection_id(902);
                    assert_eq!(select(&rt, NEW), Value::Null);
                    assert_eq!(select(&rt, DEFAULT), Value::text("missing"));
                    assert_eq!(select(&rt, OLD), Value::text("committed"));
                    clear_current_connection_id();
                })
                .join()
                .unwrap();
        });
        rt.execute_query("ROLLBACK").unwrap();
        clear_current_connection_id();
        assert_eq!(select(&rt, NEW), Value::Null);
        assert_eq!(select(&rt, DEFAULT), Value::text("missing"));
        assert_eq!(select(&rt, OLD), Value::text("committed"));
    }

    #[test]
    fn kv_function_expired_rows_are_hidden_resident_reopened_and_under_an_overlay() {
        use crate::application::ports::RuntimeEntityPort;
        use crate::storage::engine::BTree;
        use crate::storage::unified::{Metadata, MetadataValue};
        use reddb_engine::storage::collection_read::PagedCollection;

        let dir = tempfile::tempdir().unwrap();
        let options = RedDBOptions::persistent(dir.path().join("keys.rdb"))
            .with_memory_budget(128 * 1024 * 1024);
        let open = || {
            let mut rt = RedDBRuntime::with_options(options.clone()).unwrap();
            rt.stop_background_tasks_for_test();
            rt
        };
        let check = |rt: &RedDBRuntime| {
            assert_eq!(select(rt, NEW), Value::Null);
            assert_eq!(select(rt, DEFAULT), Value::text("missing"));
            assert_eq!(select(rt, OLD), Value::text("live"));
        };
        {
            let rt = open();
            rt.execute_query("CREATE KV items").unwrap();
            rt.execute_query("KV PUT items.prior = 'live'").unwrap();
            rt.execute_query("KV PUT items.fresh = 'expired'").unwrap();
            // Warm both SQL shapes before setting a past deadline without a
            // query-level invalidation, just as time passing would do.
            assert_eq!(select(&rt, NEW), Value::text("expired"));
            assert_eq!(select(&rt, DEFAULT), Value::text("expired"));
            let (_, id) = rt.get_kv("items", "fresh").unwrap().unwrap();
            let mut metadata = Metadata::new();
            metadata.set("_expires_at", MetadataValue::Timestamp(1));
            rt.db().store().set_metadata("items", id, metadata).unwrap();
            check(&rt);
            rt.checkpoint().unwrap();
        }
        let rt = open();
        check(&rt);
        let store = rt.db().store();
        let manager = store.get_collection("items").unwrap();
        let root = store.collection_root_page("items").unwrap();
        let base = PagedCollection::new(Arc::new(BTree::with_root(
            Arc::clone(store.pager().unwrap()),
            root,
        )));
        manager.install_backing(
            Arc::new(base),
            root,
            store.format_version(),
            128 * 1024,
            manager.count() as u64,
        );
        rt.invalidate_result_cache();
        check(&rt);
        rt.execute_query("KV PUT items.fresh = 'replacement'")
            .unwrap();
        assert_eq!(
            rt.get_kv("items", "fresh").unwrap().unwrap().0,
            Value::text("replacement")
        );
        assert_eq!(select(&rt, DEFAULT), Value::text("replacement"));
        assert_eq!(select(&rt, OLD), Value::text("live"));
    }
}
