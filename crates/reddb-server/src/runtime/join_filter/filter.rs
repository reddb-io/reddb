//! Runtime filter evaluation and LIKE/metadata helpers.
use super::*;
use reddb_engine::query::runtime::text::RegexCache;

pub(in crate::runtime) type ExistsEvaluator<'a> =
    dyn Fn(&reddb_rql::ast::QueryExpr, &[Value]) -> crate::RedDBResult<bool> + 'a;

pub(in crate::runtime) fn evaluate_runtime_filter(
    record: &UnifiedRecord,
    filter: &Filter,
    table_name: Option<&str>,
    table_alias: Option<&str>,
) -> bool {
    evaluate_runtime_filter_with_db(None, record, filter, table_name, table_alias)
}

/// Row adapter for the typed scalar evaluator — bridges `UnifiedRecord`
/// to `crate::storage::query::evaluator::Row` so that `evaluator::evaluate`
/// can look up columns via the same `resolve_runtime_field` path used by
/// the rest of the runtime filter evaluation.
pub(in crate::runtime) struct RecordRow<'a> {
    pub(in crate::runtime) db: Option<&'a RedDB>,
    pub(in crate::runtime) record: &'a UnifiedRecord,
    pub(in crate::runtime) table_name: Option<&'a str>,
    pub(in crate::runtime) table_alias: Option<&'a str>,
    pub(in crate::runtime) regex_cache: Option<&'a RegexCache>,
    pub(in crate::runtime) exists: Option<&'a ExistsEvaluator<'a>>,
}

/// Whether rows of a collection can hold a field that it does not declare:
/// always in a dynamic one such as a document collection, and in a flexible
/// table when a row with that field was written.
pub(in crate::runtime) fn may_have_undeclared_field(
    db: &RedDB,
    contract: &crate::physical::CollectionContract,
    column: &str,
) -> bool {
    match contract.schema_mode {
        crate::catalog::SchemaMode::Strict => false,
        crate::catalog::SchemaMode::Dynamic => true,
        crate::catalog::SchemaMode::SemiStructured => {
            let store = db.store();
            let Some(manager) = store.get_collection(&contract.name) else {
                return false;
            };
            if manager.has_observed_row_field(column) {
                return true;
            }
            if manager.try_mark_custom_fields_hydrated() {
                if let Ok(Some(Value::Array(items))) = store
                    .try_get_storage_metadata(&format!("table_custom_fields.{}", contract.name))
                {
                    let fields: Vec<String> = items
                        .into_iter()
                        .filter_map(|v| match v {
                            Value::Text(name) => Some(name.to_string()),
                            _ => None,
                        })
                        .collect();
                    if !fields.is_empty() {
                        manager.mark_custom_fields_persisted(&fields);
                        manager.register_observed_row_fields(fields);
                        return manager.has_observed_row_field(column);
                    }
                }
            }
            false
        }
    }
}

impl crate::storage::query::evaluator::Row for RecordRow<'_> {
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

    fn get(&self, field: &FieldRef) -> Option<Value> {
        self.resolve(
            field,
            &crate::runtime::execution_context::secret_query_input,
        )
    }

    fn try_get(
        &self,
        field: &FieldRef,
    ) -> Result<Option<Value>, crate::storage::query::evaluator::EvalError> {
        self.resolve(field, &Some)
            .map(crate::runtime::execution_context::try_secret_query_input)
            .transpose()
            .map(|value| value.flatten().or_else(|| self.resolve(field, &|_| None)))
            .map_err(
                |limit| crate::storage::query::evaluator::EvalError::ReadLimitExceeded {
                    required_bytes: limit.required_bytes,
                    limit_bytes: limit.limit_bytes,
                },
            )
    }

    fn regex_cache(&self) -> Option<&RegexCache> {
        self.regex_cache
    }

    fn evaluate_exists(
        &self,
        query: &reddb_rql::ast::QueryExpr,
        parameters: &[Value],
    ) -> Result<bool, crate::storage::query::evaluator::EvalError> {
        use crate::storage::query::evaluator::EvalError;
        let evaluate = self.exists.ok_or_else(|| {
            EvalError::ExistsFailed("EXISTS is only supported in HAVING over a single table".into())
        })?;
        evaluate(query, parameters).map_err(|error| {
            EvalError::ExistsFailed(match error {
                crate::RedDBError::Query(message) => message,
                error => error.to_string(),
            })
        })
    }
}

impl RecordRow<'_> {
    fn resolve(
        &self,
        field: &FieldRef,
        secret_input: &impl Fn(Value) -> Option<Value>,
    ) -> Option<Value> {
        reddb_engine::query::runtime::filter::resolve_filter_row_value(
            self.record,
            field,
            self.table_name,
            self.table_alias,
            secret_input,
            |collection, column| {
                let Some(db) = self.db else {
                    return false;
                };
                let Some(contract) = db.collection_contract_arc(collection) else {
                    return false;
                };
                if let Some(declared) = contract
                    .declared_columns
                    .iter()
                    .find(|declared| declared.name == column)
                {
                    return !declared.not_null;
                }
                may_have_undeclared_field(db, &contract, column)
            },
        )
    }
}

pub(in crate::runtime) fn evaluate_runtime_filter_with_db(
    db: Option<&RedDB>,
    record: &UnifiedRecord,
    filter: &Filter,
    table_name: Option<&str>,
    table_alias: Option<&str>,
) -> bool {
    evaluate_runtime_filter_result_with_db(db, record, filter, table_name, table_alias)
        .unwrap_or(false)
}

pub(in crate::runtime) fn evaluate_runtime_filter_result_with_db(
    db: Option<&RedDB>,
    record: &UnifiedRecord,
    filter: &Filter,
    table_name: Option<&str>,
    table_alias: Option<&str>,
) -> crate::RedDBResult<bool> {
    evaluate_runtime_filter_with_exists(db, record, filter, table_name, table_alias, None)
}

pub(in crate::runtime) fn evaluate_runtime_filter_with_exists(
    db: Option<&RedDB>,
    record: &UnifiedRecord,
    filter: &Filter,
    table_name: Option<&str>,
    table_alias: Option<&str>,
    exists: Option<&ExistsEvaluator<'_>>,
) -> crate::RedDBResult<bool> {
    let record = with_absent_fields(db, record, table_name, table_alias, |visit| {
        visit_filter_fields(filter, visit)
    });
    let record = record.as_ref();
    let host = RuntimeFilterHost {
        db,
        record,
        table_name,
        table_alias,
        regex_cache: None,
        exists,
    };
    reddb_engine::query::runtime::filter::evaluate_runtime_filter_result_with_host(
        &host,
        record,
        filter,
        table_name,
        table_alias,
    )
}

pub(in crate::runtime) fn evaluate_aggregate_filter_with_db(
    db: &RedDB,
    record: &UnifiedRecord,
    predicate: &reddb_rql::ast::Expr,
    table_name: &str,
    table_alias: &str,
    regex_cache: &RegexCache,
) -> crate::RedDBResult<bool> {
    use reddb_engine::query::runtime::filter::FilterHost;
    let record = with_absent_fields(
        Some(db),
        record,
        Some(table_name),
        Some(table_alias),
        |visit| visit_expr_fields(predicate, visit),
    );
    let host = RuntimeFilterHost {
        db: Some(db),
        record: record.as_ref(),
        table_name: Some(table_name),
        table_alias: Some(table_alias),
        regex_cache: Some(regex_cache),
        exists: None,
    };
    aggregate_filter_accepts(host.evaluate_expression(predicate)?)
}

pub(in crate::runtime) fn aggregate_filter_accepts(
    value: Option<Value>,
) -> crate::RedDBResult<bool> {
    match value {
        Some(Value::Boolean(value)) => Ok(value),
        Some(Value::Null) | None => Ok(false),
        Some(_) => Err(crate::RedDBError::Query(
            "FILTER requires a boolean expression".into(),
        )),
    }
}

struct RuntimeFilterHost<'a> {
    db: Option<&'a RedDB>,
    record: &'a UnifiedRecord,
    table_name: Option<&'a str>,
    table_alias: Option<&'a str>,
    regex_cache: Option<&'a RegexCache>,
    exists: Option<&'a ExistsEvaluator<'a>>,
}
impl reddb_engine::query::runtime::filter::FilterHost for RuntimeFilterHost<'_> {
    type Error = crate::RedDBError;
    fn secret_query_input(&self, value: Value) -> Option<Value> {
        crate::runtime::execution_context::secret_query_input(value)
    }
    fn try_secret_query_input(&self, value: Value) -> crate::RedDBResult<Option<Value>> {
        try_secret_runtime_input(value)
    }
    fn try_compare_values(
        &self,
        left: &Value,
        right: &Value,
        op: CompareOp,
    ) -> crate::RedDBResult<bool> {
        try_compare_runtime_values(left, right, op)
    }
    fn evaluate_expression(
        &self,
        expr: &reddb_rql::ast::Expr,
    ) -> crate::RedDBResult<Option<Value>> {
        if let Some((part, only_boolean)) = crate::runtime::rule_columns::guarded_part(expr) {
            return self.evaluate_guarded(part, only_boolean);
        }
        let policy =
            crate::runtime::rule_columns::evaluate(expr, self.record, |policy, record| {
                evaluate_runtime_filter_with_exists(
                    self.db,
                    record,
                    policy,
                    self.table_name,
                    self.table_alias,
                    self.exists,
                )
            })?;
        if let Some(admitted) = policy {
            return Ok(Some(Value::Boolean(admitted)));
        }
        let row = RecordRow {
            db: self.db,
            record: self.record,
            table_name: self.table_name,
            table_alias: self.table_alias,
            regex_cache: self.regex_cache,
            exists: self.exists,
        };
        let tables = [(self.table_name, self.table_alias)];
        match crate::runtime::expr_eval::evaluate_typed_expr_with_secret_literals(expr, &row) {
            Ok(value) => Ok(Some(value)),
            Err(crate::storage::query::evaluator::EvalError::UnknownFunction { .. })
                if !crate::runtime::where_subquery::contains_subquery(expr) =>
            {
                super::expr_eval::try_evaluate_condition_expr_with_db(
                    self.db,
                    expr,
                    self.record,
                    &tables,
                )
            }
            Err(error)
                if error.is_wrong_type()
                    && super::expr_eval::has_odd_value(self.db, expr, self.record, &tables) =>
            {
                Ok(None)
            }
            Err(error) => Err(crate::RedDBError::Query(
                if expression_uses_secret(expr, self.record, self.table_name, self.table_alias)
                    && !matches!(
                        &error,
                        crate::storage::query::evaluator::EvalError::ReadLimitExceeded { .. }
                    )
                {
                    "secret comparison evaluation failed".into()
                } else {
                    error.to_string()
                },
            )),
        }
    }

    fn reject_non_boolean_predicate(&self) -> crate::RedDBResult<Option<bool>> {
        Err(crate::RedDBError::Query(
            "WHERE requires a boolean expression".into(),
        ))
    }
}

impl RuntimeFilterHost<'_> {
    /// A part of a row policy. Without a value the condition is unknown, and
    /// the row stays hidden. Limits of the statement and a subquery that fails
    /// are no property of the row, so these stop the statement.
    fn evaluate_guarded(
        &self,
        part: &reddb_rql::ast::Expr,
        only_boolean: bool,
    ) -> crate::RedDBResult<Option<Value>> {
        use crate::storage::query::evaluator::EvalError;
        let tables = [(self.table_name, self.table_alias)];
        let row = RecordRow {
            db: self.db,
            record: self.record,
            table_name: self.table_name,
            table_alias: self.table_alias,
            regex_cache: self.regex_cache,
            exists: self.exists,
        };
        let value =
            match crate::runtime::expr_eval::evaluate_typed_expr_with_secret_literals(part, &row) {
                Ok(value) => Some(value),
                Err(EvalError::UnknownFunction { .. })
                    if !crate::runtime::where_subquery::contains_subquery(part) =>
                {
                    match super::expr_eval::try_evaluate_condition_expr_with_db(
                        self.db,
                        part,
                        self.record,
                        &tables,
                    ) {
                        Err(crate::RedDBError::Query(_)) => None,
                        value => value?,
                    }
                }
                Err(error @ EvalError::ReadLimitExceeded { .. }) => {
                    return Err(crate::RedDBError::Query(error.to_string()))
                }
                Err(EvalError::ExistsFailed(_)) => {
                    return Err(crate::RedDBError::Query(
                        "a subquery of a row policy failed".into(),
                    ))
                }
                Err(_) => None,
            };
        Ok(value.filter(|value| !only_boolean || matches!(value, Value::Boolean(_))))
    }
}

pub(in crate::runtime) use reddb_engine::query::runtime::filter::{
    evaluate_metadata_field_compare, evaluate_metadata_field_in, like_matches, like_matches_bytes,
};
