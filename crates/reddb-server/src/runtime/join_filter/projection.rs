use super::*;
use crate::storage::query::evaluator::EvalError;
use reddb_engine::query::runtime::projection::ProjectionHost;

pub(in crate::runtime) fn project_runtime_record(
    source: &UnifiedRecord,
    projections: &[Projection],
    table_name: Option<&str>,
    table_alias: Option<&str>,
    document_projection: bool,
    entity_projection: bool,
) -> UnifiedRecord {
    project_runtime_record_with_db(
        None,
        source,
        projections,
        table_name,
        table_alias,
        document_projection,
        entity_projection,
    )
    .unwrap_or_else(|_| UnifiedRecord::new())
}

pub(in crate::runtime) fn project_runtime_record_with_db(
    db: Option<&RedDB>,
    source: &UnifiedRecord,
    projections: &[Projection],
    table_name: Option<&str>,
    table_alias: Option<&str>,
    document_projection: bool,
    entity_projection: bool,
) -> crate::RedDBResult<UnifiedRecord> {
    let host = RuntimeProjectionHost {
        db,
        table_name,
        table_alias,
    };
    let project = |source: &UnifiedRecord, projections: &[Projection]| {
        reddb_engine::query::runtime::projection::project_runtime_record_with_host(
            &host,
            source,
            projections,
            table_name,
            table_alias,
            document_projection,
            entity_projection,
        )
    };
    let whole = |projection: &Projection| matches!(projection, Projection::All);
    let seen = with_absent_shown_fields(db, source, table_name, table_alias, |visit| {
        for projection in projections {
            visit_projection_fields(projection, visit);
        }
    });
    if !projections.iter().any(whole) || matches!(seen, std::borrow::Cow::Borrowed(_)) {
        return project(&seen, projections);
    }
    let named: Vec<Projection> = projections
        .iter()
        .filter(|projection| !whole(projection))
        .cloned()
        .collect();
    let mut record = project(source, &[Projection::All])?;
    for (name, value) in project(&seen, &named)?.iter_fields() {
        record.set(name, value.clone());
    }
    Ok(record)
}

pub(in crate::runtime) fn project_runtime_records_with_db(
    db: Option<&RedDB>,
    sources: &[UnifiedRecord],
    projections: &[Projection],
    table_name: Option<&str>,
    table_alias: Option<&str>,
    document_projection: bool,
    entity_projection: bool,
) -> crate::RedDBResult<Vec<UnifiedRecord>> {
    project_runtime_records_with_db_config(
        db,
        sources,
        projections,
        reddb_engine::query::runtime::projection::ProjectionBatchConfig {
            table_name,
            table_alias,
            document_projection,
            entity_projection,
            preserve_keys: &[],
        },
    )
}

pub(in crate::runtime) fn project_runtime_records_with_db_config(
    db: Option<&RedDB>,
    sources: &[UnifiedRecord],
    projections: &[Projection],
    config: reddb_engine::query::runtime::projection::ProjectionBatchConfig<'_>,
) -> crate::RedDBResult<Vec<UnifiedRecord>> {
    if sources.is_empty() {
        return Ok(Vec::new());
    }
    let host = RuntimeProjectionHost {
        db,
        table_name: config.table_name,
        table_alias: config.table_alias,
    };
    if !projections_may_need_absent_shown_fields(
        db,
        projections,
        config.table_name,
        config.table_alias,
    ) {
        return reddb_engine::query::runtime::projection::project_runtime_records_with_config(
            &host,
            sources,
            projections,
            config,
        );
    }
    if projections
        .iter()
        .any(|projection| matches!(projection, Projection::All))
    {
        return sources
            .iter()
            .map(|record| {
                let mut projected = project_runtime_record_with_db(
                    db,
                    record,
                    projections,
                    config.table_name,
                    config.table_alias,
                    config.document_projection,
                    config.entity_projection,
                )?;
                for key in config.preserve_keys {
                    if projected.get(key.as_ref()).is_none() {
                        if let Some(value) = record.get(key.as_ref()) {
                            projected.set_arc(Arc::clone(key), value.clone());
                        }
                    }
                }
                Ok(projected)
            })
            .collect();
    }
    let mut adjusted: Option<Vec<UnifiedRecord>> = None;
    for (index, source) in sources.iter().enumerate() {
        let seen =
            with_absent_shown_fields(db, source, config.table_name, config.table_alias, |visit| {
                for projection in projections {
                    visit_projection_fields(projection, visit);
                }
            });
        match seen {
            std::borrow::Cow::Borrowed(_) => {
                if let Some(owned) = adjusted.as_mut() {
                    owned.push(source.clone());
                }
            }
            std::borrow::Cow::Owned(modified) => {
                let owned = adjusted.get_or_insert_with(|| {
                    let mut prefix = Vec::with_capacity(sources.len());
                    prefix.extend_from_slice(&sources[..index]);
                    prefix
                });
                owned.push(modified);
            }
        }
    }
    let batch_sources = adjusted.as_deref().unwrap_or(sources);
    reddb_engine::query::runtime::projection::project_runtime_records_with_config(
        &host,
        batch_sources,
        projections,
        config,
    )
}

fn projections_may_need_absent_shown_fields(
    db: Option<&RedDB>,
    projections: &[Projection],
    table_name: Option<&str>,
    table_alias: Option<&str>,
) -> bool {
    let (Some(_), Some(table)) = (db, table_name) else {
        return false;
    };
    let alias = table_alias.unwrap_or(table);
    let mut needs = false;
    for projection in projections {
        visit_projection_fields(projection, &mut |field| {
            if needs {
                return;
            }
            if let FieldRef::TableColumn {
                table: before_dot,
                column,
            } = field
            {
                let own = before_dot.is_empty()
                    || runtime_table_context_matches(before_dot, Some(table), Some(alias));
                if !own || column.contains('.') {
                    needs = true;
                }
            }
        });
        if needs {
            break;
        }
    }
    needs
}

pub(in crate::runtime) use reddb_engine::query::labels::{field_ref_name, projection_name};
pub(in crate::runtime) use reddb_engine::query::runtime::projection::{
    collect_visible_columns, expression_uses_secret, filter_uses_secret, projected_columns,
    projection_uses_secret, visible_value_keys,
};

struct RuntimeProjectionHost<'a> {
    db: Option<&'a RedDB>,
    table_name: Option<&'a str>,
    table_alias: Option<&'a str>,
}
impl ProjectionHost for RuntimeProjectionHost<'_> {
    type Error = crate::RedDBError;
    fn evaluate_expression(
        &self,
        expression: &reddb_rql::ast::Expr,
        source: &UnifiedRecord,
    ) -> Result<Value, EvalError> {
        let row = RecordRow {
            db: self.db,
            record: source,
            table_name: self.table_name,
            table_alias: self.table_alias,
            regex_cache: None,
            exists: None,
        };
        crate::runtime::expr_eval::evaluate_typed_expr_with_secret_literals(expression, &row)
    }
    fn evaluate_filter(&self, filter: &Filter, source: &UnifiedRecord) -> bool {
        evaluate_runtime_filter_with_db(self.db, source, filter, self.table_name, self.table_alias)
    }
    fn evaluate_function(
        &self,
        name: &str,
        arguments: &[Projection],
        source: &UnifiedRecord,
    ) -> Option<Value> {
        evaluate_scalar_function_with_db(self.db, name, arguments, source)
    }
    fn try_evaluate_filter(
        &self,
        filter: &Filter,
        source: &UnifiedRecord,
    ) -> crate::RedDBResult<bool> {
        evaluate_runtime_filter_result_with_db(
            self.db,
            source,
            filter,
            self.table_name,
            self.table_alias,
        )
    }
    fn try_evaluate_function(
        &self,
        name: &str,
        arguments: &[Projection],
        source: &UnifiedRecord,
    ) -> crate::RedDBResult<Option<Value>> {
        super::super::expr_eval::try_evaluate_projection_function(
            self.db,
            name,
            arguments,
            source,
            (self.table_name, self.table_alias),
        )
    }
    fn evaluate_literal(&self, column: &str, _source: &UnifiedRecord) -> Option<Value> {
        reddb_engine::query::runtime::projection_value::decode_projection_literal(column)
    }
    fn evaluation_error(
        &self,
        error: crate::storage::query::evaluator::EvalError,
        sensitive: bool,
    ) -> Self::Error {
        crate::RedDBError::Query(
            if sensitive && !matches!(&error, EvalError::ReadLimitExceeded { .. }) {
                "secret expression evaluation failed".into()
            } else {
                error.to_string()
            },
        )
    }
    fn secret_query_output(&self, value: Value) -> crate::RedDBResult<Value> {
        crate::runtime::execution_context::secret_query_output(value)
    }
}
