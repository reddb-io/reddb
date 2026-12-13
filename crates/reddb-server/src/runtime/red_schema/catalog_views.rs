//! Schema / catalog introspection `red.*` snapshot builders.
//!
//! Extracted from the `red_schema` dispatcher (issue #1640). Serves
//! `red.collections`, `red.columns`, `red.describe`, `red.show_create`,
//! `red.show_indexes`, `red.indices`, and `red.stats`, along with the
//! DDL renderers and document-column inference that back them.

use super::helpers::*;
use super::*;

pub(super) fn indices_snapshot(
    runtime: &RedDBRuntime,
    visible_collections: Option<&HashSet<String>>,
) -> RedDBResult<Vec<UnifiedRecord>> {
    let snapshot = runtime.try_catalog()?;
    let schema = schema_arc(VirtualTableKind::Indices.columns());
    let mut rows = Vec::new();
    let mut seen = HashSet::new();

    for status in snapshot.index_statuses {
        if !visible_collections
            .is_none_or(|v| status.collection.as_deref().is_some_and(|c| v.contains(c)))
        {
            continue;
        }
        seen.insert((status.collection.clone(), status.name.clone()));
        rows.push(record(
            &schema,
            vec![
                opt_text(status.collection.as_deref()),
                Value::text(status.name),
                Value::text(status.kind),
                Value::Boolean(status.declared),
                Value::Boolean(status.operational),
                Value::Boolean(status.enabled),
                opt_text(status.build_state.as_deref()),
                Value::Boolean(status.in_sync),
                Value::Boolean(status.queryable),
                Value::Boolean(status.requires_rebuild),
            ],
        ));
    }

    for collection in snapshot.collections {
        if !collection_is_visible(&collection.name, visible_collections) {
            continue;
        }
        for index in runtime.index_store_ref().list_indices(&collection.name) {
            if !seen.insert((Some(index.collection.clone()), index.name.clone())) {
                continue;
            }
            rows.push(record(
                &schema,
                vec![
                    Value::text(index.collection),
                    Value::text(index.name),
                    Value::text(index_method_kind_name(index.method)),
                    Value::Boolean(true),
                    Value::Boolean(true),
                    Value::Boolean(true),
                    Value::text("ready"),
                    Value::Boolean(true),
                    Value::Boolean(true),
                    Value::Boolean(false),
                ],
            ));
        }
    }

    Ok(rows)
}

pub(super) fn show_indexes_snapshot(
    runtime: &RedDBRuntime,
    visible_collections: Option<&HashSet<String>>,
) -> RedDBResult<Vec<UnifiedRecord>> {
    let schema = schema_arc(VirtualTableKind::ShowIndexes.columns());
    let mut rows = Vec::new();

    for index in runtime.index_store_ref().list_all_indices() {
        if !collection_is_visible(&index.collection, visible_collections) {
            continue;
        }
        let entries_indexed = runtime.index_store_ref().entries_indexed(&index);
        rows.push(record(
            &schema,
            vec![
                Value::text(index.name),
                Value::text(index.collection),
                text_array(index.columns),
                Value::text(render_index_method_for_ddl(index.method)),
                Value::Boolean(index.unique),
                opt_uint(entries_indexed),
            ],
        ));
    }

    Ok(rows)
}

fn index_method_kind_name(kind: super::index_store::IndexMethodKind) -> &'static str {
    match kind {
        super::index_store::IndexMethodKind::Hash => "hash",
        super::index_store::IndexMethodKind::BTree => "btree",
        super::index_store::IndexMethodKind::Bitmap => "bitmap",
        super::index_store::IndexMethodKind::Cron => "cron",
        super::index_store::IndexMethodKind::H3 { .. } => "spatial.h3",
    }
}

fn target_collection_eq(query: &TableQuery, missing_msg: &str) -> RedDBResult<String> {
    match query.filter.as_ref() {
        Some(Filter::Compare {
            field: FieldRef::TableColumn { column, .. },
            op: CompareOp::Eq,
            value: Value::Text(collection),
        }) if column == "collection" => Ok(collection.to_string()),
        _ => Err(RedDBError::Query(missing_msg.to_string())),
    }
}

pub(super) fn describe_snapshot(
    runtime: &RedDBRuntime,
    visible_collections: Option<&HashSet<String>>,
    query: &TableQuery,
) -> RedDBResult<Vec<UnifiedRecord>> {
    let collection = target_collection_eq(query, "DESCRIBE requires a collection name")?;
    let db = runtime.db();
    let exists = runtime
        .try_catalog_for_collections(Some(&HashSet::from([collection.clone()])), true)?
        .collections
        .into_iter()
        .any(|entry| entry.name == collection);
    if !exists || !collection_is_visible(&collection, visible_collections) {
        return Err(RedDBError::Query(format!(
            "COLLECTION_NOT_FOUND: {collection}"
        )));
    }
    let contracts = db.collection_contracts();
    let Some(contract) = contracts
        .iter()
        .find(|c| c.name == collection && !c.declared_columns.is_empty())
    else {
        return Err(RedDBError::Query(format!(
            "NOT_APPLICABLE: DESCRIBE {collection} has no declared column schema"
        )));
    };

    let schema = schema_arc(VirtualTableKind::Describe.columns());
    let indexed_columns = runtime.index_store_ref().indexed_columns_set(&collection);
    Ok(contract
        .declared_columns
        .iter()
        .map(|column| {
            record(
                &schema,
                vec![
                    Value::text(column.name.clone()),
                    Value::text(declared_column_type(column)),
                    Value::Boolean(!(column.not_null || column.primary_key)),
                    opt_text(column.default.as_deref()),
                    Value::Boolean(indexed_columns.contains(&column.name)),
                ],
            )
        })
        .collect())
}

pub(super) fn show_create_snapshot(
    runtime: &RedDBRuntime,
    visible_collections: Option<&HashSet<String>>,
    query: &TableQuery,
) -> RedDBResult<Vec<UnifiedRecord>> {
    let collection = target_collection_eq(query, "SHOW CREATE TABLE requires a table name")?;
    let db = runtime.db();
    let Some(catalog_entry) = runtime
        .try_catalog_for_collections(Some(&HashSet::from([collection.clone()])), true)?
        .collections
        .into_iter()
        .find(|entry| entry.name == collection)
        .filter(|_| collection_is_visible(&collection, visible_collections))
    else {
        return Err(RedDBError::Query(format!(
            "COLLECTION_NOT_FOUND: {collection}"
        )));
    };
    if catalog_entry.model != CollectionModel::Table {
        return Err(RedDBError::Query(format!(
            "NOT_APPLICABLE: SHOW CREATE TABLE {collection} is only supported for table collections"
        )));
    }
    let contracts = db.collection_contracts();
    let Some(contract) = contracts
        .iter()
        .find(|c| c.name == collection && !c.declared_columns.is_empty())
    else {
        return Err(RedDBError::Query(format!(
            "NOT_APPLICABLE: SHOW CREATE TABLE {collection} has no declared column schema"
        )));
    };

    let ddl = render_show_create_table_ddl(
        contract,
        runtime.index_store_ref().list_indices(&collection),
    );
    let schema = schema_arc(VirtualTableKind::ShowCreate.columns());
    Ok(vec![record(&schema, vec![Value::text(ddl)])])
}

fn render_show_create_table_ddl(
    contract: &crate::physical::CollectionContract,
    mut indices: Vec<super::index_store::RegisteredIndex>,
) -> String {
    let mut elements = contract
        .declared_columns
        .iter()
        .map(|column| {
            let expr = contract
                .table_def
                .as_ref()
                .and_then(|table| table.get_column(&column.name))
                .and_then(|col| col.metadata.get("default_expression"))
                .is_some_and(|v| v == "CURRENT_TIMESTAMP");
            render_show_create_column(column, expr)
        })
        .collect::<Vec<_>>();
    if let Some(table) = &contract.table_def {
        for constraint in &table.constraints {
            let columns = |names: &[String]| {
                names
                    .iter()
                    .map(|name| render_sql_identifier(name))
                    .collect::<Vec<_>>()
                    .join(", ")
            };
            if constraint.constraint_type.is_foreign_key() {
                if let (Some(parent), Some(remote)) =
                    (&constraint.ref_table, &constraint.ref_columns)
                {
                    elements.push(format!(
                        "CONSTRAINT {} FOREIGN KEY ({}) REFERENCES {} ({}){}",
                        render_sql_identifier(&constraint.name),
                        columns(&constraint.columns),
                        render_sql_identifier(parent),
                        columns(remote),
                        if constraint.constraint_type
                            == reddb_types::ConstraintType::ForeignKeyOnDeleteCascade
                        {
                            " ON DELETE CASCADE"
                        } else {
                            ""
                        }
                    ));
                }
                continue;
            }
            if constraint.constraint_type == reddb_types::ConstraintType::PrimaryKey
                && !contract.declared_columns.iter().any(|c| c.primary_key)
            {
                elements.push(format!(
                    "CONSTRAINT {} PRIMARY KEY ({})",
                    render_sql_identifier(&constraint.name),
                    columns(&constraint.columns)
                ));
                continue;
            }
            if constraint.constraint_type != reddb_types::ConstraintType::Unique {
                continue;
            }
            let inline = constraint.columns.len() == 1
                && contract.declared_columns.iter().any(|column| {
                    column.unique
                        && constraint.columns[0] == column.name
                        && constraint.name == format!("uniq_{}", column.name)
                });
            if inline {
                continue;
            }
            elements.push(format!(
                "CONSTRAINT {} UNIQUE ({})",
                render_sql_identifier(&constraint.name),
                constraint
                    .columns
                    .iter()
                    .map(|column| render_sql_identifier(column))
                    .collect::<Vec<_>>()
                    .join(", "),
            ));
        }
    }
    let columns = elements.join(", ");
    let mut create = format!(
        "CREATE TABLE {} ({columns})",
        render_sql_identifier(&contract.name)
    );
    if let Some(description) = &contract.description {
        create.push_str(&format!(
            " WITH (DESCRIPTION = '{}')",
            description.replace('\'', "''")
        ));
    }
    let mut statements = vec![create];

    indices.sort_by(|left, right| left.name.cmp(&right.name));
    for index in indices {
        let unique = if index.unique { "UNIQUE " } else { "" };
        let columns = index
            .columns
            .iter()
            .map(|column| render_sql_identifier(column))
            .collect::<Vec<_>>()
            .join(", ");
        statements.push(format!(
            "CREATE {unique}INDEX {} ON {} ({columns}) USING {}",
            render_sql_identifier(&index.name),
            render_sql_identifier(&contract.name),
            render_index_method_for_ddl(index.method)
        ));
    }

    format!("{};", statements.join(";\n"))
}

fn render_show_create_column(
    column: &crate::physical::DeclaredColumnContract,
    default_current_timestamp: bool,
) -> String {
    let mut parts = vec![
        render_sql_identifier(&column.name),
        column
            .sql_type
            .as_ref()
            .map(ToString::to_string)
            .unwrap_or_else(|| column.data_type.clone()),
    ];

    if column.not_null && !column.primary_key {
        parts.push("NOT NULL".to_string());
    }
    if let Some(default) = column.default.as_deref() {
        parts.push(format!(
            "DEFAULT = {}",
            if default_current_timestamp {
                "CURRENT_TIMESTAMP".into()
            } else {
                render_show_create_default(column, default)
            }
        ));
    }
    if let Some(compress) = column.compress {
        parts.push(format!("COMPRESS:{compress}"));
    }
    if let Some(expression) = &column.generated {
        parts.push(format!(
            "GENERATED ALWAYS AS ({}) STORED",
            expression.source()
        ));
    }
    if let Some(expression) = &column.check {
        parts.push(format!("CHECK ({})", expression.source()));
    }
    if column.unique {
        parts.push("UNIQUE".to_string());
    }
    if column.primary_key {
        parts.push("PRIMARY KEY".to_string());
    }
    if let Some(description) = &column.description {
        parts.push(format!("DESCRIPTION '{}'", description.replace('\'', "''")));
    }

    parts.join(" ")
}

fn render_show_create_default(
    column: &crate::physical::DeclaredColumnContract,
    default: &str,
) -> String {
    if default.eq_ignore_ascii_case("null") {
        return "NULL".to_string();
    }
    if show_create_default_needs_quotes(column) {
        return format!("'{}'", default.replace('\'', "''"));
    }
    default.to_string()
}

fn show_create_default_needs_quotes(column: &crate::physical::DeclaredColumnContract) -> bool {
    let base = column
        .sql_type
        .as_ref()
        .map(|sql_type| sql_type.base_name())
        .unwrap_or_else(|| column.data_type.to_ascii_uppercase());
    matches!(
        base.as_str(),
        "TEXT" | "STRING" | "EMAIL" | "UUID" | "IPADDR" | "MACADDR" | "ENUM"
    )
}

fn render_index_method_for_ddl(method: super::index_store::IndexMethodKind) -> &'static str {
    match method {
        super::index_store::IndexMethodKind::Hash => "HASH",
        super::index_store::IndexMethodKind::BTree => "BTREE",
        super::index_store::IndexMethodKind::Bitmap => "BITMAP",
        super::index_store::IndexMethodKind::Cron => "CRON",
        super::index_store::IndexMethodKind::H3 { .. } => "H3",
    }
}

fn render_sql_identifier(identifier: &str) -> String {
    reddb_rql::renderer::render_identifier(identifier)
}

fn field_is_column(field: &FieldRef, expected: &str) -> bool {
    matches!(field, FieldRef::TableColumn { column, .. } if column == expected)
}

fn collection_name_candidates_from_filter(filter: &Filter) -> Option<HashSet<String>> {
    match filter {
        Filter::Compare {
            field,
            op: CompareOp::Eq,
            value: Value::Text(value),
        } if field_is_column(field, "name") => Some(HashSet::from([value.to_string()])),
        Filter::In { field, values } if field_is_column(field, "name") => Some(
            values
                .iter()
                .filter_map(|value| match value {
                    Value::Text(value) => Some(value.to_string()),
                    _ => None,
                })
                .collect(),
        ),
        Filter::And(left, right) => match (
            collection_name_candidates_from_filter(left),
            collection_name_candidates_from_filter(right),
        ) {
            (Some(left), Some(right)) => {
                Some(left.intersection(&right).cloned().collect::<HashSet<_>>())
            }
            (Some(candidates), None) | (None, Some(candidates)) => Some(candidates),
            (None, None) => None,
        },
        Filter::Or(left, right) => match (
            collection_name_candidates_from_filter(left),
            collection_name_candidates_from_filter(right),
        ) {
            (Some(mut left), Some(right)) => {
                left.extend(right);
                Some(left)
            }
            _ => None,
        },
        _ => None,
    }
}

fn filter_references_column(filter: &Filter, expected: &str) -> bool {
    match filter {
        Filter::Compare { field, .. }
        | Filter::IsNull(field)
        | Filter::IsNotNull(field)
        | Filter::In { field, .. }
        | Filter::Between { field, .. }
        | Filter::Like { field, .. }
        | Filter::StartsWith { field, .. }
        | Filter::EndsWith { field, .. }
        | Filter::Contains { field, .. } => field_is_column(field, expected),
        Filter::CompareFields { left, right, .. } => {
            field_is_column(left, expected) || field_is_column(right, expected)
        }
        Filter::And(left, right) | Filter::Or(left, right) => {
            filter_references_column(left, expected) || filter_references_column(right, expected)
        }
        Filter::Not(inner) => filter_references_column(inner, expected),
        // Expression trees may reference any virtual column. Keep the
        // expensive value available until expression-level column analysis is
        // shared with the normal table executor.
        Filter::CompareExpr { .. } => true,
    }
}

fn collections_query_needs_any(
    query: &TableQuery,
    names: &[&str],
    include_group_having: bool,
) -> bool {
    let projection_needs = effective_table_projections(query).iter().any(|p| match p {
        Projection::All
        | Projection::Function(_, _)
        | Projection::Expression(_, _)
        | Projection::Window { .. } => true,
        Projection::Column(c) | Projection::Alias(c, _) => names.contains(&c.as_str()),
        Projection::Field(f, _) => names.iter().any(|n| field_is_column(f, n)),
    });
    let filter_needs = effective_table_filter(query)
        .as_ref()
        .is_some_and(|f| names.iter().any(|n| filter_references_column(f, n)));
    let order_needs = query
        .order_by
        .iter()
        .any(|o| o.expr.is_some() || names.iter().any(|n| field_is_column(&o.field, n)));
    projection_needs
        || filter_needs
        || order_needs
        || (include_group_having
            && (!query.group_by.is_empty()
                || !query.group_by_exprs.is_empty()
                || query.having.is_some()
                || query.having_expr.is_some()))
}

pub(super) fn collections_snapshot(
    runtime: &RedDBRuntime,
    tenant: Option<&str>,
    visible_collections: Option<&HashSet<String>>,
    query: &TableQuery,
) -> RedDBResult<Vec<UnifiedRecord>> {
    const PAYLOAD_DERIVED_COLUMNS: [&str; 7] = [
        "model",
        "schema_mode",
        "queue_mode",
        "dimension",
        "metric",
        "session_key",
        "session_gap_ms",
    ];
    let candidate_names = effective_table_filter(query)
        .as_ref()
        .and_then(collection_name_candidates_from_filter);
    let observe_legacy_payloads =
        collections_query_needs_any(query, &PAYLOAD_DERIVED_COLUMNS, false);
    let snapshot =
        runtime.try_catalog_for_collections(candidate_names.as_ref(), observe_legacy_payloads)?;
    let schema = schema_arc(VirtualTableKind::Collections.columns());
    let store = runtime.db().store();
    let internal_registry = InternalCollectionRegistry::from_store(store.as_ref());
    let needs_on_disk_bytes = collections_query_needs_any(query, &["on_disk_bytes"], true);
    let needs_entities = collections_query_needs_any(query, &["entities"], true);

    snapshot
        .collections
        .into_iter()
        .filter(|c| {
            candidate_names
                .as_ref()
                .is_none_or(|cand| cand.contains(&c.name))
        })
        .filter(|c| collection_is_visible(&c.name, visible_collections))
        .filter(|c| catalog_collection_visible(runtime, tenant, &c.name))
        .map(|collection| {
            let contract = runtime.db().collection_contract(&collection.name);
            let owner_tenant = collection_tenant(store.as_ref(), &collection.name);
            let on_disk_bytes = if needs_on_disk_bytes {
                on_disk_bytes_value(store.as_ref(), &collection.name)
            } else {
                Value::Null
            };
            let queue_mode = if collection.model == CollectionModel::Queue {
                Value::text(super::impl_queue::queue_mode_str(
                    store.as_ref(),
                    &collection.name,
                ))
            } else {
                Value::Null
            };
            let index_count = if collection.contract_present {
                collection.indices.len()
            } else {
                runtime
                    .index_store_ref()
                    .list_indices(&collection.name)
                    .len()
            };
            let entities = if !needs_entities {
                Value::Null
            } else if runtime.is_rls_enabled(&collection.name) {
                scoped_entity_count(runtime, &collection.name)?
            } else {
                Value::UnsignedInteger(collection.entities as u64)
            };
            let mem = in_memory_bytes(store.as_ref(), &collection.name);
            let internal = internal_registry.is_internal(&collection.name);
            Ok(record(
                &schema,
                vec![
                    Value::text(collection.name),
                    Value::text(collection_model_name(collection.model)),
                    Value::text(schema_mode_name(collection.schema_mode)),
                    entities,
                    Value::UnsignedInteger(collection.segments as u64),
                    Value::UnsignedInteger(index_count as u64),
                    Value::UnsignedInteger(mem),
                    on_disk_bytes,
                    Value::Boolean(internal),
                    opt_text(owner_tenant.as_deref().or(tenant)),
                    queue_mode,
                    opt_uint(collection.vector_dimension.map(|d| d as u64)),
                    opt_text(collection.vector_metric.map(distance_metric_name)),
                    opt_text(collection.session_key),
                    opt_uint(collection.session_gap_ms),
                    opt_text(contract.as_ref().and_then(|c| c.description.as_deref())),
                    Value::Boolean(contract.as_ref().is_some_and(|c| c.description_generated)),
                ],
            ))
        })
        .collect()
}

fn scoped_entity_count(runtime: &RedDBRuntime, collection: &str) -> RedDBResult<Value> {
    let identifier = render_sql_identifier(collection);
    let query = format!("SELECT COUNT(*) AS visible_count FROM {identifier}");
    let result = runtime.execute_query(&query)?;
    // A deny-all RLS policy can short-circuit SELECT before aggregation.
    match result
        .result
        .records
        .first()
        .and_then(|row| row.get("visible_count"))
    {
        Some(Value::UnsignedInteger(count)) => Ok(Value::UnsignedInteger(*count)),
        Some(Value::Integer(count)) if *count >= 0 => Ok(Value::UnsignedInteger(*count as u64)),
        None if result.result.records.is_empty() => Ok(Value::UnsignedInteger(0)),
        _ => Err(RedDBError::Internal(
            "unexpected catalog COUNT(*) result".into(),
        )),
    }
}

/// Number of most-common values surfaced per column in `red.stats`.
/// The planner tracks up to 100; the introspection view keeps the
/// hottest handful so the long-format `value` array stays readable.
const STATS_MCV_LIMIT: usize = 10;

/// Synthetic `collection` label carrying the process-scoped memory-budget
/// rows in `red.stats`. The budget belongs to the process, not to any user
/// collection, so it occupies a reserved `red.`-prefixed label rather than
/// being repeated once per collection.
const MEMORY_BUDGET_COLLECTION: &str = "red.memory_budget";
const SCRUB_COLLECTION: &str = "red.scrub";

/// Synthetic `collection` label carrying the process-scoped consolidation
/// thresholds in `red.stats`. The thresholds are engine constants shared by
/// every collection, so they get one reserved label rather than N copies.
const CONSOLIDATION_COLLECTION: &str = "red.consolidation";

/// Long-format `red.stats` profiling view (issue #1787). This is the
/// **computed** freshness tier: every read runs an on-demand profiling
/// scan over the target collections rather than serving a cached
/// snapshot. Emitted rows are `(collection, entity, metric, value)`:
///
/// * `row_count` — one row per collection, `entity` is `NULL`.
/// * `null_count` / `distinct_count` / `most_common_values` — one row
///   per column, `entity` is the column name.
///
/// The view also carries the process-scoped memory-budget section under the
/// `red.memory_budget` collection label — see `append_memory_budget_stats`.
pub(super) fn stats_snapshot(
    runtime: &RedDBRuntime,
    visible_collections: Option<&HashSet<String>>,
    query: &TableQuery,
) -> RedDBResult<Vec<UnifiedRecord>> {
    let schema = schema_arc(VirtualTableKind::Stats.columns());
    let target = stats_target_collection(query);
    if target.as_deref() == Some(MEMORY_BUDGET_COLLECTION) {
        let mut rows = Vec::new();
        append_memory_budget_stats(&mut rows, &schema, runtime, target.as_deref());
        return Ok(rows);
    }
    let snapshot = runtime.try_catalog()?;
    let store = runtime.db().store();
    let checkpoint = runtime
        .inner
        .checkpoint_projection_stats
        .snapshot(runtime.cdc_current_lsn());
    let pending_wal_records = runtime.db().embedded_pending_wal_records().unwrap_or(0);

    let mut rows = Vec::new();
    append_memory_budget_stats(&mut rows, &schema, runtime, target.as_deref());
    append_scrub_stats(
        &mut rows,
        &schema,
        &runtime.scrub_stats_snapshot(),
        target.as_deref(),
    );
    append_consolidation_thresholds(&mut rows, &schema, target.as_deref());
    for collection in snapshot.collections {
        if target.as_deref().is_some_and(|t| collection.name != t)
            || !collection_is_visible(&collection.name, visible_collections)
        {
            continue;
        }
        push_uint_stats(
            &mut rows,
            &schema,
            &collection.name,
            &[
                ("pending_wal_records", pending_wal_records),
                ("current_lsn", checkpoint.current_lsn),
                ("last_materialized_lsn", checkpoint.last_materialized_lsn),
                ("projection_lag", checkpoint.projection_lag),
                ("checkpoints_completed", checkpoint.checkpoints_completed),
                (
                    "last_checkpoint_duration_ms",
                    checkpoint.last_checkpoint_duration_ms,
                ),
            ],
        );
        append_consolidation_stats(&mut rows, &schema, store.as_ref(), &collection.name);
        match collection.model {
            CollectionModel::Table => {
                append_table_stats(&mut rows, &schema, store.as_ref(), &collection.name)
            }
            CollectionModel::Document => {
                append_document_stats(&mut rows, &schema, store.as_ref(), &collection.name)
            }
            CollectionModel::Kv => {
                append_kv_stats(&mut rows, &schema, store.as_ref(), &collection.name)
            }
            CollectionModel::Graph => {
                append_graph_stats(&mut rows, &schema, store.as_ref(), &collection.name)
            }
            CollectionModel::Vector => append_vector_stats(
                &mut rows,
                &schema,
                store.as_ref(),
                &collection.name,
                collection.vector_dimension,
                collection.vector_metric,
            ),
            CollectionModel::Queue => {
                append_queue_stats(&mut rows, &schema, store.as_ref(), &collection.name)
            }
            CollectionModel::TimeSeries => {
                append_timeseries_stats(&mut rows, &schema, store.as_ref(), &collection.name)
            }
            _ => {}
        }
    }
    Ok(rows)
}

fn push_uint_stats(
    rows: &mut Vec<UnifiedRecord>,
    schema: &Arc<Vec<Arc<str>>>,
    collection: &str,
    metrics: &[(&str, u64)],
) {
    for &(metric, value) in metrics {
        rows.push(stats_row(
            schema,
            collection,
            Value::Null,
            metric,
            Value::UnsignedInteger(value),
        ));
    }
}

fn push_column_profile_stats(
    rows: &mut Vec<UnifiedRecord>,
    schema: &Arc<Vec<Arc<str>>>,
    collection: &str,
    column: &crate::storage::query::planner::stats_catalog::AnalyzedColumnStats,
) {
    for (metric, value) in [
        ("null_count", Value::UnsignedInteger(column.null_count)),
        (
            "distinct_count",
            Value::UnsignedInteger(column.distinct_count),
        ),
        (
            "most_common_values",
            Value::Array(most_common_values(column.mcv.as_ref())),
        ),
    ] {
        rows.push(stats_row(
            schema,
            collection,
            Value::text(column.name.clone()),
            metric,
            value,
        ));
    }
}

fn append_scrub_stats(
    rows: &mut Vec<UnifiedRecord>,
    schema: &Arc<Vec<Arc<str>>>,
    scrub: &crate::runtime::ScrubStatsSnapshot,
    target: Option<&str>,
) {
    if target.is_some_and(|t| t != SCRUB_COLLECTION) {
        return;
    }
    push_uint_stats(
        rows,
        schema,
        SCRUB_COLLECTION,
        &[
            ("last_run_unix_ms", scrub.last_run_unix_ms),
            ("last_findings_count", scrub.last_findings_count),
        ],
    );
    rows.push(stats_row(
        schema,
        SCRUB_COLLECTION,
        Value::Null,
        "background_status",
        Value::text(scrub.background_status.as_str()),
    ));
    push_uint_stats(
        rows,
        schema,
        SCRUB_COLLECTION,
        &[
            (
                "background_verified_objects",
                scrub.background_verified_objects,
            ),
            ("background_total_objects", scrub.background_total_objects),
        ],
    );
    for (kind, count) in [
        ("superblock", scrub.verified.superblock),
        ("manifest", scrub.verified.manifest),
        ("wal", scrub.verified.wal),
        ("page", scrub.verified.page),
        ("segment-chunk", scrub.verified.segment_chunk),
    ] {
        rows.push(stats_row(
            schema,
            SCRUB_COLLECTION,
            Value::text(kind),
            "verified_objects",
            Value::UnsignedInteger(count),
        ));
    }
}

fn append_memory_budget_stats(
    rows: &mut Vec<UnifiedRecord>,
    schema: &Arc<Vec<Arc<str>>>,
    runtime: &RedDBRuntime,
    target: Option<&str>,
) {
    if target.is_some_and(|t| t != MEMORY_BUDGET_COLLECTION) {
        return;
    }
    runtime.refresh_memory_accounting();
    let budget = runtime.memory_budget();
    let accounting = runtime.memory_accounting();
    rows.push(stats_row(
        schema,
        MEMORY_BUDGET_COLLECTION,
        Value::Null,
        "resolved_bytes",
        Value::UnsignedInteger(budget.resolved_bytes),
    ));
    rows.push(stats_row(
        schema,
        MEMORY_BUDGET_COLLECTION,
        Value::Null,
        "source",
        Value::text(budget.source.as_str()),
    ));
    for usage in accounting.snapshot() {
        for (metric, value) in [
            ("share_bytes", usage.share_bytes),
            ("used_bytes", usage.used_bytes),
        ] {
            rows.push(stats_row(
                schema,
                MEMORY_BUDGET_COLLECTION,
                Value::text(usage.pool.as_str()),
                metric,
                Value::UnsignedInteger(value),
            ));
        }
    }
    let enforcement = accounting.enforcement_snapshot();
    push_uint_stats(
        rows,
        schema,
        MEMORY_BUDGET_COLLECTION,
        &[
            ("total_share_bytes", accounting.total_share_bytes()),
            ("total_used_bytes", accounting.total_used_bytes()),
            ("admissions_denied", enforcement.admissions_denied),
            (
                "pressure_reclamations_triggered",
                enforcement.pressure_reclamations_triggered,
            ),
            (
                "pressure_bytes_reclaimed",
                enforcement.pressure_bytes_reclaimed,
            ),
            ("high_water_bytes", enforcement.high_water_bytes),
        ],
    );
}

fn append_consolidation_thresholds(
    rows: &mut Vec<UnifiedRecord>,
    schema: &Arc<Vec<Arc<str>>>,
    target: Option<&str>,
) {
    use crate::storage::unified::manager::{
        CONSOLIDATION_ENTITIES_PER_TICK, CONSOLIDATION_FRAGMENTATION_RATIO,
        CONSOLIDATION_TOMBSTONE_RATIO,
    };
    if target.is_some_and(|t| t != CONSOLIDATION_COLLECTION) {
        return;
    }
    for (metric, value) in [
        (
            "tombstone_ratio_threshold",
            Value::Float(CONSOLIDATION_TOMBSTONE_RATIO),
        ),
        (
            "fragmentation_ratio_threshold",
            Value::Float(CONSOLIDATION_FRAGMENTATION_RATIO),
        ),
        (
            "entities_per_tick",
            Value::UnsignedInteger(CONSOLIDATION_ENTITIES_PER_TICK as u64),
        ),
    ] {
        rows.push(stats_row(
            schema,
            CONSOLIDATION_COLLECTION,
            Value::Null,
            metric,
            value,
        ));
    }
}

fn append_consolidation_stats(
    rows: &mut Vec<UnifiedRecord>,
    schema: &Arc<Vec<Arc<str>>>,
    store: &UnifiedStore,
    collection: &str,
) {
    let Some(manager) = store.get_collection(collection) else {
        return;
    };
    let c = manager.stats().consolidation;
    push_uint_stats(
        rows,
        schema,
        collection,
        &[
            ("consolidation_runs_started", c.runs_started),
            ("consolidation_runs_completed", c.runs_completed),
            ("consolidation_segments_merged", c.segments_merged),
            ("consolidation_tombstones_reclaimed", c.tombstones_reclaimed),
            ("consolidation_bytes_reclaimed", c.bytes_reclaimed),
        ],
    );
}

fn append_table_stats(
    rows: &mut Vec<UnifiedRecord>,
    schema: &Arc<Vec<Arc<str>>>,
    store: &UnifiedStore,
    collection: &str,
) {
    let Some(analyzed) =
        crate::storage::query::planner::stats_catalog::analyze_collection(store, collection)
    else {
        return;
    };
    push_uint_stats(
        rows,
        schema,
        collection,
        &[("row_count", analyzed.row_count)],
    );
    for column in &analyzed.columns {
        push_column_profile_stats(rows, schema, collection, column);
    }
}

/// Legacy positional records get names from the collection schema without
/// cloning their payloads. Explicit per-row names remain authoritative.
fn stats_row_field<'a>(
    row: &'a crate::storage::unified::entity::RowData,
    columns: Option<&[String]>,
    name: &str,
) -> Option<&'a Value> {
    row.get_field(name).or_else(|| {
        if row.named.is_none() && row.schema.is_none() {
            columns?
                .iter()
                .position(|column| column == name)
                .and_then(|index| row.columns.get(index))
        } else {
            None
        }
    })
}

fn append_document_stats(
    rows: &mut Vec<UnifiedRecord>,
    schema: &Arc<Vec<Arc<str>>>,
    store: &UnifiedStore,
    collection: &str,
) {
    let mut row_count = 0usize;
    let mut field_names = std::collections::BTreeSet::new();
    let mut key_counts = BTreeMap::<String, u64>::new();
    let mut type_counts = BTreeMap::<String, BTreeMap<&'static str, u64>>::new();

    let Some(manager) = store.get_collection(collection) else {
        return;
    };
    let column_schema = manager.column_schema();
    manager.for_each_entity(|entity| {
        let EntityData::Row(row) = &entity.data else {
            return true;
        };

        row_count += 1;
        for (name, _) in row.iter_fields() {
            if !field_names.contains(name) {
                field_names.insert(name.to_string());
            }
        }
        if row.named.is_none() && row.schema.is_none() {
            if let Some(columns) = &column_schema {
                field_names.extend(columns.iter().take(row.columns.len()).cloned());
            }
        }
        let body_fields = stats_row_field(row, column_schema.as_deref().map(Vec::as_slice), "body")
            .and_then(document_body_top_level_fields)
            .unwrap_or_default();

        for (name, value) in &body_fields {
            *key_counts.entry(name.clone()).or_default() += 1;
            *type_counts
                .entry(name.clone())
                .or_default()
                .entry(document_value_type_name(value))
                .or_default() += 1;
        }
        field_names.extend(body_fields.into_iter().map(|(name, _)| name));
        true
    });

    push_uint_stats(rows, schema, collection, &[("row_count", row_count as u64)]);
    for name in field_names {
        let column = crate::storage::query::planner::stats_catalog::analyze_column_scan(
            &name,
            row_count,
            |visit| {
                manager.for_each_entity(|entity| {
                    let EntityData::Row(row) = &entity.data else {
                        return true;
                    };
                    let cols = column_schema.as_deref().map(Vec::as_slice);
                    if let Some(value) = stats_row_field(row, cols, &name) {
                        visit(Some(value));
                    } else {
                        let body_fields = stats_row_field(row, cols, "body")
                            .and_then(document_body_top_level_fields)
                            .unwrap_or_default();
                        visit(body_fields.iter().find(|(f, _)| f == &name).map(|(_, v)| v));
                    }
                    true
                });
            },
        );
        push_column_profile_stats(rows, schema, collection, &column);
    }

    for (name, count) in key_counts {
        let coverage = if row_count == 0 {
            0.0
        } else {
            count as f64 / row_count as f64
        };
        rows.push(stats_row(
            schema,
            collection,
            Value::text(name.clone()),
            "coverage",
            Value::Float(coverage),
        ));
        if let Some(counts) = type_counts.remove(&name) {
            for (value_type, count) in counts {
                rows.push(stats_row(
                    schema,
                    collection,
                    Value::text(name.clone()),
                    &format!("type_count:{value_type}"),
                    Value::UnsignedInteger(count),
                ));
            }
        }
    }
}

fn append_kv_stats(
    rows: &mut Vec<UnifiedRecord>,
    schema: &Arc<Vec<Arc<str>>>,
    store: &UnifiedStore,
    collection: &str,
) {
    let (mut entry_count, mut total_key_bytes, mut total_value_bytes) = (0u64, 0u64, 0u64);
    let mut type_counts = BTreeMap::<&'static str, u64>::new();
    let Some(manager) = store.get_collection(collection) else {
        return;
    };
    let column_schema = manager.column_schema();
    manager.for_each_entity(|entity| {
        let EntityData::Row(row) = &entity.data else {
            return true;
        };
        let cols = column_schema.as_deref().map(Vec::as_slice);
        entry_count += 1;
        if let Some(Value::Text(key)) = stats_row_field(row, cols, "key") {
            total_key_bytes += key.len() as u64;
        }
        if let Some(value) = stats_row_field(row, cols, "value") {
            total_value_bytes += value_estimated_bytes(value);
            *type_counts.entry(value_type_name(value)).or_default() += 1;
        }
        true
    });
    push_uint_stats(
        rows,
        schema,
        collection,
        &[
            ("entry_count", entry_count),
            ("total_key_bytes", total_key_bytes),
            ("total_value_bytes", total_value_bytes),
        ],
    );
    for (value_type, count) in type_counts {
        rows.push(stats_row(
            schema,
            collection,
            Value::text(value_type),
            "value_type_count",
            Value::UnsignedInteger(count),
        ));
    }
}

fn append_graph_stats(
    rows: &mut Vec<UnifiedRecord>,
    schema: &Arc<Vec<Arc<str>>>,
    store: &UnifiedStore,
    collection: &str,
) {
    let (mut node_count, mut edge_count) = (0u64, 0u64);
    let (mut degree, mut node_labels, mut edge_labels) = (
        BTreeMap::<String, u64>::new(),
        BTreeMap::<String, u64>::new(),
        BTreeMap::<String, u64>::new(),
    );
    let Some(manager) = store.get_collection(collection) else {
        return;
    };
    manager.for_each_entity(|entity| {
        match &entity.kind {
            crate::storage::unified::EntityKind::GraphNode(node) => {
                node_count += 1;
                *node_labels.entry(node.node_type.clone()).or_default() += 1;
                degree.entry(node.label.clone()).or_default();
            }
            crate::storage::unified::EntityKind::GraphEdge(edge) => {
                edge_count += 1;
                *edge_labels.entry(edge.label.clone()).or_default() += 1;
                *degree.entry(edge.from_node.clone()).or_default() += 1;
                *degree.entry(edge.to_node.clone()).or_default() += 1;
            }
            _ => {}
        }
        true
    });
    let max_degree = degree.values().copied().max().unwrap_or(0);
    let avg_degree = degree
        .values()
        .sum::<u64>()
        .checked_div(node_count)
        .unwrap_or(0);
    push_uint_stats(
        rows,
        schema,
        collection,
        &[
            ("node_count", node_count),
            ("edge_count", edge_count),
            ("max_degree", max_degree),
            ("avg_degree", avg_degree),
        ],
    );
    for (metric, labels) in [
        ("node_label_count", node_labels),
        ("edge_label_count", edge_labels),
    ] {
        for (label, count) in labels {
            rows.push(stats_row(
                schema,
                collection,
                Value::text(label),
                metric,
                Value::UnsignedInteger(count),
            ));
        }
    }
}

fn append_vector_stats(
    rows: &mut Vec<UnifiedRecord>,
    schema: &Arc<Vec<Arc<str>>>,
    store: &UnifiedStore,
    collection: &str,
    declared_dimension: Option<usize>,
    declared_metric: Option<crate::storage::engine::distance::DistanceMetric>,
) {
    let (mut vector_count, mut hybrid_count, mut observed_dimension) = (0u64, 0u64, None);
    let Some(manager) = store.get_collection(collection) else {
        return;
    };
    manager.for_each_entity(|entity| {
        let EntityData::Vector(vector) = &entity.data else {
            return true;
        };
        vector_count += 1;
        observed_dimension.get_or_insert_with(|| vector.dimension());
        if vector.is_hybrid() {
            hybrid_count += 1;
        }
        true
    });
    push_uint_stats(
        rows,
        schema,
        collection,
        &[
            ("vector_count", vector_count),
            (
                "dimension",
                declared_dimension.or(observed_dimension).unwrap_or(0) as u64,
            ),
        ],
    );
    if let Some(metric) = declared_metric {
        rows.push(stats_row(
            schema,
            collection,
            Value::Null,
            "distance_metric",
            Value::text(distance_metric_name(metric)),
        ));
    }
    push_uint_stats(
        rows,
        schema,
        collection,
        &[("hybrid_vector_count", hybrid_count)],
    );
}

fn append_queue_stats(
    rows: &mut Vec<UnifiedRecord>,
    schema: &Arc<Vec<Arc<str>>>,
    store: &UnifiedStore,
    collection: &str,
) {
    let (
        mut message_count,
        mut pending_count,
        mut delivered_count,
        mut acked_count,
        mut max_attempts,
    ) = (0u64, 0u64, 0u64, 0u64, 0u64);
    let Some(manager) = store.get_collection(collection) else {
        return;
    };
    manager.for_each_entity(|entity| {
        let EntityData::QueueMessage(message) = &entity.data else {
            return true;
        };
        message_count += 1;
        max_attempts = max_attempts.max(message.attempts as u64);
        if message.acked {
            acked_count += 1;
        } else if message.attempts == 0 {
            pending_count += 1;
        } else {
            delivered_count += 1;
        }
        true
    });
    push_uint_stats(
        rows,
        schema,
        collection,
        &[
            ("message_count", message_count),
            ("pending_count", pending_count),
            ("delivered_count", delivered_count),
            ("acked_count", acked_count),
            ("max_attempts_seen", max_attempts),
        ],
    );
}

fn append_timeseries_stats(
    rows: &mut Vec<UnifiedRecord>,
    schema: &Arc<Vec<Arc<str>>>,
    store: &UnifiedStore,
    collection: &str,
) {
    let mut point_count = 0u64;
    let mut series_keys = std::collections::BTreeSet::<String>::new();
    let mut metric_counts = BTreeMap::<String, u64>::new();
    let (mut oldest, mut newest) = (None::<u64>, None::<u64>);
    let Some(manager) = store.get_collection(collection) else {
        return;
    };
    manager.for_each_entity(|entity| {
        let EntityData::TimeSeries(point) = &entity.data else {
            return true;
        };
        point_count += 1;
        series_keys.insert(timeseries_series_key(&point.metric, &point.tags));
        *metric_counts.entry(point.metric.clone()).or_default() += 1;
        oldest = Some(oldest.map_or(point.timestamp_ns, |c| c.min(point.timestamp_ns)));
        newest = Some(newest.map_or(point.timestamp_ns, |c| c.max(point.timestamp_ns)));
        true
    });
    push_uint_stats(
        rows,
        schema,
        collection,
        &[
            ("point_count", point_count),
            ("series_count", series_keys.len() as u64),
        ],
    );
    rows.push(stats_row(
        schema,
        collection,
        Value::Null,
        "oldest_timestamp_ns",
        opt_uint(oldest),
    ));
    rows.push(stats_row(
        schema,
        collection,
        Value::Null,
        "newest_timestamp_ns",
        opt_uint(newest),
    ));
    for (metric, count) in metric_counts {
        rows.push(stats_row(
            schema,
            collection,
            Value::text(metric),
            "metric_point_count",
            Value::UnsignedInteger(count),
        ));
    }
}

fn stats_row(
    schema: &Arc<Vec<Arc<str>>>,
    collection: &str,
    entity: Value,
    metric: &str,
    value: Value,
) -> UnifiedRecord {
    UnifiedRecord::with_schema(
        Arc::clone(schema),
        vec![Value::text(collection), entity, Value::text(metric), value],
    )
}

fn value_type_name(value: &Value) -> &'static str {
    match value {
        Value::Null => "null",
        Value::Integer(_) => "integer",
        Value::UnsignedInteger(_) => "unsigned_integer",
        Value::Float(_) => "float",
        Value::Text(_) => "text",
        Value::Blob(_) => "blob",
        Value::Boolean(_) => "boolean",
        Value::Timestamp(_) => "timestamp",
        Value::Duration(_) => "duration",
        Value::IpAddr(_) => "ipaddr",
        Value::MacAddr(_) => "macaddr",
        Value::Vector(_) => "vector",
        Value::Json(_) => "json",
        Value::Array(_) => "array",
        _ => "other",
    }
}

fn document_value_type_name(value: &Value) -> &'static str {
    match value {
        Value::Json(bytes) => match crate::json::from_slice::<crate::json::Value>(bytes) {
            Ok(crate::json::Value::Array(_)) => "array",
            Ok(crate::json::Value::Object(_)) => "object",
            _ => "json",
        },
        Value::Array(_) => "array",
        other => value_type_name(other),
    }
}

fn document_body_top_level_fields(value: &Value) -> Option<Vec<(String, Value)>> {
    let bytes = match value {
        Value::Json(bytes) => bytes.as_slice(),
        Value::Text(text) => text.as_bytes(),
        _ => return None,
    };
    if let Some(fields) = crate::document_body::body_fields(bytes) {
        return Some(fields);
    }
    let crate::json::Value::Object(map) = crate::json::from_slice(bytes).ok()? else {
        return None;
    };
    Some(
        map.iter()
            .filter_map(|(key, value)| {
                crate::application::entity::json_to_storage_value(value)
                    .ok()
                    .map(|value| (key.clone(), value))
            })
            .collect(),
    )
}

fn value_estimated_bytes(value: &Value) -> u64 {
    match value {
        Value::Null => 0,
        Value::Integer(value) => value.to_string().len() as u64,
        Value::UnsignedInteger(value) => value.to_string().len() as u64,
        Value::Float(value) => value.to_string().len() as u64,
        Value::Boolean(value) => value.to_string().len() as u64,
        Value::Text(value) => value.len() as u64,
        Value::Blob(value) | Value::Json(value) => value.len() as u64,
        Value::Vector(value) => (value.len() * std::mem::size_of::<f32>()) as u64,
        Value::Array(values) => values.iter().map(value_estimated_bytes).sum(),
        _ => format!("{value:?}").len() as u64,
    }
}

fn timeseries_series_key(metric: &str, tags: &std::collections::HashMap<String, String>) -> String {
    let mut key = metric.to_string();
    for (name, value) in tags.iter().collect::<BTreeMap<_, _>>() {
        key.push('|');
        key.push_str(name);
        key.push('=');
        key.push_str(value);
    }
    key
}

/// Extract the single collection targeted by a `collection = '<name>'`
/// equality filter (as produced by `SHOW STATS <name>`). Returns `None`
/// for any other shape so the caller profiles every visible row table.
fn stats_target_collection(query: &TableQuery) -> Option<String> {
    match effective_table_filter(query).as_ref() {
        Some(Filter::Compare {
            field: FieldRef::TableColumn { column, .. },
            op: CompareOp::Eq,
            value: Value::Text(collection),
        }) if column == "collection" => Some(collection.to_string()),
        _ => None,
    }
}

fn most_common_values(
    mcv: Option<&crate::storage::query::planner::MostCommonValues>,
) -> Vec<Value> {
    use crate::storage::query::planner::ColumnValue;
    let Some(mcv) = mcv else {
        return Vec::new();
    };
    mcv.values
        .iter()
        .take(STATS_MCV_LIMIT)
        .map(|(value, _freq)| match value {
            ColumnValue::Int(v) => Value::Integer(*v),
            ColumnValue::Float(v) => Value::Float(*v),
            ColumnValue::Text(v) => Value::text(v.clone()),
        })
        .collect()
}

pub(super) fn columns_snapshot(
    runtime: &RedDBRuntime,
    frame: &dyn crate::runtime::statement_frame::ReadFrame,
    visible_collections: Option<&HashSet<String>>,
) -> RedDBResult<Vec<UnifiedRecord>> {
    let db = runtime.db();
    let mut records = Vec::new();
    let schema = schema_arc(VirtualTableKind::Columns.columns());
    let snapshot = runtime.try_catalog()?;
    let contracts = db.collection_contracts();
    let contracts_by_name: HashMap<_, _> = contracts
        .iter()
        .map(|contract| (contract.name.as_str(), contract))
        .collect();

    for collection in snapshot.collections {
        if !collection_is_visible(&collection.name, visible_collections)
            || !catalog_collection_visible(runtime, frame.effective_scope(), &collection.name)
        {
            continue;
        }
        let Some(contract) = contracts_by_name.get(collection.name.as_str()).copied() else {
            continue;
        };

        if !contract.declared_columns.is_empty() {
            records.extend(contract.declared_columns.iter().map(|column| {
                column_record(
                    &schema,
                    &collection.name,
                    &column.name,
                    declared_column_type(column),
                    !(column.not_null || column.primary_key),
                    column.default.as_deref(),
                    column.primary_key,
                    column.unique || column.primary_key,
                    column.description.as_deref(),
                    column.description_generated,
                )
            }));
        } else if collection.model == CollectionModel::Document
            || contract.declared_model == CollectionModel::Document
        {
            records.extend(infer_document_columns(runtime, &collection.name, &schema));
        }
    }

    if frame.identity().is_some() {
        records.retain(|row| {
            let (Some(Value::Text(collection)), Some(Value::Text(field))) =
                (row.get("collection"), row.get("name"))
            else {
                return false;
            };
            let mut select = TableQuery::new(collection);
            select.columns.push(Projection::Column(field.to_string()));
            runtime
                .check_table_column_projection_authz(&select, frame)
                .is_ok()
        });
    }
    Ok(records)
}

#[allow(clippy::too_many_arguments)]
fn column_record(
    schema: &Arc<Vec<Arc<str>>>,
    collection: &str,
    name: &str,
    data_type: String,
    nullable: bool,
    default_value: Option<&str>,
    is_primary_key: bool,
    is_unique: bool,
    description: Option<&str>,
    description_generated: bool,
) -> UnifiedRecord {
    record(
        schema,
        vec![
            Value::text(collection),
            Value::text(name),
            Value::text(data_type),
            Value::Boolean(nullable),
            opt_text(default_value),
            Value::Boolean(is_primary_key),
            Value::Boolean(is_unique),
            opt_text(description),
            Value::Boolean(description_generated),
        ],
    )
}

#[derive(Debug, Clone)]
struct InferredColumn {
    data_type: Option<DataType>,
    seen: usize,
    saw_null: bool,
}

fn infer_document_columns(
    runtime: &RedDBRuntime,
    collection: &str,
    schema: &Arc<Vec<Arc<str>>>,
) -> Vec<UnifiedRecord> {
    let mut fields: BTreeMap<String, InferredColumn> = BTreeMap::new();
    let mut document_count = 0usize;
    let Some(manager) = runtime.db().store().get_collection(collection) else {
        return Vec::new();
    };
    let snapshot = crate::runtime::execution_context::capture_current_snapshot();
    let mut policies = HashMap::new();
    manager.for_each_entity(|entity| {
        if !runtime.search_entity_allowed(collection, entity, snapshot.as_ref(), &mut policies) {
            return true;
        }
        let EntityData::Row(row) = &entity.data else {
            return true;
        };
        if !row
            .iter_fields()
            .any(|(name, value)| name == "body" && matches!(value, Value::Json(_) | Value::Text(_)))
        {
            return true;
        }
        document_count += 1;
        let mut observe = |name: &str, value: &Value| {
            let entry = fields.entry(name.to_string()).or_insert(InferredColumn {
                data_type: None,
                seen: 0,
                saw_null: false,
            });
            entry.seen += 1;
            if value.is_null() {
                entry.saw_null = true;
                return;
            }
            let vt = value.data_type();
            entry.data_type = match entry.data_type {
                None => Some(vt),
                Some(existing) if existing == vt => Some(existing),
                Some(_) => Some(DataType::Unknown),
            };
        };
        for (name, value) in row.iter_fields() {
            observe(name, value);
        }
        if let Some(Value::Json(bytes)) = row.get_field("body") {
            if let Some(body_fields) = crate::document_body::body_fields(bytes) {
                for (name, value) in &body_fields {
                    observe(name, value);
                }
            }
        }
        true
    });

    if document_count == 0 {
        return Vec::new();
    }
    fields
        .into_iter()
        .map(|(name, inferred)| {
            let data_type = inferred
                .data_type
                .filter(|dt| *dt != DataType::Unknown)
                .map(|dt| dt.to_string())
                .unwrap_or_else(|| "UNKNOWN".to_string());
            column_record(
                schema,
                collection,
                &name,
                data_type,
                inferred.saw_null || inferred.seen < document_count,
                None,
                false,
                false,
                None,
                false,
            )
        })
        .collect()
}

#[cfg(test)]
mod scoped_stats_memory_tests {
    use super::*;
    use crate::storage::no_malloc_hot_paths::measure_allocations;

    #[test]
    fn memory_budget_stats_do_not_materialize_unrelated_wal_payloads() {
        let directory = tempfile::tempdir().expect("stats fixture");
        let runtime = RedDBRuntime::with_options(
            crate::RedDBOptions::persistent(directory.path().join("stats.rdb"))
                .with_memory_budget(128 * 1024 * 1024),
        )
        .expect("persistent runtime");
        runtime
            .execute_query("CREATE TABLE stats_payload (payload TEXT)")
            .expect("table");
        runtime.checkpoint().expect("initial checkpoint");
        let observe = || {
            runtime
                .execute_query(
                    "SELECT entity, metric, value FROM red.stats WHERE collection = 'red.memory_budget'",
                )
                .expect("memory counters")
        };
        observe();
        let (before, baseline) = measure_allocations(observe);
        // Repeated bytes compress away in the native WAL. Keep this fixture
        // deterministic while forcing a genuinely large encoded payload.
        let mut state = 0x6a09_e667_f3bc_c909u64;
        let payload: String = (0..2 * 1024 * 1024)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                char::from(b'!' + u8::try_from(state >> 58).expect("six random bits"))
            })
            .collect();
        runtime
            .execute_query_with_params(
                "INSERT INTO stats_payload (payload) VALUES ($1)",
                &[Value::text(payload)],
            )
            .expect("large pending WAL record");
        assert!(
            runtime
                .db()
                .embedded_pending_wal_records()
                .expect("native WAL")
                > 0
        );
        let (after, measured) = measure_allocations(observe);
        assert_eq!(before.result.records.len(), after.result.records.len());
        eprintln!(
            "memory budget stats allocation bytes: {} -> {}",
            baseline.allocated_bytes, measured.allocated_bytes
        );
        assert!(
            measured.allocated_bytes <= baseline.allocated_bytes + 256 * 1024,
            "memory counters must not materialize unrelated WAL payloads: {baseline:?} -> {measured:?}"
        );
    }

    #[test]
    fn collection_stats_do_not_clone_unrelated_database_rows() {
        let store = UnifiedStore::new();
        store.create_collection("target").expect("target");
        store.create_collection("unrelated").expect("unrelated");
        let schema = schema_arc(VirtualTableKind::Stats.columns());
        let observe = || {
            let mut rows = Vec::new();
            append_document_stats(&mut rows, &schema, &store, "target");
            append_kv_stats(&mut rows, &schema, &store, "target");
            append_graph_stats(&mut rows, &schema, &store, "target");
            append_vector_stats(&mut rows, &schema, &store, "target", None, None);
            append_queue_stats(&mut rows, &schema, &store, "target");
            append_timeseries_stats(&mut rows, &schema, &store, "target");
            rows
        };
        let (before, baseline) = measure_allocations(observe);
        let manager = store.get_collection("unrelated").expect("manager");
        for id in 1..=2048 {
            manager
                .insert(crate::storage::UnifiedEntity::table_row(
                    crate::storage::EntityId::new(id),
                    "unrelated",
                    id,
                    (0..16).map(reddb_types::Value::Integer).collect(),
                ))
                .expect("unrelated row");
        }
        let (after, measured) = measure_allocations(observe);
        assert_eq!(format!("{before:?}"), format!("{after:?}"));
        eprintln!(
            "stats allocation bytes: {} -> {}",
            baseline.allocated_bytes, measured.allocated_bytes
        );
        assert!(measured.allocated_bytes <= baseline.allocated_bytes + 65536,
            "profiling one collection must not allocate copies of every other collection: {baseline:?} -> {measured:?}");
    }

    #[test]
    fn document_observation_does_not_clone_payloads_to_infer_types() {
        let observe = |payload_bytes| {
            let runtime =
                RedDBRuntime::with_options(crate::RedDBOptions::in_memory()).expect("runtime");
            runtime
                .execute_query("CREATE DOCUMENT target")
                .expect("document");
            let manager = runtime
                .db()
                .store()
                .get_collection("target")
                .expect("manager");
            for id in 1..=128 {
                let mut entity = crate::storage::UnifiedEntity::table_row(
                    crate::storage::EntityId::new(id),
                    "target",
                    id,
                    vec![],
                );
                entity.data =
                    EntityData::Row(crate::storage::unified::entity::RowData::with_names(
                        vec![
                            Value::Json(br#"{"retained":7}"#.to_vec()),
                            Value::Blob(vec![7; payload_bytes]),
                        ],
                        vec!["body".into(), "attachment".into()],
                    ));
                manager.insert(entity).expect("document row");
            }
            let visible = HashSet::from(["target".to_string()]);
            measure_allocations(|| {
                let mut stats = Vec::new();
                let schema = schema_arc(VirtualTableKind::Stats.columns());
                append_document_stats(&mut stats, &schema, runtime.db().store().as_ref(), "target");
                let documents = crate::runtime::red_schema::model_views::documents_snapshot(
                    &runtime,
                    None,
                    Some(&visible),
                )
                .expect("document catalog");
                assert_eq!(documents.len(), 1);
                assert_eq!(
                    documents[0].get("document_count"),
                    Some(&Value::UnsignedInteger(128))
                );
                assert_eq!(
                    documents[0].get("inferred_field_count"),
                    Some(&Value::UnsignedInteger(2))
                );
                (
                    columns_snapshot(&runtime, &runtime.ai_scope(), Some(&visible))
                        .expect("column catalog"),
                    stats,
                )
            })
        };
        let (before, baseline) = observe(0);
        let (after, measured) = observe(64 * 1024);
        assert_eq!(format!("{before:?}"), format!("{after:?}"));
        eprintln!(
            "document catalog allocation bytes: {} -> {}",
            baseline.allocated_bytes, measured.allocated_bytes
        );
        assert!(measured.allocated_bytes <= baseline.allocated_bytes + 65536,
            "document catalog observation must not copy stored payloads: {baseline:?} -> {measured:?}");
    }
}

#[cfg(test)]
fn seed_bounded_persistent_fixture(
    file_name: &str,
    setup_sql: &[&str],
) -> (tempfile::TempDir, RedDBRuntime) {
    let directory = tempfile::tempdir().expect("introspection fixture");
    let options = crate::RedDBOptions::persistent(directory.path().join(file_name))
        .with_memory_budget(64 * 1024 * 1024)
        .with_bounded_disk_residency(true);
    {
        let runtime = RedDBRuntime::with_options(options.clone()).expect("seed runtime");
        for sql in setup_sql {
            runtime.execute_query(sql).expect(sql);
        }
        let store = runtime.db().store();
        store
            .create_collection("unrelated_payloads")
            .expect("unrelated collection");
        for id in 1..=4_096 {
            store
                .insert(
                    "unrelated_payloads",
                    crate::storage::UnifiedEntity::table_row(
                        crate::storage::EntityId::new(1_000_000 + id),
                        "unrelated_payloads",
                        id,
                        vec![Value::text(format!("payload-{id:08}-{}", "x".repeat(512)))],
                    ),
                )
                .expect("unrelated payload");
        }
        runtime.checkpoint().expect("persist fixture");
    }
    (
        directory,
        RedDBRuntime::with_options(options).expect("cold reopen"),
    )
}

#[cfg(test)]
mod scoped_index_introspection_io_tests {
    use super::*;
    use crate::storage::engine::pager::measure_pager_read_bytes;

    #[test]
    fn show_indexes_on_does_not_read_unrelated_collection_payloads() {
        let (_dir, runtime) = seed_bounded_persistent_fixture(
            "indexes.rdb",
            &[
                "CREATE TABLE target (id INT, value TEXT)",
                "CREATE INDEX target_value_idx ON target (value) USING HASH",
            ],
        );
        let (result, read_bytes) = measure_pager_read_bytes(|| {
            runtime
                .execute_query("SHOW INDEXES ON target")
                .expect("target index introspection")
        });
        assert!(
            result
                .result
                .records
                .iter()
                .any(|r| r.get("name") == Some(&Value::text("target_value_idx"))),
            "target index remains visible"
        );
        assert!(
            read_bytes <= 64 * 1024,
            "SHOW INDEXES ON target read {read_bytes} bytes from unrelated payloads"
        );
    }
}

#[cfg(test)]
mod scoped_collection_introspection_io_tests {
    use super::*;
    use crate::storage::engine::pager::measure_pager_read_bytes;

    fn persistent_fixture() -> (tempfile::TempDir, RedDBRuntime) {
        seed_bounded_persistent_fixture(
            "collections.rdb",
            &[
                "CREATE TABLE target (id INT, value TEXT)",
                "INSERT INTO target (id, value) VALUES (1, 'kept')",
            ],
        )
    }

    #[test]
    fn filtered_red_collections_does_not_read_unrelated_collection_pages() {
        let (_directory, runtime) = persistent_fixture();
        let (result, read_bytes) = measure_pager_read_bytes(|| {
            runtime
                .execute_query(
                    "SELECT name, on_disk_bytes FROM red.collections WHERE name IN ('target')",
                )
                .expect("target collection introspection")
        });
        assert_eq!(result.result.records.len(), 1);
        assert_eq!(
            result.result.records[0].get("name"),
            Some(&Value::text("target"))
        );
        assert!(
            read_bytes <= 64 * 1024,
            "filtered red.collections read {read_bytes} bytes"
        );
    }

    #[test]
    fn statements_naming_one_table_do_not_read_unrelated_collection_pages() {
        let (_directory, runtime) = persistent_fixture();
        for sql in ["SHOW CREATE TABLE target", "DESCRIBE target"] {
            let (result, read_bytes) =
                measure_pager_read_bytes(|| runtime.execute_query(sql).expect(sql));
            assert!(!result.result.records.is_empty(), "{sql} answers");
            assert!(read_bytes <= 64 * 1024, "{sql} read {read_bytes} bytes");
        }
        for (sql, expected) in [
            ("SHOW CREATE TABLE absent", "COLLECTION_NOT_FOUND"),
            ("DESCRIBE absent", "COLLECTION_NOT_FOUND"),
            ("SHOW CREATE TABLE unrelated_payloads", "NOT_APPLICABLE"),
            ("DESCRIBE unrelated_payloads", "NOT_APPLICABLE"),
        ] {
            let error = runtime.execute_query(sql).expect_err(sql).to_string();
            assert!(error.contains(expected), "{sql}: {error}");
        }
    }

    #[test]
    fn unfiltered_red_collections_counts_rows_without_reading_payload_pages() {
        let (_directory, runtime) = persistent_fixture();
        let (result, read_bytes) = measure_pager_read_bytes(|| {
            runtime
                .execute_query("SELECT name, entities FROM red.collections")
                .expect("collection listing")
        });
        let entities = |name: &str| {
            result
                .result
                .records
                .iter()
                .find(|r| r.get("name") == Some(&Value::text(name)))
                .and_then(|r| r.get("entities").cloned())
        };
        assert_eq!(entities("target"), Some(Value::UnsignedInteger(1)));
        assert_eq!(
            entities("unrelated_payloads"),
            Some(Value::UnsignedInteger(4_096))
        );
        assert!(
            read_bytes <= 64 * 1024,
            "listing red.collections read {read_bytes} bytes"
        );
    }

    #[test]
    fn projected_red_collections_does_not_measure_unrequested_disk_bytes() {
        let (_directory, runtime) = persistent_fixture();
        let (result, read_bytes) = measure_pager_read_bytes(|| {
            runtime
                .execute_query("SELECT name FROM red.collections WHERE name = 'target'")
                .expect("projected collection introspection")
        });
        assert_eq!(result.result.records.len(), 1);
        assert_eq!(
            result.result.records[0].get("name"),
            Some(&Value::text("target"))
        );
        assert!(
            read_bytes <= 64 * 1024,
            "projected red.collections read {read_bytes} bytes"
        );
    }

    #[test]
    fn selected_large_red_collection_bounds_synchronous_disk_accounting() {
        let (_directory, runtime) = persistent_fixture();
        let (result, read_bytes) = measure_pager_read_bytes(|| {
            runtime
                .execute_query(
                    "SELECT name, entities, segments, indices, in_memory_bytes, on_disk_bytes \
                     FROM red.collections WHERE name = 'unrelated_payloads'",
                )
                .expect("large collection introspection")
        });
        assert_eq!(result.result.records.len(), 1);
        assert_eq!(
            result.result.records[0].get("name"),
            Some(&Value::text("unrelated_payloads"))
        );
        assert_eq!(
            result.result.records[0].get("on_disk_bytes"),
            Some(&Value::Null),
            "large trees must report unknown rather than synchronously walking every page"
        );
        assert!(
            read_bytes <= 2 * 1024 * 1024,
            "large red.collections disk accounting read {read_bytes} bytes"
        );
    }

    #[test]
    fn selected_legacy_collection_still_observes_payload_when_model_is_requested() {
        let (_directory, runtime) = persistent_fixture();
        let result = runtime
            .execute_query(
                "SELECT name, model FROM red.collections WHERE name = 'unrelated_payloads'",
            )
            .expect("legacy model introspection");
        assert_eq!(result.result.records.len(), 1);
        assert_eq!(
            result.result.records[0].get("model"),
            Some(&Value::text("table"))
        );
    }
}
