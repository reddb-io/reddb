//! Schema / catalog introspection `red.*` snapshot builders.
//!
//! Extracted from the `red_schema` dispatcher (issue #1640). Serves
//! `red.collections`, `red.columns`, `red.describe`, `red.show_create`,
//! `red.show_indexes`, `red.indices`, and `red.stats`, along with the
//! DDL renderers and document-column inference that back them.

use super::helpers::*;
use super::*;

pub(super) fn sketches_snapshot(runtime: &RedDBRuntime) -> Vec<UnifiedRecord> {
    let schema = Arc::new(
        SKETCH_COLUMNS
            .iter()
            .map(|name| Arc::<str>::from(*name))
            .collect::<Vec<_>>(),
    );
    runtime
        .list_sketch_entries()
        .into_iter()
        .map(|(name, kind, estimate, memory_bytes, parameters)| {
            UnifiedRecord::with_schema(
                Arc::clone(&schema),
                vec![
                    Value::text(name),
                    Value::text(kind),
                    Value::UnsignedInteger(estimate),
                    Value::UnsignedInteger(memory_bytes),
                    Value::text(parameters),
                ],
            )
        })
        .collect()
}

pub(super) fn indices_snapshot(
    runtime: &RedDBRuntime,
    visible_collections: Option<&std::collections::HashSet<String>>,
) -> RedDBResult<Vec<UnifiedRecord>> {
    let snapshot = runtime.try_catalog()?;
    let schema = Arc::new(
        INDEX_COLUMNS
            .iter()
            .map(|name| Arc::<str>::from(*name))
            .collect::<Vec<_>>(),
    );
    let mut rows = Vec::new();
    let mut seen = std::collections::HashSet::new();

    for status in snapshot.index_statuses {
        if !index_collection_visible(status.collection.as_deref(), visible_collections) {
            continue;
        }
        seen.insert((status.collection.clone(), status.name.clone()));
        rows.push(index_status_record(Arc::clone(&schema), status));
    }

    for collection in snapshot.collections {
        if !visible_collections.is_none_or(|visible| visible.contains(&collection.name)) {
            continue;
        }
        for index in runtime.index_store_ref().list_indices(&collection.name) {
            let key = (Some(index.collection.clone()), index.name.clone());
            if !seen.insert(key) {
                continue;
            }
            rows.push(UnifiedRecord::with_schema(
                Arc::clone(&schema),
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
    visible_collections: Option<&std::collections::HashSet<String>>,
) -> RedDBResult<Vec<UnifiedRecord>> {
    let schema = Arc::new(
        SHOW_INDEX_COLUMNS
            .iter()
            .map(|name| Arc::<str>::from(*name))
            .collect::<Vec<_>>(),
    );
    let mut rows = Vec::new();

    for index in runtime.index_store_ref().list_all_indices() {
        if !collection_is_visible(&index.collection, visible_collections) {
            continue;
        }
        let entries_indexed = runtime.index_store_ref().entries_indexed(&index);
        rows.push(UnifiedRecord::with_schema(
            Arc::clone(&schema),
            vec![
                Value::text(index.name),
                Value::text(index.collection),
                Value::Array(
                    index
                        .columns
                        .into_iter()
                        .map(|value| Value::text(value.as_str()))
                        .collect(),
                ),
                Value::text(render_index_method_for_ddl(index.method)),
                Value::Boolean(index.unique),
                entries_indexed
                    .map(Value::UnsignedInteger)
                    .unwrap_or(Value::Null),
            ],
        ));
    }

    Ok(rows)
}

fn index_status_record(
    schema: Arc<Vec<Arc<str>>>,
    status: crate::catalog::CatalogIndexStatus,
) -> UnifiedRecord {
    UnifiedRecord::with_schema(
        schema,
        vec![
            status
                .collection
                .map(|value| Value::text(value.as_str()))
                .unwrap_or(Value::Null),
            Value::text(status.name),
            Value::text(status.kind),
            Value::Boolean(status.declared),
            Value::Boolean(status.operational),
            Value::Boolean(status.enabled),
            status
                .build_state
                .map(|value| Value::text(value.as_str()))
                .unwrap_or(Value::Null),
            Value::Boolean(status.in_sync),
            Value::Boolean(status.queryable),
            Value::Boolean(status.requires_rebuild),
        ],
    )
}

fn index_collection_visible(
    collection: Option<&str>,
    visible_collections: Option<&std::collections::HashSet<String>>,
) -> bool {
    visible_collections
        .is_none_or(|visible| collection.is_some_and(|collection| visible.contains(collection)))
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

pub(super) fn describe_snapshot(
    runtime: &RedDBRuntime,
    visible_collections: Option<&HashSet<String>>,
    query: &TableQuery,
) -> RedDBResult<Vec<UnifiedRecord>> {
    let collection = describe_target_collection(query)?;
    let db = runtime.db();
    // Only the named collection: the whole catalog decodes every stored row.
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
        .find(|contract| contract.name == collection)
    else {
        return Err(RedDBError::Query(format!(
            "NOT_APPLICABLE: DESCRIBE {collection} has no declared column schema"
        )));
    };
    if contract.declared_columns.is_empty() {
        return Err(RedDBError::Query(format!(
            "NOT_APPLICABLE: DESCRIBE {collection} has no declared column schema"
        )));
    }

    let schema = Arc::new(
        DESCRIBE_COLUMNS
            .iter()
            .map(|name| Arc::<str>::from(*name))
            .collect::<Vec<_>>(),
    );
    let indexed_columns = runtime.index_store_ref().indexed_columns_set(&collection);
    Ok(contract
        .declared_columns
        .iter()
        .map(|column| {
            UnifiedRecord::with_schema(
                Arc::clone(&schema),
                vec![
                    Value::text(column.name.clone()),
                    Value::text(
                        column
                            .sql_type
                            .as_ref()
                            .map(ToString::to_string)
                            .unwrap_or_else(|| column.data_type.clone()),
                    ),
                    Value::Boolean(!(column.not_null || column.primary_key)),
                    column
                        .default
                        .as_deref()
                        .map(Value::text)
                        .unwrap_or(Value::Null),
                    Value::Boolean(indexed_columns.contains(&column.name)),
                ],
            )
        })
        .collect())
}

fn describe_target_collection(query: &TableQuery) -> RedDBResult<String> {
    match query.filter.as_ref() {
        Some(Filter::Compare {
            field: FieldRef::TableColumn { column, .. },
            op: CompareOp::Eq,
            value: Value::Text(collection),
        }) if column == "collection" => Ok(collection.to_string()),
        _ => Err(RedDBError::Query(
            "DESCRIBE requires a collection name".to_string(),
        )),
    }
}

pub(super) fn show_create_snapshot(
    runtime: &RedDBRuntime,
    visible_collections: Option<&HashSet<String>>,
    query: &TableQuery,
) -> RedDBResult<Vec<UnifiedRecord>> {
    let collection = show_create_target_collection(query)?;
    let db = runtime.db();
    // Only the named collection: the whole catalog decodes every stored row.
    let catalog_entry = runtime
        .try_catalog_for_collections(Some(&HashSet::from([collection.clone()])), true)?
        .collections
        .into_iter()
        .find(|entry| entry.name == collection);
    let Some(catalog_entry) = catalog_entry else {
        return Err(RedDBError::Query(format!(
            "COLLECTION_NOT_FOUND: {collection}"
        )));
    };
    if !collection_is_visible(&collection, visible_collections) {
        return Err(RedDBError::Query(format!(
            "COLLECTION_NOT_FOUND: {collection}"
        )));
    }
    if catalog_entry.model != CollectionModel::TABLE {
        return Err(RedDBError::Query(format!(
            "NOT_APPLICABLE: SHOW CREATE TABLE {collection} is only supported for table collections"
        )));
    }

    let contracts = db.collection_contracts();
    let Some(contract) = contracts
        .iter()
        .find(|contract| contract.name == collection)
    else {
        return Err(RedDBError::Query(format!(
            "NOT_APPLICABLE: SHOW CREATE TABLE {collection} has no declared column schema"
        )));
    };
    if contract.declared_columns.is_empty() {
        return Err(RedDBError::Query(format!(
            "NOT_APPLICABLE: SHOW CREATE TABLE {collection} has no declared column schema"
        )));
    }

    let ddl = render_show_create_table_ddl(
        contract,
        runtime.index_store_ref().list_indices(&collection),
    );
    let schema = Arc::new(
        SHOW_CREATE_COLUMNS
            .iter()
            .map(|name| Arc::<str>::from(*name))
            .collect::<Vec<_>>(),
    );
    Ok(vec![UnifiedRecord::with_schema(
        schema,
        vec![Value::text(ddl)],
    )])
}

fn show_create_target_collection(query: &TableQuery) -> RedDBResult<String> {
    match query.filter.as_ref() {
        Some(Filter::Compare {
            field: FieldRef::TableColumn { column, .. },
            op: CompareOp::Eq,
            value: Value::Text(collection),
        }) if column == "collection" => Ok(collection.to_string()),
        _ => Err(RedDBError::Query(
            "SHOW CREATE TABLE requires a table name".to_string(),
        )),
    }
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
    let mut with_opts = Vec::new();
    if let Some(description) = &contract.description {
        with_opts.push(format!(
            "DESCRIPTION = '{}'",
            description.replace('\'', "''")
        ));
    }
    if contract.schema_mode == crate::catalog::SchemaMode::Dynamic {
        with_opts.push("SCHEMA_MODE = 'dynamic'".to_string());
    }
    if !with_opts.is_empty() {
        create.push_str(&format!(" WITH ({})", with_opts.join(", ")));
    }
    if contract.schema_mode == crate::catalog::SchemaMode::Strict {
        create.push_str(" STRICT");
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

/// The collections a filter allows, when `column` holds their name. `None`: any.
fn collection_name_candidates_from_filter(
    filter: &Filter,
    column: &str,
) -> Option<HashSet<String>> {
    match filter {
        Filter::Compare {
            field,
            op: CompareOp::Eq,
            value: Value::Text(value),
        } if field_is_column(field, column) => Some(HashSet::from([value.to_string()])),
        Filter::In { field, values } if field_is_column(field, column) => Some(
            values
                .iter()
                .filter_map(|value| match value {
                    Value::Text(value) => Some(value.to_string()),
                    _ => None,
                })
                .collect(),
        ),
        Filter::And(left, right) => match (
            collection_name_candidates_from_filter(left, column),
            collection_name_candidates_from_filter(right, column),
        ) {
            (Some(left), Some(right)) => {
                Some(left.intersection(&right).cloned().collect::<HashSet<_>>())
            }
            (Some(candidates), None) | (None, Some(candidates)) => Some(candidates),
            (None, None) => None,
        },
        Filter::Or(left, right) => match (
            collection_name_candidates_from_filter(left, column),
            collection_name_candidates_from_filter(right, column),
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

fn collections_query_needs_column(query: &TableQuery, name: &str) -> bool {
    let projection_needs_column =
        effective_table_projections(query)
            .iter()
            .any(|projection| match projection {
                Projection::All => true,
                Projection::Column(column) | Projection::Alias(column, _) => column == name,
                Projection::Field(field, _) => field_is_column(field, name),
                // Functions, expressions, and windows may contain nested field
                // references. Be conservative rather than returning a wrong row.
                Projection::Function(_, _)
                | Projection::Expression(_, _)
                | Projection::Window { .. } => true,
            });
    let filter_needs_column = effective_table_filter(query)
        .as_ref()
        .is_some_and(|filter| filter_references_column(filter, name));
    let order_needs_column = query
        .order_by
        .iter()
        .any(|order| field_is_column(&order.field, name) || order.expr.is_some());

    projection_needs_column
        || filter_needs_column
        || order_needs_column
        || !query.group_by.is_empty()
        || !query.group_by_exprs.is_empty()
        || query.having.is_some()
        || query.having_expr.is_some()
}

fn collections_query_needs_legacy_payloads(query: &TableQuery) -> bool {
    const PAYLOAD_DERIVED_COLUMNS: [&str; 7] = [
        "model",
        "schema_mode",
        "queue_mode",
        "dimension",
        "metric",
        "session_key",
        "session_gap_ms",
    ];

    let projection_needs_payload =
        effective_table_projections(query)
            .iter()
            .any(|projection| match projection {
                Projection::All => true,
                Projection::Column(column) | Projection::Alias(column, _) => {
                    PAYLOAD_DERIVED_COLUMNS.contains(&column.as_str())
                }
                Projection::Field(field, _) => PAYLOAD_DERIVED_COLUMNS
                    .iter()
                    .any(|column| field_is_column(field, column)),
                Projection::Function(_, _)
                | Projection::Expression(_, _)
                | Projection::Window { .. } => true,
            });
    let filter_needs_payload = effective_table_filter(query)
        .as_ref()
        .is_some_and(|filter| {
            PAYLOAD_DERIVED_COLUMNS
                .iter()
                .any(|column| filter_references_column(filter, column))
        });
    let order_needs_payload = query.order_by.iter().any(|order| {
        order.expr.is_some()
            || PAYLOAD_DERIVED_COLUMNS
                .iter()
                .any(|column| field_is_column(&order.field, column))
    });

    projection_needs_payload || filter_needs_payload || order_needs_payload
}

pub(super) fn collections_snapshot(
    runtime: &RedDBRuntime,
    tenant: Option<&str>,
    visible_collections: Option<&std::collections::HashSet<String>>,
    query: &TableQuery,
) -> RedDBResult<Vec<UnifiedRecord>> {
    let candidate_names = effective_table_filter(query)
        .as_ref()
        .and_then(|filter| collection_name_candidates_from_filter(filter, "name"));
    let observe_legacy_payloads = collections_query_needs_legacy_payloads(query);
    let snapshot =
        runtime.try_catalog_for_collections(candidate_names.as_ref(), observe_legacy_payloads)?;
    let schema = Arc::new(
        COLLECTION_COLUMNS
            .iter()
            .map(|name| Arc::<str>::from(*name))
            .collect::<Vec<_>>(),
    );
    let store = runtime.db().store();
    let internal_registry = InternalCollectionRegistry::from_store(store.as_ref())?;
    let needs_on_disk_bytes = collections_query_needs_column(query, "on_disk_bytes");
    let needs_entities = collections_query_needs_column(query, "entities");

    snapshot
        .collections
        .into_iter()
        .filter(|collection| {
            candidate_names
                .as_ref()
                .is_none_or(|candidates| candidates.contains(&collection.name))
        })
        .filter(|collection| {
            visible_collections.is_none_or(|visible| visible.contains(&collection.name))
        })
        .filter(|collection| catalog_collection_visible(runtime, tenant, &collection.name))
        .map(|collection| {
            let contract = runtime.db().collection_contract(&collection.name);
            let collection_tenant = collection_tenant(store.as_ref(), &collection.name);
            let visible_tenant = collection_tenant.as_deref().or(tenant);
            let internal = internal_registry.is_internal(&collection.name);
            let in_memory_bytes = store
                .get_collection(&collection.name)
                .map(|manager| manager.stats().total_memory_bytes as u64)
                .unwrap_or(0);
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
            let vector_dimension = collection
                .vector_dimension
                .map(|dimension| Value::UnsignedInteger(dimension as u64))
                .unwrap_or(Value::Null);
            let vector_metric = collection
                .vector_metric
                .map(|metric| Value::text(distance_metric_name(metric)))
                .unwrap_or(Value::Null);
            let session_key = collection
                .session_key
                .as_ref()
                .map(|key| Value::text(key.clone()))
                .unwrap_or(Value::Null);
            let session_gap_ms = collection
                .session_gap_ms
                .map(Value::UnsignedInteger)
                .unwrap_or(Value::Null);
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
                // The catalog's stored total includes every tenant. Use the same
                // authorized aggregate and statement snapshot as a direct read.
                scoped_entity_count(runtime, &collection.name)?
            } else {
                Value::UnsignedInteger(collection.entities as u64)
            };
            let traits_val = Value::Array(
                collection
                    .traits
                    .iter()
                    .map(|trait_name| Value::text(trait_name.as_str()))
                    .collect(),
            );
            Ok(UnifiedRecord::with_schema(
                Arc::clone(&schema),
                vec![
                    Value::text(collection.name),
                    Value::text(collection_model_name(collection.model)),
                    Value::text(schema_mode_name(collection.schema_mode)),
                    entities,
                    Value::UnsignedInteger(collection.segments as u64),
                    Value::UnsignedInteger(index_count as u64),
                    Value::UnsignedInteger(in_memory_bytes),
                    on_disk_bytes,
                    Value::Boolean(internal),
                    visible_tenant.map(Value::text).unwrap_or(Value::Null),
                    queue_mode,
                    vector_dimension,
                    vector_metric,
                    session_key,
                    session_gap_ms,
                    contract
                        .as_ref()
                        .and_then(|contract| contract.description.as_deref())
                        .map(Value::text)
                        .unwrap_or(Value::Null),
                    Value::Boolean(
                        contract
                            .as_ref()
                            .is_some_and(|contract| contract.description_generated),
                    ),
                    Value::text(collection.profile),
                    traits_val,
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
    visible_collections: Option<&std::collections::HashSet<String>>,
    query: &TableQuery,
) -> RedDBResult<Vec<UnifiedRecord>> {
    let schema = Arc::new(
        STATS_COLUMNS
            .iter()
            .map(|name| Arc::<str>::from(*name))
            .collect::<Vec<_>>(),
    );
    // `SHOW STATS <name>` desugars to a `collection = '<name>'` filter;
    // scope the profiling scan to that one collection so an unfiltered
    // `SELECT * FROM red.stats` is the only path that scans everything.
    let target = stats_target_collection(query);
    // Process memory counters need no catalog, snapshot validation or WAL scan.
    // In particular, reporting RAM must not materialize pending WAL payloads.
    if target.as_deref() == Some(MEMORY_BUDGET_COLLECTION) {
        let mut rows = Vec::new();
        append_memory_budget_stats(&mut rows, &schema, runtime, target.as_deref());
        return Ok(rows);
    }
    let snapshot = runtime.try_catalog()?;
    let store = runtime.db().store();

    let checkpoint_stats = runtime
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
        if let Some(target) = target.as_deref() {
            if collection.name != target {
                continue;
            }
        }
        if !visible_collections.is_none_or(|visible| visible.contains(&collection.name)) {
            continue;
        }

        rows.push(stats_row(
            &schema,
            &collection.name,
            Value::Null,
            "pending_wal_records",
            Value::UnsignedInteger(pending_wal_records),
        ));
        rows.push(stats_row(
            &schema,
            &collection.name,
            Value::Null,
            "current_lsn",
            Value::UnsignedInteger(checkpoint_stats.current_lsn),
        ));
        rows.push(stats_row(
            &schema,
            &collection.name,
            Value::Null,
            "last_materialized_lsn",
            Value::UnsignedInteger(checkpoint_stats.last_materialized_lsn),
        ));
        rows.push(stats_row(
            &schema,
            &collection.name,
            Value::Null,
            "projection_lag",
            Value::UnsignedInteger(checkpoint_stats.projection_lag),
        ));
        rows.push(stats_row(
            &schema,
            &collection.name,
            Value::Null,
            "checkpoints_completed",
            Value::UnsignedInteger(checkpoint_stats.checkpoints_completed),
        ));
        rows.push(stats_row(
            &schema,
            &collection.name,
            Value::Null,
            "last_checkpoint_duration_ms",
            Value::UnsignedInteger(checkpoint_stats.last_checkpoint_duration_ms),
        ));
        append_consolidation_stats(&mut rows, &schema, store.as_ref(), &collection.name);

        match collection.model {
            CollectionModel::TABLE => {
                append_table_stats(&mut rows, &schema, store.as_ref(), &collection.name)?;
            }
            CollectionModel::Document => {
                append_document_stats(&mut rows, &schema, store.as_ref(), &collection.name)?;
            }
            CollectionModel::KV => {
                append_kv_stats(&mut rows, &schema, store.as_ref(), &collection.name)?;
            }
            CollectionModel::GRAPH => {
                append_graph_stats(&mut rows, &schema, store.as_ref(), &collection.name)?;
            }
            CollectionModel::Vector => {
                append_vector_stats(
                    &mut rows,
                    &schema,
                    store.as_ref(),
                    &collection.name,
                    collection.vector_dimension,
                    collection.vector_metric,
                )?;
            }
            CollectionModel::Queue => {
                let attempts =
                    crate::runtime::primary_queue_store::PrimaryQueueStore::new(runtime.clone())
                        .recorded_attempts(&collection.name);
                append_queue_stats(
                    &mut rows,
                    &schema,
                    store.as_ref(),
                    &collection.name,
                    &attempts,
                )?;
            }
            CollectionModel::TIME_SERIES => {
                append_timeseries_stats(&mut rows, &schema, store.as_ref(), &collection.name)?;
            }
            _ => {}
        }
    }
    Ok(rows)
}

fn append_scrub_stats(
    rows: &mut Vec<UnifiedRecord>,
    schema: &Arc<Vec<Arc<str>>>,
    scrub: &crate::runtime::ScrubStatsSnapshot,
    target: Option<&str>,
) {
    if target.is_some_and(|target| target != SCRUB_COLLECTION) {
        return;
    }

    rows.push(stats_row(
        schema,
        SCRUB_COLLECTION,
        Value::Null,
        "last_run_unix_ms",
        Value::UnsignedInteger(scrub.last_run_unix_ms),
    ));
    rows.push(stats_row(
        schema,
        SCRUB_COLLECTION,
        Value::Null,
        "last_findings_count",
        Value::UnsignedInteger(scrub.last_findings_count),
    ));
    rows.push(stats_row(
        schema,
        SCRUB_COLLECTION,
        Value::Null,
        "background_status",
        Value::text(scrub.background_status.as_str()),
    ));
    rows.push(stats_row(
        schema,
        SCRUB_COLLECTION,
        Value::Null,
        "background_verified_objects",
        Value::UnsignedInteger(scrub.background_verified_objects),
    ));
    rows.push(stats_row(
        schema,
        SCRUB_COLLECTION,
        Value::Null,
        "background_total_objects",
        Value::UnsignedInteger(scrub.background_total_objects),
    ));
    rows.push(stats_row(
        schema,
        SCRUB_COLLECTION,
        Value::text("superblock"),
        "verified_objects",
        Value::UnsignedInteger(scrub.verified.superblock),
    ));
    rows.push(stats_row(
        schema,
        SCRUB_COLLECTION,
        Value::text("manifest"),
        "verified_objects",
        Value::UnsignedInteger(scrub.verified.manifest),
    ));
    rows.push(stats_row(
        schema,
        SCRUB_COLLECTION,
        Value::text("wal"),
        "verified_objects",
        Value::UnsignedInteger(scrub.verified.wal),
    ));
    rows.push(stats_row(
        schema,
        SCRUB_COLLECTION,
        Value::text("page"),
        "verified_objects",
        Value::UnsignedInteger(scrub.verified.page),
    ));
    rows.push(stats_row(
        schema,
        SCRUB_COLLECTION,
        Value::text("segment-chunk"),
        "verified_objects",
        Value::UnsignedInteger(scrub.verified.segment_chunk),
    ));
}

/// Memory-budget section of `red.stats` (ADR 0073 §1–§2, issues #1958/#1962).
///
/// Rows live under the `red.memory_budget` collection label:
///
/// * `resolved_bytes` (entity NULL) — the one budget this process runs under.
/// * `source` (entity NULL) — which precedence tier produced it (`config`,
///   `profile-default`, `cgroup-v2`, `cgroup-v1`, `physical-fraction`).
/// * `share_bytes` / `used_bytes` (entity = pool name) — one pair per governed
///   pool, in `MEMORY_POOLS` order.
/// * `total_share_bytes` / `total_used_bytes` (entity NULL) — the shared
///   accounting totals. `total_share_bytes` never exceeds `resolved_bytes`;
///   that is the property the boot assertion and the share property test both
///   guard.
/// * enforcement counters (entity NULL) — admissions denied, pressure
///   reclamations, bytes reclaimed under pressure, and shared-total high-water.
///
/// The `pool_shares` / `live_accounting` empty-array placeholders #1958 shipped
/// are gone: the pools are real now, so the surface reports numbers rather than
/// promising them.
///
/// `used_bytes` is sampled here rather than pushed by each subsystem — see
/// `runtime::memory_accounting`. A pool over its share is visible and nothing
/// more; admission enforcement is the next slice (ADR 0073 §4).
///
/// Budget rows are process-scoped, so a `SHOW STATS <collection>` scan that
/// targets a user collection skips them entirely.
fn append_memory_budget_stats(
    rows: &mut Vec<UnifiedRecord>,
    schema: &Arc<Vec<Arc<str>>>,
    runtime: &RedDBRuntime,
    target: Option<&str>,
) {
    if target.is_some_and(|target| target != MEMORY_BUDGET_COLLECTION) {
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
        rows.push(stats_row(
            schema,
            MEMORY_BUDGET_COLLECTION,
            Value::text(usage.pool.as_str()),
            "share_bytes",
            Value::UnsignedInteger(usage.share_bytes),
        ));
        rows.push(stats_row(
            schema,
            MEMORY_BUDGET_COLLECTION,
            Value::text(usage.pool.as_str()),
            "used_bytes",
            Value::UnsignedInteger(usage.used_bytes),
        ));
    }
    rows.push(stats_row(
        schema,
        MEMORY_BUDGET_COLLECTION,
        Value::Null,
        "total_share_bytes",
        Value::UnsignedInteger(accounting.total_share_bytes()),
    ));
    rows.push(stats_row(
        schema,
        MEMORY_BUDGET_COLLECTION,
        Value::Null,
        "total_used_bytes",
        Value::UnsignedInteger(accounting.total_used_bytes()),
    ));
    let enforcement = accounting.enforcement_snapshot();
    for (metric, value) in [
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
        (
            "working_set_percent",
            accounting.working_set_quarters() * 25,
        ),
        (
            "bounded_disk_residency",
            u64::from(
                runtime
                    .db()
                    .store()
                    .config()
                    .resident_memory_bytes_max
                    .is_some(),
            ),
        ),
    ] {
        rows.push(stats_row(
            schema,
            MEMORY_BUDGET_COLLECTION,
            Value::Null,
            metric,
            Value::UnsignedInteger(value),
        ));
    }
}

/// Consolidation thresholds (ADR 0073 §5, issue #1961).
///
/// The three thresholds that arm a paced sealed-segment merge. They are
/// implementation constants shared by every collection, surfaced so an operator
/// can see what the engine decided — read-only, and free to move between
/// releases. Nothing here is a compatibility contract.
fn append_consolidation_thresholds(
    rows: &mut Vec<UnifiedRecord>,
    schema: &Arc<Vec<Arc<str>>>,
    target: Option<&str>,
) {
    use crate::storage::unified::manager::{
        CONSOLIDATION_ENTITIES_PER_TICK, CONSOLIDATION_FRAGMENTATION_RATIO,
        CONSOLIDATION_TOMBSTONE_RATIO,
    };

    if target.is_some_and(|target| target != CONSOLIDATION_COLLECTION) {
        return;
    }

    rows.push(stats_row(
        schema,
        CONSOLIDATION_COLLECTION,
        Value::Null,
        "tombstone_ratio_threshold",
        Value::Float(CONSOLIDATION_TOMBSTONE_RATIO),
    ));
    rows.push(stats_row(
        schema,
        CONSOLIDATION_COLLECTION,
        Value::Null,
        "fragmentation_ratio_threshold",
        Value::Float(CONSOLIDATION_FRAGMENTATION_RATIO),
    ));
    rows.push(stats_row(
        schema,
        CONSOLIDATION_COLLECTION,
        Value::Null,
        "entities_per_tick",
        Value::UnsignedInteger(CONSOLIDATION_ENTITIES_PER_TICK as u64),
    ));
}

/// Per-collection consolidation counters (ADR 0073 §5, issue #1961).
///
/// Consolidation is the budget's reclamation tool, so what it reclaimed is part
/// of the memory story: these counters describe the logical reduction from
/// source segments to merged storage. Readers may still retain the old sources;
/// the live arena sample determines memory available to admission.
fn append_consolidation_stats(
    rows: &mut Vec<UnifiedRecord>,
    schema: &Arc<Vec<Arc<str>>>,
    store: &UnifiedStore,
    collection: &str,
) {
    let Some(manager) = store.get_collection(collection) else {
        return;
    };
    let consolidation = manager.stats().consolidation;

    for (metric, value) in [
        ("consolidation_runs_started", consolidation.runs_started),
        ("consolidation_runs_completed", consolidation.runs_completed),
        (
            "consolidation_segments_merged",
            consolidation.segments_merged,
        ),
        (
            "consolidation_tombstones_reclaimed",
            consolidation.tombstones_reclaimed,
        ),
        (
            "consolidation_bytes_reclaimed",
            consolidation.bytes_reclaimed,
        ),
    ] {
        rows.push(stats_row(
            schema,
            collection,
            Value::Null,
            metric,
            Value::UnsignedInteger(value),
        ));
    }
}

fn append_table_stats(
    rows: &mut Vec<UnifiedRecord>,
    schema: &Arc<Vec<Arc<str>>>,
    store: &UnifiedStore,
    collection: &str,
) -> RedDBResult<()> {
    let Some(analyzed) =
        crate::storage::query::planner::stats_catalog::analyze_collection(store, collection)?
    else {
        return Ok(());
    };

    rows.push(stats_row(
        schema,
        collection,
        Value::Null,
        "row_count",
        Value::UnsignedInteger(analyzed.row_count),
    ));
    for column in &analyzed.columns {
        rows.push(stats_row(
            schema,
            collection,
            Value::text(column.name.clone()),
            "null_count",
            Value::UnsignedInteger(column.null_count),
        ));
        rows.push(stats_row(
            schema,
            collection,
            Value::text(column.name.clone()),
            "distinct_count",
            Value::UnsignedInteger(column.distinct_count),
        ));
        rows.push(stats_row(
            schema,
            collection,
            Value::text(column.name.clone()),
            "most_common_values",
            Value::Array(most_common_values(column.mcv.as_ref())),
        ));
    }
    Ok(())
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
) -> RedDBResult<()> {
    let mut row_count = 0usize;
    let mut field_names = std::collections::BTreeSet::new();
    let mut key_counts = BTreeMap::<String, u64>::new();
    let mut type_counts = BTreeMap::<String, BTreeMap<&'static str, u64>>::new();

    let Some(manager) = store.get_collection(collection) else {
        return Ok(());
    };
    let column_schema = manager.column_schema();
    manager.try_for_each_entity(usize::MAX, |entity| {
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
    })?;

    rows.push(stats_row(
        schema,
        collection,
        Value::Null,
        "row_count",
        Value::UnsignedInteger(row_count as u64),
    ));
    // Decoded document fields live for just one row, never alongside a
    // materialized copy of every document in the collection.
    let field_names: Vec<String> = field_names.into_iter().collect();
    let columns = crate::storage::query::planner::stats_catalog::analyze_columns(
        &manager,
        &field_names,
        row_count,
        |entity, names, observe| {
            let EntityData::Row(row) = &entity.data else {
                return false;
            };
            let columns = column_schema.as_deref().map(Vec::as_slice);
            let mut body_fields = None;
            for (index, name) in names.iter().enumerate() {
                if let Some(value) = stats_row_field(row, columns, name) {
                    observe(index, Some(value));
                    continue;
                }
                let body_fields = body_fields.get_or_insert_with(|| {
                    stats_row_field(row, columns, "body")
                        .and_then(document_body_top_level_fields)
                        .unwrap_or_default()
                });
                observe(
                    index,
                    body_fields
                        .iter()
                        .find(|(field, _)| field == name)
                        .map(|(_, value)| value),
                );
            }
            true
        },
    )?;
    for column in columns {
        rows.push(stats_row(
            schema,
            collection,
            Value::text(column.name.clone()),
            "null_count",
            Value::UnsignedInteger(column.null_count),
        ));
        rows.push(stats_row(
            schema,
            collection,
            Value::text(column.name.clone()),
            "distinct_count",
            Value::UnsignedInteger(column.distinct_count),
        ));
        rows.push(stats_row(
            schema,
            collection,
            Value::text(column.name.clone()),
            "most_common_values",
            Value::Array(most_common_values(column.mcv.as_ref())),
        ));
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
    Ok(())
}

fn append_kv_stats(
    rows: &mut Vec<UnifiedRecord>,
    schema: &Arc<Vec<Arc<str>>>,
    store: &UnifiedStore,
    collection: &str,
) -> RedDBResult<()> {
    let mut entry_count = 0u64;
    let mut total_key_bytes = 0u64;
    let mut total_value_bytes = 0u64;
    let mut type_counts = BTreeMap::<&'static str, u64>::new();

    let Some(manager) = store.get_collection(collection) else {
        return Ok(());
    };
    let column_schema = manager.column_schema();
    manager.try_for_each_entity(usize::MAX, |entity| {
        let EntityData::Row(row) = &entity.data else {
            return true;
        };
        entry_count += 1;
        if let Some(Value::Text(key)) =
            stats_row_field(row, column_schema.as_deref().map(Vec::as_slice), "key")
        {
            total_key_bytes += key.len() as u64;
        }
        if let Some(value) =
            stats_row_field(row, column_schema.as_deref().map(Vec::as_slice), "value")
        {
            total_value_bytes += value_estimated_bytes(value);
            *type_counts.entry(value_type_name(value)).or_default() += 1;
        }
        true
    })?;

    rows.push(stats_row(
        schema,
        collection,
        Value::Null,
        "entry_count",
        Value::UnsignedInteger(entry_count),
    ));
    rows.push(stats_row(
        schema,
        collection,
        Value::Null,
        "total_key_bytes",
        Value::UnsignedInteger(total_key_bytes),
    ));
    rows.push(stats_row(
        schema,
        collection,
        Value::Null,
        "total_value_bytes",
        Value::UnsignedInteger(total_value_bytes),
    ));
    for (value_type, count) in type_counts {
        rows.push(stats_row(
            schema,
            collection,
            Value::text(value_type),
            "value_type_count",
            Value::UnsignedInteger(count),
        ));
    }
    Ok(())
}

fn append_graph_stats(
    rows: &mut Vec<UnifiedRecord>,
    schema: &Arc<Vec<Arc<str>>>,
    store: &UnifiedStore,
    collection: &str,
) -> RedDBResult<()> {
    let mut node_count = 0u64;
    let mut edge_count = 0u64;
    let mut degree = BTreeMap::<String, u64>::new();
    let mut node_labels = BTreeMap::<String, u64>::new();
    let mut edge_labels = BTreeMap::<String, u64>::new();

    let Some(manager) = store.get_collection(collection) else {
        return Ok(());
    };
    manager.try_for_each_entity(usize::MAX, |entity| {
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
    })?;

    let max_degree = degree.values().copied().max().unwrap_or(0);
    let avg_degree = degree
        .values()
        .sum::<u64>()
        .checked_div(node_count)
        .unwrap_or(0);

    rows.push(stats_row(
        schema,
        collection,
        Value::Null,
        "node_count",
        Value::UnsignedInteger(node_count),
    ));
    rows.push(stats_row(
        schema,
        collection,
        Value::Null,
        "edge_count",
        Value::UnsignedInteger(edge_count),
    ));
    rows.push(stats_row(
        schema,
        collection,
        Value::Null,
        "max_degree",
        Value::UnsignedInteger(max_degree),
    ));
    rows.push(stats_row(
        schema,
        collection,
        Value::Null,
        "avg_degree",
        Value::UnsignedInteger(avg_degree),
    ));
    for (label, count) in node_labels {
        rows.push(stats_row(
            schema,
            collection,
            Value::text(label),
            "node_label_count",
            Value::UnsignedInteger(count),
        ));
    }
    for (label, count) in edge_labels {
        rows.push(stats_row(
            schema,
            collection,
            Value::text(label),
            "edge_label_count",
            Value::UnsignedInteger(count),
        ));
    }
    Ok(())
}

fn append_vector_stats(
    rows: &mut Vec<UnifiedRecord>,
    schema: &Arc<Vec<Arc<str>>>,
    store: &UnifiedStore,
    collection: &str,
    declared_dimension: Option<usize>,
    declared_metric: Option<crate::storage::engine::distance::DistanceMetric>,
) -> RedDBResult<()> {
    let mut vector_count = 0u64;
    let mut observed_dimension = None;
    let mut hybrid_count = 0u64;

    let Some(manager) = store.get_collection(collection) else {
        return Ok(());
    };
    manager.try_for_each_entity(usize::MAX, |entity| {
        let EntityData::Vector(vector) = &entity.data else {
            return true;
        };
        vector_count += 1;
        observed_dimension.get_or_insert_with(|| vector.dimension());
        if vector.is_hybrid() {
            hybrid_count += 1;
        }
        true
    })?;

    rows.push(stats_row(
        schema,
        collection,
        Value::Null,
        "vector_count",
        Value::UnsignedInteger(vector_count),
    ));
    rows.push(stats_row(
        schema,
        collection,
        Value::Null,
        "dimension",
        Value::UnsignedInteger(declared_dimension.or(observed_dimension).unwrap_or(0) as u64),
    ));
    if let Some(metric) = declared_metric {
        rows.push(stats_row(
            schema,
            collection,
            Value::Null,
            "distance_metric",
            Value::text(distance_metric_name(metric)),
        ));
    }
    rows.push(stats_row(
        schema,
        collection,
        Value::Null,
        "hybrid_vector_count",
        Value::UnsignedInteger(hybrid_count),
    ));
    Ok(())
}

fn append_queue_stats(
    rows: &mut Vec<UnifiedRecord>,
    schema: &Arc<Vec<Arc<str>>>,
    store: &UnifiedStore,
    collection: &str,
    recorded_attempts: &HashMap<u64, u64>,
) -> RedDBResult<()> {
    let mut message_count = 0u64;
    let mut pending_count = 0u64;
    let mut delivered_count = 0u64;
    let mut acked_count = 0u64;
    let mut max_attempts_seen = 0u64;

    let Some(manager) = store.get_collection(collection) else {
        return Ok(());
    };
    manager.try_for_each_entity(usize::MAX, |entity| {
        let EntityData::QueueMessage(message) = &entity.data else {
            return true;
        };
        message_count += 1;
        // The first delivery is counted on the delivery record, not the message.
        let attempts = recorded_attempts
            .get(&entity.id.raw())
            .map_or(0, |recorded| *recorded)
            .max(u64::from(message.attempts));
        max_attempts_seen = max_attempts_seen.max(attempts);
        if message.acked {
            acked_count += 1;
        } else if attempts == 0 {
            pending_count += 1;
        } else {
            delivered_count += 1;
        }
        true
    })?;

    rows.push(stats_row(
        schema,
        collection,
        Value::Null,
        "message_count",
        Value::UnsignedInteger(message_count),
    ));
    rows.push(stats_row(
        schema,
        collection,
        Value::Null,
        "pending_count",
        Value::UnsignedInteger(pending_count),
    ));
    rows.push(stats_row(
        schema,
        collection,
        Value::Null,
        "delivered_count",
        Value::UnsignedInteger(delivered_count),
    ));
    rows.push(stats_row(
        schema,
        collection,
        Value::Null,
        "acked_count",
        Value::UnsignedInteger(acked_count),
    ));
    rows.push(stats_row(
        schema,
        collection,
        Value::Null,
        "max_attempts_seen",
        Value::UnsignedInteger(max_attempts_seen),
    ));
    Ok(())
}

fn append_timeseries_stats(
    rows: &mut Vec<UnifiedRecord>,
    schema: &Arc<Vec<Arc<str>>>,
    store: &UnifiedStore,
    collection: &str,
) -> RedDBResult<()> {
    let mut point_count = 0u64;
    let mut series_keys = std::collections::BTreeSet::<String>::new();
    let mut metric_counts = BTreeMap::<String, u64>::new();
    let mut oldest = None::<u64>;
    let mut newest = None::<u64>;

    let Some(manager) = store.get_collection(collection) else {
        return Ok(());
    };
    manager.try_for_each_entity(usize::MAX, |entity| {
        let EntityData::TimeSeries(point) = &entity.data else {
            return true;
        };
        point_count += 1;
        series_keys.insert(timeseries_series_key(&point.metric, &point.tags));
        *metric_counts.entry(point.metric.clone()).or_default() += 1;
        oldest = Some(oldest.map_or(point.timestamp_ns, |current| {
            current.min(point.timestamp_ns)
        }));
        newest = Some(newest.map_or(point.timestamp_ns, |current| {
            current.max(point.timestamp_ns)
        }));
        true
    })?;

    rows.push(stats_row(
        schema,
        collection,
        Value::Null,
        "point_count",
        Value::UnsignedInteger(point_count),
    ));
    rows.push(stats_row(
        schema,
        collection,
        Value::Null,
        "series_count",
        Value::UnsignedInteger(series_keys.len() as u64),
    ));
    rows.push(stats_row(
        schema,
        collection,
        Value::Null,
        "oldest_timestamp_ns",
        oldest.map(Value::UnsignedInteger).unwrap_or(Value::Null),
    ));
    rows.push(stats_row(
        schema,
        collection,
        Value::Null,
        "newest_timestamp_ns",
        newest.map(Value::UnsignedInteger).unwrap_or(Value::Null),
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
    Ok(())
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
    visible_collections: Option<&std::collections::HashSet<String>>,
    query: Option<&TableQuery>,
) -> RedDBResult<Vec<UnifiedRecord>> {
    let db = runtime.db();
    let mut records = Vec::new();
    // Don't read the documents of collections that the query leaves out anyway.
    let wanted = query
        .and_then(effective_table_filter)
        .and_then(|filter| collection_name_candidates_from_filter(&filter, "collection"));
    let schema = Arc::new(
        COLUMN_COLUMNS
            .iter()
            .map(|name| Arc::<str>::from(*name))
            .collect::<Vec<_>>(),
    );
    let snapshot = runtime.try_catalog()?;
    let contracts = db.collection_contracts();
    let contracts_by_name: HashMap<_, _> = contracts
        .iter()
        .map(|contract| (contract.name.as_str(), contract))
        .collect();

    for collection in snapshot.collections {
        if wanted
            .as_ref()
            .is_some_and(|wanted| !wanted.contains(&collection.name))
            || visible_collections.is_some_and(|visible| !visible.contains(&collection.name))
        {
            continue;
        }
        if !catalog_collection_visible(runtime, frame.effective_scope(), &collection.name) {
            continue;
        }
        let Some(contract) = contracts_by_name.get(collection.name.as_str()).copied() else {
            continue;
        };

        if !contract.declared_columns.is_empty() {
            records.extend(contract.declared_columns.iter().map(|column| {
                column_record(
                    Arc::clone(&schema),
                    &collection.name,
                    &column.name,
                    column
                        .sql_type
                        .as_ref()
                        .map(ToString::to_string)
                        .unwrap_or_else(|| column.data_type.clone()),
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
            records.extend(infer_document_columns(
                runtime,
                &collection.name,
                Arc::clone(&schema),
            )?);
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

fn column_record(
    schema: Arc<Vec<Arc<str>>>,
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
    UnifiedRecord::with_schema(
        schema,
        vec![
            Value::text(collection),
            Value::text(name),
            Value::text(data_type),
            Value::Boolean(nullable),
            default_value.map(Value::text).unwrap_or(Value::Null),
            Value::Boolean(is_primary_key),
            Value::Boolean(is_unique),
            description.map(Value::text).unwrap_or(Value::Null),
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

/// So many of the first documents, and as many of the newest, tell which fields a
/// collection has, besides those in memory. Drivers and `ASK` read this view
/// often, so it must stay fast when most documents are only on disk.
const DOCUMENTS_FOR_COLUMNS: usize = 10_000;

fn infer_document_columns(
    runtime: &RedDBRuntime,
    collection: &str,
    schema: Arc<Vec<Arc<str>>>,
) -> RedDBResult<Vec<UnifiedRecord>> {
    let mut fields: BTreeMap<String, InferredColumn> = BTreeMap::new();
    let mut document_count = 0usize;

    let Some(manager) = runtime.db().store().get_collection(collection) else {
        return Ok(Vec::new());
    };
    let snapshot = crate::runtime::execution_context::capture_current_snapshot();
    let _row_policies = crate::runtime::rls_injection::admitted(
        runtime.prepare_row_policies(collection, &[reddb_rql::ast::PolicyAction::Select]),
    );
    let mut policies = HashMap::new();
    let mut visit = |entity: &UnifiedEntity| {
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

        // Record every stored row field, plus the top-level fields derived
        // from the binary document body. Post-cutover (PRD-1398) documents
        // store the canonical document only inside the binary `body`
        // container and no longer promote top-level columns onto the row, so
        // schema inference must offset-read the body's top-level fields —
        // mirroring the GET presentation derive in `named_fields_json`.
        let mut record = |name: &str, value: &Value| {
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
            let value_type = value.data_type();
            entry.data_type = match entry.data_type {
                None => Some(value_type),
                Some(existing) if existing == value_type => Some(existing),
                Some(_) => Some(DataType::Unknown),
            };
        };
        for (name, value) in row.iter_fields() {
            record(name, value);
        }
        if let Some(Value::Json(bytes)) = row.get_field("body") {
            if let Some(body_fields) = crate::document_body::body_fields(bytes) {
                for (name, value) in &body_fields {
                    record(name, value);
                }
            }
        }
        true
    };
    let mut read = 0usize;
    manager.try_for_each_entity(usize::MAX, |entity| {
        read += 1;
        read <= DOCUMENTS_FOR_COLUMNS && visit(entity)
    })?;
    if read > DOCUMENTS_FOR_COLUMNS {
        // A document that is read twice changes neither a type nor whether a
        // field is always there.
        manager.try_for_each_newest_base_entity(DOCUMENTS_FOR_COLUMNS, usize::MAX, &mut visit)?;
        manager.for_each_entity(visit);
    }

    if document_count == 0 {
        return Ok(Vec::new());
    }

    Ok(fields
        .into_iter()
        .map(|(name, inferred)| {
            let data_type = inferred
                .data_type
                .filter(|data_type| *data_type != DataType::Unknown)
                .map(|data_type| data_type.to_string())
                .unwrap_or_else(|| "UNKNOWN".to_string());
            let nullable = inferred.saw_null || inferred.seen < document_count;
            column_record(
                Arc::clone(&schema),
                collection,
                &name,
                data_type,
                nullable,
                None,
                false,
                false,
                None,
                false,
            )
        })
        .collect())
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
                .with_bounded_disk_residency(false)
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
        let schema = Arc::new(
            STATS_COLUMNS
                .iter()
                .map(|name| Arc::<str>::from(*name))
                .collect(),
        );
        let observe = || {
            let mut rows = Vec::new();
            append_document_stats(&mut rows, &schema, &store, "target").expect("stats");
            append_kv_stats(&mut rows, &schema, &store, "target").expect("stats");
            append_graph_stats(&mut rows, &schema, &store, "target").expect("stats");
            append_vector_stats(&mut rows, &schema, &store, "target", None, None).expect("stats");
            append_queue_stats(&mut rows, &schema, &store, "target", &HashMap::new())
                .expect("stats");
            append_timeseries_stats(&mut rows, &schema, &store, "target").expect("stats");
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
                let schema = Arc::new(
                    STATS_COLUMNS
                        .iter()
                        .map(|name| Arc::<str>::from(*name))
                        .collect(),
                );
                append_document_stats(&mut stats, &schema, runtime.db().store().as_ref(), "target")
                    .expect("stats");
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
                    columns_snapshot(&runtime, &runtime.ai_scope(), Some(&visible), None)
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
mod scoped_index_introspection_io_tests {
    use super::*;
    use crate::storage::engine::pager::measure_pager_read_bytes;
    use crate::storage::{EntityId, UnifiedEntity};

    #[test]
    fn show_indexes_on_does_not_read_unrelated_collection_payloads() {
        let directory = tempfile::tempdir().expect("index introspection fixture");
        let options = crate::RedDBOptions::persistent(directory.path().join("indexes.rdb"))
            .with_memory_budget(64 * 1024 * 1024)
            .with_bounded_disk_residency(true);
        {
            let runtime = RedDBRuntime::with_options(options.clone()).expect("seed runtime");
            runtime
                .execute_query("CREATE TABLE target (id INT, value TEXT)")
                .expect("target table");
            runtime
                .execute_query("CREATE INDEX target_value_idx ON target (value) USING HASH")
                .expect("target index");
            let store = runtime.db().store();
            store
                .create_collection("unrelated_payloads")
                .expect("unrelated collection");
            for id in 1..=4_096 {
                store
                    .insert(
                        "unrelated_payloads",
                        UnifiedEntity::table_row(
                            EntityId::new(1_000_000 + id),
                            "unrelated_payloads",
                            id,
                            vec![Value::text(format!("payload-{id:08}-{}", "x".repeat(512)))],
                        ),
                    )
                    .expect("unrelated payload");
            }
            runtime.checkpoint().expect("persist fixture");
        }

        let runtime = RedDBRuntime::with_options(options).expect("cold reopen");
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
                .any(|record| record.get("name") == Some(&Value::text("target_value_idx"))),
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
    use crate::storage::no_malloc_hot_paths::measure_allocations;
    use crate::storage::{EntityId, UnifiedEntity};

    fn persistent_fixture() -> (tempfile::TempDir, RedDBRuntime) {
        let directory = tempfile::tempdir().expect("collection introspection fixture");
        let options = crate::RedDBOptions::persistent(directory.path().join("collections.rdb"))
            .with_memory_budget(64 * 1024 * 1024)
            .with_bounded_disk_residency(true);
        {
            let runtime = RedDBRuntime::with_options(options.clone()).expect("seed runtime");
            runtime
                .execute_query("CREATE TABLE target (id INT, value TEXT)")
                .expect("target table");
            runtime
                .execute_query("INSERT INTO target (id, value) VALUES (1, 'kept')")
                .expect("target row");
            let store = runtime.db().store();
            store
                .create_collection("unrelated_payloads")
                .expect("unrelated collection");
            for id in 1..=4_096 {
                store
                    .insert(
                        "unrelated_payloads",
                        UnifiedEntity::table_row(
                            EntityId::new(1_000_000 + id),
                            "unrelated_payloads",
                            id,
                            vec![Value::text(format!("payload-{id:08}-{}", "x".repeat(512)))],
                        ),
                    )
                    .expect("unrelated payload");
            }
            runtime.checkpoint().expect("persist fixture");
        }

        let runtime = RedDBRuntime::with_options(options).expect("cold reopen");
        (directory, runtime)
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
            "filtered red.collections read {read_bytes} bytes from unrelated collection pages"
        );
    }

    #[test]
    fn red_columns_for_one_collection_does_not_read_the_documents_of_others() {
        let directory = tempfile::tempdir().expect("folder");
        let options = crate::RedDBOptions::persistent(directory.path().join("columns.rdb"))
            .with_memory_budget(64 * 1024 * 1024)
            .with_bounded_disk_residency(true);
        {
            let runtime = RedDBRuntime::with_options(options.clone()).expect("seed runtime");
            for (name, count) in [("small", 1_u64), ("large", 8_000)] {
                runtime
                    .execute_query(&format!("CREATE DOCUMENT {name}"))
                    .expect("collection");
                let documents: Vec<String> = (0..count)
                    .map(|id| {
                        let text: String = (1..=16)
                            .map(|part| {
                                format!(
                                    "{:x}",
                                    ((id + 1) * part).wrapping_mul(0x9e37_79b9_7f4a_7c15)
                                )
                            })
                            .collect();
                        format!(r#"({{"note": "{text}"}})"#)
                    })
                    .collect();
                for documents in documents.chunks(1_000) {
                    runtime
                        .execute_query(&format!(
                            "INSERT INTO {name} DOCUMENT VALUES {}",
                            documents.join(", ")
                        ))
                        .expect("documents");
                }
            }
            runtime.checkpoint().expect("checkpoint");
        }
        let runtime = RedDBRuntime::with_options(options).expect("cold reopen");
        let read = |sql: &str| {
            let (result, memory) = measure_allocations(|| runtime.execute_query(sql).expect(sql));
            let mut names: Vec<String> = result
                .result
                .records
                .iter()
                .filter(|row| row.get("name") == Some(&Value::text("note")))
                .filter_map(|row| match row.get("collection") {
                    Some(Value::Text(name)) => Some(name.to_string()),
                    _ => None,
                })
                .collect();
            names.sort();
            (names, memory.allocated_bytes)
        };
        let (names, one) = read("SELECT * FROM red.columns WHERE collection = 'small'");
        assert_eq!(names, ["small"]);
        let (names, all) = read("SELECT * FROM red.columns");
        assert_eq!(names, ["large", "small"]);
        assert!(
            one * 2 < all,
            "one collection: {one} bytes, all: {all} bytes"
        );
    }

    #[test]
    fn statements_naming_one_table_do_not_read_unrelated_collection_pages() {
        let (_directory, runtime) = persistent_fixture();
        for sql in ["SHOW CREATE TABLE target", "DESCRIBE target"] {
            let (result, read_bytes) =
                measure_pager_read_bytes(|| runtime.execute_query(sql).expect(sql));
            assert!(!result.result.records.is_empty(), "{sql} answers");
            assert!(
                read_bytes <= 64 * 1024,
                "{sql} read {read_bytes} bytes from unrelated collection pages"
            );
        }
        for sql in ["SHOW CREATE TABLE absent", "DESCRIBE absent"] {
            let error = runtime.execute_query(sql).expect_err(sql).to_string();
            assert!(error.contains("COLLECTION_NOT_FOUND"), "{sql}: {error}");
        }
        // A collection without a declared schema is still told apart from a
        // missing one.
        for sql in [
            "SHOW CREATE TABLE unrelated_payloads",
            "DESCRIBE unrelated_payloads",
        ] {
            let error = runtime.execute_query(sql).expect_err(sql).to_string();
            assert!(error.contains("NOT_APPLICABLE"), "{sql}: {error}");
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
                .find(|record| record.get("name") == Some(&Value::text(name)))
                .and_then(|record| record.get("entities").cloned())
        };
        assert_eq!(entities("target"), Some(Value::UnsignedInteger(1)));
        assert_eq!(
            entities("unrelated_payloads"),
            Some(Value::UnsignedInteger(4_096))
        );
        assert!(
            read_bytes <= 64 * 1024,
            "listing red.collections read {read_bytes} bytes of collection payloads"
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
            "projected red.collections measured unrequested disk bytes and read {read_bytes} bytes"
        );
    }

    #[test]
    fn selected_large_red_collection_bounds_synchronous_disk_accounting() {
        let (_directory, runtime) = persistent_fixture();
        let (result, read_bytes) = measure_pager_read_bytes(|| {
            runtime
                .execute_query(
                    "SELECT name, entities, segments, indices, in_memory_bytes, on_disk_bytes \
                     FROM red.collections \
                     WHERE name = 'unrelated_payloads'",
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
