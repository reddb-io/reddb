//! Per-model collection view `red.*` snapshot builders.
//!
//! Serves `red.tables`, `red.documents`, `red.kv`, `red.vectors`, `red.graphs`,
//! `red.timeseries`, `red.metrics`, `red.hypertable_chunks`, and
//! `red.timeseries_writes`.

use super::helpers::*;
use super::*;

fn scoped_model_collections(
    runtime: &RedDBRuntime,
    store: &UnifiedStore,
    tenant: Option<&str>,
    visible_collections: Option<&HashSet<String>>,
    pred: impl Fn(&crate::catalog::CollectionDescriptor) -> bool,
) -> RedDBResult<Vec<crate::catalog::CollectionDescriptor>> {
    Ok(runtime
        .try_catalog()?
        .collections
        .into_iter()
        .filter(|c| {
            pred(c) && collection_matches_scope(store, &c.name, tenant, visible_collections)
        })
        .collect())
}

pub(super) fn tables_snapshot(
    runtime: &RedDBRuntime,
    tenant: Option<&str>,
    visible_collections: Option<&HashSet<String>>,
) -> RedDBResult<Vec<UnifiedRecord>> {
    let schema = schema_arc(VirtualTableKind::Tables.columns());
    let db = runtime.db();
    let store = db.store();
    let internal = InternalCollectionRegistry::from_store(store.as_ref());

    Ok(
        scoped_model_collections(runtime, store.as_ref(), tenant, visible_collections, |c| {
            c.model == CollectionModel::Table
        })?
        .into_iter()
        .map(|collection| {
            let contract = db.collection_contract(&collection.name);
            let column_count = contract
                .as_ref()
                .map_or(0, |c| c.declared_columns.len() as u64);
            let has_pk = contract
                .as_ref()
                .is_some_and(|c| c.declared_columns.iter().any(|col| col.primary_key));
            let owner_tenant = collection_tenant(store.as_ref(), &collection.name);
            record(
                &schema,
                vec![
                    Value::text(collection.name.clone()),
                    Value::text(schema_mode_name(collection.schema_mode)),
                    Value::UnsignedInteger(collection.entities as u64),
                    Value::UnsignedInteger(column_count),
                    Value::UnsignedInteger(collection.indices.len() as u64),
                    Value::Boolean(has_pk),
                    Value::UnsignedInteger(in_memory_bytes(store.as_ref(), &collection.name)),
                    on_disk_bytes_value(store.as_ref(), &collection.name),
                    opt_text(owner_tenant.as_deref().or(tenant)),
                    Value::Boolean(internal.is_internal(&collection.name)),
                ],
            )
        })
        .collect(),
    )
}

pub(super) fn documents_snapshot(
    runtime: &RedDBRuntime,
    tenant: Option<&str>,
    visible_collections: Option<&HashSet<String>>,
) -> RedDBResult<Vec<UnifiedRecord>> {
    let schema = schema_arc(VirtualTableKind::Documents.columns());
    let store = runtime.db().store();
    let internal = InternalCollectionRegistry::from_store(store.as_ref());

    Ok(
        scoped_model_collections(runtime, store.as_ref(), tenant, visible_collections, |c| {
            c.model == CollectionModel::Document
        })?
        .into_iter()
        .map(|collection| {
            let (doc_count, inferred_fields) = document_counts(runtime, &collection.name);
            let mem = in_memory_bytes(store.as_ref(), &collection.name);
            let disk = on_disk_bytes_value(store.as_ref(), &collection.name);
            let is_internal = internal.is_internal(&collection.name);
            record(
                &schema,
                vec![
                    Value::text(collection.name),
                    Value::text(schema_mode_name(collection.schema_mode)),
                    Value::UnsignedInteger(doc_count),
                    Value::UnsignedInteger(inferred_fields),
                    Value::Boolean(true),
                    Value::UnsignedInteger(mem),
                    disk,
                    Value::Boolean(is_internal),
                ],
            )
        })
        .collect(),
    )
}

pub(super) fn kv_snapshot(
    runtime: &RedDBRuntime,
    tenant: Option<&str>,
    visible_collections: Option<&HashSet<String>>,
) -> RedDBResult<Vec<UnifiedRecord>> {
    let schema = schema_arc(VirtualTableKind::Kv.columns());
    let db = runtime.db();
    let store = db.store();
    let internal = InternalCollectionRegistry::from_store(store.as_ref());
    let col_type =
        |contract: &Option<crate::physical::CollectionContract>, col: &str, def: &str| {
            contract
                .as_ref()
                .and_then(|c| c.declared_columns.iter().find(|d| d.name == col))
                .map(declared_column_type)
                .unwrap_or_else(|| def.to_string())
        };

    Ok(
        scoped_model_collections(runtime, store.as_ref(), tenant, visible_collections, |c| {
            c.model == CollectionModel::Kv
        })?
        .into_iter()
        .map(|collection| {
            let contract = db.collection_contract(&collection.name);
            let mem = in_memory_bytes(store.as_ref(), &collection.name);
            let disk = on_disk_bytes_value(store.as_ref(), &collection.name);
            let is_internal = internal.is_internal(&collection.name);
            record(
                &schema,
                vec![
                    Value::text(collection.name),
                    Value::UnsignedInteger(collection.entities as u64),
                    Value::text(col_type(&contract, "key", "TEXT")),
                    Value::text(col_type(&contract, "value", "mixed")),
                    Value::Boolean(true),
                    Value::UnsignedInteger(mem),
                    disk,
                    Value::Boolean(is_internal),
                ],
            )
        })
        .collect(),
    )
}

pub(super) fn vectors_snapshot(
    runtime: &RedDBRuntime,
    tenant: Option<&str>,
    visible_collections: Option<&HashSet<String>>,
) -> RedDBResult<Vec<UnifiedRecord>> {
    let schema = schema_arc(VirtualTableKind::Vectors.columns());
    let store = runtime.db().store();
    let internal = InternalCollectionRegistry::from_store(store.as_ref());

    Ok(
        scoped_model_collections(runtime, store.as_ref(), tenant, visible_collections, |c| {
            c.model == CollectionModel::Vector
        })?
        .into_iter()
        .map(|collection| {
            let owner_tenant = collection_tenant(store.as_ref(), &collection.name);
            let (artifact_state, search_capable) =
                match runtime.vector_introspection_get(&collection.name) {
                    Some(row) => (row.artifact.state.as_str(), row.vector.search_capable),
                    None => ("unavailable", false),
                };
            record(
                &schema,
                vec![
                    Value::text(collection.name.clone()),
                    opt_uint(collection.vector_dimension.map(|d| d as u64)),
                    opt_text(collection.vector_metric.map(distance_metric_name)),
                    Value::UnsignedInteger(collection.entities as u64),
                    Value::Boolean(search_capable),
                    Value::text(artifact_state),
                    Value::UnsignedInteger(in_memory_bytes(store.as_ref(), &collection.name)),
                    on_disk_bytes_value(store.as_ref(), &collection.name),
                    opt_text(owner_tenant.as_deref().or(tenant)),
                    Value::Boolean(internal.is_internal(&collection.name)),
                ],
            )
        })
        .collect(),
    )
}

pub(super) fn timeseries_snapshot(
    runtime: &RedDBRuntime,
    tenant: Option<&str>,
    visible_collections: Option<&HashSet<String>>,
) -> RedDBResult<Vec<UnifiedRecord>> {
    let schema = schema_arc(VirtualTableKind::Timeseries.columns());
    let db = runtime.db();
    let store = db.store();
    let registry = db.hypertables();
    let internal = InternalCollectionRegistry::from_store(store.as_ref());

    Ok(
        scoped_model_collections(runtime, store.as_ref(), tenant, visible_collections, |c| {
            c.model == CollectionModel::TimeSeries || registry.get(&c.name).is_some()
        })?
        .into_iter()
        .map(|collection| {
            let spec = registry.get(&collection.name);
            let chunks = if spec.is_some() {
                registry.show_chunks(&collection.name)
            } else {
                Vec::new()
            };
            let (oldest_ns, newest_ns) = chunks.iter().filter(|c| c.row_count > 0).fold(
                (None::<u64>, None::<u64>),
                |(oldest, newest), c| {
                    (
                        Some(oldest.map_or(c.min_ts_ns, |p| p.min(c.min_ts_ns))),
                        Some(newest.map_or(c.max_ts_ns, |p| p.max(c.max_ts_ns))),
                    )
                },
            );
            let owner_tenant = collection_tenant(store.as_ref(), &collection.name);
            let downsample = read_downsample_policies(store.as_ref(), &collection.name);
            let mut ca_names: Vec<String> = db
                .continuous_aggregates()
                .list()
                .into_iter()
                .filter(|s| s.source == collection.name)
                .map(|s| s.name)
                .collect();
            ca_names.sort();
            let join_or_null = |v: &[String]| {
                if v.is_empty() {
                    Value::Null
                } else {
                    Value::text(v.join(","))
                }
            };
            record(
                &schema,
                vec![
                    Value::text(collection.name.clone()),
                    Value::text(schema_mode_name(collection.schema_mode)),
                    Value::Boolean(spec.is_some()),
                    opt_text(spec.as_ref().map(|s| s.time_column.as_str())),
                    opt_uint(spec.as_ref().map(|s| s.chunk_interval_ns / 1_000_000)),
                    Value::UnsignedInteger(chunks.len() as u64),
                    opt_uint(
                        db.collection_default_ttl_ms(&collection.name)
                            .or(collection.retention_duration_ms),
                    ),
                    opt_text(collection.session_key),
                    opt_uint(collection.session_gap_ms),
                    Value::UnsignedInteger(collection.entities as u64),
                    opt_uint(oldest_ns.map(|ns| ns / 1_000_000)),
                    opt_uint(newest_ns.map(|ns| ns / 1_000_000)),
                    Value::UnsignedInteger(in_memory_bytes(store.as_ref(), &collection.name)),
                    on_disk_bytes_value(store.as_ref(), &collection.name),
                    opt_text(owner_tenant.as_deref().or(tenant)),
                    Value::Boolean(internal.is_internal(&collection.name)),
                    join_or_null(&downsample),
                    Value::UnsignedInteger(ca_names.len() as u64),
                    join_or_null(&ca_names),
                    Value::Null,
                ],
            )
        })
        .collect(),
    )
}

fn read_downsample_policies(store: &UnifiedStore, collection: &str) -> Vec<String> {
    let Some(manager) = store.get_collection("red.timeseries.meta") else {
        return Vec::new();
    };
    let rows = manager.query_all(|entity| {
        entity.data.as_row().is_some_and(|row| {
            row.get_field("series")
                .is_some_and(|v| matches!(v, Value::Text(s) if &**s == collection))
        })
    });
    let mut out: Vec<String> = rows
        .into_iter()
        .filter_map(
            |r| match r.data.as_row()?.get_field("downsample_policies")? {
                Value::Array(specs) => Some(
                    specs
                        .iter()
                        .filter_map(|v| match v {
                            Value::Text(s) => Some(s.to_string()),
                            _ => None,
                        })
                        .collect::<Vec<_>>(),
                ),
                _ => None,
            },
        )
        .flatten()
        .collect();
    out.sort();
    out.dedup();
    out
}

pub(super) fn hypertable_chunks_snapshot(
    runtime: &RedDBRuntime,
    tenant: Option<&str>,
    visible_collections: Option<&HashSet<String>>,
) -> Vec<UnifiedRecord> {
    let schema = schema_arc(VirtualTableKind::HypertableChunks.columns());
    let db = runtime.db();
    let store = db.store();
    let registry = db.hypertables();
    let now_ns = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);

    let mut hypertables = registry.names();
    hypertables.sort();

    let mut rows = Vec::new();
    for name in hypertables {
        if !collection_matches_scope(store.as_ref(), &name, tenant, visible_collections) {
            continue;
        }
        let owner_tenant = collection_tenant(store.as_ref(), &name);
        let visible_tenant = owner_tenant.as_deref().or(tenant);
        let Some(spec) = registry.get(&name) else {
            continue;
        };
        let mut chunks = registry.show_chunks(&name);
        chunks.sort_by_key(|c| c.id.start_ns);
        for chunk in chunks {
            let has_rows = chunk.row_count > 0;
            rows.push(record(
                &schema,
                vec![
                    Value::text(name.clone()),
                    Value::UnsignedInteger(chunk.id.start_ns / 1_000_000),
                    Value::UnsignedInteger(chunk.end_ns_exclusive / 1_000_000),
                    Value::UnsignedInteger(chunk.row_count),
                    opt_uint(has_rows.then_some(chunk.min_ts_ns / 1_000_000)),
                    opt_uint(has_rows.then_some(chunk.max_ts_ns / 1_000_000)),
                    Value::Boolean(chunk.sealed),
                    opt_uint(chunk.ttl_override_ns.map(|ns| ns / 1_000_000)),
                    opt_uint(
                        chunk
                            .effective_ttl_ns(spec.default_ttl_ns)
                            .map(|ns| ns / 1_000_000),
                    ),
                    opt_uint(
                        has_rows
                            .then(|| chunk.expiry_ns(spec.default_ttl_ns))
                            .flatten()
                            .map(|ns| ns / 1_000_000),
                    ),
                    Value::Boolean(has_rows && chunk.is_expired_at(now_ns, spec.default_ttl_ns)),
                    opt_text(visible_tenant),
                ],
            ));
        }
    }
    rows
}

pub(super) fn timeseries_writes_snapshot(
    runtime: &RedDBRuntime,
    tenant: Option<&str>,
    visible_collections: Option<&HashSet<String>>,
    query: &TableQuery,
) -> Vec<UnifiedRecord> {
    const BUCKET_SIZES_MS: [u64; 3] = [60_000, 300_000, 600_000];

    let schema = schema_arc(VirtualTableKind::TimeseriesWrites.columns());
    let collection_filter = extract_text_eq(query, "collection");
    let bucket_filter = extract_uint_eq(query, "bucket_size_ms");

    let db = runtime.db();
    let store = db.store();
    let registry = db.hypertables();
    let mut hypertables = registry.names();
    hypertables.sort();

    let mut rows = Vec::new();
    for name in hypertables {
        if collection_filter
            .as_deref()
            .is_some_and(|want| want != name)
            || !collection_matches_scope(store.as_ref(), &name, tenant, visible_collections)
        {
            continue;
        }
        let Some(spec) = registry.get(&name) else {
            continue;
        };
        let Some(manager) = store.get_collection(&name) else {
            continue;
        };
        let time_col = spec.time_column.clone();
        let active_sizes: Vec<u64> = match bucket_filter {
            Some(size) if BUCKET_SIZES_MS.contains(&size) => vec![size],
            Some(_) => continue,
            None => BUCKET_SIZES_MS.to_vec(),
        };

        let buckets: BTreeMap<(u64, u64), u64> = manager.fold_entities_parallel(
            BTreeMap::new,
            |mut local, entity| {
                let ts_ns = match &entity.data {
                    EntityData::Row(row) => {
                        let Some(ts) = row.get_field(&time_col).and_then(value_to_unsigned_ns)
                        else {
                            return local;
                        };
                        ts
                    }
                    EntityData::TimeSeries(point) => point.timestamp_ns,
                    _ => return local,
                };
                let ts_ms = ts_ns / 1_000_000;
                for &size in &active_sizes {
                    *local.entry((size, (ts_ms / size) * size)).or_insert(0) += 1;
                }
                local
            },
            |mut a, b| {
                for (k, v) in b {
                    *a.entry(k).or_insert(0) += v;
                }
                a
            },
        );

        for ((bucket_size_ms, bucket_start_ms), events_count) in buckets {
            rows.push(record(
                &schema,
                vec![
                    Value::text(name.clone()),
                    Value::UnsignedInteger(bucket_size_ms),
                    Value::UnsignedInteger(bucket_start_ms),
                    Value::UnsignedInteger(events_count),
                    Value::Null,
                ],
            ));
        }
    }
    rows
}

fn extract_eq_value<'a>(query: &'a TableQuery, column: &str) -> Option<&'a Value> {
    match query.filter.as_ref()? {
        Filter::Compare {
            field: FieldRef::TableColumn { column: c, .. },
            op: CompareOp::Eq,
            value,
        } if c == column => Some(value),
        _ => None,
    }
}

fn extract_text_eq(query: &TableQuery, column: &str) -> Option<String> {
    match extract_eq_value(query, column)? {
        Value::Text(text) => Some(text.to_string()),
        _ => None,
    }
}

fn extract_uint_eq(query: &TableQuery, column: &str) -> Option<u64> {
    value_to_unsigned_ns(extract_eq_value(query, column)?)
}

fn value_to_unsigned_ns(value: &Value) -> Option<u64> {
    match value {
        Value::UnsignedInteger(n) => Some(*n),
        Value::Integer(n) | Value::BigInt(n) if *n >= 0 => Some(*n as u64),
        _ => None,
    }
}

pub(super) fn graphs_snapshot(
    runtime: &RedDBRuntime,
    tenant: Option<&str>,
    visible_collections: Option<&HashSet<String>>,
) -> RedDBResult<Vec<UnifiedRecord>> {
    let schema = schema_arc(VirtualTableKind::Graphs.columns());
    let store = runtime.db().store();
    let internal = InternalCollectionRegistry::from_store(store.as_ref());

    Ok(
        scoped_model_collections(runtime, store.as_ref(), tenant, visible_collections, |c| {
            c.model == CollectionModel::Graph
        })?
        .into_iter()
        .map(|collection| {
            let (node_count, edge_count, node_labels, edge_labels) =
                graph_counts(store.as_ref(), &collection.name);
            let mem = in_memory_bytes(store.as_ref(), &collection.name);
            let disk = on_disk_bytes_value(store.as_ref(), &collection.name);
            let is_internal = internal.is_internal(&collection.name);
            record(
                &schema,
                vec![
                    Value::text(collection.name),
                    Value::UnsignedInteger(node_count),
                    Value::UnsignedInteger(edge_count),
                    text_array(node_labels),
                    text_array(edge_labels),
                    Value::Boolean(true),
                    Value::Boolean(true),
                    Value::UnsignedInteger(mem),
                    disk,
                    Value::Boolean(is_internal),
                ],
            )
        })
        .collect(),
    )
}

fn graph_counts(store: &UnifiedStore, collection: &str) -> (u64, u64, Vec<String>, Vec<String>) {
    let Some(manager) = store.get_collection(collection) else {
        return (0, 0, Vec::new(), Vec::new());
    };
    let (mut nodes, mut edges) = (0u64, 0u64);
    let mut node_labels = std::collections::BTreeSet::new();
    let mut edge_labels = std::collections::BTreeSet::new();
    for entity in manager.query_all(|_| true) {
        match &entity.kind {
            crate::storage::EntityKind::GraphNode(node) => {
                nodes = nodes.saturating_add(1);
                if !node.node_type.is_empty() {
                    node_labels.insert(node.node_type.clone());
                }
            }
            crate::storage::EntityKind::GraphEdge(edge) => {
                edges = edges.saturating_add(1);
                if !edge.label.is_empty() {
                    edge_labels.insert(edge.label.clone());
                }
            }
            _ => {}
        }
    }
    (
        nodes,
        edges,
        node_labels.into_iter().collect(),
        edge_labels.into_iter().collect(),
    )
}

pub(super) fn metrics_snapshot(
    runtime: &RedDBRuntime,
    _tenant: Option<&str>,
    _visible_collections: Option<&HashSet<String>>,
) -> Vec<UnifiedRecord> {
    let store = runtime.db().store();
    let schema = schema_arc(VirtualTableKind::Metrics.columns());
    super::metric_descriptor_catalog::list(store.as_ref())
        .into_iter()
        .map(|entry| {
            record(
                &schema,
                vec![
                    Value::text(entry.path),
                    Value::text(entry.kind),
                    Value::text(entry.role),
                    Value::Null,
                    Value::Null,
                    Value::Null,
                    Value::Boolean(true),
                    timestamp_ms_value(entry.created_at_ms),
                ],
            )
        })
        .collect()
}

fn document_counts(runtime: &RedDBRuntime, collection: &str) -> (u64, u64) {
    let mut document_count = 0u64;
    let mut field_names = HashSet::new();
    let Some(manager) = runtime.db().store().get_collection(collection) else {
        return (0, 0);
    };
    manager.for_each_entity(|entity| {
        let EntityData::Row(row) = &entity.data else {
            return true;
        };
        if !row
            .iter_fields()
            .any(|(name, value)| name == "body" && matches!(value, Value::Json(_) | Value::Text(_)))
        {
            return true;
        }
        document_count = document_count.saturating_add(1);
        for (name, _) in row.iter_fields() {
            field_names.insert(name.to_string());
        }
        if let Some(Value::Json(bytes)) = row.get_field("body") {
            if let Some(body_fields) = crate::document_body::body_fields(bytes) {
                for (name, _) in body_fields {
                    field_names.insert(name);
                }
            }
        }
        true
    });
    (document_count, field_names.len() as u64)
}
