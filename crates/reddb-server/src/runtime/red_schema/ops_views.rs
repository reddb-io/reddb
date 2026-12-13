//! Analytics / ops `red.*` snapshot builders.
//!
//! Serves `red.analytics.metrics`, `red.analytics.slos`, `red.analytics.sources`,
//! `red.schema_registry`, `red.subscriptions`, `red.retention`,
//! `red.materialized_views`, `red.queue_pending`, and `red.queues`.

use super::helpers::*;
use super::*;

pub(super) fn schema_registry_snapshot(runtime: &RedDBRuntime) -> Vec<UnifiedRecord> {
    let store = runtime.db().store();
    let schema = schema_arc(VirtualTableKind::SchemaRegistry.columns());
    super::analytics_schema_registry::list(store.as_ref())
        .into_iter()
        .map(|entry| {
            record(
                &schema,
                vec![
                    Value::text(entry.event_name),
                    Value::UnsignedInteger(entry.version as u64),
                    Value::text(entry.schema_json),
                    Value::TimestampMs(entry.registered_at_ms as i64),
                ],
            )
        })
        .collect()
}

pub(super) fn analytics_metrics_snapshot(runtime: &RedDBRuntime) -> Vec<UnifiedRecord> {
    let store = runtime.db().store();
    let schema = schema_arc(VirtualTableKind::AnalyticsMetrics.columns());
    super::metric_descriptor_catalog::list(store.as_ref())
        .into_iter()
        .map(|entry| {
            record(
                &schema,
                vec![
                    Value::text(entry.path),
                    Value::text(entry.kind),
                    Value::text(entry.role),
                    timestamp_ms_value(entry.created_at_ms),
                    opt_text(entry.source),
                    opt_text(entry.query),
                    entry
                        .window_ms
                        .map(|ms| Value::Integer(ms as i64))
                        .unwrap_or(Value::Null),
                    opt_text(entry.time_field),
                ],
            )
        })
        .collect()
}

pub(super) fn analytics_slos_snapshot(runtime: &RedDBRuntime) -> Vec<UnifiedRecord> {
    let store = runtime.db().store();
    let schema = schema_arc(VirtualTableKind::AnalyticsSlos.columns());
    super::slo_descriptor_catalog::list(store.as_ref())
        .into_iter()
        .map(|entry| {
            record(
                &schema,
                vec![
                    Value::text(entry.path),
                    Value::text(entry.metric_path),
                    Value::Float(entry.target),
                    Value::Integer(entry.window_ms as i64),
                    timestamp_ms_value(entry.created_at_ms),
                ],
            )
        })
        .collect()
}

pub(super) fn analytics_sources_snapshot(
    runtime: &RedDBRuntime,
    visible_collections: Option<&HashSet<String>>,
) -> Vec<UnifiedRecord> {
    let store = runtime.db().store();
    let schema = schema_arc(VirtualTableKind::AnalyticsSources.columns());
    super::analytics_source_catalog::list(store.as_ref())
        .into_iter()
        .filter(|entry| collection_is_visible(&entry.collection, visible_collections))
        .map(|entry| {
            record(
                &schema,
                vec![
                    Value::text(entry.name),
                    Value::text(entry.collection),
                    Value::text(entry.time_field),
                    Value::text(entry.event_field),
                    Value::text(entry.actor_field),
                    opt_text(entry.session_field),
                    opt_text(entry.properties_field),
                    timestamp_ms_value(entry.created_at_ms),
                ],
            )
        })
        .collect()
}

pub(super) fn forks_snapshot(runtime: &RedDBRuntime) -> RedDBResult<Vec<UnifiedRecord>> {
    let schema = schema_arc(VirtualTableKind::Forks.columns());
    Ok(runtime
        .list_store_forks()?
        .into_iter()
        .map(|fork| {
            record(
                &schema,
                vec![
                    Value::text(fork.name),
                    Value::text(fork.parent_store),
                    Value::UnsignedInteger(fork.fork_lsn),
                    Value::text(fork.hydration_state.as_str()),
                    Value::UnsignedInteger(fork.collections_total),
                    Value::UnsignedInteger(fork.shared_by_reference),
                    Value::UnsignedInteger(fork.hydrating),
                    Value::UnsignedInteger(fork.hydrated),
                ],
            )
        })
        .collect())
}

pub(super) fn subscriptions_snapshot(
    runtime: &RedDBRuntime,
    visible_collections: Option<&HashSet<String>>,
) -> RedDBResult<Vec<UnifiedRecord>> {
    let snapshot = runtime.try_catalog()?;
    let schema = schema_arc(VirtualTableKind::Subscriptions.columns());
    let store = runtime.db().store();
    let contracts = runtime.db().collection_contracts();
    let created_at_by_collection: HashMap<&str, u128> = contracts
        .iter()
        .map(|c| (c.name.as_str(), c.created_at_unix_ms))
        .collect();
    let mut records = Vec::new();

    for collection in snapshot.collections {
        if !collection_is_visible(&collection.name, visible_collections) {
            continue;
        }
        let created_at = created_at_by_collection
            .get(collection.name.as_str())
            .copied()
            .unwrap_or(0);
        for sub in collection.subscriptions {
            let mode =
                subscription_queue_mode(store.as_ref(), &sub.target_queue).to_ascii_uppercase();
            let name = if sub.name.is_empty() {
                format!("{}_to_{}", sub.source, sub.target_queue)
            } else {
                sub.name.clone()
            };
            records.push(record(
                &schema,
                vec![
                    Value::text(name),
                    Value::text(sub.source),
                    Value::text(sub.target_queue.clone()),
                    Value::text(mode),
                    text_array(sub.ops_filter.iter().map(|op| op.as_str())),
                    opt_text(sub.where_filter),
                    text_array(sub.redact_fields),
                    Value::Boolean(sub.enabled),
                    Value::UnsignedInteger(0),
                    Value::UnsignedInteger(outbox_dlq_count(store.as_ref(), &sub.target_queue)),
                    Value::TimestampMs(created_at as i64),
                ],
            ));
        }
    }
    Ok(records)
}

fn outbox_dlq_count(store: &UnifiedStore, target_queue: &str) -> u64 {
    let dlq = format!("{target_queue}_outbox_dlq");
    store.get_collection(&dlq).map_or(0, |manager| {
        manager
            .query_all(|entity| {
                matches!(&entity.kind, crate::storage::EntityKind::QueueMessage { queue, .. } if queue == &dlq)
            })
            .len() as u64
    })
}

fn subscription_queue_mode(store: &UnifiedStore, queue: &str) -> String {
    match store.get_config(&format!("queue.{queue}.mode")) {
        Some(Value::Text(value)) => value.to_string(),
        _ => super::impl_queue::queue_mode_str(store, queue).to_string(),
    }
}

pub(super) fn retention_snapshot(
    runtime: &RedDBRuntime,
    visible_collections: Option<&HashSet<String>>,
) -> RedDBResult<Vec<UnifiedRecord>> {
    let snapshot = runtime.try_catalog()?;
    let schema = schema_arc(VirtualTableKind::Retention.columns());
    let db = runtime.db();
    let store = db.store();
    let now_ms = now_unix_ms();

    Ok(snapshot
        .collections
        .into_iter()
        .filter(|c| collection_is_visible(&c.name, visible_collections))
        .map(|collection| {
            let contract = db.collection_contract(&collection.name);
            let retention_ms = contract.as_ref().and_then(|c| c.retention_duration_ms);
            let ts_column = contract
                .as_ref()
                .and_then(crate::runtime::retention_filter::resolve_timestamp_column);
            let cutoff = retention_ms.map(|ret| {
                super::super::retention_sweeper::cutoff_ms(
                    u64::try_from(now_ms).unwrap_or(u64::MAX),
                    ret,
                )
            });
            let mut oldest_ts: Option<i64> = None;
            let mut expired_count: u64 = 0;
            if let Some(manager) = store.get_collection(&collection.name) {
                manager.for_each_entity(|entity| {
                    let ts = match ts_column.as_deref() {
                        Some("created_at") => i64::try_from(entity.created_at)
                            .ok()
                            .and_then(|v| v.checked_mul(1_000)),
                        Some("updated_at") => i64::try_from(entity.updated_at)
                            .ok()
                            .and_then(|v| v.checked_mul(1_000)),
                        Some(name) => entity
                            .data
                            .as_row()
                            .and_then(|row| row.get_field(name))
                            .and_then(value_as_ms),
                        None => Some(entity.created_at as i64),
                    };
                    if let Some(t) = ts {
                        oldest_ts = Some(oldest_ts.map_or(t, |prev| prev.min(t)));
                        if cutoff.is_some_and(|c| t < c) {
                            expired_count = expired_count.saturating_add(1);
                        }
                    }
                    true
                });
            }

            let sweeper = runtime.inner.retention_sweeper.read().get(&collection.name);
            let last_sweep_at = if sweeper.last_sweep_at_ms == 0 {
                Value::Null
            } else {
                Value::TimestampMs(sweeper.last_sweep_at_ms as i64)
            };
            record(
                &schema,
                vec![
                    Value::text(collection.name),
                    opt_uint(retention_ms),
                    oldest_ts.map(Value::BigInt).unwrap_or(Value::Null),
                    Value::UnsignedInteger(expired_count),
                    last_sweep_at,
                    Value::UnsignedInteger(sweeper.rows_swept_total),
                    Value::UnsignedInteger(sweeper.segments_retired_total),
                    Value::UnsignedInteger(sweeper.last_pending_estimate),
                    Value::UnsignedInteger(sweeper.ttl_rows_swept_total),
                    Value::UnsignedInteger(sweeper.ttl_pending_estimate),
                    Value::UnsignedInteger(sweeper.ttl_last_sweep_duration_ms),
                ],
            )
        })
        .collect())
}

pub(super) fn materialized_views_snapshot(runtime: &RedDBRuntime) -> Vec<UnifiedRecord> {
    let schema = schema_arc(VirtualTableKind::MaterializedViews.columns());
    runtime
        .materialized_view_metadata()
        .into_iter()
        .map(|m| {
            let last_refresh_at = if m.last_refresh_at_ms == 0 {
                Value::Null
            } else {
                Value::TimestampMs(m.last_refresh_at_ms as i64)
            };
            record(
                &schema,
                vec![
                    Value::text(m.name),
                    Value::text(m.query_text),
                    opt_uint(m.refresh_every_ms),
                    last_refresh_at,
                    Value::UnsignedInteger(m.last_refresh_duration_ms),
                    opt_text(m.last_error),
                    Value::UnsignedInteger(m.current_row_count),
                ],
            )
        })
        .collect()
}

fn queue_lock_deadlines(
    collections: &[crate::catalog::CollectionDescriptor],
) -> HashMap<String, u64> {
    collections
        .iter()
        .filter_map(|c| c.queue_lock_deadline_ms.map(|ms| (c.name.clone(), ms)))
        .collect()
}

fn queue_meta_pending_entities(
    manager: &crate::storage::unified::SegmentManager,
) -> Vec<UnifiedEntity> {
    manager.query_all(|entity| {
        entity.data.as_row().is_some_and(|row| {
            matches!(
                row_text(row, "kind").as_deref(),
                Some("queue_pending") | Some("queue_pending_lc")
            )
        })
    })
}

/// Issue #536 — per-row pending-delivery drill-down from `red.queue.meta`.
pub(super) fn queue_pending_snapshot(
    runtime: &RedDBRuntime,
    visible_collections: Option<&HashSet<String>>,
) -> RedDBResult<Vec<UnifiedRecord>> {
    use reddb_rql::ast::DEFAULT_QUEUE_LOCK_DEADLINE_MS;

    let schema = schema_arc(VirtualTableKind::QueuePending.columns());
    let store = runtime.db().store();
    let Some(manager) = store.get_collection("red.queue.meta") else {
        return Ok(Vec::new());
    };
    let snapshot = runtime.try_catalog()?;
    let queue_lock_ms = queue_lock_deadlines(&snapshot.collections);

    let attempts_by_key: HashMap<(String, String, u64), u64> = manager
        .query_all(|entity| {
            entity
                .data
                .as_row()
                .is_some_and(|row| row_text(row, "kind").as_deref() == Some("queue_attempts_lc"))
        })
        .into_iter()
        .filter_map(|entity| {
            let row = entity.data.as_row()?;
            Some((
                (
                    row_text(row, "queue")?,
                    row_text(row, "group")?,
                    row_u64(row, "message_id")?,
                ),
                row_u64(row, "attempts").unwrap_or(1),
            ))
        })
        .collect();

    let mut records = Vec::new();
    let mut seen_pending: HashSet<(String, String, u64)> = HashSet::new();
    for entity in queue_meta_pending_entities(&manager) {
        let Some(row) = entity.data.as_row() else {
            continue;
        };
        let Some(queue) = row_text(row, "queue") else {
            continue;
        };
        if !collection_is_visible(&queue, visible_collections) {
            continue;
        }
        let Some(group) = row_text(row, "group") else {
            continue;
        };
        let Some(message_id) = row_u64(row, "message_id") else {
            continue;
        };
        if !seen_pending.insert((queue.clone(), group.clone(), message_id)) {
            continue;
        }
        let kind = row_text(row, "kind").unwrap_or_default();
        let consumer = row_text(row, "consumer").unwrap_or_default();
        let lock_ms = queue_lock_ms
            .get(&queue)
            .copied()
            .unwrap_or(DEFAULT_QUEUE_LOCK_DEADLINE_MS);
        let (lock_deadline_ms, delivery_count, delivery_id) = if kind == "queue_pending_lc" {
            let deadline_ns = row_u64(row, "lock_deadline_ns").unwrap_or(0);
            let delivery_count = attempts_by_key
                .get(&(queue.clone(), group.clone(), message_id))
                .copied()
                .unwrap_or(1);
            (
                deadline_ns / 1_000_000,
                delivery_count,
                row_text(row, "delivery_id").unwrap_or_default(),
            )
        } else {
            let delivered_at_ns = row_u64(row, "delivered_at_ns").unwrap_or(0);
            let delivery_count = row_u64(row, "delivery_count").unwrap_or(1);
            (
                (delivered_at_ns / 1_000_000).saturating_add(lock_ms),
                delivery_count,
                format!("{queue}:{group}:{message_id}:{delivery_count}"),
            )
        };
        let ordering_key = opt_text(super::super::impl_queue::read_message_ordering_key(
            store.as_ref(),
            &queue,
            EntityId::new(message_id),
        ));
        records.push(record(
            &schema,
            vec![
                Value::text(queue),
                Value::text(group),
                Value::UnsignedInteger(message_id),
                Value::text(delivery_id),
                ordering_key,
                Value::UnsignedInteger(delivery_count.saturating_sub(1)),
                Value::TimestampMs(lock_deadline_ms as i64),
                Value::text(consumer),
            ],
        ));
    }
    Ok(records)
}

/// Issue #535 — per-queue introspection backing `red.queues` and `SHOW QUEUES`.
pub(super) fn queues_snapshot(
    runtime: &RedDBRuntime,
    tenant: Option<&str>,
    visible_collections: Option<&HashSet<String>>,
) -> RedDBResult<Vec<UnifiedRecord>> {
    use reddb_rql::ast::DEFAULT_QUEUE_LOCK_DEADLINE_MS;

    let snapshot = runtime.try_catalog()?;
    let schema = schema_arc(VirtualTableKind::Queues.columns());
    let store = runtime.db().store();
    let internal_registry = InternalCollectionRegistry::from_store(store.as_ref());
    let now_ms = now_unix_ms() as u64;
    let queue_lock_ms = queue_lock_deadlines(&snapshot.collections);

    let mut per_queue: HashMap<String, (u64, u64)> = HashMap::new();
    let mut seen_pending: HashSet<(String, String, u64)> = HashSet::new();
    if let Some(manager) = store.get_collection("red.queue.meta") {
        for entity in queue_meta_pending_entities(&manager) {
            let Some(row) = entity.data.as_row() else {
                continue;
            };
            let Some(queue) = row_text(row, "queue") else {
                continue;
            };
            let group = row_text(row, "group").unwrap_or_default();
            let message_id = row_u64(row, "message_id").unwrap_or(0);
            if !seen_pending.insert((queue.clone(), group, message_id)) {
                continue;
            }
            let delivered_at_ns = match row_text(row, "kind").as_deref() {
                Some("queue_pending_lc") => {
                    let lock_ms = queue_lock_ms
                        .get(&queue)
                        .copied()
                        .unwrap_or(DEFAULT_QUEUE_LOCK_DEADLINE_MS);
                    row_u64(row, "lock_deadline_ns")
                        .unwrap_or(0)
                        .saturating_sub(lock_ms.saturating_mul(1_000_000))
                }
                _ => row_u64(row, "delivered_at_ns").unwrap_or(0),
            };
            let entry = per_queue.entry(queue).or_insert((0, u64::MAX));
            entry.0 = entry.0.saturating_add(1);
            if delivered_at_ns > 0 && delivered_at_ns < entry.1 {
                entry.1 = delivered_at_ns;
            }
        }
    }

    Ok(snapshot
        .collections
        .into_iter()
        .filter(|c| {
            c.model == CollectionModel::Queue
                && collection_matches_scope(store.as_ref(), &c.name, tenant, visible_collections)
        })
        .map(|collection| {
            let mode_value = Value::text(
                collection
                    .queue_mode
                    .map(|m| m.as_str())
                    .unwrap_or_else(|| {
                        super::impl_queue::queue_mode_str(store.as_ref(), &collection.name)
                    })
                    .to_ascii_uppercase(),
            );
            let (total_pending, oldest_age_ms) = match per_queue.get(&collection.name) {
                Some(&(count, oldest_ns)) if count > 0 && oldest_ns != u64::MAX => {
                    (count, Some(now_ms.saturating_sub(oldest_ns / 1_000_000)))
                }
                Some(&(count, _)) => (count, None),
                None => (0, None),
            };
            let internal = internal_registry.is_internal(&collection.name);
            record(
                &schema,
                vec![
                    Value::text(collection.name),
                    mode_value,
                    Value::UnsignedInteger(collection.entities as u64),
                    Value::UnsignedInteger(total_pending),
                    opt_uint(oldest_age_ms),
                    opt_text(collection.queue_dlq_target),
                    Value::Boolean(collection.attention_required),
                    Value::Boolean(internal),
                ],
            )
        })
        .collect())
}

fn row_u64(row: &crate::storage::unified::entity::RowData, field: &str) -> Option<u64> {
    match row.get_field(field)? {
        Value::UnsignedInteger(v) => Some(*v),
        Value::Integer(v) if *v >= 0 => Some(*v as u64),
        _ => None,
    }
}
