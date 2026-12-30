//! Durable Stream DDL and operational command execution (ADR 0090 / issue #2344).
//!
//! Unifies `CollectionModel::Stream` with WAL-persisted monotonic per-partition
//! offsets, Kafka `read_committed` Last Stable Offset (LSO) visibility-order
//! guarantees, durable consumer group offsets & cooperative partition assignment,
//! live tailing (`WAIT`), producer idempotency (`DEDUP`), retention/compaction,
//! and atomic CDC (`WITH EVENTS ... TARGET STREAM`).

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::storage::unified::entity::RowData;
use reddb_rql::ast::{
    AlterStreamQuery, CreateStreamQuery, DropStreamQuery, StreamAppendEntry, StreamCleanupPolicy,
    StreamCommand, StreamConfig, StreamOffsetSpec, StreamTrimMode, STREAM_PARTITIONS_DEFAULT,
    STREAM_PARTITIONS_MAX,
};
use reddb_types::Value;

use super::execution_context::{
    capture_current_snapshot, current_connection_id, current_tenant, SnapshotContext,
};
use super::queue_wait_registry::WaitOutcome;
use super::stream_coordinator::{
    StreamCoordinator, STREAM_DEDUP_WINDOW_MS_DEFAULT, STREAM_MAX_WAIT_MS_CONFIG_KEY,
    STREAM_MAX_WAIT_MS_DEFAULT,
};
use super::stream_storage_index::{self, PartitionBounds, StreamEventRow, STREAM_META_COLLECTION};
use super::*;

pub(crate) const STREAM_READ_WAIT_CANCELLED: &str =
    "STREAM READ WAIT cancelled — server shutting down";

fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or(0)
}

pub(crate) fn stream_wait_scope() -> String {
    current_tenant().unwrap_or_else(|| "global".to_string())
}

/// Output of one durable stream append (shared by SQL, CDC, and RedWire binary).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct StreamAppendReceipt {
    pub(crate) partition: u32,
    pub(crate) offset: u64,
    pub(crate) timestamp_ms: u64,
    pub(crate) deduplicated: bool,
}

/// Output of a durable stream fetch (shared by SQL and RedWire binary).
#[derive(Debug, Clone)]
pub(crate) struct StreamFetchOutput {
    pub(crate) events: Vec<StreamEventRow>,
    pub(crate) high_watermarks: BTreeMap<u32, u64>,
}

/// Per-`(stream, group, partition)` consumer lag snapshot for `red.stream_groups`
/// and Prometheus `reddb_stream_consumer_lag`.
#[derive(Debug, Clone)]
pub(crate) struct StreamGroupLagRow {
    pub(crate) stream: String,
    pub(crate) group: String,
    pub(crate) partition: u32,
    pub(crate) committed_offset: u64,
    pub(crate) head_offset: u64,
    pub(crate) tail_offset: u64,
    pub(crate) last_stable_offset: u64,
    pub(crate) lag: u64,
    pub(crate) expired_gap: u64,
    pub(crate) owner_consumer: Option<String>,
    pub(crate) updated_at_ms: u64,
}

pub(crate) fn stream_collection_contract(
    name: &str,
    description: Option<String>,
    retention_ms: Option<u64>,
    config: StreamConfig,
) -> crate::physical::CollectionContract {
    let now = now_unix_ms() as u128;
    crate::physical::CollectionContract {
        graph_contract: None,
        name: name.to_string(),
        description,
        description_generated: false,
        declared_model: crate::catalog::CollectionModel::Stream,
        schema_mode: crate::catalog::SchemaMode::Dynamic,
        origin: crate::physical::ContractOrigin::Explicit,
        version: 1,
        created_at_unix_ms: now,
        updated_at_unix_ms: now,
        default_ttl_ms: None,
        vector_dimension: None,
        vector_metric: None,
        vector_index_strategy: crate::catalog::VectorIndexStrategy::Standard,
        context_index_fields: Vec::new(),
        declared_columns: Vec::new(),
        table_def: None,
        timestamps_enabled: true,
        context_index_enabled: false,
        metrics_raw_retention_ms: None,
        pg_publications: Vec::new(),
        metrics_rollup_policies: Vec::new(),
        metrics_tenant_identity: None,
        metrics_namespace: None,
        append_only: true,
        subscriptions: Vec::new(),
        analytics_config: Vec::new(),
        session_key: None,
        session_gap_ms: None,
        retention_duration_ms: retention_ms,
        retention_column: None,
        analytical_storage: None,
        ai_policy: None,
        stream_config: Some(config),
    }
}

#[allow(clippy::too_many_arguments)]
fn build_stream_entity(
    table: Arc<str>,
    schema: Arc<Vec<String>>,
    partition: u32,
    offset: u64,
    timestamp_ms: u64,
    key: Option<String>,
    headers: Option<Value>,
    payload: Value,
    xid: Option<crate::storage::transaction::snapshot::Xid>,
) -> UnifiedEntity {
    // Alphabetical canonical column layout matching `stream_storage_index`:
    // [created_at, headers, key, offset, partition, payload, timestamp_ms]
    // Eliminates per-event HashMap + 7 String allocations, avoids payload
    // cloning inside `SegmentManager::bulk_insert`, and hits `entity_codec`'s
    // zero-allocation stack-sorted <= 16 column WAL serialization fast path.
    let columns = vec![
        Value::UnsignedInteger(timestamp_ms),
        headers.unwrap_or(Value::Null),
        key.map(Value::text).unwrap_or(Value::Null),
        Value::UnsignedInteger(offset),
        Value::UnsignedInteger(u64::from(partition)),
        payload,
        Value::UnsignedInteger(timestamp_ms),
    ];

    let mut entity = UnifiedEntity::new(
        EntityId::new(0),
        EntityKind::TableRow { table, row_id: 0 },
        EntityData::Row(RowData {
            columns,
            named: None,
            schema: Some(schema),
        }),
    );
    entity.created_at = timestamp_ms / 1_000;
    entity.updated_at = entity.created_at;
    if let Some(xid) = xid {
        entity.set_xmin(xid);
    }
    entity
}

fn make_records(columns: &[&str], rows: Vec<Vec<Value>>) -> UnifiedResult {
    let schema: Arc<Vec<Arc<str>>> =
        Arc::new(columns.iter().map(|c| Arc::<str>::from(*c)).collect());
    let records = rows
        .into_iter()
        .map(|vals| UnifiedRecord::with_schema(Arc::clone(&schema), vals))
        .collect();
    let mut res = UnifiedResult::with_columns(columns.iter().map(|c| (*c).to_string()).collect());
    res.records = records;
    res
}

/// Resolved row-level security gate for read-side stream operations.
enum StreamRlsGate {
    /// RLS/tenancy is not restricting the caller on this stream (fast path).
    Unrestricted,
    /// RLS is enabled on the stream and no policy admits this caller.
    DenyAll,
    /// RLS is enabled with a concrete row filter predicate.
    Filter(reddb_rql::ast::Filter),
}

fn stream_query_result(
    raw_query: &str,
    statement: &'static str,
    statement_type: &'static str,
    affected_rows: u64,
    result: UnifiedResult,
) -> RuntimeQueryResult {
    RuntimeQueryResult {
        query: raw_query.to_string(),
        mode: QueryMode::Sql,
        statement,
        engine: "runtime-stream",
        result,
        affected_rows,
        statement_type,
        bookmark: None,
        notice: None,
    }
}

impl RedDBRuntime {
    pub(crate) fn stream_coordinator(&self) -> Arc<StreamCoordinator> {
        Arc::clone(&self.inner.stream_coordinator)
    }

    pub(crate) fn finalize_pending_stream_tx(&self, conn_id: u64) {
        self.inner.stream_coordinator.finalize_tx(conn_id);
    }

    pub(crate) fn discard_pending_stream_tx(&self, conn_id: u64) {
        self.inner.stream_coordinator.discard_tx(conn_id);
    }

    /// Maximum allowed `STREAM READ ... WAIT <duration>` configured via
    /// `red.config` (`stream.max_wait_ms`, default 60 s).
    pub(crate) fn stream_max_wait_ms(&self) -> u64 {
        let store = self.inner.db.snapshot().store();
        match store.get_config(STREAM_MAX_WAIT_MS_CONFIG_KEY) {
            Some(Value::UnsignedInteger(ms)) => ms,
            Some(Value::Integer(ms)) => u64::try_from(ms).unwrap_or(STREAM_MAX_WAIT_MS_DEFAULT),
            Some(Value::Text(s)) => s.parse::<u64>().unwrap_or(STREAM_MAX_WAIT_MS_DEFAULT),
            _ => STREAM_MAX_WAIT_MS_DEFAULT,
        }
    }

    fn stream_select_rls_gate(&self, stream: &str) -> RedDBResult<StreamRlsGate> {
        if !super::execution_context::row_policies_limit_caller()
            || !super::rls_injection::rls_is_enabled(self, stream)
        {
            return Ok(StreamRlsGate::Unrestricted);
        }
        match super::rls_injection::rls_policy_filter_for_kind(
            self,
            stream,
            reddb_rql::ast::PolicyAction::Select,
            reddb_rql::ast::PolicyTargetKind::Table,
        )? {
            Some(filter) => Ok(StreamRlsGate::Filter(filter)),
            None => Ok(StreamRlsGate::DenyAll),
        }
    }

    fn require_stream_contract(
        &self,
        stream: &str,
    ) -> RedDBResult<Arc<crate::physical::CollectionContract>> {
        let contract = self
            .inner
            .db
            .snapshot()
            .collection_contract_arc(stream)
            .ok_or_else(|| RedDBError::NotFound(format!("stream '{stream}' not found")))?;
        if contract.declared_model != crate::catalog::CollectionModel::Stream {
            return Err(RedDBError::InvalidOperation(format!(
                "collection '{}' has model '{}', expected 'stream'",
                stream,
                contract.declared_model.core_name()
            )));
        }
        Ok(contract)
    }

    /// Execute `CREATE STREAM [IF NOT EXISTS] name ...`.
    pub fn execute_create_stream(
        &self,
        raw_query: &str,
        query: &CreateStreamQuery,
    ) -> RedDBResult<RuntimeQueryResult> {
        self.check_write(crate::runtime::write_gate::WriteKind::Ddl)?;
        if super::impl_ddl::is_system_schema_name(&query.name) {
            return Err(RedDBError::Query("system schema is read-only".to_string()));
        }
        if query.partitions == 0 || query.partitions > STREAM_PARTITIONS_MAX {
            return Err(RedDBError::Query(format!(
                "stream partitions must be between 1 and {STREAM_PARTITIONS_MAX}"
            )));
        }

        let db = self.inner.db.snapshot();
        let store = db.store();
        if store.get_collection(&query.name).is_some() {
            if query.if_not_exists {
                return Ok(RuntimeQueryResult::ok_message(
                    raw_query.to_string(),
                    &format!("stream '{}' already exists", query.name),
                    "create",
                ));
            }
            return Err(RedDBError::Query(format!(
                "stream '{}' already exists",
                query.name
            )));
        }
        self.refuse_name_of_a_view(&query.name)?;

        store
            .create_collection(&query.name)
            .map_err(|err| RedDBError::Internal(err.to_string()))?;
        stream_storage_index::prepare_stream_store(store.as_ref(), &query.name)?;

        let config = StreamConfig {
            partitions: query.partitions,
            max_events: query.max_events,
            max_bytes: query.max_bytes,
            cleanup_policy: query.cleanup_policy,
            dedup_window_ms: query.dedup_window_ms,
        };
        let contract = stream_collection_contract(
            &query.name,
            query.description.clone(),
            query.retention_ms,
            config,
        );
        db.save_collection_contract(contract)
            .map_err(|err| RedDBError::Internal(err.to_string()))?;
        db.persist_metadata()
            .map_err(|err| RedDBError::Internal(err.to_string()))?;
        self.definition_changed(&query.name);

        Ok(RuntimeQueryResult::ok_message(
            raw_query.to_string(),
            &format!(
                "created stream '{}' ({} partition{})",
                query.name,
                query.partitions,
                if query.partitions == 1 { "" } else { "s" }
            ),
            "create",
        ))
    }

    /// Execute `ALTER STREAM name SET ... | UNSET ...`.
    pub fn execute_alter_stream(
        &self,
        raw_query: &str,
        query: &AlterStreamQuery,
    ) -> RedDBResult<RuntimeQueryResult> {
        self.check_write(crate::runtime::write_gate::WriteKind::Ddl)?;
        let existing = self.require_stream_contract(&query.name)?;
        let mut contract = (*existing).clone();
        let mut cfg = contract.effective_stream_config();

        if let Some(new_partitions) = query.partitions {
            if new_partitions < cfg.partitions {
                return Err(RedDBError::InvalidOperation(format!(
                    "cannot decrease partitions on stream '{}' from {} to {} (partition count is monotonically increasing)",
                    query.name, cfg.partitions, new_partitions
                )));
            }
            if new_partitions > STREAM_PARTITIONS_MAX {
                return Err(RedDBError::Query(format!(
                    "stream partitions must be between 1 and {STREAM_PARTITIONS_MAX}"
                )));
            }
            cfg.partitions = new_partitions;
        }
        if let Some(retention_ms) = query.retention_ms {
            contract.retention_duration_ms = retention_ms;
        }
        if let Some(max_events) = query.max_events {
            cfg.max_events = max_events;
        }
        if let Some(max_bytes) = query.max_bytes {
            cfg.max_bytes = max_bytes;
        }
        if let Some(cleanup_policy) = query.cleanup_policy {
            cfg.cleanup_policy = cleanup_policy;
        }
        if let Some(dedup_window_ms) = query.dedup_window_ms {
            cfg.dedup_window_ms = dedup_window_ms;
        }
        if let Some(description) = &query.description {
            contract.description = Some(description.clone());
        }

        contract.stream_config = Some(cfg);
        contract.version = contract.version.saturating_add(1);
        contract.updated_at_unix_ms = now_unix_ms() as u128;

        let db = self.inner.db.snapshot();
        db.save_collection_contract(contract)
            .map_err(|err| RedDBError::Internal(err.to_string()))?;
        db.persist_metadata()
            .map_err(|err| RedDBError::Internal(err.to_string()))?;
        self.definition_changed(&query.name);

        Ok(RuntimeQueryResult::ok_message(
            raw_query.to_string(),
            &format!("altered stream '{}'", query.name),
            "alter",
        ))
    }

    /// Execute `DROP STREAM [IF EXISTS] name`.
    pub fn execute_drop_stream(
        &self,
        raw_query: &str,
        query: &DropStreamQuery,
    ) -> RedDBResult<RuntimeQueryResult> {
        let store = self.inner.db.snapshot().store();
        let res = self.execute_drop_typed_collection(
            raw_query,
            &query.name,
            query.if_exists,
            crate::catalog::CollectionModel::Stream,
            "stream",
        )?;
        let _ = stream_storage_index::meta_delete_all_for_stream(store.as_ref(), &query.name);
        self.inner.stream_coordinator.drop_stream(&query.name);
        Ok(res)
    }

    /// Clean up stream metadata & coordinator caches when a stream is dropped
    /// via polymorphic `DROP COLLECTION <name>`.
    pub(crate) fn cleanup_dropped_stream_state(&self, stream: &str) {
        let store = self.inner.db.snapshot().store();
        let _ = stream_storage_index::meta_delete_all_for_stream(store.as_ref(), stream);
        self.inner.stream_coordinator.drop_stream(stream);
    }

    /// Execute a `STREAM <verb> ...` command.
    pub fn execute_stream_command(
        &self,
        raw_query: &str,
        cmd: &StreamCommand,
    ) -> RedDBResult<RuntimeQueryResult> {
        let is_read_only = matches!(
            cmd,
            StreamCommand::Read {
                auto_commit: false,
                ..
            } | StreamCommand::GetOffset { .. }
                | StreamCommand::Len { .. }
        );
        if !is_read_only {
            let kind = if matches!(
                cmd,
                StreamCommand::Trim { .. } | StreamCommand::GroupDrop { .. }
            ) {
                crate::runtime::write_gate::WriteKind::Delete
            } else {
                crate::runtime::write_gate::WriteKind::Dml
            };
            self.check_write(kind)?;
        }

        match cmd {
            StreamCommand::Append {
                stream,
                partition,
                key,
                headers,
                dedup_key,
                timestamp_ms,
                payload,
            } => {
                let entry = StreamAppendEntry {
                    partition: *partition,
                    key: key.clone(),
                    headers: headers.clone(),
                    dedup_key: dedup_key.clone(),
                    timestamp_ms: *timestamp_ms,
                    payload: payload.clone(),
                };
                let receipts = self.stream_append_direct(stream, &[entry])?;
                let r = &receipts[0];
                let result = make_records(
                    &[
                        "stream",
                        "partition",
                        "offset",
                        "timestamp_ms",
                        "deduplicated",
                    ],
                    vec![vec![
                        Value::text_str(stream),
                        Value::UnsignedInteger(u64::from(r.partition)),
                        Value::UnsignedInteger(r.offset),
                        Value::UnsignedInteger(r.timestamp_ms),
                        Value::Boolean(r.deduplicated),
                    ]],
                );
                Ok(stream_query_result(
                    raw_query,
                    "stream_append",
                    "insert",
                    u64::from(!r.deduplicated),
                    result,
                ))
            }
            StreamCommand::AppendBatch { stream, entries } => {
                let receipts = self.stream_append_direct(stream, entries)?;
                let inserted = receipts.iter().filter(|r| !r.deduplicated).count() as u64;
                let rows = receipts
                    .into_iter()
                    .map(|r| {
                        vec![
                            Value::text_str(stream),
                            Value::UnsignedInteger(u64::from(r.partition)),
                            Value::UnsignedInteger(r.offset),
                            Value::UnsignedInteger(r.timestamp_ms),
                            Value::Boolean(r.deduplicated),
                        ]
                    })
                    .collect();
                let result = make_records(
                    &[
                        "stream",
                        "partition",
                        "offset",
                        "timestamp_ms",
                        "deduplicated",
                    ],
                    rows,
                );
                Ok(stream_query_result(
                    raw_query,
                    "stream_append_batch",
                    "insert",
                    inserted,
                    result,
                ))
            }
            StreamCommand::Read {
                stream,
                partition,
                from,
                group,
                consumer,
                limit,
                max_bytes,
                wait_ms,
                auto_commit,
            } => {
                let output = self.stream_read_sync(
                    stream,
                    *partition,
                    *from,
                    group.as_deref(),
                    consumer.as_deref(),
                    *limit,
                    *max_bytes,
                    *wait_ms,
                    *auto_commit,
                )?;
                let rows = output
                    .events
                    .into_iter()
                    .map(|ev| {
                        vec![
                            Value::UnsignedInteger(ev.offset),
                            Value::UnsignedInteger(u64::from(ev.partition)),
                            Value::UnsignedInteger(ev.timestamp_ms),
                            ev.key.map(Value::text).unwrap_or(Value::Null),
                            ev.headers,
                            ev.payload,
                        ]
                    })
                    .collect();
                let result = make_records(
                    &[
                        "offset",
                        "partition",
                        "timestamp_ms",
                        "key",
                        "headers",
                        "payload",
                    ],
                    rows,
                );
                Ok(stream_query_result(
                    raw_query,
                    "stream_read",
                    "select",
                    0,
                    result,
                ))
            }
            StreamCommand::CommitOffset {
                stream,
                group,
                partition,
                offset,
            } => {
                let p = partition.unwrap_or(0);
                let (committed, advanced) =
                    self.stream_commit_offset_direct(stream, group, p, *offset)?;
                let result = make_records(
                    &[
                        "stream",
                        "group",
                        "partition",
                        "committed_offset",
                        "advanced",
                    ],
                    vec![vec![
                        Value::text_str(stream),
                        Value::text_str(group),
                        Value::UnsignedInteger(u64::from(p)),
                        Value::UnsignedInteger(committed),
                        Value::Boolean(advanced),
                    ]],
                );
                Ok(stream_query_result(
                    raw_query,
                    "stream_commit_offset",
                    "update",
                    u64::from(advanced),
                    result,
                ))
            }
            StreamCommand::GetOffset {
                stream,
                group,
                partition,
            } => {
                let contract = self.require_stream_contract(stream)?;
                let cfg = contract.effective_stream_config();
                let db_snap = self.inner.db.snapshot();
                let store = db_snap.store();
                let snap = capture_current_snapshot();
                let rls_gate = self.stream_select_rls_gate(stream)?;
                let bounds_all = match &rls_gate {
                    StreamRlsGate::Unrestricted => stream_storage_index::all_partition_bounds(
                        store.as_ref(),
                        snap.as_ref(),
                        stream,
                        cfg.partitions,
                    ),
                    StreamRlsGate::DenyAll => BTreeMap::new(),
                    StreamRlsGate::Filter(filter) => {
                        stream_storage_index::all_partition_bounds_filtered(
                            store.as_ref(),
                            snap.as_ref(),
                            stream,
                            cfg.partitions,
                            |entity| {
                                super::query_exec::evaluate_entity_filter_with_db(
                                    Some(&db_snap),
                                    entity,
                                    filter,
                                    stream,
                                    stream,
                                )
                            },
                        )
                    }
                };
                let target_partitions: Vec<u32> = match partition {
                    Some(p) => {
                        validate_partition(stream, *p, cfg.partitions)?;
                        vec![*p]
                    }
                    None => (0..cfg.partitions).collect(),
                };
                let mut rows = Vec::with_capacity(target_partitions.len());
                for p in target_partitions {
                    let committed =
                        stream_storage_index::meta_get_offset(store.as_ref(), stream, group, p)
                            .map(|e| e.committed_offset)
                            .unwrap_or(0);
                    let b = bounds_all.get(&p).cloned().unwrap_or_default();
                    let raw_lso =
                        self.inner
                            .stream_coordinator
                            .last_stable_offset(store.as_ref(), stream, p);
                    let lso = match &rls_gate {
                        StreamRlsGate::Unrestricted => raw_lso,
                        StreamRlsGate::DenyAll => 0,
                        StreamRlsGate::Filter(_) => raw_lso.min(b.tail_offset),
                    };
                    let lag = lso.saturating_sub(committed);
                    rows.push(vec![
                        Value::text_str(stream),
                        Value::text_str(group),
                        Value::UnsignedInteger(u64::from(p)),
                        Value::UnsignedInteger(committed),
                        Value::UnsignedInteger(b.head_offset),
                        Value::UnsignedInteger(b.tail_offset),
                        Value::UnsignedInteger(lso),
                        Value::UnsignedInteger(lag),
                    ]);
                }
                let result = make_records(
                    &[
                        "stream",
                        "group",
                        "partition",
                        "committed_offset",
                        "head_offset",
                        "tail_offset",
                        "last_stable_offset",
                        "lag",
                    ],
                    rows,
                );
                Ok(stream_query_result(
                    raw_query,
                    "stream_get_offset",
                    "select",
                    0,
                    result,
                ))
            }
            StreamCommand::Seek {
                stream,
                group,
                partition,
                target,
            } => {
                let contract = self.require_stream_contract(stream)?;
                let cfg = contract.effective_stream_config();
                let store = self.inner.db.snapshot().store();
                let snap = capture_current_snapshot();
                let now = now_unix_ms();
                let target_partitions: Vec<u32> = match partition {
                    Some(p) => {
                        validate_partition(stream, *p, cfg.partitions)?;
                        vec![*p]
                    }
                    None => (0..cfg.partitions).collect(),
                };
                stream_storage_index::meta_ensure_group(store.as_ref(), stream, group, now)?;
                let mut rows = Vec::with_capacity(target_partitions.len());
                for p in target_partitions {
                    let lso =
                        self.inner
                            .stream_coordinator
                            .last_stable_offset(store.as_ref(), stream, p);
                    let committed = match target {
                        StreamOffsetSpec::Earliest => 0,
                        StreamOffsetSpec::Latest => lso,
                        StreamOffsetSpec::Offset(off) => off.saturating_sub(1),
                        StreamOffsetSpec::TimestampMs(ts) => {
                            match stream_storage_index::first_offset_at_or_after_timestamp(
                                store.as_ref(),
                                snap.as_ref(),
                                stream,
                                p,
                                *ts,
                                lso,
                            )? {
                                Some(first) => first.saturating_sub(1),
                                None => lso,
                            }
                        }
                    };
                    stream_storage_index::meta_upsert_offset(
                        store.as_ref(),
                        stream,
                        group,
                        p,
                        committed,
                        now,
                    )?;
                    rows.push(vec![
                        Value::text_str(stream),
                        Value::text_str(group),
                        Value::UnsignedInteger(u64::from(p)),
                        Value::UnsignedInteger(committed),
                        Value::UnsignedInteger(committed.saturating_add(1)),
                    ]);
                }
                let result = make_records(
                    &[
                        "stream",
                        "group",
                        "partition",
                        "committed_offset",
                        "next_offset",
                    ],
                    rows,
                );
                let affected = result.records.len() as u64;
                Ok(stream_query_result(
                    raw_query,
                    "stream_seek",
                    "update",
                    affected,
                    result,
                ))
            }
            StreamCommand::GroupCreate {
                stream,
                group,
                from,
            } => {
                let contract = self.require_stream_contract(stream)?;
                let cfg = contract.effective_stream_config();
                let store = self.inner.db.snapshot().store();
                let snap = capture_current_snapshot();
                let now = now_unix_ms();
                let created =
                    stream_storage_index::meta_ensure_group(store.as_ref(), stream, group, now)?;
                if created {
                    for p in 0..cfg.partitions {
                        let lso = self.inner.stream_coordinator.last_stable_offset(
                            store.as_ref(),
                            stream,
                            p,
                        );
                        let initial = match from {
                            StreamOffsetSpec::Earliest => 0,
                            StreamOffsetSpec::Latest => lso,
                            StreamOffsetSpec::Offset(off) => off.saturating_sub(1),
                            StreamOffsetSpec::TimestampMs(ts) => {
                                match stream_storage_index::first_offset_at_or_after_timestamp(
                                    store.as_ref(),
                                    snap.as_ref(),
                                    stream,
                                    p,
                                    *ts,
                                    lso,
                                )? {
                                    Some(first) => first.saturating_sub(1),
                                    None => lso,
                                }
                            }
                        };
                        stream_storage_index::meta_upsert_offset(
                            store.as_ref(),
                            stream,
                            group,
                            p,
                            initial,
                            now,
                        )?;
                    }
                }
                Ok(RuntimeQueryResult::ok_message(
                    raw_query.to_string(),
                    &format!(
                        "stream group '{}' {} on '{}'",
                        group,
                        if created { "created" } else { "already exists" },
                        stream
                    ),
                    "stream_group_create",
                ))
            }
            StreamCommand::GroupDrop { stream, group } => {
                let _ = self.require_stream_contract(stream)?;
                let store = self.inner.db.snapshot().store();
                let removed =
                    stream_storage_index::meta_delete_group(store.as_ref(), stream, group)?;
                self.inner.stream_coordinator.drop_group(stream, group);
                Ok(RuntimeQueryResult::ok_message(
                    raw_query.to_string(),
                    &format!(
                        "dropped stream group '{}' from '{}' ({} metadata entries removed)",
                        group, stream, removed
                    ),
                    "stream_group_drop",
                ))
            }
            StreamCommand::Trim {
                stream,
                partition,
                mode,
            } => {
                let contract = self.require_stream_contract(stream)?;
                let cfg = contract.effective_stream_config();
                let target_partitions: Vec<u32> = match partition {
                    Some(p) => {
                        validate_partition(stream, *p, cfg.partitions)?;
                        vec![*p]
                    }
                    None => (0..cfg.partitions).collect(),
                };
                let mut total_removed = 0u64;
                for p in target_partitions {
                    total_removed =
                        total_removed.saturating_add(self.trim_stream_partition(stream, p, *mode)?);
                }
                let result = make_records(
                    &["stream", "trimmed_events"],
                    vec![vec![
                        Value::text_str(stream),
                        Value::UnsignedInteger(total_removed),
                    ]],
                );
                Ok(stream_query_result(
                    raw_query,
                    "stream_trim",
                    "delete",
                    total_removed,
                    result,
                ))
            }
            StreamCommand::Len { stream, partition } => {
                let contract = self.require_stream_contract(stream)?;
                let cfg = contract.effective_stream_config();
                let db_snap = self.inner.db.snapshot();
                let store = db_snap.store();
                let snap = capture_current_snapshot();
                let rls_gate = self.stream_select_rls_gate(stream)?;
                let bounds_all = match &rls_gate {
                    StreamRlsGate::Unrestricted => stream_storage_index::all_partition_bounds(
                        store.as_ref(),
                        snap.as_ref(),
                        stream,
                        cfg.partitions,
                    ),
                    StreamRlsGate::DenyAll => BTreeMap::new(),
                    StreamRlsGate::Filter(filter) => {
                        stream_storage_index::all_partition_bounds_filtered(
                            store.as_ref(),
                            snap.as_ref(),
                            stream,
                            cfg.partitions,
                            |entity| {
                                super::query_exec::evaluate_entity_filter_with_db(
                                    Some(&db_snap),
                                    entity,
                                    filter,
                                    stream,
                                    stream,
                                )
                            },
                        )
                    }
                };
                let target_partitions: Vec<u32> = match partition {
                    Some(p) => {
                        validate_partition(stream, *p, cfg.partitions)?;
                        vec![*p]
                    }
                    None => (0..cfg.partitions).collect(),
                };
                let mut rows = Vec::with_capacity(target_partitions.len());
                for p in target_partitions {
                    let b = bounds_all.get(&p).cloned().unwrap_or_default();
                    let raw_lso =
                        self.inner
                            .stream_coordinator
                            .last_stable_offset(store.as_ref(), stream, p);
                    let lso = match &rls_gate {
                        StreamRlsGate::Unrestricted => raw_lso,
                        StreamRlsGate::DenyAll => 0,
                        StreamRlsGate::Filter(_) => raw_lso.min(b.tail_offset),
                    };
                    rows.push(vec![
                        Value::text_str(stream),
                        Value::UnsignedInteger(u64::from(p)),
                        Value::UnsignedInteger(b.head_offset),
                        Value::UnsignedInteger(b.tail_offset),
                        Value::UnsignedInteger(lso),
                        Value::UnsignedInteger(b.event_count),
                        Value::UnsignedInteger(b.bytes_estimated),
                    ]);
                }
                let result = make_records(
                    &[
                        "stream",
                        "partition",
                        "head_offset",
                        "tail_offset",
                        "last_stable_offset",
                        "event_count",
                        "bytes_estimated",
                    ],
                    rows,
                );
                Ok(stream_query_result(
                    raw_query,
                    "stream_len",
                    "select",
                    0,
                    result,
                ))
            }
        }
    }

    /// High-speed direct append used by SQL `STREAM APPEND` / `APPEND BATCH`,
    /// atomic CDC (`WITH EVENTS ... TARGET STREAM`), and RedWire binary
    /// `MessageKind::StreamAppend`.
    pub(crate) fn stream_append_direct(
        &self,
        stream: &str,
        entries: &[StreamAppendEntry],
    ) -> RedDBResult<Vec<StreamAppendReceipt>> {
        if entries.is_empty() {
            return Ok(Vec::new());
        }
        let contract = self.require_stream_contract(stream)?;
        let cfg = contract.effective_stream_config();
        let store = self.inner.db.snapshot().store();
        stream_storage_index::prepare_stream_store(store.as_ref(), stream)?;

        let now = now_unix_ms();
        let scope = stream_wait_scope();
        let xid = self.write_xid(stream);
        let conn_id = current_connection_id();
        let dedup_window_ms = cfg
            .dedup_window_ms
            .unwrap_or(STREAM_DEDUP_WINDOW_MS_DEFAULT);

        // Step 1: validate explicit partitions, resolve target partitions, and
        // check producer idempotency dedup hits before allocating offsets.
        let mut receipts: Vec<Option<StreamAppendReceipt>> = vec![None; entries.len()];
        let mut by_partition: BTreeMap<u32, Vec<usize>> = BTreeMap::new();

        for (idx, entry) in entries.iter().enumerate() {
            if let Some(p) = entry.partition {
                validate_partition(stream, p, cfg.partitions)?;
            }
            let partition = self.inner.stream_coordinator.choose_partition(
                stream,
                cfg.partitions,
                entry.partition,
                entry.key.as_deref(),
            );
            if let Some(dedup_key) = entry.dedup_key.as_deref() {
                if let Some(existing_offset) = stream_storage_index::meta_lookup_dedup(
                    store.as_ref(),
                    stream,
                    partition,
                    dedup_key,
                    now,
                ) {
                    self.inner
                        .stream_coordinator
                        .telemetry
                        .dedup_hits_total
                        .fetch_add(1, Ordering::Relaxed);
                    receipts[idx] = Some(StreamAppendReceipt {
                        partition,
                        offset: existing_offset,
                        timestamp_ms: entry.timestamp_ms.unwrap_or(now),
                        deduplicated: true,
                    });
                    continue;
                }
            }
            by_partition.entry(partition).or_default().push(idx);
        }

        if by_partition.is_empty() {
            return Ok(receipts
                .into_iter()
                .map(|r| r.expect("invariant: all entries deduplicated"))
                .collect());
        }

        // Step 2: reserve contiguous monotonic offsets per partition under LSO
        // fences, insert entities into UnifiedStore, record dedup markers and
        // O(log N) offset-index mappings, and commit autocommit LSO guards (or
        // leave transactional guards fenced until COMMIT/ROLLBACK).
        let mut autocommit_guards = Vec::new();
        let mut entities_to_insert = Vec::with_capacity(entries.len());
        let mut entity_coords: Vec<(u32, u64)> = Vec::with_capacity(entries.len());
        let mut dedups_to_record: Vec<(u32, String, u64)> = Vec::new();
        let mut total_bytes = 0u64;
        let mut total_appended = 0u64;
        let table_arc: Arc<str> = Arc::from(stream);
        let schema = stream_storage_index::canonical_stream_schema();
        if let Some(mgr) = store.get_collection(stream) {
            if mgr.column_schema().is_none() {
                mgr.set_column_schema_if_empty(schema.as_ref().clone());
            }
        }

        for (partition, indices) in &by_partition {
            let count =
                u64::try_from(indices.len()).expect("invariant: batch entry count fits u64");
            let first_offset = if xid.is_some() {
                self.inner
                    .stream_coordinator
                    .reserve_transactional(
                        store.as_ref(),
                        conn_id,
                        &scope,
                        stream,
                        *partition,
                        count,
                    )
                    .first_offset
            } else {
                let guard = self.inner.stream_coordinator.reserve_autocommit(
                    store.as_ref(),
                    stream,
                    *partition,
                    count,
                );
                let first = guard.reservation().first_offset;
                autocommit_guards.push(guard);
                first
            };

            for (pos, &idx) in indices.iter().enumerate() {
                let entry = &entries[idx];
                let offset = first_offset.saturating_add(pos as u64);
                let ts = entry.timestamp_ms.unwrap_or(now);
                total_bytes = total_bytes
                    .saturating_add(stream_storage_index::estimate_value_bytes(&entry.payload));
                total_appended = total_appended.saturating_add(1);
                entities_to_insert.push(build_stream_entity(
                    Arc::clone(&table_arc),
                    Arc::clone(&schema),
                    *partition,
                    offset,
                    ts,
                    entry.key.clone(),
                    entry.headers.clone(),
                    entry.payload.clone(),
                    xid,
                ));
                entity_coords.push((*partition, offset));
                if let Some(dedup_key) = &entry.dedup_key {
                    dedups_to_record.push((*partition, dedup_key.clone(), offset));
                }
                receipts[idx] = Some(StreamAppendReceipt {
                    partition: *partition,
                    offset,
                    timestamp_ms: ts,
                    deduplicated: false,
                });
            }
        }

        // Persist all stream records in one atomic store batch and register
        // exact `(partition, offset, EntityId)` entries in the resident index
        // BEFORE releasing LSO fences and waking live subscribers.
        if entities_to_insert.len() == 1 {
            let entity = entities_to_insert
                .pop()
                .expect("invariant: checked len == 1");
            let id = store.insert_auto(stream, entity).map_err(|err| {
                RedDBError::Internal(format!("append to stream '{stream}': {err}"))
            })?;
            let (partition, offset) = entity_coords[0];
            self.inner.stream_coordinator.record_appended_entities(
                store.as_ref(),
                stream,
                &[(partition, offset, id)],
            );
        } else {
            let ids = store
                .bulk_insert(stream, entities_to_insert)
                .map_err(|err| {
                    RedDBError::Internal(format!("append to stream '{stream}': {err}"))
                })?;
            let indexed: Vec<(u32, u64, EntityId)> = entity_coords
                .into_iter()
                .zip(ids)
                .map(|((p, off), id)| (p, off, id))
                .collect();
            self.inner.stream_coordinator.record_appended_entities(
                store.as_ref(),
                stream,
                &indexed,
            );
        }

        let dedup_expires = now.saturating_add(dedup_window_ms);
        for (partition, dedup_key, offset) in dedups_to_record {
            stream_storage_index::meta_record_dedup(
                store.as_ref(),
                stream,
                partition,
                &dedup_key,
                offset,
                dedup_expires,
            )?;
        }

        // Advance autocommit LSO fences ONLY AFTER records are committed in store.
        for guard in autocommit_guards {
            guard.commit(&scope);
        }

        self.inner
            .stream_coordinator
            .telemetry
            .appends_total
            .fetch_add(total_appended, Ordering::Relaxed);
        self.inner
            .stream_coordinator
            .telemetry
            .append_bytes_total
            .fetch_add(total_bytes, Ordering::Relaxed);

        // Enforce inline count / byte retention on autocommit appends so caps
        // hold immediately without waiting for the background sweeper.
        if xid.is_none() && (cfg.max_events.is_some() || cfg.max_bytes.is_some()) {
            for &partition in by_partition.keys() {
                if let Some(max_events) = cfg.max_events {
                    let _ = self.trim_stream_partition(
                        stream,
                        partition,
                        StreamTrimMode::MaxEvents(max_events),
                    );
                }
                if let Some(max_bytes) = cfg.max_bytes {
                    let _ = self.trim_stream_partition(
                        stream,
                        partition,
                        StreamTrimMode::MaxBytes(max_bytes),
                    );
                }
            }
        }

        self.invalidate_result_cache_for_table(stream);

        Ok(receipts
            .into_iter()
            .map(|r| r.expect("invariant: receipt populated for every entry"))
            .collect())
    }

    /// Synchronous stream read with optional Kafka-style `WAIT <duration>` live
    /// tailing, consumer group offset tracking, cooperative partition leasing,
    /// and `AUTO_COMMIT`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn stream_read_sync(
        &self,
        stream: &str,
        partition: Option<u32>,
        from: Option<StreamOffsetSpec>,
        group: Option<&str>,
        consumer: Option<&str>,
        limit: usize,
        max_bytes: Option<u64>,
        wait_ms: Option<u64>,
        auto_commit: bool,
    ) -> RedDBResult<StreamFetchOutput> {
        let contract = self.require_stream_contract(stream)?;
        let cfg = contract.effective_stream_config();
        if let Some(p) = partition {
            validate_partition(stream, p, cfg.partitions)?;
        }
        if let Some(wait) = wait_ms {
            if self.current_xid().is_some() {
                return Err(RedDBError::InvalidOperation(
                    "STREAM READ ... WAIT is not supported inside an explicit transaction"
                        .to_string(),
                ));
            }
            let max_wait = self.stream_max_wait_ms();
            if wait > max_wait {
                return Err(RedDBError::Query(format!(
                    "STREAM READ WAIT {wait}ms exceeds configured limit stream.max_wait_ms ({max_wait}ms)"
                )));
            }
        }

        // Resolve initial `FROM LATEST` once before waiting so WAIT wakes on
        // events appended AFTER the read started.
        let resolved_latest_starts: Option<BTreeMap<u32, u64>> =
            if from == Some(StreamOffsetSpec::Latest) {
                let store = self.inner.db.snapshot().store();
                let mut starts = BTreeMap::new();
                for p in 0..cfg.partitions {
                    let lso =
                        self.inner
                            .stream_coordinator
                            .last_stable_offset(store.as_ref(), stream, p);
                    starts.insert(p, lso.saturating_add(1));
                }
                Some(starts)
            } else {
                None
            };

        let first = self.stream_read_once(
            stream,
            cfg.partitions,
            partition,
            from,
            resolved_latest_starts.as_ref(),
            group,
            consumer,
            limit,
            max_bytes,
            auto_commit,
            false,
        )?;
        if !first.events.is_empty() || wait_ms.unwrap_or(0) == 0 {
            return Ok(first);
        }

        let wait_budget = Duration::from_millis(wait_ms.unwrap_or(0));
        let deadline = Instant::now() + wait_budget;
        let scope = stream_wait_scope();
        let registry = Arc::clone(&self.inner.stream_coordinator.wait_registry);
        let telemetry = Arc::clone(&self.inner.stream_coordinator.telemetry);

        telemetry.wait_started_total.fetch_add(1, Ordering::Relaxed);
        telemetry.wait_active.fetch_add(1, Ordering::Relaxed);

        struct ActiveWaitGuard(Arc<super::stream_coordinator::StreamTelemetry>);
        impl Drop for ActiveWaitGuard {
            fn drop(&mut self) {
                self.0.wait_active.fetch_sub(1, Ordering::Relaxed);
            }
        }
        let _active = ActiveWaitGuard(Arc::clone(&telemetry));

        loop {
            let (slot, generation) = registry.snapshot_generation(&scope, stream);
            // WAIT is an autocommit live subscription: refresh the MVCC read
            // snapshot on each probe so concurrent SQL INSERTs and committed
            // transactions that arrived after WAIT began are immediately
            // visible on wakeup (matching `impl_queue::group_read_arbitrated`).
            let probe = self.stream_read_once(
                stream,
                cfg.partitions,
                partition,
                from,
                resolved_latest_starts.as_ref(),
                group,
                consumer,
                limit,
                max_bytes,
                auto_commit,
                true,
            )?;
            if !probe.events.is_empty() {
                telemetry.wait_woken_total.fetch_add(1, Ordering::Relaxed);
                return Ok(probe);
            }
            let outcome = {
                let _parked = crate::runtime::execution_watchdog::park_current_execution();
                registry.wait_sync(&slot, generation, deadline)
            };
            match outcome {
                WaitOutcome::Woken => continue,
                WaitOutcome::Timeout => {
                    telemetry
                        .wait_timed_out_total
                        .fetch_add(1, Ordering::Relaxed);
                    return Ok(probe);
                }
                WaitOutcome::Cancelled => {
                    telemetry
                        .wait_cancelled_total
                        .fetch_add(1, Ordering::Relaxed);
                    return Err(RedDBError::Query(STREAM_READ_WAIT_CANCELLED.to_string()));
                }
            }
        }
    }

    fn stream_read_snapshot(&self, refresh_live: bool) -> Option<SnapshotContext> {
        if !refresh_live {
            return capture_current_snapshot();
        }
        Some(match capture_current_snapshot() {
            Some(mut ctx) => {
                ctx.snapshot = ctx.manager.fresh_read_snapshot();
                ctx
            }
            None => SnapshotContext {
                branch: None,
                snapshot: self.snapshot_manager().fresh_read_snapshot(),
                manager: self.snapshot_manager(),
                own_xids: self.own_transaction_xids(),
                requires_index_fallback: true,
                hidden_writers_only: false,
                serializable_reader: None,
            },
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn stream_read_once(
        &self,
        stream: &str,
        partition_count: u32,
        explicit_partition: Option<u32>,
        from: Option<StreamOffsetSpec>,
        latest_starts: Option<&BTreeMap<u32, u64>>,
        group: Option<&str>,
        consumer: Option<&str>,
        limit: usize,
        max_bytes: Option<u64>,
        auto_commit: bool,
        refresh_live_snapshot: bool,
    ) -> RedDBResult<StreamFetchOutput> {
        let db_snap = self.inner.db.snapshot();
        let store = db_snap.store();
        let snap = self.stream_read_snapshot(refresh_live_snapshot);
        let rls_gate = self.stream_select_rls_gate(stream)?;
        let now = now_unix_ms();

        if let Some(group_name) = group {
            stream_storage_index::meta_ensure_group(store.as_ref(), stream, group_name, now)?;
        }

        let target_partitions: Vec<u32> = match (explicit_partition, group, consumer) {
            (Some(p), _, _) => vec![p],
            (None, Some(g), Some(c)) => self
                .inner
                .stream_coordinator
                .heartbeat_and_assign_partitions(stream, g, c, partition_count, now),
            (None, Some(_), None) => (0..partition_count).collect(),
            (None, None, _) => (0..partition_count).collect(),
        };

        let mut all_events = Vec::new();
        let mut high_watermarks = BTreeMap::new();
        let mut remaining_limit = limit;
        let mut remaining_bytes = max_bytes;

        for p in target_partitions {
            let lso = self
                .inner
                .stream_coordinator
                .last_stable_offset(store.as_ref(), stream, p);
            if matches!(rls_gate, StreamRlsGate::DenyAll) {
                high_watermarks.insert(p, 0);
                continue;
            }
            high_watermarks.insert(p, lso);
            if remaining_limit == 0 {
                continue;
            }
            let start_offset = self.resolve_read_start_offset(
                store.as_ref(),
                snap.as_ref(),
                stream,
                p,
                from,
                latest_starts,
                group,
                lso,
            )?;
            if start_offset > lso {
                continue;
            }
            let batch = match &rls_gate {
                StreamRlsGate::Unrestricted => stream_storage_index::read_partition_range(
                    store.as_ref(),
                    &self.inner.stream_coordinator,
                    snap.as_ref(),
                    stream,
                    p,
                    start_offset,
                    lso,
                    remaining_limit,
                    remaining_bytes,
                )?,
                StreamRlsGate::DenyAll => Vec::new(),
                StreamRlsGate::Filter(filter) => {
                    stream_storage_index::read_partition_range_filtered(
                        store.as_ref(),
                        snap.as_ref(),
                        stream,
                        p,
                        start_offset,
                        lso,
                        remaining_limit,
                        remaining_bytes,
                        |entity| {
                            super::query_exec::evaluate_entity_filter_with_db(
                                Some(&db_snap),
                                entity,
                                filter,
                                stream,
                                stream,
                            )
                        },
                    )?
                }
            };
            let batch_bytes: u64 = batch.iter().map(|e| e.estimated_bytes).sum();
            remaining_limit = remaining_limit.saturating_sub(batch.len());
            if let Some(rem) = remaining_bytes.as_mut() {
                *rem = rem.saturating_sub(batch_bytes);
            }
            all_events.extend(batch);
        }

        if auto_commit {
            if let Some(group_name) = group {
                let mut highest_per_partition: BTreeMap<u32, u64> = BTreeMap::new();
                for ev in &all_events {
                    let entry = highest_per_partition.entry(ev.partition).or_insert(0);
                    if ev.offset > *entry {
                        *entry = ev.offset;
                    }
                }
                for (p, max_off) in highest_per_partition {
                    let _ = self.stream_commit_offset_direct(stream, group_name, p, max_off)?;
                }
            }
        }

        self.inner
            .stream_coordinator
            .telemetry
            .reads_total
            .fetch_add(all_events.len() as u64, Ordering::Relaxed);

        Ok(StreamFetchOutput {
            events: all_events,
            high_watermarks,
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn resolve_read_start_offset(
        &self,
        store: &UnifiedStore,
        snap: Option<&SnapshotContext>,
        stream: &str,
        partition: u32,
        from: Option<StreamOffsetSpec>,
        latest_starts: Option<&BTreeMap<u32, u64>>,
        group: Option<&str>,
        lso: u64,
    ) -> RedDBResult<u64> {
        match from {
            Some(StreamOffsetSpec::Offset(off)) => Ok(off.max(1)),
            Some(StreamOffsetSpec::Earliest) => Ok(1),
            Some(StreamOffsetSpec::Latest) => Ok(latest_starts
                .and_then(|m| m.get(&partition).copied())
                .unwrap_or_else(|| lso.saturating_add(1))),
            Some(StreamOffsetSpec::TimestampMs(ts)) => {
                match stream_storage_index::first_offset_at_or_after_timestamp(
                    store, snap, stream, partition, ts, lso,
                )? {
                    Some(off) => Ok(off),
                    None => Ok(lso.saturating_add(1)),
                }
            }
            None => {
                if let Some(group_name) = group {
                    let saved =
                        stream_storage_index::meta_get_offset(store, stream, group_name, partition)
                            .map(|e| e.committed_offset)
                            .unwrap_or(0);
                    Ok(saved.saturating_add(1))
                } else {
                    Ok(1)
                }
            }
        }
    }

    /// Monotonically commit a consumer group's offset for `(stream, group, partition)`.
    /// Returns `(effective_committed_offset, advanced)`.
    pub(crate) fn stream_commit_offset_direct(
        &self,
        stream: &str,
        group: &str,
        partition: u32,
        offset: u64,
    ) -> RedDBResult<(u64, bool)> {
        let contract = self.require_stream_contract(stream)?;
        let cfg = contract.effective_stream_config();
        validate_partition(stream, partition, cfg.partitions)?;

        let store = self.inner.db.snapshot().store();
        let now = now_unix_ms();
        stream_storage_index::meta_ensure_group(store.as_ref(), stream, group, now)?;
        let existing =
            stream_storage_index::meta_get_offset(store.as_ref(), stream, group, partition)
                .map(|e| e.committed_offset)
                .unwrap_or(0);
        if offset <= existing {
            return Ok((existing, false));
        }
        stream_storage_index::meta_upsert_offset(
            store.as_ref(),
            stream,
            group,
            partition,
            offset,
            now,
        )?;
        Ok((offset, true))
    }

    /// Trim or log-compact one stream partition without renumbering surviving
    /// offsets. Returns the number of records removed.
    pub(crate) fn trim_stream_partition(
        &self,
        stream: &str,
        partition: u32,
        mode: StreamTrimMode,
    ) -> RedDBResult<u64> {
        let store = self.inner.db.snapshot().store();
        let lso =
            self.inner
                .stream_coordinator
                .last_stable_offset(store.as_ref(), stream, partition);
        let events: Vec<StreamEventRow> = stream_storage_index::scan_partition_events_ordered(
            store.as_ref(),
            None,
            stream,
            partition,
        )
        .into_iter()
        .filter(|e| e.offset <= lso)
        .collect();

        let to_delete: Vec<(u64, EntityId)> = match mode {
            StreamTrimMode::MinOffset(min_offset) => events
                .iter()
                .filter(|e| e.offset < min_offset)
                .map(|e| (e.offset, e.entity_id))
                .collect(),
            StreamTrimMode::MaxEvents(max_events) => {
                let cap = usize::try_from(max_events).unwrap_or(usize::MAX);
                if events.len() <= cap {
                    Vec::new()
                } else {
                    let drop_count = events.len() - cap;
                    events[..drop_count]
                        .iter()
                        .map(|e| (e.offset, e.entity_id))
                        .collect()
                }
            }
            StreamTrimMode::MaxBytes(max_bytes) => {
                let mut total: u64 = events.iter().map(|e| e.estimated_bytes).sum();
                let mut drop_ids = Vec::new();
                // Keep at least the newest event even if it alone exceeds max_bytes.
                for ev in events.iter().take(events.len().saturating_sub(1)) {
                    if total <= max_bytes {
                        break;
                    }
                    total = total.saturating_sub(ev.estimated_bytes);
                    drop_ids.push((ev.offset, ev.entity_id));
                }
                drop_ids
            }
            StreamTrimMode::Compact => {
                // Kafka log compaction: keep the latest offset for each distinct
                // non-null key; keyless records stay intact.
                let mut latest_by_key: HashMap<&str, u64> = HashMap::new();
                for ev in &events {
                    if let Some(k) = ev.key.as_deref() {
                        latest_by_key.insert(k, ev.offset);
                    }
                }
                events
                    .iter()
                    .filter(|ev| {
                        ev.key
                            .as_deref()
                            .is_some_and(|k| latest_by_key.get(k).copied() != Some(ev.offset))
                    })
                    .map(|ev| (ev.offset, ev.entity_id))
                    .collect()
            }
        };

        let mut removed = 0u64;
        let mut removed_offsets = Vec::with_capacity(to_delete.len());
        for (offset, id) in to_delete {
            if store.delete(stream, id).is_ok() {
                removed = removed.saturating_add(1);
                removed_offsets.push(offset);
            }
        }
        if removed > 0 {
            self.inner.stream_coordinator.remove_indexed_offsets(
                stream,
                partition,
                &removed_offsets,
            );
            let counter = if matches!(mode, StreamTrimMode::Compact) {
                &self.inner.stream_coordinator.telemetry.compacted_total
            } else {
                &self
                    .inner
                    .stream_coordinator
                    .telemetry
                    .retention_trimmed_total
            };
            counter.fetch_add(removed, Ordering::Relaxed);
            self.invalidate_result_cache_for_table(stream);
        }
        Ok(removed)
    }

    /// Periodic maintenance hook called during retention sweep ticks: enforces
    /// `max_events`, `max_bytes`, and `CLEANUP COMPACT` / `COMPACT_DELETE` on
    /// every durable stream collection.
    pub(crate) fn sweep_stream_policies(&self, stream: &str, cfg: &StreamConfig) {
        for p in 0..cfg.partitions {
            if let Some(max_events) = cfg.max_events {
                let _ =
                    self.trim_stream_partition(stream, p, StreamTrimMode::MaxEvents(max_events));
            }
            if let Some(max_bytes) = cfg.max_bytes {
                let _ = self.trim_stream_partition(stream, p, StreamTrimMode::MaxBytes(max_bytes));
            }
            if matches!(
                cfg.cleanup_policy,
                StreamCleanupPolicy::Compact | StreamCleanupPolicy::CompactDelete
            ) {
                let _ = self.trim_stream_partition(stream, p, StreamTrimMode::Compact);
            }
        }
    }

    /// Append one CDC event from `WITH EVENTS ... TARGET STREAM <name>` inside
    /// the caller's active transaction / deferred WAL batch (ADR 0015 / ADR 0090).
    pub(crate) fn append_cdc_event_to_stream(
        &self,
        stream: &str,
        key: Option<String>,
        headers: Value,
        payload: Value,
    ) -> RedDBResult<StreamAppendReceipt> {
        let store = self.inner.db.snapshot().store();
        if store.get_collection(stream).is_none() {
            // Auto-create the target durable stream on first CDC emission,
            // mirroring how `WITH EVENTS ... TO <queue>` auto-creates queues.
            let create = CreateStreamQuery {
                name: stream.to_string(),
                partitions: STREAM_PARTITIONS_DEFAULT,
                retention_ms: None,
                max_events: None,
                max_bytes: None,
                cleanup_policy: StreamCleanupPolicy::Delete,
                dedup_window_ms: None,
                description: None,
                if_not_exists: true,
            };
            self.execute_create_stream("AUTO CREATE STREAM (CDC)", &create)?;
        }
        let entry = StreamAppendEntry {
            partition: None,
            key,
            headers: Some(headers),
            dedup_key: None,
            timestamp_ms: None,
            payload,
        };
        let receipts = self.stream_append_direct(stream, &[entry])?;
        Ok(receipts
            .into_iter()
            .next()
            .expect("invariant: 1 entry produces 1 receipt"))
    }

    /// Snapshot live per-`(stream, group, partition)` lag across all durable
    /// streams for `red.stream_groups` and Prometheus `/metrics`.
    pub(crate) fn stream_group_lag_snapshot(
        &self,
        visible_collections: Option<&HashSet<String>>,
    ) -> Vec<StreamGroupLagRow> {
        let db = self.inner.db.snapshot();
        let store = db.store();
        let now = now_unix_ms();
        let contracts = db.collection_contracts();
        let stream_contracts: HashMap<&str, StreamConfig> = contracts
            .iter()
            .filter(|c| c.declared_model == crate::catalog::CollectionModel::Stream)
            .filter(|c| visible_collections.is_none_or(|vis| vis.contains(&c.name)))
            .map(|c| (c.name.as_str(), c.effective_stream_config()))
            .collect();

        let all_groups = stream_storage_index::meta_list_groups(store.as_ref(), None);
        let all_offsets = stream_storage_index::meta_list_offsets(store.as_ref(), None);

        let mut offset_map: HashMap<(String, String, u32), (u64, u64)> = HashMap::new();
        let mut group_names: BTreeMap<String, HashSet<String>> = BTreeMap::new();
        for g in all_groups {
            if stream_contracts.contains_key(g.stream.as_str()) {
                group_names.entry(g.stream).or_default().insert(g.group);
            }
        }
        for o in all_offsets {
            if stream_contracts.contains_key(o.stream.as_str()) {
                group_names
                    .entry(o.stream.clone())
                    .or_default()
                    .insert(o.group.clone());
                offset_map.insert(
                    (o.stream, o.group, o.partition),
                    (o.committed_offset, o.updated_at_ms),
                );
            }
        }

        let mut out = Vec::new();
        for (stream_name, groups) in group_names {
            let Some(cfg) = stream_contracts.get(stream_name.as_str()) else {
                continue;
            };
            let bounds = stream_storage_index::all_partition_bounds(
                store.as_ref(),
                None,
                &stream_name,
                cfg.partitions,
            );
            let mut sorted_groups: Vec<String> = groups.into_iter().collect();
            sorted_groups.sort();
            for group in sorted_groups {
                for p in 0..cfg.partitions {
                    let b = bounds.get(&p).cloned().unwrap_or_default();
                    let lso = self.inner.stream_coordinator.last_stable_offset(
                        store.as_ref(),
                        &stream_name,
                        p,
                    );
                    let (committed, updated_at_ms) = offset_map
                        .get(&(stream_name.clone(), group.clone(), p))
                        .copied()
                        .unwrap_or((0, 0));
                    let lag = lso.saturating_sub(committed);
                    // When retention trims past a slow consumer's committed
                    // offset, surface the exact number of skipped events so
                    // billing/audit operators can alert (issue #2344 #4).
                    let expired_gap = if b.head_offset > 1 && committed + 1 < b.head_offset {
                        b.head_offset - (committed + 1)
                    } else {
                        0
                    };
                    let owner_consumer =
                        self.inner
                            .stream_coordinator
                            .partition_owner(&stream_name, &group, p, now);
                    out.push(StreamGroupLagRow {
                        stream: stream_name.clone(),
                        group: group.clone(),
                        partition: p,
                        committed_offset: committed,
                        head_offset: b.head_offset,
                        tail_offset: b.tail_offset,
                        last_stable_offset: lso,
                        lag,
                        expired_gap,
                        owner_consumer,
                        updated_at_ms,
                    });
                }
            }
        }
        out
    }

    /// Snapshot per-`(stream, partition)` bounds + LSO for `red.stream_partitions`.
    pub(crate) fn stream_partition_rows(
        &self,
        stream: &str,
        partitions: u32,
    ) -> Vec<(u32, PartitionBounds, u64)> {
        let store = self.inner.db.snapshot().store();
        let bounds =
            stream_storage_index::all_partition_bounds(store.as_ref(), None, stream, partitions);
        (0..partitions)
            .map(|p| {
                let b = bounds.get(&p).cloned().unwrap_or_default();
                let lso =
                    self.inner
                        .stream_coordinator
                        .last_stable_offset(store.as_ref(), stream, p);
                (p, b, lso)
            })
            .collect()
    }

    /// Stamp monotonic per-partition stream offsets, partitions, timestamps, and
    /// `read_committed` LSO fences onto rows inserted into a `CollectionModel::Stream`
    /// collection via plain SQL `INSERT INTO <stream> (...) VALUES (...)`, so
    /// streams of structured table rows work seamlessly with live `STREAM READ`
    /// and RedWire `StreamSubscribe` consumers.
    pub(crate) fn prepare_stream_sql_insert_rows(
        &self,
        stream: &str,
        rows: &mut [crate::application::entity::CreateRowInput],
    ) -> RedDBResult<(
        Vec<super::stream_coordinator::AutoCommitOffsetGuard<'_>>,
        Vec<(u32, u64)>,
    )> {
        if rows.is_empty() {
            return Ok((Vec::new(), Vec::new()));
        }
        let contract = self.require_stream_contract(stream)?;
        let cfg = contract.effective_stream_config();
        let store = self.inner.db.snapshot().store();
        stream_storage_index::prepare_stream_store(store.as_ref(), stream)?;

        let now = now_unix_ms();
        let scope = stream_wait_scope();
        let xid = self.write_xid(stream);
        let conn_id = current_connection_id();

        // Unquoted SQL keywords such as `key`, `partition`, and `offset` arrive
        // from the RQL parser in uppercase keyword spelling (`KEY`, `PARTITION`,
        // `OFFSET`) when a stream has a dynamic schema (see `keyword_columns.rs`).
        // Canonicalize reserved stream metadata columns to lowercase so SQL
        // `INSERT INTO <stream> (key, ...)` routes deterministically by key and
        // stays consistent with `STREAM APPEND` and `STREAM READ`.
        const CANONICAL_STREAM_FIELDS: &[&str] = &[
            "key",
            "partition",
            "offset",
            "timestamp_ms",
            "created_at",
            "headers",
            "payload",
        ];
        for row in rows.iter_mut() {
            for canonical in CANONICAL_STREAM_FIELDS {
                if row.fields.iter().any(|(name, _)| name == canonical) {
                    continue;
                }
                if let Some((name, _)) = row
                    .fields
                    .iter_mut()
                    .find(|(name, _)| name.eq_ignore_ascii_case(canonical))
                {
                    *name = (*canonical).to_string();
                }
            }
        }

        let mut by_partition: BTreeMap<u32, Vec<usize>> = BTreeMap::new();
        for (idx, row) in rows.iter().enumerate() {
            let explicit_partition = row.fields.iter().find_map(|(k, v)| {
                if k == "partition" {
                    match v {
                        Value::UnsignedInteger(u) => u32::try_from(*u).ok(),
                        Value::Integer(i) => u32::try_from(*i).ok(),
                        _ => None,
                    }
                } else {
                    None
                }
            });
            if let Some(p) = explicit_partition {
                validate_partition(stream, p, cfg.partitions)?;
            }
            let key = row.fields.iter().find_map(|(k, v)| {
                if k == "key" {
                    match v {
                        Value::Text(s) => Some(s.as_ref()),
                        _ => None,
                    }
                } else {
                    None
                }
            });
            let partition = self.inner.stream_coordinator.choose_partition(
                stream,
                cfg.partitions,
                explicit_partition,
                key,
            );
            by_partition.entry(partition).or_default().push(idx);
        }

        let mut autocommit_guards = Vec::with_capacity(by_partition.len());
        let mut row_coords = vec![(0u32, 0u64); rows.len()];
        for (partition, indices) in by_partition {
            let count = u64::try_from(indices.len()).expect("invariant: insert row count fits u64");
            let first_offset = if xid.is_some() {
                self.inner
                    .stream_coordinator
                    .reserve_transactional(
                        store.as_ref(),
                        conn_id,
                        &scope,
                        stream,
                        partition,
                        count,
                    )
                    .first_offset
            } else {
                let guard = self.inner.stream_coordinator.reserve_autocommit(
                    store.as_ref(),
                    stream,
                    partition,
                    count,
                );
                let first = guard.reservation().first_offset;
                autocommit_guards.push(guard);
                first
            };

            for (pos, idx) in indices.into_iter().enumerate() {
                let offset = first_offset.saturating_add(pos as u64);
                row_coords[idx] = (partition, offset);
                let fields = &mut rows[idx].fields;
                // Preserve any caller-provided `created_at` (used by retention tests),
                // otherwise stamp `now`; keep `timestamp_ms` aligned with it.
                let explicit_ts = fields.iter().find_map(|(k, v)| {
                    if k == "timestamp_ms" || k == "created_at" {
                        match v {
                            Value::UnsignedInteger(u) => Some(*u),
                            Value::Integer(i) => u64::try_from(*i).ok(),
                            Value::TimestampMs(i) => u64::try_from(*i).ok(),
                            _ => None,
                        }
                    } else {
                        None
                    }
                });
                let ts = explicit_ts.unwrap_or(now);
                fields.retain(|(k, _)| k != "offset" && k != "partition");
                fields.push(("offset".to_string(), Value::UnsignedInteger(offset)));
                fields.push((
                    "partition".to_string(),
                    Value::UnsignedInteger(u64::from(partition)),
                ));
                if !fields.iter().any(|(k, _)| k == "timestamp_ms") {
                    fields.push(("timestamp_ms".to_string(), Value::UnsignedInteger(ts)));
                }
                if !fields.iter().any(|(k, _)| k == "created_at") {
                    fields.push(("created_at".to_string(), Value::UnsignedInteger(ts)));
                }
            }
        }
        Ok((autocommit_guards, row_coords))
    }

    /// Record persisted `EntityId`s for plain SQL `INSERT INTO <stream>` rows
    /// into the O(log N) resident offset index before releasing LSO fences.
    pub(crate) fn register_stream_sql_insert_ids(
        &self,
        stream: &str,
        coords: &[(u32, u64)],
        ids: &[EntityId],
    ) {
        if coords.is_empty() || ids.is_empty() {
            return;
        }
        let store = self.inner.db.snapshot().store();
        let records: Vec<(u32, u64, EntityId)> = coords
            .iter()
            .zip(ids.iter())
            .map(|(&(p, off), &id)| (p, off, id))
            .collect();
        self.inner
            .stream_coordinator
            .record_appended_entities(store.as_ref(), stream, &records);
    }

    /// Resolve initial per-partition read cursors for a persistent RedWire
    /// `StreamSubscribe` task (`(wait_scope, map<partition, next_offset>)`).
    pub(crate) fn stream_subscribe_initial_cursors(
        &self,
        stream: &str,
        partition: Option<u32>,
        from: Option<StreamOffsetSpec>,
        group: Option<&str>,
        consumer: Option<&str>,
    ) -> RedDBResult<(String, BTreeMap<u32, u64>)> {
        let contract = self.require_stream_contract(stream)?;
        let cfg = contract.effective_stream_config();
        let store = self.inner.db.snapshot().store();
        let snap = capture_current_snapshot();
        let now = now_unix_ms();

        let partitions: Vec<u32> = if let Some(p) = partition {
            validate_partition(stream, p, cfg.partitions)?;
            vec![p]
        } else if let (Some(g), Some(c)) = (group, consumer) {
            self.inner
                .stream_coordinator
                .heartbeat_and_assign_partitions(stream, g, c, cfg.partitions, now)
        } else {
            (0..cfg.partitions).collect()
        };

        let mut cursors = BTreeMap::new();
        for p in partitions {
            let lso = self
                .inner
                .stream_coordinator
                .last_stable_offset(store.as_ref(), stream, p);
            let next_offset = match from {
                Some(StreamOffsetSpec::Earliest) => 1,
                Some(StreamOffsetSpec::Latest) => lso.saturating_add(1),
                Some(StreamOffsetSpec::Offset(off)) => off.max(1),
                Some(StreamOffsetSpec::TimestampMs(ts)) => {
                    match stream_storage_index::first_offset_at_or_after_timestamp(
                        store.as_ref(),
                        snap.as_ref(),
                        stream,
                        p,
                        ts,
                        lso,
                    )? {
                        Some(first) => first,
                        None => lso.saturating_add(1),
                    }
                }
                None => {
                    if let Some(g) = group {
                        stream_storage_index::meta_get_offset(store.as_ref(), stream, g, p)
                            .map(|e| e.committed_offset.saturating_add(1))
                            .unwrap_or(1)
                    } else {
                        1
                    }
                }
            };
            cursors.insert(p, next_offset);
        }

        Ok((stream_wait_scope(), cursors))
    }

    /// Non-blocking single batch poll for an active RedWire `StreamSubscribe`
    /// push task. Advances `cursors` past delivered records (and persists
    /// committed offsets when `auto_commit` is enabled).
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn stream_subscribe_poll_batch(
        &self,
        stream: &str,
        partition: Option<u32>,
        group: Option<&str>,
        consumer: Option<&str>,
        mut cursors: BTreeMap<u32, u64>,
        limit: usize,
        max_bytes: Option<u64>,
        auto_commit: bool,
    ) -> RedDBResult<(StreamFetchOutput, BTreeMap<u32, u64>)> {
        let contract = self.require_stream_contract(stream)?;
        let cfg = contract.effective_stream_config();
        let db_snap = self.inner.db.snapshot();
        let store = db_snap.store();
        let snap = self.stream_read_snapshot(true);
        let rls_gate = self.stream_select_rls_gate(stream)?;
        let now = now_unix_ms();

        let active_partitions: Vec<u32> = if let Some(p) = partition {
            validate_partition(stream, p, cfg.partitions)?;
            vec![p]
        } else if let (Some(g), Some(c)) = (group, consumer) {
            self.inner
                .stream_coordinator
                .heartbeat_and_assign_partitions(stream, g, c, cfg.partitions, now)
        } else {
            (0..cfg.partitions).collect()
        };

        // Ensure any newly rebalanced/expanded partition gets an initialized cursor.
        for &p in &active_partitions {
            cursors.entry(p).or_insert_with(|| {
                if let Some(g) = group {
                    stream_storage_index::meta_get_offset(store.as_ref(), stream, g, p)
                        .map(|e| e.committed_offset.saturating_add(1))
                        .unwrap_or(1)
                } else {
                    1
                }
            });
        }

        let mut events = Vec::new();
        let mut high_watermarks = BTreeMap::new();
        let mut used_bytes = 0u64;
        let mut remaining = limit.max(1);

        for p in active_partitions {
            let lso = self
                .inner
                .stream_coordinator
                .last_stable_offset(store.as_ref(), stream, p);
            if matches!(rls_gate, StreamRlsGate::DenyAll) {
                high_watermarks.insert(p, 0);
                continue;
            }
            high_watermarks.insert(p, lso);
            if remaining == 0 {
                continue;
            }
            let from_offset = cursors.get(&p).copied().unwrap_or(1);
            if from_offset > lso {
                continue;
            }
            let batch = match &rls_gate {
                StreamRlsGate::Unrestricted => stream_storage_index::read_partition_range(
                    store.as_ref(),
                    &self.inner.stream_coordinator,
                    snap.as_ref(),
                    stream,
                    p,
                    from_offset,
                    lso,
                    remaining,
                    max_bytes.map(|b| b.saturating_sub(used_bytes)),
                )?,
                StreamRlsGate::DenyAll => Vec::new(),
                StreamRlsGate::Filter(filter) => {
                    stream_storage_index::read_partition_range_filtered(
                        store.as_ref(),
                        snap.as_ref(),
                        stream,
                        p,
                        from_offset,
                        lso,
                        remaining,
                        max_bytes.map(|b| b.saturating_sub(used_bytes)),
                        |entity| {
                            super::query_exec::evaluate_entity_filter_with_db(
                                Some(&db_snap),
                                entity,
                                filter,
                                stream,
                                stream,
                            )
                        },
                    )?
                }
            };
            for ev in batch {
                let ev_bytes = ev.estimated_bytes;
                if let Some(cap) = max_bytes {
                    if !events.is_empty() && used_bytes.saturating_add(ev_bytes) > cap {
                        remaining = 0;
                        break;
                    }
                }
                used_bytes = used_bytes.saturating_add(ev_bytes);
                let next_off = ev.offset.saturating_add(1);
                cursors.insert(p, next_off);
                events.push(ev);
                remaining = remaining.saturating_sub(1);
                if remaining == 0 {
                    break;
                }
            }
        }

        if !events.is_empty() {
            self.inner
                .stream_coordinator
                .telemetry
                .reads_total
                .fetch_add(1, Ordering::Relaxed);
            if auto_commit {
                if let Some(g) = group {
                    let mut highest_by_partition: BTreeMap<u32, u64> = BTreeMap::new();
                    for ev in &events {
                        let entry = highest_by_partition.entry(ev.partition).or_insert(0);
                        if ev.offset > *entry {
                            *entry = ev.offset;
                        }
                    }
                    for (p, max_off) in highest_by_partition {
                        let _ = self.stream_commit_offset_direct(stream, g, p, max_off)?;
                    }
                }
            }
        }

        Ok((
            StreamFetchOutput {
                events,
                high_watermarks,
            },
            cursors,
        ))
    }

    /// Release autocommit stream LSO fences and wake live stream consumers after
    /// SQL `INSERT INTO <stream>` commits to storage.
    pub(crate) fn commit_stream_sql_insert_guards(
        &self,
        stream: &str,
        guards: Vec<super::stream_coordinator::AutoCommitOffsetGuard<'_>>,
        inserted_count: u64,
    ) {
        let scope = stream_wait_scope();
        for guard in guards {
            guard.commit(&scope);
        }
        if inserted_count > 0 {
            self.inner
                .stream_coordinator
                .telemetry
                .appends_total
                .fetch_add(inserted_count, Ordering::Relaxed);
            if let Some(contract) = self.inner.db.snapshot().collection_contract_arc(stream) {
                let cfg = contract.effective_stream_config();
                if cfg.max_events.is_some() || cfg.max_bytes.is_some() {
                    for p in 0..cfg.partitions {
                        if let Some(max_events) = cfg.max_events {
                            let _ = self.trim_stream_partition(
                                stream,
                                p,
                                StreamTrimMode::MaxEvents(max_events),
                            );
                        }
                        if let Some(max_bytes) = cfg.max_bytes {
                            let _ = self.trim_stream_partition(
                                stream,
                                p,
                                StreamTrimMode::MaxBytes(max_bytes),
                            );
                        }
                    }
                }
            }
        }
    }
}

fn validate_partition(stream: &str, partition: u32, total_partitions: u32) -> RedDBResult<()> {
    if partition >= total_partitions {
        return Err(RedDBError::Query(format!(
            "partition {partition} out of range for stream '{stream}' (partitions: 0..{total_partitions})"
        )));
    }
    Ok(())
}

/// Reserved internal name check helper (`red.stream.meta`).
pub(crate) fn is_stream_meta_collection(name: &str) -> bool {
    name.eq_ignore_ascii_case(STREAM_META_COLLECTION)
}
