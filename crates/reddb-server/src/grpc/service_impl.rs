use crate::application::batch_insert::{self, BatchOutcome};
use crate::application::bulk_graph::GraphKind;
use crate::application::query_payload::UnifiedSearchInput;
use crate::application::{
    admin_payload as ap, graph_payload as gp, query_payload as qp, AdminUseCases as Admin,
    GraphUseCases as Graph, NativeUseCases as Native, ScanCollectionInput,
};
use crate::auth::account_changes::AccountChange;
use crate::physical::PhysicalMetadataFile;
use crate::presentation::{
    admin_json as aj, catalog_json as cj, deployment_json as dj, entity_json::entity_json,
    graph_json as gj, native_json as nj, native_state_json as nsj, ops_json as oj,
    query_json as qj, query_view as qv, serverless_json as sj,
};
use crate::replication::primary::{PrimaryReplication, ResumeMode};
use crate::replication::{
    FenceBoundary, FenceVerdict, ReplicationRole, StreamHandshake, TopologyAdvertiser,
};
use reddb_rql::ast::{AskQuery, PolicyAction};
use reddb_wire::replication::{
    BaseBackupChunk, CatchupMode, CatchupModeReply, WalStreamAck, WalStreamAckReply,
    WalStreamChunk, WalStreamOpen, WalStreamRecord,
};
use std::collections::VecDeque;

type RpcRes<T> = Result<Response<T>, Status>;
type PayloadRes = RpcRes<PayloadReply>;
type OpRes = RpcRes<OperationReply>;
type EntityRes = RpcRes<EntityReply>;
type BulkRes = RpcRes<BulkEntityReply>;
type EmptyReq = Request<Empty>;
type JsonReq = Request<JsonPayloadRequest>;
type CollReq = Request<CollectionRequest>;
type IdxReq = Request<IndexNameRequest>;
type CreateReq = Request<JsonCreateRequest>;
type BulkReq = Request<JsonBulkCreateRequest>;
type BoxStream<T> = Pin<Box<dyn tokio_stream::Stream<Item = Result<T, Status>> + Send + 'static>>;

fn collection_access_status(error: crate::RedDBError) -> Status {
    match error {
        crate::RedDBError::NotFound(message) => Status::not_found(message),
        crate::RedDBError::Query(message)
            if message.starts_with("permission denied")
                || message.starts_with("principal=`")
                || message.contains("denied by IAM policy") =>
        {
            Status::permission_denied(message)
        }
        other => to_status(other),
    }
}

fn ok_json(value: JsonValue) -> PayloadRes {
    Ok(Response::new(json_payload_reply(value)))
}

fn ok_op(ok: bool, message: impl Into<String>) -> OpRes {
    Ok(Response::new(OperationReply {
        ok,
        message: message.into(),
    }))
}

fn ok_payload_bytes(bytes: Vec<u8>) -> PayloadRes {
    let payload = String::from_utf8(bytes).unwrap_or_else(|_| "{}".to_string());
    Ok(Response::new(PayloadReply { ok: true, payload }))
}

fn ok_debug_payload<T: std::fmt::Debug>(res: RedDBResult<T>) -> PayloadRes {
    let value = res.map_err(to_status)?;
    Ok(Response::new(PayloadReply {
        ok: true,
        payload: format!("{value:?}"),
    }))
}

fn req_str(payload: &JsonValue, field: &str) -> Result<String, Status> {
    json_string_field(payload, field)
        .ok_or_else(|| Status::invalid_argument(format!("missing field: {field}")))
}

fn parse_role_or_read(payload: &JsonValue) -> Result<Role, Status> {
    let role_str = json_string_field(payload, "role").unwrap_or_else(|| "read".to_string());
    Role::from_str(&role_str)
        .ok_or_else(|| Status::invalid_argument(format!("invalid role: {role_str}")))
}

fn insert_opt_str(map: &mut Map<String, JsonValue>, key: &str, value: Option<String>) {
    if let Some(v) = value {
        map.insert(key.into(), JsonValue::String(v));
    }
}

fn insert_opt_num(map: &mut Map<String, JsonValue>, key: &str, value: Option<u64>) {
    if let Some(v) = value {
        map.insert(key.into(), JsonValue::Number(v as f64));
    }
}

fn insert_default_ttl(map: &mut Map<String, JsonValue>, ttl_ms: Option<u64>) {
    if let Some(ms) = ttl_ms {
        map.insert("default_ttl_ms".into(), JsonValue::Number(ms as f64));
        map.insert(
            "default_ttl".into(),
            JsonValue::String(crate::application::ttl_payload::format_ttl_ms(ms)),
        );
    }
}

fn oldest_available_lsn(primary: &PrimaryReplication) -> Option<u64> {
    primary
        .logical_wal_spool
        .as_ref()
        .and_then(|s| s.oldest_lsn().ok().flatten())
        .or_else(|| primary.wal_buffer.oldest_lsn())
}

fn primary_current_lsn(primary: &PrimaryReplication) -> u64 {
    primary
        .logical_wal_spool
        .as_ref()
        .map(|s| s.current_lsn())
        .unwrap_or_else(|| primary.wal_buffer.current_lsn())
}

fn wrap_catchup(
    mode: Option<reddb_file::ReplicaCatchupMode>,
    available_from_lsn: u64,
    since_lsn: u64,
    cause: &str,
) -> Option<CatchupModeReply> {
    mode.map(|mode| CatchupModeReply {
        mode: file_catchup_mode_to_wire(mode),
        available_from_lsn: Some(available_from_lsn),
        replica_lsn: Some(since_lsn),
        reason: Some(cause.to_string()),
    })
}

fn warmup_failure(
    kind: &str,
    key: Option<(&str, String)>,
    err: impl std::fmt::Display,
) -> JsonValue {
    let mut map = crate::json_map!({ "kind": kind, "error": err.to_string() });
    if let Some((k, v)) = key {
        map.insert(k.to_string(), JsonValue::String(v));
    }
    JsonValue::Object(map)
}

fn record_warmup<T>(
    res: RedDBResult<T>,
    enc: fn(&T) -> JsonValue,
    kind: &str,
    key: (&str, String),
    ok: &mut Vec<JsonValue>,
    err: &mut Vec<JsonValue>,
    all: &mut Vec<JsonValue>,
) {
    match res {
        Ok(v) => ok.push(enc(&v)),
        Err(e) => {
            let f = warmup_failure(kind, Some(key), e);
            err.push(f.clone());
            all.push(f);
        }
    }
}

fn materialize_projection(
    a: &Admin<'_, RedDBRuntime>,
    name: &str,
) -> RedDBResult<crate::PhysicalGraphProjection> {
    a.mark_graph_projection_materializing(name)?;
    a.materialize_graph_projection(name).inspect_err(|_| {
        let _ = a.fail_graph_projection(name);
    })
}

fn load_basebackup_manifest(
    plan: &reddb_file::PrimaryReplicaFilePlan,
    checkpoint_lsn: u64,
) -> Result<reddb_file::PrimaryReplicaBaseBackupManifest, Status> {
    let backup = reddb_file::BaseBackupPlan::new(plan.timeline, 0, checkpoint_lsn);
    reddb_file::PrimaryReplicaBaseBackupManifest::read_from_path(plan.basebackup_path(&backup))
        .map_err(|err| {
            Status::failed_precondition(format!(
                "snapshot token basebackup is not available: {err}"
            ))
        })
}

fn attach_basebackup_snapshot_fields(
    chunk: &mut BaseBackupChunk,
    manifest: Option<&reddb_file::PrimaryReplicaBaseBackupManifest>,
    plan: Option<&reddb_file::PrimaryReplicaFilePlan>,
    snapshot_offset: usize,
) -> Result<(), Status> {
    let (Some(manifest), Some(plan)) = (manifest, plan) else {
        return Ok(());
    };
    let parts_root = plan.basebackup_dir();
    chunk.basebackup_available = true;
    chunk.basebackup_timeline = Some(manifest.timeline.0);
    chunk.basebackup_start_lsn = Some(manifest.start_lsn);
    chunk.basebackup_checkpoint_lsn = Some(manifest.checkpoint_lsn);
    chunk.basebackup_snapshot_bytes = Some(manifest.snapshot_bytes);
    chunk.basebackup_snapshot_checksum = Some(u64::from(manifest.snapshot_checksum));
    chunk.basebackup_manifest = Some(manifest.encode());
    chunk.basebackup_chunks = manifest
        .chunks
        .iter()
        .map(|p| reddb_wire::replication::BaseBackupManifestChunk {
            ordinal: p.ordinal,
            snapshot_offset: p.snapshot_offset,
            bytes: p.bytes,
            checksum: u64::from(p.checksum),
            relative_path: p.relative_path.display().to_string(),
        })
        .collect();
    if let Some(part) = manifest
        .chunks
        .iter()
        .find(|p| p.snapshot_offset == snapshot_offset as u64)
    {
        let bytes =
            std::fs::read(parts_root.join(&part.relative_path)).map_err(|e| internal_status(&e))?;
        manifest
            .verify_chunk_bytes(part, &bytes)
            .map_err(|e| internal_status(&e))?;
        chunk.basebackup_chunk_ordinal = Some(part.ordinal);
        chunk.basebackup_chunk = Some(bytes);
    }
    Ok(())
}

fn record_manifest_rebootstrap(
    repl: &PrimaryReplication,
    replica_id: &str,
    token: &str,
    manifest: Option<&reddb_file::PrimaryReplicaBaseBackupManifest>,
    resumed: bool,
) -> Result<(), Status> {
    if let Some(m) = manifest {
        repl.record_replica_rebootstrap_snapshot(
            replica_id,
            token,
            m.timeline,
            m.checkpoint_lsn,
            resumed,
        )
        .map_err(|e| Status::failed_precondition(e.to_string()))?;
    }
    Ok(())
}

fn set_snapshot_chunk(
    chunk: &mut BaseBackupChunk,
    token: String,
    total_bytes: u64,
    path: &std::path::Path,
    offset: u64,
    next_offset: u64,
    bytes: Option<Vec<u8>>,
) {
    chunk.snapshot_token = Some(token);
    chunk.snapshot_total_bytes = Some(total_bytes);
    chunk.snapshot_path = Some(path.display().to_string());
    chunk.snapshot_offset = offset;
    chunk.snapshot_chunk = bytes;
    chunk.next_snapshot_offset = Some(next_offset);
    chunk.snapshot_complete = next_offset == total_bytes;
}

fn dsl_search_reply(
    result: &crate::storage::unified::dsl::QueryResult,
    selection: JsonValue,
) -> PayloadRes {
    ok_json(qj::dsl_query_result_json(result, selection, |item| {
        qj::scored_match_json(item, entity_json)
    }))
}

fn debug_tainted_reply<T: std::fmt::Debug>(res: RedDBResult<T>) -> PayloadRes {
    let value = res.map_err(to_status)?;
    ok_json(crate::json_field::SerializedJsonField::tainted(&format!(
        "{value:?}"
    )))
}

fn grpc_batch_outcome_to_reply(outcome: BatchOutcome) -> RpcRes<BatchInsertReply> {
    let success = |count| Ok(Response::new(BatchInsertReply { ok: true, count }));
    let receipt = match outcome {
        BatchOutcome::Inserted { count, .. } => return success(count as u64),
        BatchOutcome::Rejected(error) => {
            let status = match error {
                crate::runtime::batch_insert::BatchInsertError::BatchTooLarge { .. } => {
                    Status::resource_exhausted(error.message())
                }
                _ => Status::failed_precondition(error.message()),
            };
            return Err(grpc_batch_error(
                status,
                error.code(),
                error.row_index().map(|i| i as u64),
            ));
        }
        BatchOutcome::Failed(error) => {
            return Err(grpc_batch_error(
                Status::failed_precondition(error.to_string()),
                "BatchError",
                None,
            ));
        }
        BatchOutcome::Replayed(receipt) => receipt,
    };
    let body: JsonValue = crate::json::from_slice(&receipt.body)
        .map_err(|e| Status::internal(format!("batch outcome body not JSON: {e}")))?;
    if receipt.is_success() {
        return success(body.get("count").and_then(JsonValue::as_u64).unwrap_or(0));
    }
    let code = body
        .get("code")
        .and_then(JsonValue::as_str)
        .unwrap_or("BatchError");
    let message = body
        .get("message")
        .and_then(JsonValue::as_str)
        .or_else(|| body.get("error").and_then(JsonValue::as_str))
        .unwrap_or("batch insert failed");
    let status = match (receipt.status, code) {
        (413, _) | (_, "BatchTooLarge") => Status::resource_exhausted(message),
        _ => Status::failed_precondition(message),
    };
    let row_index = body.get("row_index").and_then(JsonValue::as_u64);
    Err(grpc_batch_error(status, code, row_index))
}

fn grpc_batch_error(mut status: Status, code: &str, row_index: Option<u64>) -> Status {
    if let Ok(val) = code.parse() {
        status.metadata_mut().insert("x-batch-error-code", val);
    }
    if let Some(val) = row_index.and_then(|i| i.to_string().parse().ok()) {
        status.metadata_mut().insert("x-row-index", val);
    }
    status
}

fn read_snapshot_sidecar(path: &std::path::Path) -> Result<Option<Vec<u8>>, Status> {
    if !path.exists() {
        return Ok(None);
    }
    std::fs::read(path)
        .map(Some)
        .map_err(|e| internal_status(&e))
}

fn replication_snapshot_token_lsn(token: &str) -> Option<u64> {
    let rest = token.strip_prefix("snapshot:")?;
    let mut r4 = rest.rsplitn(4, ':');
    let (last, second_last, third_last) = (r4.next()?, r4.next()?, r4.next()?);
    if let Some(replica_id) = r4.next() {
        if !replica_id.is_empty()
            && !last.is_empty()
            && !last.bytes().all(|b| b.is_ascii_digit())
            && second_last.parse::<u64>().is_ok()
        {
            if let Ok(lsn) = third_last.parse::<u64>() {
                return Some(lsn);
            }
        }
    }
    let mut r3 = rest.rsplitn(3, ':');
    let (bytes, lsn, replica_id) = (r3.next()?, r3.next()?, r3.next()?);
    (!replica_id.is_empty() && bytes.parse::<u64>().is_ok())
        .then(|| lsn.parse().ok())
        .flatten()
}

fn file_catchup_mode_to_wire(mode: reddb_file::ReplicaCatchupMode) -> CatchupMode {
    match mode {
        reddb_file::ReplicaCatchupMode::WalOnly => CatchupMode::Wal,
        reddb_file::ReplicaCatchupMode::BaseBackupThenWal => CatchupMode::BaseBackupThenWal,
        reddb_file::ReplicaCatchupMode::Reclone => CatchupMode::Reclone,
    }
}

fn snapshot_metadata_string(metadata: &MetadataMap, key: &str) -> Result<Option<String>, Status> {
    metadata
        .get(key)
        .map(|v| {
            v.to_str()
                .map(str::to_string)
                .map_err(|_| Status::invalid_argument(format!("{key} must be ascii")))
        })
        .transpose()
}

fn snapshot_metadata_usize(metadata: &MetadataMap, key: &str) -> Result<Option<usize>, Status> {
    snapshot_metadata_string(metadata, key)?
        .map(|raw| {
            raw.parse::<usize>()
                .map_err(|_| Status::invalid_argument(format!("{key} must be an unsigned integer")))
        })
        .transpose()
}

fn ask_reply_from_runtime_result(result: &RuntimeQueryResult) -> Result<AskReply, Status> {
    let ask = ask_result_from_unified_result(&result.result)
        .ok_or_else(|| Status::internal("ASK runtime result did not contain an answer row"))?;
    let reply = crate::runtime::ai::grpc_ask_message::build(&ask);
    let map_items = |items: Vec<crate::runtime::ai::grpc_ask_message::GrpcValidationItem>| {
        items
            .into_iter()
            .map(|i| ValidationItem {
                kind: i.kind,
                detail: i.detail,
            })
            .collect()
    };
    Ok(AskReply {
        answer: reply.answer,
        sources_flat_json: reply.sources_flat_json,
        citations: reply
            .citations
            .into_iter()
            .map(|c| Citation {
                marker: c.marker,
                urn: c.urn,
            })
            .collect(),
        validation: Some(Validation {
            ok: reply.validation.ok,
            warnings: map_items(reply.validation.warnings),
            errors: map_items(reply.validation.errors),
        }),
        provider: reply.provider,
        model: reply.model,
        prompt_tokens: reply.prompt_tokens,
        completion_tokens: reply.completion_tokens,
        cost_usd: reply.cost_usd,
        cache_hit: reply.cache_hit,
        mode: reply.mode,
        retry_count: reply.retry_count,
        reasoning_json: reply.reasoning_json,
        exploratory_queries_json: reply.exploratory_queries_json,
        final_query: reply.final_query,
        final_query_params_json: reply.final_query_params_json,
    })
}

fn ask_query_from_request(request: AskRequest, stream: bool) -> Result<AskQuery, Status> {
    if request.question.trim().is_empty() {
        return Err(Status::invalid_argument(
            "field 'question' must be a non-empty string",
        ));
    }
    Ok(AskQuery {
        question: request.question,
        provider: request.provider,
        model: request.model,
        depth: request.depth.map(|v| v as usize),
        limit: request.limit.map(|v| v as usize),
        min_score: request.min_score,
        collection: request.collection,
        temperature: request.temperature,
        seed: request.seed,
        strict: request.strict.unwrap_or(true),
        stream,
        cache: reddb_rql::ast::AskCacheClause::Default,
        ..Default::default()
    })
}

fn ask_stream_events_from_runtime_result(
    result: &RuntimeQueryResult,
) -> Result<Vec<AskStreamEvent>, Status> {
    let reply = ask_reply_from_runtime_result(result)?;
    let answer_tokens = ask_answer_tokens_from_unified_result(&result.result)
        .unwrap_or_else(|| vec![reply.answer.clone()]);
    let validation = reply.validation.unwrap_or(Validation {
        ok: true,
        warnings: Vec::new(),
        errors: Vec::new(),
    });
    let mut events = Vec::with_capacity(answer_tokens.len() + 2);
    events.push(AskStreamEvent {
        event: Some(ask_stream_event::Event::Sources(AskSources {
            sources_flat_json: reply.sources_flat_json,
        })),
    });
    events.extend(answer_tokens.into_iter().map(|text| AskStreamEvent {
        event: Some(ask_stream_event::Event::AnswerToken(AskAnswerToken {
            text,
        })),
    }));
    events.push(AskStreamEvent {
        event: Some(ask_stream_event::Event::Validation(validation)),
    });
    Ok(events)
}

const WAL_STREAM_VERSION: u32 = 1;
const DEFAULT_WAL_STREAM_CHUNK_BYTES: usize = 1024 * 1024;

struct PreparedWalPull {
    primary: Arc<PrimaryReplication>,
    replica_id: Option<String>,
    since_lsn: u64,
    max_count: usize,
    current_lsn: u64,
    oldest_available_lsn: Option<u64>,
    partial_resync: bool,
    partial_resync_count: u64,
    needs_rebootstrap: bool,
    invalidation_reason: Option<String>,
    catchup: Option<CatchupModeReply>,
}

async fn prepare_wal_pull(
    grpc: &GrpcRuntime,
    open: WalStreamOpen,
    routing_endpoints: Option<reddb_wire::routing::RoutingEndpoints>,
    clamp_max_count: bool,
) -> Result<PreparedWalPull, Status> {
    let primary = grpc.require_primary()?;
    let handshake = StreamHandshake::new(
        open.replica_id.as_deref().unwrap_or("<anonymous>"),
        open.term,
    );
    match grpc
        .runtime
        .term_fence()
        .classify(FenceBoundary::Handshake, handshake.term)
        .map_err(|err| internal_status(&err))?
    {
        FenceVerdict::Fenced(err) => return Err(Status::failed_precondition(err.to_string())),
        FenceVerdict::Adopt { new_term } => {
            return Err(Status::failed_precondition(format!(
                "replication stream term {new_term} is ahead of primary term {}",
                grpc.runtime.current_replication_term()
            )));
        }
        FenceVerdict::Admit { .. } => {}
    }
    let mut since_lsn = open.since_lsn;
    let max_count = if clamp_max_count {
        open.max_count.min(
            grpc.runtime
                .db()
                .options()
                .replication
                .max_batch_size
                .max(1),
        )
    } else {
        open.max_count
    };
    let await_timeout_ms = open.await_timeout_ms.clamp(1, 30_000);
    let mut current_lsn = primary.current_logical_lsn();
    let mut oldest_lsn = oldest_available_lsn(&primary);
    let replica_id = open.replica_id;
    let mut partial_resync = false;
    if let Some(id) = &replica_id {
        primary.ensure_replica_registered(id, since_lsn);
        primary
            .accept_replica_rebootstrap_snapshot(
                id,
                open.installed_snapshot_token.as_deref(),
                since_lsn,
            )
            .map_err(|e| Status::failed_precondition(e.to_string()))?;
        if let Some(endpoints) = routing_endpoints {
            grpc.runtime.register_routing_endpoints(id, endpoints);
        }
        match primary.plan_replica_resume(id, since_lsn, oldest_lsn) {
            ResumeMode::FullRebootstrap { cause } => {
                primary.set_replica_rebootstrapping(id, true);
                let avail = oldest_lsn.unwrap_or(current_lsn);
                let mode = grpc
                    .runtime
                    .primary_replica_catchup_mode(avail, since_lsn)
                    .map_err(to_status)?;
                return Ok(PreparedWalPull {
                    partial_resync_count: primary.partial_resync_count(),
                    primary,
                    replica_id,
                    since_lsn,
                    max_count,
                    current_lsn,
                    oldest_available_lsn: oldest_lsn,
                    partial_resync: false,
                    needs_rebootstrap: true,
                    invalidation_reason: Some(cause.as_str().to_string()),
                    catchup: wrap_catchup(mode, avail, since_lsn, cause.as_str()),
                });
            }
            ResumeMode::PartialResync { resume_lsn } => {
                since_lsn = resume_lsn;
                partial_resync = true;
            }
        }
    }
    if open.await_data && current_lsn <= since_lsn {
        primary
            .await_logical_lsn_after(
                since_lsn,
                std::time::Duration::from_millis(await_timeout_ms),
            )
            .await;
        current_lsn = primary.current_logical_lsn();
        oldest_lsn = oldest_available_lsn(&primary);
    }
    Ok(PreparedWalPull {
        partial_resync_count: primary.partial_resync_count(),
        primary,
        replica_id,
        since_lsn,
        max_count,
        current_lsn,
        oldest_available_lsn: oldest_lsn,
        partial_resync,
        needs_rebootstrap: false,
        invalidation_reason: None,
        catchup: None,
    })
}

fn try_read_wal_records_from_ram(
    primary: &PrimaryReplication,
    since_lsn: u64,
    max_count: usize,
    max_payload_bytes: usize,
) -> Option<Vec<(u64, bytes::Bytes)>> {
    if primary.logical_wal_spool.is_none() {
        return Some(primary.wal_buffer.read_since_bytes_bounded(
            since_lsn,
            max_count,
            max_payload_bytes,
        ));
    }
    if primary.wal_buffer.current_lsn() < primary.current_logical_lsn() {
        return None;
    }
    primary
        .wal_buffer
        .read_since_bytes_bounded_if_covered(since_lsn, max_count, max_payload_bytes)
}

fn read_wal_records_bounded(
    primary: &PrimaryReplication,
    since_lsn: u64,
    max_count: usize,
    max_payload_bytes: usize,
) -> Result<Vec<(u64, bytes::Bytes)>, Status> {
    if let Some(records) =
        try_read_wal_records_from_ram(primary, since_lsn, max_count, max_payload_bytes)
    {
        return Ok(records);
    }
    if let Some(spool) = &primary.logical_wal_spool {
        return spool
            .read_since_bounded(since_lsn, max_count, max_payload_bytes)
            .map_err(|e| internal_status(&e))
            .map(|records| {
                records
                    .into_iter()
                    .map(|(lsn, data)| {
                        (
                            lsn,
                            crate::replication::primary::owned_vec_to_bounded_bytes(data),
                        )
                    })
                    .collect()
            });
    }
    Ok(primary
        .wal_buffer
        .read_since_bytes_bounded(since_lsn, max_count, max_payload_bytes))
}

async fn read_wal_records_fast_or_blocking(
    runtime: &RedDBRuntime,
    primary: &Arc<PrimaryReplication>,
    since_lsn: u64,
    max_count: usize,
    max_payload_bytes: usize,
) -> Result<Vec<(u64, bytes::Bytes)>, Status> {
    let mut records =
        match try_read_wal_records_from_ram(primary, since_lsn, max_count, max_payload_bytes) {
            Some(records) => records,
            None => {
                let p = Arc::clone(primary);
                grpc_spawn_blocking_admitted(runtime, &primary.wal_read_admission, move || {
                    read_wal_records_bounded(&p, since_lsn, max_count, max_payload_bytes)
                })
                .await??
            }
        };
    if records
        .iter()
        .all(|(_, data)| !crate::replication::cdc::ChangeRecord::lacks_row(data))
    {
        return Ok(records);
    }
    let owner = runtime.clone();
    grpc_spawn_blocking_admitted(runtime, &primary.wal_read_admission, move || {
        for (_, data) in &mut records {
            if let Some(completed) = owner.completed_logical_record_bytes(data) {
                *data = completed.into();
            }
        }
        records
    })
    .await
}

#[inline]
fn grpc_wal_record(lsn: u64, data: bytes::Bytes) -> GrpcWalStreamRecord {
    GrpcWalStreamRecord { lsn, data }
}

#[inline]
fn grpc_wal_record_encoded_len(lsn: u64, payload_len: usize) -> usize {
    let lsn_len = (lsn != 0) as usize * (1 + prost::encoding::encoded_len_varint(lsn));
    let data_len =
        (payload_len != 0) as usize * (1 + prost::length_delimiter_len(payload_len) + payload_len);
    lsn_len + data_len
}

fn take_wal_stream_chunk(
    metadata: &GrpcWalStreamChunk,
    records: &mut VecDeque<(u64, bytes::Bytes)>,
    max_chunk_bytes: usize,
    max_message_bytes: usize,
) -> Result<GrpcWalStreamChunk, Status> {
    let mut chunk = metadata.clone();
    let mut chunk_encoded_len = chunk.encoded_len();
    chunk.records.reserve(records.len().min(128));
    while let Some(&(lsn, ref data)) = records.front() {
        let record_len = grpc_wal_record_encoded_len(lsn, data.len());
        let next_encoded_len = chunk_encoded_len
            .saturating_add(1)
            .saturating_add(prost::length_delimiter_len(record_len))
            .saturating_add(record_len);
        if next_encoded_len > max_chunk_bytes {
            if !chunk.records.is_empty() {
                break;
            }
            if next_encoded_len > max_message_bytes {
                return Err(Status::resource_exhausted(format!(
                    "logical record at LSN {lsn} needs {next_encoded_len} bytes, but one gRPC message can hold {max_message_bytes}; raise REDDB_GRPC_MAX_MESSAGE_BYTES on the primary and its replicas"
                )));
            }
        }
        let (lsn, data) = records.pop_front().expect("checked front");
        chunk.records.push(grpc_wal_record(lsn, data));
        chunk_encoded_len = next_encoded_len;
    }
    Ok(chunk)
}

fn grpc_wal_catchup(catchup: Option<&CatchupModeReply>) -> Option<GrpcWalCatchup> {
    catchup.map(|c| GrpcWalCatchup {
        mode: c.mode.as_str().to_string(),
        available_from_lsn: c.available_from_lsn,
        replica_lsn: c.replica_lsn,
        reason: c.reason.clone(),
    })
}

pub(crate) fn wire_wal_catchup(
    catchup: Option<GrpcWalCatchup>,
) -> Result<Option<CatchupModeReply>, Status> {
    catchup
        .map(|c| {
            let mode = CatchupMode::parse(&c.mode)
                .ok_or_else(|| Status::data_loss("primary returned an unknown catchup mode"))?;
            Ok(CatchupModeReply {
                mode,
                available_from_lsn: c.available_from_lsn,
                replica_lsn: c.replica_lsn,
                reason: c.reason,
            })
        })
        .transpose()
}

pub(crate) fn validated_routing_endpoints<I>(endpoints: I) -> reddb_wire::routing::RoutingEndpoints
where
    I: IntoIterator<Item = (String, String)>,
{
    endpoints
        .into_iter()
        .filter_map(|(protocol, address)| {
            reddb_wire::routing::routing_endpoint(&protocol, &address).map(|n| (protocol, n))
        })
        .collect()
}

#[allow(clippy::type_complexity)]
async fn start_wal_stream_sender(
    grpc: &GrpcRuntime,
    request: GrpcWalStreamRequest,
) -> Result<
    (
        tokio::sync::mpsc::Receiver<Result<GrpcWalStreamChunk, Status>>,
        Arc<PrimaryReplication>,
        Option<String>,
    ),
    Status,
> {
    if request.version != WAL_STREAM_VERSION {
        return Err(Status::failed_precondition(format!(
            "unsupported WAL stream version {}; expected {WAL_STREAM_VERSION}",
            request.version
        )));
    }
    if request.max_count == 0 {
        return Err(Status::invalid_argument("max_count must be positive"));
    }
    let server_budget = crate::transport::grpc_wal_stream_budget();
    let requested_chunk = usize::try_from(request.max_chunk_bytes)
        .map_err(|_| Status::invalid_argument("max_chunk_bytes is too large"))?;
    let max_chunk_bytes = if requested_chunk == 0 {
        DEFAULT_WAL_STREAM_CHUNK_BYTES.min(server_budget)
    } else {
        requested_chunk.min(server_budget)
    };
    if max_chunk_bytes == 0 {
        return Err(Status::failed_precondition(
            "gRPC message limit leaves no WAL stream payload budget",
        ));
    }
    let max_count = usize::try_from(request.max_count)
        .map_err(|_| Status::invalid_argument("max_count is too large"))?;
    let await_data = request.await_data;
    let await_timeout = std::time::Duration::from_millis(request.await_timeout_ms.clamp(1, 30_000));
    let open_term = request.term;
    let open = WalStreamOpen {
        since_lsn: request.since_lsn,
        max_count,
        replica_id: request.replica_id.filter(|id| !id.is_empty()),
        installed_snapshot_token: request.installed_snapshot_token.filter(|t| !t.is_empty()),
        term: open_term,
        await_data,
        await_timeout_ms: request.await_timeout_ms,
    };
    let endpoints = validated_routing_endpoints(request.routing_endpoints);
    let prepared = prepare_wal_pull(
        grpc,
        open,
        (!endpoints.is_empty()).then_some(endpoints),
        true,
    )
    .await?;
    let mut metadata_probe = GrpcWalStreamChunk {
        version: WAL_STREAM_VERSION,
        records: Vec::new(),
        current_lsn: prepared.current_lsn,
        oldest_available_lsn: prepared.oldest_available_lsn,
        partial_resync: prepared.partial_resync,
        partial_resync_count: prepared.partial_resync_count,
        needs_rebootstrap: prepared.needs_rebootstrap,
        invalidation_reason: prepared.invalidation_reason,
        catchup: grpc_wal_catchup(prepared.catchup.as_ref()),
        primary_endpoints: grpc.runtime.routing_endpoints().into_iter().collect(),
    };
    let metadata_bytes = metadata_probe.encoded_len();
    if metadata_bytes > max_chunk_bytes {
        return Err(Status::resource_exhausted(
            "WAL stream metadata exceeds requested chunk limit",
        ));
    }
    let primary = prepared.primary;
    let primary_for_caller = Arc::clone(&primary);
    let replica_id = prepared.replica_id;
    let replica_id_for_caller = replica_id.clone();
    let mut since_lsn = prepared.since_lsn;
    let batch_max_count = prepared.max_count;
    let mut remaining_count = batch_max_count;
    let max_payload_bytes = max_chunk_bytes.saturating_sub(metadata_bytes);
    let first_records = if metadata_probe.needs_rebootstrap {
        Vec::new()
    } else {
        read_wal_records_fast_or_blocking(
            &grpc.runtime,
            &primary,
            since_lsn,
            remaining_count,
            max_payload_bytes,
        )
        .await?
    };
    let mut pending = VecDeque::from(first_records);
    let first_chunk = take_wal_stream_chunk(
        &metadata_probe,
        &mut pending,
        max_chunk_bytes,
        server_budget,
    )?;
    let runtime = grpc.runtime.clone();
    let (tx, rx) = tokio::sync::mpsc::channel(64);
    tokio::spawn(async move {
        let _active_stream_guard = await_data.then(|| primary.register_active_wal_stream());
        let run: Result<(), Status> = async {
            let mut next_chunk = first_chunk;
            'outer: loop {
                let sent_count = next_chunk.records.len();
                let max_sent_lsn = next_chunk.records.last().map(|r| r.lsn);
                let is_rebootstrap = next_chunk.needs_rebootstrap;
                let Ok(permit) = tx.reserve().await else {
                    return Ok(());
                };
                permit.send(Ok(next_chunk));
                if let (Some(id), Some(lsn)) = (&replica_id, max_sent_lsn) {
                    primary.note_replica_pull(id, lsn);
                }
                if sent_count == 0 || is_rebootstrap {
                    return Ok(());
                }
                since_lsn = max_sent_lsn.unwrap_or(since_lsn);
                remaining_count = remaining_count.saturating_sub(sent_count);
                if remaining_count == 0 {
                    if !await_data {
                        return Ok(());
                    }
                    remaining_count = batch_max_count;
                }
                if pending.is_empty() {
                    let mut waited = false;
                    loop {
                        let recs = read_wal_records_fast_or_blocking(
                            &runtime, &primary, since_lsn, remaining_count, max_payload_bytes,
                        )
                        .await?;
                        pending = VecDeque::from(recs);
                        if !pending.is_empty() {
                            if !waited {
                                metadata_probe.current_lsn = primary.current_logical_lsn();
                                metadata_probe.oldest_available_lsn = oldest_available_lsn(&primary);
                            }
                            break;
                        }
                        if waited || !await_data {
                            return Ok(());
                        }
                        waited = true;
                        tokio::select! {
                            _ = tx.closed() => return Ok(()),
                            _ = primary.await_logical_lsn_after(since_lsn, await_timeout) => {}
                        }
                        if tx.is_closed() {
                            return Ok(());
                        }
                        if runtime.has_inflight_primary_outboxes() {
                            tokio::task::yield_now().await;
                        }
                        if primary.is_demoted() {
                            return Err(Status::failed_precondition("replication primary demoted"));
                        }
                        let cur_term = runtime.current_replication_term();
                        if cur_term != open_term {
                            return Err(Status::failed_precondition(format!(
                                "replication stream term {open_term} no longer matches primary term {cur_term}"
                            )));
                        }
                        let (cur_lsn, old_lsn) =
                            (primary.current_logical_lsn(), oldest_available_lsn(&primary));
                        metadata_probe.current_lsn = cur_lsn;
                        metadata_probe.oldest_available_lsn = old_lsn;
                        metadata_probe.partial_resync_count = primary.partial_resync_count();
                        if let Some(id) = &replica_id {
                            if let Some(cause) =
                                primary.slot_rebootstrap_reason(id, since_lsn, old_lsn)
                            {
                                primary.set_replica_rebootstrapping(id, true);
                                let avail = old_lsn.unwrap_or(cur_lsn);
                                let mode = runtime
                                    .primary_replica_catchup_mode(avail, since_lsn)
                                    .ok()
                                    .flatten();
                                let c = cause.as_str();
                                metadata_probe.needs_rebootstrap = true;
                                metadata_probe.invalidation_reason = Some(c.into());
                                metadata_probe.catchup =
                                    grpc_wal_catchup(wrap_catchup(mode, avail, since_lsn, c).as_ref());
                                next_chunk = metadata_probe.clone();
                                continue 'outer;
                            }
                        }
                        if cur_lsn <= since_lsn {
                            return Ok(());
                        }
                    }
                }
                next_chunk = take_wal_stream_chunk(
                    &metadata_probe,
                    &mut pending,
                    max_chunk_bytes,
                    server_budget,
                )?;
            }
        }
        .await;
        if let Err(error) = run {
            let _ = tx.send(Err(error)).await;
        }
    });
    Ok((rx, primary_for_caller, replica_id_for_caller))
}

impl GrpcRuntime {
    fn may_select_collection(&self, collection: &str) -> bool {
        self.runtime.caller_may_list_collection(collection)
    }
    fn require_platform_admin(&self) -> Result<(), Status> {
        if self.runtime.caller_may_see_layout() {
            Ok(())
        } else {
            Err(Status::permission_denied(
                "platform admin required, with the right to read every collection",
            ))
        }
    }
    fn require_select_on_named(&self, collection: &str) -> Result<(), Status> {
        match none_if_empty(collection) {
            Some(c) => self
                .runtime
                .check_collection_privilege(PolicyAction::Select, c)
                .map_err(collection_access_status),
            None => Ok(()),
        }
    }
    fn retain_selectable<T>(&self, items: &mut Vec<T>, collection: impl Fn(&T) -> Option<&str>) {
        items.retain(|item| collection(item).is_none_or(|c| self.may_select_collection(c)));
    }
    fn require_primary(&self) -> Result<Arc<PrimaryReplication>, Status> {
        self.runtime.primary_replication().ok_or_else(|| {
            Status::failed_precondition("this instance is not a replication primary")
        })
    }
    fn require_auth_enabled(&self) -> Result<(), Status> {
        if self.auth_store.is_enabled() {
            Ok(())
        } else {
            Err(Status::failed_precondition("authentication is disabled"))
        }
    }
    fn require_auth_caller<T>(&self, request: &Request<T>) -> Result<AuthCaller, Status> {
        self.require_auth_enabled()?;
        let (id, role) = grpc_request_identity(request)
            .ok_or_else(|| Status::unauthenticated("authentication required"))?;
        Ok(AuthCaller { id, role })
    }
    fn auth_json_payload(&self, req: JsonReq) -> Result<(AuthCaller, JsonValue), Status> {
        let caller = self.require_auth_caller(&req)?;
        Ok((caller, parse_json_payload(&req.into_inner().payload_json)?))
    }
    fn auth_mutated_json(&self, mut map: Map<String, JsonValue>) -> PayloadRes {
        crate::auth::unsaved_accounts::add_unsaved_change_warning(&self.auth_store, &mut map);
        ok_json(JsonValue::Object(map))
    }
    async fn probe_health_reply(&self) -> RpcRes<HealthReply> {
        let runtime = self.runtime.clone();
        let report = tokio::task::spawn_blocking(move || runtime.probe_status().health)
            .await
            .map_err(|e| Status::internal(e.to_string()))?;
        Ok(Response::new(HealthReply {
            healthy: report.is_healthy(),
            state: match report.state {
                HealthState::Healthy => "healthy",
                HealthState::Degraded => "degraded",
                HealthState::Unhealthy => "unhealthy",
            }
            .to_string(),
            checked_at_unix_ms: report.checked_at_unix_ms as u64,
        }))
    }
    fn serverless_readiness_json(&self, q: bool, w: bool, r: bool) -> JsonValue {
        let n = self.native_use_cases();
        grpc_serverless_readiness_summary_to_json(
            q,
            w,
            r,
            &n.health(),
            &n.physical_authority_status(),
        )
    }
    fn admin_native<'a, T>(
        &'a self,
        fetch: impl FnOnce(&Native<'a, RedDBRuntime>) -> RedDBResult<T>,
        encode: impl FnOnce(&T) -> JsonValue,
    ) -> PayloadRes {
        self.require_platform_admin()?;
        ok_json(encode(&fetch(&self.native_use_cases()).map_err(to_status)?))
    }
    fn vector_artifact_op(&self, req: CollReq, warmup: bool) -> PayloadRes {
        let req = req.into_inner();
        self.require_select_on_named(&req.collection)?;
        let input = InspectNativeArtifactInput {
            collection: req.collection,
            artifact_kind: none_if_empty(&req.artifact_kind).map(str::to_string),
        };
        let n = self.native_use_cases();
        let art = if warmup {
            n.warmup_vector_artifact(input)
        } else {
            n.inspect_vector_artifact(input)
        }
        .map_err(to_status)?;
        ok_json(nsj::native_vector_artifact_inspection_json(&art))
    }
    fn native_bool_op(&self, res: RedDBResult<bool>, ok_msg: &str, no_msg: &str) -> OpRes {
        let ok = res.map_err(to_status)?;
        ok_op(ok, if ok { ok_msg } else { no_msg })
    }
    fn list_indexes_op(&self, req: CollReq, declared: bool) -> PayloadRes {
        let req = req.into_inner();
        self.require_select_on_named(&req.collection)?;
        let mut indexes = match (declared, none_if_empty(&req.collection)) {
            (false, Some(c)) => self.runtime.indexes_for_collection(c),
            (false, None) => self.runtime.indexes(),
            (true, Some(c)) => self.runtime.declared_indexes_for_collection(c),
            (true, None) => self.runtime.declared_indexes(),
        };
        self.retain_selectable(&mut indexes, |i| i.collection.as_deref());
        self.runtime.leave_out_index_counts(&mut indexes);
        ok_json(aj::indexes_json(&indexes))
    }
    fn named_idx<'a>(
        &'a self,
        name: &str,
        op: impl FnOnce(&Admin<'a, RedDBRuntime>, &str) -> RedDBResult<crate::PhysicalIndexState>,
    ) -> PayloadRes {
        let name = name.trim();
        if name.is_empty() {
            return Err(Status::invalid_argument("index name cannot be empty"));
        }
        self.runtime
            .authorize_named_index_maintenance(name)
            .map_err(collection_access_status)?;
        ok_json(aj::index_json(
            &op(&self.admin_use_cases(), name).map_err(to_status)?,
        ))
    }
    fn idx_op<'a>(
        &'a self,
        req: IdxReq,
        op: impl FnOnce(&Admin<'a, RedDBRuntime>, &str) -> RedDBResult<crate::PhysicalIndexState>,
    ) -> PayloadRes {
        self.named_idx(&req.into_inner().name, op)
    }
    fn proj_op<'a>(
        &'a self,
        req: IdxReq,
        op: impl FnOnce(&Admin<'a, RedDBRuntime>, &str) -> RedDBResult<crate::PhysicalGraphProjection>,
    ) -> PayloadRes {
        let name = req.into_inner().name;
        let name = name.trim();
        if name.is_empty() {
            return Err(Status::invalid_argument(
                "graph projection name cannot be empty",
            ));
        }
        ok_json(aj::graph_projection_json(
            &op(&self.admin_use_cases(), name).map_err(to_status)?,
        ))
    }
    fn job_op<'a>(
        &'a self,
        req: JsonReq,
        op: impl FnOnce(
            &Admin<'a, RedDBRuntime>,
            String,
            Option<String>,
            BTreeMap<String, String>,
        ) -> RedDBResult<crate::PhysicalAnalyticsJob>,
    ) -> PayloadRes {
        let payload = parse_json_payload(&req.into_inner().payload_json)?;
        let input = ap::parse_analytics_job_mutation_input(&payload).map_err(to_status)?;
        let job = op(
            &self.admin_use_cases(),
            input.kind,
            input.projection,
            input.metadata,
        )
        .map_err(to_status)?;
        ok_json(analytics_job_json(&job))
    }
    fn graph_ctx(
        &self,
        req: JsonReq,
        allow_empty: bool,
    ) -> Result<(JsonValue, Option<RuntimeGraphProjection>, Option<String>), Status> {
        let raw = req.into_inner().payload_json;
        let payload = if allow_empty {
            parse_json_payload_allow_empty(&raw)?
        } else {
            parse_json_payload(&raw)?
        };
        let proj = resolve_projection_payload(self, &payload)?;
        let name = json_string_field(&payload, "projection_name");
        Ok((payload, proj, name))
    }
    fn run_graph_analytics<T>(
        &self,
        kind: &str,
        projection_name: Option<String>,
        metadata: BTreeMap<String, String>,
        run: impl FnOnce() -> RedDBResult<T>,
        encode: impl FnOnce(&T) -> JsonValue,
    ) -> PayloadRes {
        self.start_graph_analytics_job(kind, projection_name.clone(), metadata.clone())?;
        let result = match run() {
            Ok(result) => result,
            Err(err) => {
                let _ = self.fail_graph_analytics_job(kind, projection_name, metadata);
                return Err(collection_access_status(err));
            }
        };
        self.complete_graph_analytics_job(kind, projection_name, metadata)?;
        ok_json(encode(&result))
    }
    fn graph_simple<'a, I, T>(
        &'a self,
        req: JsonReq,
        kind: &str,
        parse: fn(&JsonValue, Option<RuntimeGraphProjection>) -> I,
        meta: fn(&I) -> BTreeMap<String, String>,
        run: fn(&Graph<'a, RedDBRuntime>, I) -> RedDBResult<T>,
        encode: fn(&T) -> JsonValue,
    ) -> PayloadRes {
        let (p, g, name) = self.graph_ctx(req, true)?;
        let input = parse(&p, g);
        let m = meta(&input);
        self.run_graph_analytics(
            kind,
            name,
            m,
            || run(&self.graph_use_cases(), input),
            encode,
        )
    }
    async fn rep_write<Req: Send + 'static, Rep: Send + 'static>(
        &self,
        req: Request<Req>,
        op: fn(&GrpcRuntime, Req) -> Result<Rep, Status>,
    ) -> RpcRes<Rep> {
        let (req, rt) = (req.into_inner(), self.clone());
        self.replicated_write(move || op(&rt, req))
            .await
            .map(Response::new)
    }
    async fn rep_bulk_create(
        &self,
        req: BulkReq,
        op: fn(&GrpcRuntime, JsonCreateRequest) -> Result<EntityReply, Status>,
    ) -> BulkRes {
        let (req, rt) = (req.into_inner(), self.clone());
        self.replicated_write(move || bulk_create_reply(&rt, req, op))
            .await
            .map(Response::new)
    }
    fn ai_json_rpc(
        &self,
        req: JsonReq,
        op: fn(&RedDBRuntime, &JsonValue) -> RedDBResult<JsonValue>,
    ) -> PayloadRes {
        let payload = parse_json_payload(&req.into_inner().payload_json)?;
        ok_json(op(&self.runtime, &payload).map_err(to_status)?)
    }
}

#[tonic::async_trait]
impl RedDb for GrpcRuntime {
    type KvWatchStream = BoxStream<KvWatchEvent>;
    type AskStreamStream = BoxStream<AskStreamEvent>;
    type StreamWalRecordsStream = BoxStream<GrpcWalStreamChunk>;
    type StreamWalBidiStream = BoxStream<GrpcWalStreamChunk>;
    async fn health(&self, r: EmptyReq) -> RpcRes<HealthReply> {
        if r.metadata().get(HEALTH_PROBE).is_some_and(|v| v == "live") {
            return Ok(Response::new(HealthReply {
                healthy: true,
                state: "alive".into(),
                checked_at_unix_ms: crate::health::HealthReport::healthy().checked_at_unix_ms
                    as u64,
            }));
        }
        self.probe_health_reply().await
    }
    async fn kv_watch(&self, r: Request<KvWatchRequest>) -> RpcRes<Self::KvWatchStream> {
        let account = self.caller_account(&r);
        let req = r.into_inner();
        if req.collection.trim().is_empty() || req.key.trim().is_empty() {
            return Err(Status::invalid_argument("collection and key are required"));
        }
        self.runtime
            .check_collection_privilege(PolicyAction::Select, &req.collection)
            .map_err(to_status)?;
        let runtime = self.runtime.clone();
        let collection = req.collection;
        let (key, prefix) = match req.key.strip_suffix(".*") {
            Some(p) => (p.to_string(), true),
            None => (req.key, false),
        };
        let mut cursor = if req.from_lsn == 0 {
            runtime.cdc_current_lsn()
        } else {
            req.from_lsn
        };
        let bundle = crate::runtime::execution_context::snapshot_bundle();
        const BATCH: usize = 64;
        let (tx, rx) = tokio::sync::mpsc::channel(BATCH);
        tokio::spawn(async move {
            loop {
                let Ok(mut room) = tx.reserve_many(BATCH).await else {
                    return;
                };
                let batch =
                    crate::runtime::execution_context::with_snapshot_bundle(&bundle, || {
                        let batch = if prefix {
                            runtime.kv_watch_batch_since_prefix(&collection, &key, cursor, BATCH)
                        } else {
                            runtime.kv_watch_batch_since(&collection, &key, cursor, BATCH)
                        }?;
                        runtime
                            .check_collection_privilege(PolicyAction::Select, &collection)
                            .map(|()| batch)
                    });
                let (events, scanned_through) = match batch {
                    Ok(batch) => batch,
                    Err(error) => {
                        if let Some(slot) = room.next() {
                            slot.send(Err(to_status(error)));
                        }
                        return;
                    }
                };
                let idle = scanned_through == cursor;
                cursor = scanned_through;
                for (slot, event) in room.zip(events) {
                    let to_json = |v: Option<JsonValue>| {
                        crate::json::to_string(&v.unwrap_or(JsonValue::Null))
                            .unwrap_or_else(|_| "null".to_string())
                    };
                    slot.send(Ok(KvWatchEvent {
                        key: event.key,
                        op: event.op.as_str().to_string(),
                        before_json: to_json(event.before),
                        after_json: to_json(event.after),
                        lsn: event.lsn,
                        committed_at: event.committed_at,
                        dropped_event_count: event.dropped_event_count,
                    }));
                }
                if idle {
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
            }
        });
        Ok(Response::new(catalog_dispatch::account_stream(account, rx)))
    }
    async fn ready(&self, _: EmptyReq) -> RpcRes<HealthReply> {
        self.probe_health_reply().await
    }
    async fn catalog_readiness(&self, _: EmptyReq) -> PayloadRes {
        let n = self.native_use_cases();
        let r = n.readiness();
        ok_json(oj::catalog_readiness_json(
            r.query,
            r.write,
            r.repair,
            &n.health(),
            &n.physical_authority_status(),
        ))
    }
    async fn deployment_profiles(&self, r: Request<DeploymentProfileRequest>) -> PayloadRes {
        use dj::DeploymentProfileView as View;
        let normalized = r.into_inner().profile.trim().to_lowercase();
        let payload = match grpc_deployment_profile_from_token(&normalized) {
            Some(p) => dj::deployment_profile_json(match p {
                GrpcDeploymentProfile::Embedded => View::Embedded,
                GrpcDeploymentProfile::Server => View::Server,
                GrpcDeploymentProfile::Serverless => View::Serverless,
            }),
            None => dj::deployment_profiles_catalog_json(
                &[View::Embedded, View::Server, View::Serverless],
                "Call DeploymentProfiles with profile='serverless' for the exact serverless contract.",
            ),
        };
        ok_json(payload)
    }
    async fn stats(&self, _: EmptyReq) -> RpcRes<StatsReply> {
        let s = self.runtime.stats_for_caller();
        let count = |n: usize| {
            if n == crate::catalog::COUNT_LEFT_OUT {
                0
            } else {
                n as u64
            }
        };
        Ok(Response::new(StatsReply {
            collection_count: s.store.collection_count as u64,
            total_entities: count(s.store.total_entities),
            total_memory_bytes: s.store.total_memory_bytes as u64,
            cross_ref_count: count(s.store.cross_ref_count),
            active_connections: s.active_connections as u64,
            idle_connections: s.idle_connections as u64,
            total_checkouts: s.total_checkouts,
            paged_mode: s.paged_mode,
            started_at_unix_ms: s.started_at_unix_ms as u64,
        }))
    }
    async fn collections(&self, _: EmptyReq) -> RpcRes<CollectionsReply> {
        let mut collections = self.runtime.db().collections();
        self.retain_selectable(&mut collections, |name| Some(name.as_str()));
        Ok(Response::new(CollectionsReply { collections }))
    }
    async fn collection_readiness(&self, _: EmptyReq) -> PayloadRes {
        ok_json(cj::catalog_collection_readiness_json(
            &self.runtime.catalog_for_caller().collections,
        ))
    }
    async fn collection_attention(&self, _: EmptyReq) -> PayloadRes {
        ok_json(cj::catalog_collection_attention_json(
            &self.runtime.collection_attention(),
        ))
    }
    async fn catalog_attention_summary(&self, _: EmptyReq) -> PayloadRes {
        ok_json(cj::catalog_attention_summary_json(
            &self.runtime.catalog_attention_summary(),
        ))
    }
    async fn serverless_attach(&self, r: JsonReq) -> PayloadRes {
        let payload = parse_json_payload_allow_empty(&r.into_inner().payload_json)?;
        let req = grpc_parse_serverless_readiness_requirements(&payload)
            .map_err(Status::invalid_argument)?;
        let n = self.native_use_cases();
        n.validate_current_serverless_generation()
            .map_err(to_status)?;
        let r = n.readiness();
        let (q, w, rep) = (r.query_serverless, r.write_serverless, r.repair_serverless);
        let missing =
            crate::application::serverless_payload::missing_serverless_readiness(&req, q, w, rep);
        ok_json(sj::serverless_attach_json(
            &req,
            &missing,
            q,
            w,
            rep,
            self.serverless_readiness_json(q, w, rep),
        ))
    }
    async fn serverless_warmup(&self, r: JsonReq) -> PayloadRes {
        let p = parse_json_payload_allow_empty(&r.into_inner().payload_json)?;
        let (force, dry_run) = (
            json_bool_field(&p, "force").unwrap_or(false),
            json_bool_field(&p, "dry_run").unwrap_or(false),
        );
        let scopes = grpc_parse_serverless_warmup_scopes(&p).map_err(Status::invalid_argument)?;
        let n = self.native_use_cases();
        let r = n.readiness();
        let (q, w, rep) = (r.query_serverless, r.write_serverless, r.repair_serverless);
        let missing =
            crate::application::serverless_payload::missing_serverless_warmup_preconditions(
                dry_run, q, w, rep,
            );
        if !missing.is_empty() {
            return Err(Status::failed_precondition(format!(
                "warmup precondition not met: {}",
                missing.join(", ")
            )));
        }
        n.validate_current_serverless_generation()
            .map_err(to_status)?;
        let plan = self.admin_use_cases().build_serverless_warmup_plan(
            &self.runtime.index_statuses(),
            &self.runtime.graph_projection_statuses(),
            &self.runtime.analytics_job_statuses(),
            force,
            scopes.contains(&GrpcServerlessWarmupScope::Indexes),
            scopes.contains(&GrpcServerlessWarmupScope::GraphProjections),
            scopes.contains(&GrpcServerlessWarmupScope::AnalyticsJobs),
            scopes.contains(&GrpcServerlessWarmupScope::NativeArtifacts),
        );
        let (mut ok_idx, mut err_idx) = (Vec::new(), Vec::new());
        let (mut ok_g, mut err_g) = (Vec::new(), Vec::new());
        let (mut ok_j, mut err_j) = (Vec::new(), Vec::new());
        let (mut native_artifacts, mut failures) = (None, Vec::new());
        if !dry_run {
            let a = self.admin_use_cases();
            for name in &plan.indexes {
                let key = ("name", name.clone());
                record_warmup(
                    a.warmup_index(name),
                    aj::index_json,
                    "index",
                    key,
                    &mut ok_idx,
                    &mut err_idx,
                    &mut failures,
                );
            }
            for name in &plan.graph_projections {
                let key = ("name", name.clone());
                let res = materialize_projection(&a, name);
                record_warmup(
                    res,
                    aj::graph_projection_json,
                    "graph_projection",
                    key,
                    &mut ok_g,
                    &mut err_g,
                    &mut failures,
                );
            }
            for job in &plan.analytics_jobs {
                let meta = gp::analytics_metadata(vec![("source", "serverless_warmup".into())]);
                let id = job
                    .projection
                    .as_ref()
                    .map_or_else(|| job.kind.clone(), |p| format!("{}:{p}", job.kind));
                let res = a.queue_analytics_job(job.kind.clone(), job.projection.clone(), meta);
                record_warmup(
                    res,
                    analytics_job_json,
                    "analytics_job",
                    ("id", id),
                    &mut ok_j,
                    &mut err_j,
                    &mut failures,
                );
            }
            if plan.includes_native_artifacts {
                match n.warmup_vector_artifacts() {
                    Ok(b) => {
                        native_artifacts = Some(
                            crate::json!({ "status": "executed", "batch": nsj::native_vector_artifact_batch_json(&b) }),
                        )
                    }
                    Err(e) => failures.push(warmup_failure("native_artifacts", None, e)),
                }
            }
        }
        if native_artifacts.is_none() && plan.includes_native_artifacts {
            native_artifacts = Some(crate::json!({
                "status": if dry_run { "not_executed" } else { "failed" },
                "error": if dry_run { "dry_run" } else { "warmup failed" },
            }));
        }
        let mut obj = crate::json_map!({
            "dry_run": dry_run,
            "force": force,
            "plan": sj::serverless_warmup_plan_json(&plan),
            "results": crate::json!({
                "indexes_ready": JsonValue::Array(ok_idx),
                "indexes_failed": JsonValue::Array(err_idx),
                "graph_projections_ready": JsonValue::Array(ok_g),
                "graph_projections_failed": JsonValue::Array(err_g),
                "analytics_jobs_queued": JsonValue::Array(ok_j),
                "analytics_jobs_failed": JsonValue::Array(err_j),
                "native_artifacts": native_artifacts.unwrap_or(JsonValue::Null),
            }),
            "readiness": self.serverless_readiness_json(q, w, rep),
            "ok": failures.is_empty(),
        });
        if !failures.is_empty() {
            obj.insert("failures".into(), JsonValue::Array(failures));
        }
        ok_json(JsonValue::Object(obj))
    }
    async fn serverless_reclaim(&self, r: JsonReq) -> PayloadRes {
        let p = parse_json_payload_allow_empty(&r.into_inner().payload_json)?;
        let dry_run = json_bool_field(&p, "dry_run").unwrap_or(false);
        let ops = grpc_parse_serverless_reclaim_operations(&p).map_err(Status::invalid_argument)?;
        let n = self.native_use_cases();
        let r = n.readiness();
        if !dry_run && !ops.is_empty() && !r.repair_serverless {
            return Err(Status::failed_precondition(
                "reclaim precondition not met: repair",
            ));
        }
        let (mut executed, mut failures) = (Vec::new(), Vec::new());
        if !dry_run {
            for op in &ops {
                let mut res_map = crate::json_map!({ "operation": op.clone() });
                let outcome: Option<RedDBResult<Option<u64>>> = match op.as_str() {
                    "maintenance" => Some(n.run_maintenance().map(|()| None)),
                    "retention" => Some(n.apply_retention_policy().map(|()| None)),
                    "checkpoint" => Some(n.checkpoint().map(|()| None)),
                    "ec_consolidate" => Some(
                        crate::ec::RedDBEcExt::ec_consolidate_all(self.runtime.db().as_ref())
                            .map(Some)
                            .map_err(crate::RedDBError::internal),
                    ),
                    _ => None,
                };
                if let Some(res) = outcome {
                    match res {
                        Ok(applied) => {
                            res_map.insert("ok".into(), JsonValue::Bool(true));
                            insert_opt_num(&mut res_map, "transactions_applied", applied);
                        }
                        Err(err) => {
                            res_map.insert("ok".into(), JsonValue::Bool(false));
                            res_map.insert("error".into(), JsonValue::String(err.to_string()));
                            failures.push(format!("{op}: {err}"));
                        }
                    }
                }
                executed.push(JsonValue::Object(res_map));
            }
        }
        let results = if dry_run {
            crate::json!({ "status": "not_executed" })
        } else {
            crate::json!({ "executed": JsonValue::Array(executed), "failure_count": failures.len() as f64 })
        };
        let rd = self.serverless_readiness_json(
            r.query_serverless,
            r.write_serverless,
            r.repair_serverless,
        );
        ok_json(crate::json!({
            "dry_run": dry_run, "operations": ops, "results": results,
            "readiness": rd, "ok": failures.is_empty(),
        }))
    }
    async fn catalog_consistency(&self, _: EmptyReq) -> PayloadRes {
        ok_json(cj::catalog_consistency_json(
            &self.runtime.catalog_consistency_report(),
        ))
    }
    async fn physical_metadata(&self, _: EmptyReq) -> PayloadRes {
        self.admin_native(Native::physical_metadata, |m| m.to_json_value())
    }
    async fn native_header(&self, _: EmptyReq) -> PayloadRes {
        self.admin_native(Native::native_header, |h| nj::native_header_json(*h))
    }
    async fn native_collection_roots(&self, _: EmptyReq) -> PayloadRes {
        self.admin_native(Native::native_collection_roots, nj::collection_roots_json)
    }
    async fn native_manifest_summary(&self, _: EmptyReq) -> PayloadRes {
        self.admin_native(
            Native::native_manifest_summary,
            nj::native_manifest_summary_json,
        )
    }
    async fn native_registry_summary(&self, _: EmptyReq) -> PayloadRes {
        self.admin_native(
            Native::native_registry_summary,
            oj::native_registry_summary_json,
        )
    }
    async fn native_recovery_summary(&self, _: EmptyReq) -> PayloadRes {
        self.admin_native(
            Native::native_recovery_summary,
            nsj::native_recovery_summary_json,
        )
    }
    async fn native_catalog_summary(&self, _: EmptyReq) -> PayloadRes {
        self.admin_native(
            Native::native_catalog_summary,
            nsj::native_catalog_summary_json,
        )
    }
    async fn native_metadata_state_summary(&self, _: EmptyReq) -> PayloadRes {
        self.admin_native(
            Native::native_metadata_state_summary,
            nsj::native_metadata_state_summary_json,
        )
    }
    async fn physical_authority(&self, _: EmptyReq) -> PayloadRes {
        self.admin_native(
            |n| Ok(n.physical_authority_status()),
            oj::physical_authority_status_json,
        )
    }
    async fn native_physical_state(&self, _: EmptyReq) -> PayloadRes {
        self.admin_native(Native::native_physical_state, |state| {
            nsj::native_physical_state_json(
                state,
                nj::native_header_json,
                nj::collection_roots_json,
                nj::native_manifest_summary_json,
                oj::native_registry_summary_json,
            )
        })
    }
    async fn native_vector_artifacts(&self, _: EmptyReq) -> PayloadRes {
        self.admin_native(Native::native_vector_artifact_pages, |s| {
            nsj::native_vector_artifact_pages_json(s)
        })
    }
    async fn inspect_native_vector_artifacts(&self, _: EmptyReq) -> PayloadRes {
        self.admin_native(
            Native::inspect_vector_artifacts,
            nsj::native_vector_artifact_batch_json,
        )
    }
    async fn inspect_native_vector_artifact(&self, r: CollReq) -> PayloadRes {
        self.vector_artifact_op(r, false)
    }
    async fn native_header_repair_policy(&self, _: EmptyReq) -> PayloadRes {
        self.admin_native(Native::native_header_repair_policy, |p| {
            nj::repair_policy_json(p)
        })
    }
    async fn repair_native_header(&self, _: EmptyReq) -> OpRes {
        let policy = self
            .native_use_cases()
            .repair_native_header_from_metadata()
            .map_err(to_status)?;
        ok_op(
            true,
            format!("native header repair policy applied: {policy}"),
        )
    }
    async fn warmup_native_vector_artifact(&self, r: CollReq) -> PayloadRes {
        self.vector_artifact_op(r, true)
    }
    async fn warmup_native_vector_artifacts(&self, _: EmptyReq) -> PayloadRes {
        let batch = self
            .native_use_cases()
            .warmup_vector_artifacts()
            .map_err(to_status)?;
        ok_json(nsj::native_vector_artifact_batch_json(&batch))
    }
    async fn repair_native_physical_state(&self, _: EmptyReq) -> OpRes {
        self.native_bool_op(
            self.native_use_cases()
                .repair_native_physical_state_from_metadata(),
            "native physical state republished from physical metadata",
            "native physical state repair is not available in this mode",
        )
    }
    async fn rebuild_physical_metadata(&self, _: EmptyReq) -> OpRes {
        self.native_bool_op(
            self.native_use_cases()
                .rebuild_physical_metadata_from_native_state(),
            "physical metadata rebuilt from native state",
            "native state is not available for metadata rebuild",
        )
    }
    async fn manifest(&self, r: Request<ManifestRequest>) -> PayloadRes {
        let req = r.into_inner();
        self.require_select_on_named(&req.collection)?;
        let mut events = self
            .native_use_cases()
            .manifest_events_filtered(
                none_if_empty(&req.collection),
                none_if_empty(&req.kind),
                req.since_snapshot,
            )
            .map_err(to_status)?;
        self.retain_selectable(&mut events, |e| Some(e.collection.as_str()));
        ok_json(nj::manifest_events_json(&events))
    }
    async fn roots(&self, _: EmptyReq) -> PayloadRes {
        let mut roots = self
            .native_use_cases()
            .collection_roots()
            .map_err(to_status)?;
        roots.retain(|name, _| self.may_select_collection(name));
        ok_json(nj::collection_roots_json(&roots))
    }
    async fn snapshots(&self, _: EmptyReq) -> PayloadRes {
        debug_tainted_reply(self.native_use_cases().snapshots())
    }
    async fn exports(&self, _: EmptyReq) -> PayloadRes {
        debug_tainted_reply(self.native_use_cases().exports())
    }
    async fn indexes(&self, r: CollReq) -> PayloadRes {
        self.list_indexes_op(r, false)
    }
    async fn declared_indexes(&self, r: CollReq) -> PayloadRes {
        self.list_indexes_op(r, true)
    }
    async fn operational_indexes(&self, r: CollReq) -> PayloadRes {
        self.indexes(r).await
    }
    async fn index_statuses(&self, _: EmptyReq) -> PayloadRes {
        let mut s = self.runtime.index_statuses();
        self.retain_selectable(&mut s, |i| i.collection.as_deref());
        ok_json(cj::catalog_index_statuses_json(&s))
    }
    async fn index_attention(&self, _: EmptyReq) -> PayloadRes {
        let mut s = self.runtime.index_attention();
        self.retain_selectable(&mut s, |i| i.collection.as_deref());
        ok_json(cj::catalog_index_attention_json(&s))
    }
    async fn set_index_enabled(&self, r: Request<IndexToggleRequest>) -> PayloadRes {
        let r = r.into_inner();
        self.named_idx(&r.name, |a, n| a.set_index_enabled(n, r.enabled))
    }
    async fn mark_index_building(&self, r: IdxReq) -> PayloadRes {
        self.idx_op(r, Admin::mark_index_building)
    }
    async fn mark_index_ready(&self, r: IdxReq) -> PayloadRes {
        self.idx_op(r, Admin::mark_index_ready)
    }
    async fn fail_index(&self, r: IdxReq) -> PayloadRes {
        self.idx_op(r, Admin::fail_index)
    }
    async fn mark_index_stale(&self, r: IdxReq) -> PayloadRes {
        self.idx_op(r, Admin::mark_index_stale)
    }
    async fn warmup_index(&self, r: IdxReq) -> PayloadRes {
        self.idx_op(r, Admin::warmup_index)
    }
    async fn rebuild_indexes(&self, r: CollReq) -> PayloadRes {
        let req = r.into_inner();
        let coll = none_if_empty(&req.collection);
        self.runtime
            .authorize_index_maintenance(coll)
            .map_err(collection_access_status)?;
        let mut indexes = self
            .admin_use_cases()
            .rebuild_indexes(coll)
            .map_err(to_status)?;
        self.runtime.leave_out_index_counts(&mut indexes);
        ok_json(aj::indexes_json(&indexes))
    }
    async fn graph_projections(&self, _: EmptyReq) -> PayloadRes {
        ok_json(aj::graph_projections_json(
            &self.runtime.catalog_for_caller().declared_graph_projections,
        ))
    }
    async fn declared_graph_projections(&self, r: EmptyReq) -> PayloadRes {
        self.graph_projections(r).await
    }
    async fn operational_graph_projections(&self, _: EmptyReq) -> PayloadRes {
        ok_json(aj::graph_projections_json(
            &self
                .runtime
                .catalog_for_caller()
                .operational_graph_projections,
        ))
    }
    async fn graph_projection_statuses(&self, _: EmptyReq) -> PayloadRes {
        ok_json(cj::catalog_graph_projection_statuses_json(
            &self.runtime.catalog_for_caller().graph_projection_statuses,
        ))
    }
    async fn graph_projection_attention(&self, _: EmptyReq) -> PayloadRes {
        ok_json(cj::catalog_graph_projection_attention_json(
            &self.runtime.graph_projection_attention(),
        ))
    }
    async fn save_graph_projection(&self, r: Request<GraphProjectionUpsertRequest>) -> PayloadRes {
        let req = r.into_inner();
        let input = ap::finalize_graph_projection_upsert_input(
            req.name,
            ap::graph_projection_from_parts(req.node_labels, req.node_types, req.edge_labels),
            Some(req.source),
            "graph projection requires at least one of node_labels, node_types or edge_labels",
        )
        .map_err(to_status)?;
        let saved = self
            .admin_use_cases()
            .save_graph_projection(input.name, input.projection, input.source)
            .map_err(to_status)?;
        ok_json(aj::graph_projection_json(&saved))
    }
    async fn materialize_graph_projection(&self, r: IdxReq) -> PayloadRes {
        self.proj_op(r, materialize_projection)
    }
    async fn mark_graph_projection_materializing(&self, r: IdxReq) -> PayloadRes {
        self.proj_op(r, Admin::mark_graph_projection_materializing)
    }
    async fn fail_graph_projection(&self, r: IdxReq) -> PayloadRes {
        self.proj_op(r, Admin::fail_graph_projection)
    }
    async fn mark_graph_projection_stale(&self, r: IdxReq) -> PayloadRes {
        self.proj_op(r, Admin::mark_graph_projection_stale)
    }
    async fn save_analytics_job(&self, r: JsonReq) -> PayloadRes {
        self.job_op(r, Admin::save_analytics_job)
    }
    async fn queue_analytics_job(&self, r: JsonReq) -> PayloadRes {
        self.job_op(r, Admin::queue_analytics_job)
    }
    async fn start_analytics_job(&self, r: JsonReq) -> PayloadRes {
        self.job_op(r, Admin::start_analytics_job)
    }
    async fn complete_analytics_job(&self, r: JsonReq) -> PayloadRes {
        self.job_op(r, Admin::complete_analytics_job)
    }
    async fn fail_analytics_job(&self, r: JsonReq) -> PayloadRes {
        self.job_op(r, Admin::fail_analytics_job)
    }
    async fn mark_analytics_job_stale(&self, r: JsonReq) -> PayloadRes {
        self.job_op(r, Admin::mark_analytics_job_stale)
    }
    async fn analytics_jobs(&self, _: EmptyReq) -> PayloadRes {
        ok_json(aj::analytics_jobs_json(
            &self.runtime.catalog_for_caller().declared_analytics_jobs,
        ))
    }
    async fn declared_analytics_jobs(&self, r: EmptyReq) -> PayloadRes {
        self.analytics_jobs(r).await
    }
    async fn operational_analytics_jobs(&self, _: EmptyReq) -> PayloadRes {
        ok_json(aj::analytics_jobs_json(
            &self.runtime.catalog_for_caller().operational_analytics_jobs,
        ))
    }
    async fn analytics_job_statuses(&self, _: EmptyReq) -> PayloadRes {
        ok_json(cj::catalog_analytics_job_statuses_json(
            &self.runtime.catalog_for_caller().analytics_job_statuses,
        ))
    }
    async fn analytics_job_attention(&self, _: EmptyReq) -> PayloadRes {
        ok_json(cj::catalog_analytics_job_attention_json(
            &self.runtime.analytics_job_attention(),
        ))
    }
    async fn scan(&self, r: Request<ScanRequest>) -> RpcRes<ScanReply> {
        let (req, rt) = (r.into_inner(), self.runtime.clone());
        let page = grpc_spawn_blocking(&self.runtime, move || {
            rt.scan(ScanCollectionInput {
                collection: req.collection,
                offset: req.offset as usize,
                limit: req.limit.max(1) as usize,
            })
        })
        .await?
        .map_err(to_status)?;
        Ok(Response::new(scan_reply(page)))
    }
    async fn query(&self, r: Request<QueryRequest>) -> RpcRes<QueryReply> {
        let commit_policy = grpc_commit_policy_from_metadata(r.metadata())?;
        let identity = grpc_request_identity(&r);
        let req = r.into_inner();
        let (entity_types, capabilities) = grpc_parse_query_filters(&req)?;
        let (rt, prep) = (self.runtime.clone(), Arc::clone(&self.prepared_registry));
        let res = grpc_spawn_blocking(&self.runtime, move || {
            let res = execute_grpc_query_request(
                &rt,
                &prep,
                identity,
                req.query,
                req.params,
                commit_policy,
            )?;
            refuse_open_transaction(&rt)?;
            Ok::<_, Status>(res)
        })
        .await??;
        Ok(Response::new(owned_query_reply(
            res,
            &entity_types,
            &capabilities,
        )))
    }
    async fn query_causal(&self, r: Request<CausalQueryRequest>) -> RpcRes<CausalQueryReply> {
        let identity = grpc_request_identity(&r);
        let CausalQueryRequest {
            query,
            bookmark,
            wait_timeout_ms,
        } = r.into_inner();
        let query = query.ok_or_else(|| Status::invalid_argument("query field is required"))?;
        let bookmark = crate::replication::CausalBookmark::decode(&bookmark)
            .map_err(|e| Status::invalid_argument(e.to_string()))?;
        let (entity_types, capabilities) = grpc_parse_query_filters(&query)?;
        let timeout = std::time::Duration::from_millis(wait_timeout_ms.min(30_000));
        let (rt, prep) = (self.runtime.clone(), Arc::clone(&self.prepared_registry));
        let (res, bookmark_wait_us, execution_us) = grpc_spawn_blocking(&self.runtime, move || {
            let read = crate::runtime::causal_select_text(&query.query)
                .map_err(grpc_query_request_error)?
                .ok_or_else(|| Status::invalid_argument("causal queries require SELECT"))?;
            rt.require_fresh_causal_snapshot(read)
                .map_err(|e| Status::failed_precondition(e.to_string()))?;
            let started = std::time::Instant::now();
            rt.wait_for_causal_replay(&bookmark, timeout)
                .map_err(to_status)?
                .map_err(|e| {
                    if e.is_timeout() {
                        Status::deadline_exceeded(e.to_string())
                    } else {
                        Status::failed_precondition(e.to_string())
                    }
                })?;
            let bookmark_wait_us = started.elapsed().as_micros() as u64;
            let started = std::time::Instant::now();
            let res =
                execute_grpc_query_request(&rt, &prep, identity, query.query, query.params, None)?;
            Ok::<_, Status>((res, bookmark_wait_us, started.elapsed().as_micros() as u64))
        })
        .await??;
        Ok(Response::new(CausalQueryReply {
            query: Some(owned_query_reply(res, &entity_types, &capabilities)),
            bookmark_wait_us,
            execution_us,
        }))
    }
    async fn batch_query(&self, r: Request<BatchQueryRequest>) -> RpcRes<BatchQueryReply> {
        let commit_policy = grpc_commit_policy_from_metadata(r.metadata())?;
        let identity = grpc_request_identity(&r);
        let queries = r.into_inner().queries;
        let (rt, prep) = (self.runtime.clone(), Arc::clone(&self.prepared_registry));
        let results = grpc_spawn_blocking(&self.runtime, move || {
            let mut results = Vec::with_capacity(queries.len());
            for sql in queries {
                let res = execute_grpc_query_request(
                    &rt,
                    &prep,
                    identity.clone(),
                    sql,
                    Vec::new(),
                    commit_policy,
                )?;
                results.push(owned_query_reply(res, &None, &None));
            }
            refuse_open_transaction(&rt)?;
            Ok::<_, Status>(results)
        })
        .await??;
        Ok(Response::new(BatchQueryReply { results }))
    }
    async fn prepare_query(&self, r: Request<PrepareQueryRequest>) -> RpcRes<PrepareQueryReply> {
        let owner = grpc_request_identity(&r).map(|(user, _)| user);
        let (sql, rt, reg) = (
            r.into_inner().query,
            self.runtime.clone(),
            Arc::clone(&self.prepared_registry),
        );
        let prepared =
            grpc_spawn_blocking(&self.runtime, move || reg.prepare_for(&rt, &sql, owner))
                .await?
                .map_err(grpc_query_request_error)?;
        Ok(Response::new(PrepareQueryReply {
            prepared_id: prepared.id.into_raw(),
            parameter_count: prepared.parameter_count as u32,
        }))
    }
    async fn execute_prepared(&self, r: Request<ExecutePreparedRequest>) -> RpcRes<QueryReply> {
        let commit_policy = grpc_commit_policy_from_metadata(r.metadata())?;
        let identity = grpc_request_identity(&r);
        let inner = r.into_inner();
        let params = inner
            .bind_json
            .iter()
            .map(|v| grpc_json_bind_to_param_value(v))
            .collect::<Result<Vec<_>, _>>()?;
        let id = PreparedId::from_raw(inner.prepared_id);
        self.prepared_registry
            .check_owner(id, identity.as_ref().map(|(user, _)| user))
            .map_err(grpc_query_request_error)?;
        let mut query_req = RuntimeQueryRequest::prepared(id, params);
        if let Some(cp) = commit_policy {
            query_req = query_req.with_commit_policy(cp);
        }
        let (rt, prep) = (self.runtime.clone(), Arc::clone(&self.prepared_registry));
        let res = grpc_spawn_blocking(&self.runtime, move || {
            let auth_enabled = rt.auth_store().is_some_and(|s| s.is_enabled());
            let _identity = GrpcIdentityGuard::install(identity, auth_enabled);
            let res = QueryRequestExecutor::new(&rt, &prep)
                .execute(query_req)
                .map_err(grpc_query_request_error)?;
            refuse_open_transaction(&rt)?;
            Ok::<_, Status>(res)
        })
        .await??;
        Ok(Response::new(owned_query_reply(res, &None, &None)))
    }
    async fn explain_query(&self, r: Request<QueryRequest>) -> PayloadRes {
        let res = self
            .runtime
            .explain_query(&r.into_inner().query)
            .map_err(to_status)?;
        let universal = crate::presentation::query_plan_json::logical_plan_uses_universal_mode(
            &res.logical_plan.root,
        );
        ok_json(crate::presentation::query_plan_json::query_explain_json(
            &res,
            &format!("{:?}", res.mode).to_lowercase(),
            None,
            false,
            universal,
        ))
    }
    async fn search(&self, r: JsonReq) -> PayloadRes {
        let p = parse_json_payload(&r.into_inner().payload_json)?;
        let (res, sel) = match qp::parse_unified_search_input(&p).map_err(to_status)? {
            UnifiedSearchInput::Hybrid(i) => {
                let sel = qv::search_selection_json(&i.entity_types, &i.capabilities);
                (self.runtime.search_hybrid_input(i).map_err(to_status)?, sel)
            }
            UnifiedSearchInput::Multimodal(i) => {
                let sel = qv::search_selection_json(&i.entity_types, &i.capabilities);
                (
                    self.runtime.search_multimodal_input(i).map_err(to_status)?,
                    sel,
                )
            }
            UnifiedSearchInput::Index(i) => {
                let sel = qv::search_selection_json(&i.entity_types, &i.capabilities);
                (self.runtime.search_index_input(i).map_err(to_status)?, sel)
            }
        };
        dsl_search_reply(&res, sel)
    }
    async fn text_search(&self, r: JsonReq) -> PayloadRes {
        let p = parse_json_payload(&r.into_inner().payload_json)?;
        let i = qp::parse_text_search_input(&p).map_err(to_status)?;
        let sel = qv::search_selection_json(&i.entity_types, &i.capabilities);
        dsl_search_reply(&self.runtime.search_text_input(i).map_err(to_status)?, sel)
    }
    async fn multimodal_search(&self, r: JsonReq) -> PayloadRes {
        let p = parse_json_payload(&r.into_inner().payload_json)?;
        let i = qp::parse_multimodal_search_input(&p).map_err(to_status)?;
        let sel = qv::search_selection_json(&i.entity_types, &i.capabilities);
        dsl_search_reply(
            &self.runtime.search_multimodal_input(i).map_err(to_status)?,
            sel,
        )
    }
    async fn hybrid_search(&self, r: JsonReq) -> PayloadRes {
        self.search(r).await
    }
    async fn similar(&self, r: CreateReq) -> PayloadRes {
        let req = r.into_inner();
        let p = parse_json_payload(&req.payload_json)?;
        let i = qp::parse_similar_search_input(req.collection, &p).map_err(to_status)?;
        let (coll, k, min_score) = (i.collection.clone(), i.k, i.min_score);
        let res = self.runtime.search_similar_input(i).map_err(to_status)?;
        ok_json(qj::similar_results_json(
            &coll,
            k,
            min_score,
            &res,
            entity_json,
        ))
    }
    async fn ivf_search(&self, r: CreateReq) -> PayloadRes {
        let req = r.into_inner();
        let p = parse_json_payload(&req.payload_json)?;
        let i = qp::parse_ivf_search_input(req.collection, &p).map_err(to_status)?;
        ok_json(qj::runtime_ivf_json(
            &self.runtime.search_ivf_input(i).map_err(to_status)?,
            entity_json,
        ))
    }
    async fn graph_neighborhood(&self, r: JsonReq) -> PayloadRes {
        let (p, g, _) = self.graph_ctx(r, false)?;
        let i = gp::parse_graph_neighborhood_input(&p, g).map_err(to_status)?;
        let res = self
            .graph_use_cases()
            .neighborhood(i)
            .map_err(collection_access_status)?;
        ok_json(gj::graph_neighborhood_json(&res))
    }
    async fn graph_traverse(&self, r: JsonReq) -> PayloadRes {
        let (p, g, _) = self.graph_ctx(r, false)?;
        let i = gp::parse_graph_traversal_input(&p, g).map_err(to_status)?;
        let res = self
            .graph_use_cases()
            .traverse(i)
            .map_err(collection_access_status)?;
        ok_json(gj::graph_traversal_json(&res))
    }
    async fn graph_shortest_path(&self, r: JsonReq) -> PayloadRes {
        let (p, g, _) = self.graph_ctx(r, false)?;
        let (i, bidi) = gp::parse_graph_shortest_path_input(&p, g).map_err(to_status)?;
        let res = self
            .graph_use_cases()
            .shortest_path_for_transport(i, bidi)
            .map_err(collection_access_status)?;
        ok_json(gj::graph_path_result_json(&res, bidi))
    }
    async fn graph_components(&self, r: JsonReq) -> PayloadRes {
        self.graph_simple(
            r,
            "graph.components",
            gp::parse_graph_components_input,
            gp::graph_components_metadata,
            Graph::components,
            gj::graph_components_json,
        )
    }
    async fn graph_centrality(&self, r: JsonReq) -> PayloadRes {
        let (p, g, name) = self.graph_ctx(r, true)?;
        let i = gp::parse_graph_centrality_input(&p, g);
        let (k, m) = (
            gp::graph_centrality_kind(i.algorithm),
            gp::graph_centrality_metadata(&i),
        );
        self.run_graph_analytics(
            &k,
            name,
            m,
            || self.graph_use_cases().centrality(i),
            gj::graph_centrality_json,
        )
    }
    async fn graph_community(&self, r: JsonReq) -> PayloadRes {
        let (p, g, name) = self.graph_ctx(r, true)?;
        let i = gp::parse_graph_communities_input(&p, g);
        let (k, m) = (
            gp::graph_communities_kind(i.algorithm),
            gp::graph_communities_metadata(&i),
        );
        self.run_graph_analytics(
            &k,
            name,
            m,
            || self.graph_use_cases().communities(i),
            gj::graph_community_json,
        )
    }
    async fn graph_clustering(&self, r: JsonReq) -> PayloadRes {
        self.graph_simple(
            r,
            "graph.clustering",
            gp::parse_graph_clustering_input,
            gp::graph_clustering_metadata,
            Graph::clustering,
            gj::graph_clustering_json,
        )
    }
    async fn graph_personalized_pagerank(&self, r: JsonReq) -> PayloadRes {
        let (p, g, name) = self.graph_ctx(r, false)?;
        let i = gp::parse_graph_personalized_pagerank_input(&p, g).map_err(to_status)?;
        let m = gp::graph_personalized_pagerank_metadata(&i);
        self.run_graph_analytics(
            "graph.pagerank.personalized",
            name,
            m,
            || self.graph_use_cases().personalized_pagerank(i),
            gj::graph_centrality_json,
        )
    }
    async fn graph_hits(&self, r: JsonReq) -> PayloadRes {
        self.graph_simple(
            r,
            "graph.hits",
            gp::parse_graph_hits_input,
            gp::graph_hits_metadata,
            Graph::hits,
            gj::graph_hits_json,
        )
    }
    async fn graph_cycles(&self, r: JsonReq) -> PayloadRes {
        self.graph_simple(
            r,
            "graph.cycles",
            gp::parse_graph_cycles_input,
            gp::graph_cycles_metadata,
            Graph::cycles,
            gj::graph_cycles_json,
        )
    }
    async fn graph_topological_sort(&self, r: JsonReq) -> PayloadRes {
        let (_, g, name) = self.graph_ctx(r, true)?;
        let i = gp::parse_graph_topological_sort_input(g);
        self.run_graph_analytics(
            "graph.topological_sort",
            name,
            BTreeMap::new(),
            || self.graph_use_cases().topological_sort(i),
            gj::graph_topological_sort_json,
        )
    }
    async fn create_row(&self, r: CreateReq) -> EntityRes {
        self.rep_write(r, create_row_reply).await
    }
    async fn create_row_typed(&self, r: Request<TypedCreateRowRequest>) -> EntityRes {
        self.rep_write(r, create_row_typed_reply).await
    }
    async fn create_node(&self, r: CreateReq) -> EntityRes {
        self.rep_write(r, create_node_reply).await
    }
    async fn create_edge(&self, r: CreateReq) -> EntityRes {
        self.rep_write(r, create_edge_reply).await
    }
    async fn create_vector(&self, r: CreateReq) -> EntityRes {
        self.rep_write(r, create_vector_reply).await
    }
    async fn create_document(&self, r: CreateReq) -> EntityRes {
        self.rep_write(r, create_document_reply).await
    }
    async fn create_kv(&self, r: CreateReq) -> EntityRes {
        self.rep_write(r, create_kv_reply).await
    }
    async fn bulk_create_rows(&self, r: BulkReq) -> BulkRes {
        self.rep_write(r, bulk_create_rows_fast).await
    }
    async fn bulk_insert_binary(
        &self,
        r: Request<proto::BinaryBulkInsertRequest>,
    ) -> RpcRes<proto::BulkInsertReply> {
        self.rep_write(r, bulk_insert_binary).await
    }
    async fn batch_insert(
        &self,
        r: Request<tonic::Streaming<BatchInsertChunk>>,
    ) -> RpcRes<BatchInsertReply> {
        let key = r
            .metadata()
            .get("idempotency-key")
            .and_then(|v| v.to_str().ok())
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        let mut stream = r.into_inner();
        let (mut collection, mut rows): (Option<String>, Vec<JsonValue>) = (None, Vec::new());
        while let Some(chunk) = stream.message().await? {
            if let Some(ref pinned) = collection {
                if !chunk.collection.is_empty() && chunk.collection != *pinned {
                    return Err(Status::invalid_argument(
                        "BatchInsert stream cannot switch 'collection' between chunks",
                    ));
                }
            } else {
                if chunk.collection.is_empty() {
                    return Err(Status::invalid_argument(
                        "first BatchInsertChunk must set 'collection'",
                    ));
                }
                collection = Some(chunk.collection);
            }
            if !chunk.row_json.is_empty() {
                rows.push(json_from_str(&chunk.row_json).map_err(|e| {
                    Status::invalid_argument(format!("row_json is not valid JSON: {e}"))
                })?);
            }
        }
        let coll = collection.ok_or_else(|| {
            Status::invalid_argument("BatchInsert stream must contain at least one chunk")
        })?;
        let rt = self.runtime.clone();
        let outcome = self
            .replicated_write(move || Ok(batch_insert::execute(&rt, &coll, &rows, key.as_deref())))
            .await?;
        grpc_batch_outcome_to_reply(outcome)
    }
    async fn bulk_create_nodes(&self, r: BulkReq) -> BulkRes {
        self.rep_write(r, |rt, req| {
            bulk_create_graph_reply(rt, req, GraphKind::Node)
        })
        .await
    }
    async fn bulk_create_edges(&self, r: BulkReq) -> BulkRes {
        self.rep_write(r, |rt, req| {
            bulk_create_graph_reply(rt, req, GraphKind::Edge)
        })
        .await
    }
    async fn bulk_create_vectors(&self, r: BulkReq) -> BulkRes {
        self.rep_bulk_create(r, create_vector_reply).await
    }
    async fn bulk_create_documents(&self, r: BulkReq) -> BulkRes {
        self.rep_bulk_create(r, create_document_reply).await
    }
    async fn ask(&self, r: Request<AskRequest>) -> RpcRes<AskReply> {
        let ask_query = ask_query_from_request(r.into_inner(), false)?;
        let rt = self.runtime.clone();
        let res = grpc_spawn_blocking(&self.runtime, move || {
            rt.execute_ask("ASK via gRPC", &ask_query)
                .map_err(to_status)
        })
        .await??;
        Ok(Response::new(ask_reply_from_runtime_result(&res)?))
    }
    async fn ask_stream(&self, r: Request<AskRequest>) -> RpcRes<Self::AskStreamStream> {
        let ask_query = ask_query_from_request(r.into_inner(), true)?;
        let rt = self.runtime.clone();
        let events = grpc_spawn_blocking(&self.runtime, move || {
            let res = rt
                .execute_ask("ASK STREAM via gRPC", &ask_query)
                .map_err(to_status)?;
            ask_stream_events_from_runtime_result(&res)
        })
        .await??;
        Ok(Response::new(
            Box::pin(tokio_stream::iter(events.into_iter().map(Ok))) as Self::AskStreamStream,
        ))
    }
    async fn context_search(&self, r: JsonReq) -> PayloadRes {
        let p = parse_json_payload(&r.into_inner().payload_json)?;
        let i = qp::parse_context_search_input(&p).map_err(to_status)?;
        ok_json(qj::context_search_result_json(
            &self.runtime.search_context_input(i).map_err(to_status)?,
        ))
    }
    async fn embeddings(&self, r: JsonReq) -> PayloadRes {
        self.ai_json_rpc(r, crate::ai::grpc_embeddings)
    }
    async fn ai_prompt(&self, r: JsonReq) -> PayloadRes {
        self.ai_json_rpc(r, crate::ai::grpc_prompt)
    }
    async fn ai_credentials(&self, r: JsonReq) -> PayloadRes {
        self.ai_json_rpc(r, crate::ai::grpc_credentials)
    }
    async fn patch_entity(&self, r: Request<UpdateEntityRequest>) -> EntityRes {
        self.rep_write(r, patch_entity_reply).await
    }
    async fn create_snapshot(&self, _: EmptyReq) -> PayloadRes {
        ok_debug_payload(self.native_use_cases().create_snapshot())
    }
    async fn create_export(&self, r: Request<ExportRequest>) -> PayloadRes {
        let name = r.into_inner().name;
        if name.trim().is_empty() {
            return Err(Status::invalid_argument("export name cannot be empty"));
        }
        ok_debug_payload(self.native_use_cases().create_export(name))
    }
    async fn apply_retention(&self, _: EmptyReq) -> OpRes {
        self.native_use_cases()
            .apply_retention_policy()
            .map_err(to_status)?;
        ok_op(true, "retention policy applied")
    }
    async fn delete_entity(&self, r: Request<DeleteEntityRequest>) -> OpRes {
        let req = r.into_inner();
        let (rt, id) = (self.clone(), req.id);
        self.replicated_write(move || {
            let out = rt
                .entity_use_cases()
                .delete(DeleteEntityInput {
                    collection: req.collection,
                    id: EntityId::new(id),
                })
                .map_err(entity_error_to_status)?;
            if !out.deleted {
                return Err(Status::not_found(format!("entity not found: {id}")));
            }
            Ok(())
        })
        .await?;
        ok_op(true, format!("entity {id} deleted"))
    }
    async fn checkpoint(&self, _: EmptyReq) -> OpRes {
        self.native_use_cases().checkpoint().map_err(to_status)?;
        ok_op(true, "checkpoint completed")
    }
    async fn exchange_replica_volumes(
        &self,
        r: Request<proto::ReplicaVolume>,
    ) -> RpcRes<proto::ReplicaVolumes> {
        if self.auth_store.is_enabled()
            && authorized_principal(&r)?.to_string() != r.get_ref().node_id
        {
            return Err(Status::permission_denied("replica identity mismatch"));
        }
        let (rt, report) = (self.runtime.clone(), r.into_inner());
        tokio::task::spawn_blocking(move || {
            crate::grpc::volume_topology::exchange_volumes(&rt, report)
        })
        .await
        .map_err(|_| Status::internal("volume observation unavailable"))?
        .map(Response::new)
    }
    async fn topology(&self, r: Request<TopologyRequest>) -> RpcRes<TopologyReply> {
        let auth = self.resolve_auth(r.metadata());
        if let Some(protocol) = r
            .metadata()
            .get(reddb_wire::routing::TOPOLOGY_TRANSPORT_METADATA_KEY)
        {
            let protocol = protocol
                .to_str()
                .map_err(|_| Status::invalid_argument("invalid topology transport"))?;
            if !reddb_wire::routing::ROUTING_PROTOCOLS.contains(&protocol) {
                return Err(Status::invalid_argument("unsupported topology transport"));
            }
            return Ok(Response::new(TopologyReply {
                topology_bytes: reddb_wire::encode_topology(
                    &self.runtime.client_topology(protocol, &auth),
                ),
            }));
        }
        let primary_endpoint = reddb_wire::topology::Endpoint {
            addr: self.runtime.config_string("grpc.advertise_addr", ""),
            region: self.runtime.db().options().replication.region.clone(),
        };
        let (replicas, current_lsn, epoch) = match self.runtime.primary_replication().as_ref() {
            Some(r) => (
                r.replica_snapshots(),
                r.wal_buffer.current_lsn(),
                r.topology_epoch(),
            ),
            None => (Vec::new(), 0, 0),
        };
        let topology = TopologyAdvertiser::advertise(
            &replicas,
            &auth,
            epoch,
            primary_endpoint,
            current_lsn,
            &crate::replication::LagConfig::from_now(),
        );
        Ok(Response::new(TopologyReply {
            topology_bytes: reddb_wire::encode_topology(&topology),
        }))
    }
    async fn replication_status(&self, _: EmptyReq) -> PayloadRes {
        let mut map =
            crate::json_map!({ "current_term": self.runtime.current_replication_term() as f64 });
        match self.runtime.replication_role() {
            ReplicationRole::Standalone => {
                map.insert("role".into(), JsonValue::String("standalone".into()));
            }
            ReplicationRole::Primary => {
                map.extend(crate::json_map!({
                    "role": "primary",
                    "is_leader": true,
                    "leader": self.runtime.node_id(),
                    "full_resync_count": self.runtime.replication_full_resync_count() as f64,
                    "partial_resync_count": self.runtime.replication_partial_resync_count() as f64,
                }));
                if let Some(repl) = self.runtime.primary_replication() {
                    let head_lsn = repl.current_logical_lsn();
                    let now_ms = crate::utils::now_unix_millis() as u128;
                    let replicas: Vec<JsonValue> = repl
                        .replica_snapshots()
                        .into_iter()
                        .map(|r| {
                            crate::json!({
                                "id": r.id,
                                "last_acked_lsn": r.last_acked_lsn as f64,
                                "last_sent_lsn": r.last_sent_lsn as f64,
                                "lag_lsn": head_lsn.saturating_sub(r.last_acked_lsn) as f64,
                                "lag_seconds": (now_ms.saturating_sub(r.last_seen_at_unix_ms) as f64) / 1000.0,
                                "rebootstrapping": r.rebootstrapping,
                            })
                        })
                        .collect();
                    let slots: Vec<JsonValue> = repl
                        .slot_snapshots()
                        .into_iter()
                        .map(|s| {
                            let mut sm = crate::json_map!({
                                "id": s.replica_id,
                                "restart_lsn": s.restart_lsn as f64,
                                "confirmed_lsn": s.confirmed_lsn() as f64,
                                "invalidated": s.invalidation_reason.is_some(),
                            });
                            insert_opt_str(
                                &mut sm,
                                "invalidation_reason",
                                s.invalidation_reason.map(|r| r.as_str().to_string()),
                            );
                            JsonValue::Object(sm)
                        })
                        .collect();
                    map.extend(crate::json_map!({
                        "current_lsn": primary_current_lsn(&repl) as f64,
                        "commit_watermark": self.runtime.commit_watermark() as f64,
                        "replica_count": repl.replica_count() as f64,
                        "replicas": JsonValue::Array(replicas),
                        "slots": JsonValue::Array(slots),
                    }));
                    if let Some(p) = repl.replication_progress() {
                        insert_opt_num(&mut map, "replication_lag_lsn", Some(p.lag_lsn));
                        insert_opt_num(&mut map, "safe_replay_lsn", Some(p.safe_replay_lsn));
                    }
                    insert_opt_num(&mut map, "retention_floor_lsn", repl.retention_floor_lsn());
                    insert_opt_num(
                        &mut map,
                        "oldest_available_lsn",
                        oldest_available_lsn(&repl),
                    );
                }
            }
            ReplicationRole::Replica { primary_addr } => {
                map.extend(crate::json_map!({
                    "role": "replica",
                    "is_leader": false,
                    "leader": primary_addr.clone(),
                    "primary_addr": primary_addr,
                    "last_applied_lsn": self.runtime.config_u64("replication.last_applied_lsn", 0) as f64,
                    "state": self.runtime.config_string("replication.state", "idle"),
                    "last_seen_primary_lsn": self.runtime.config_u64("replication.last_seen_primary_lsn", 0) as f64,
                    "last_seen_oldest_lsn": self.runtime.config_u64("replication.last_seen_oldest_lsn", 0) as f64,
                }));
                let last_error = self.runtime.config_string("replication.last_error", "");
                if !last_error.is_empty() {
                    map.insert("last_error".into(), JsonValue::String(last_error));
                }
            }
        }
        ok_json(JsonValue::Object(map))
    }
    async fn stream_wal_records(
        &self,
        r: Request<GrpcWalStreamRequest>,
    ) -> RpcRes<Self::StreamWalRecordsStream> {
        let account = self.caller_account(&r);
        let (rx, _, _) = start_wal_stream_sender(self, r.into_inner()).await?;
        Ok(Response::new(catalog_dispatch::account_stream(account, rx)))
    }
    async fn stream_wal_bidi(
        &self,
        r: Request<tonic::Streaming<proto::WalStreamBidiRequest>>,
    ) -> RpcRes<Self::StreamWalBidiStream> {
        let account = self.caller_account(&r);
        let mut acking_account = account.clone();
        let (auth_replica_id, inline_ack_allowed) = if self.auth_store.is_enabled() {
            let principal = authorized_principal(&r)?;
            (
                Some(principal.to_string()),
                catalog_dispatch::principal_can_ack_replication(&self.auth_store, principal),
            )
        } else {
            (None, true)
        };
        let mut inbound = r.into_inner();
        let mut open_req = inbound
            .message()
            .await?
            .ok_or_else(|| {
                Status::invalid_argument("StreamWalBidi requires an initial open frame")
            })?
            .open
            .ok_or_else(|| {
                Status::invalid_argument("StreamWalBidi first frame must include open")
            })?;
        if let Some(auth_id) = &auth_replica_id {
            if open_req
                .replica_id
                .as_deref()
                .filter(|id| !id.is_empty())
                .is_some_and(|id| id != auth_id)
            {
                return Err(Status::permission_denied(
                    "replica_id does not match authenticated identity",
                ));
            }
            open_req.replica_id = Some(auth_id.clone());
        }
        let (rx, primary, resolved_replica_id) = start_wal_stream_sender(self, open_req).await?;
        let effective_replica_id = auth_replica_id.or(resolved_replica_id);
        let rt = self.runtime.clone();
        tokio::spawn(async move {
            let Some(replica_id) = effective_replica_id else {
                return;
            };
            while let Ok(Some(frame)) = inbound.message().await {
                if primary.is_demoted() || acking_account.as_mut().is_some_and(|a| a.ended()) {
                    break;
                }
                if let Some(ack) = frame.ack.filter(|_| inline_ack_allowed) {
                    rt.ack_primary_replica_lsn_from_rpc(
                        &primary,
                        &replica_id,
                        ack.applied_lsn,
                        ack.durable_lsn,
                        ack.apply_errors_total,
                        ack.divergence_total,
                    );
                }
            }
        });
        Ok(Response::new(catalog_dispatch::account_stream(account, rx)))
    }
    async fn pull_wal_records(&self, r: JsonReq) -> PayloadRes {
        let payload = r.into_inner().payload_json;
        let (open, routing_endpoints) =
            WalStreamOpen::decode_json_with_endpoints(payload.as_bytes())
                .map_err(|err| Status::invalid_argument(err.to_string()))?;
        let prepared = prepare_wal_pull(self, open, routing_endpoints, false).await?;
        if prepared.needs_rebootstrap {
            let chunk = WalStreamChunk {
                records: Vec::new(),
                current_lsn: prepared.current_lsn,
                oldest_available_lsn: prepared.oldest_available_lsn,
                partial_resync: false,
                partial_resync_count: prepared.partial_resync_count,
                needs_rebootstrap: true,
                invalidation_reason: prepared.invalidation_reason,
                catchup: prepared.catchup,
            };
            return ok_payload_bytes(chunk.encode_json());
        }
        let records = read_wal_records_fast_or_blocking(
            &self.runtime,
            &prepared.primary,
            prepared.since_lsn,
            prepared.max_count,
            usize::MAX,
        )
        .await?;
        let mut entries = Vec::with_capacity(records.len());
        let mut max_sent_lsn = prepared.since_lsn;
        let budget = crate::transport::grpc_max_message_bytes().saturating_sub(64 * 1024);
        let mut response_bytes = 0usize;
        for (lsn, data) in &records {
            let bytes = data.len().saturating_mul(2).saturating_add(96);
            if bytes > budget.saturating_sub(response_bytes) {
                if entries.is_empty() {
                    return Err(Status::resource_exhausted(
                        "logical record exceeds replication response limit",
                    ));
                }
                break;
            }
            response_bytes += bytes;
            entries.push(WalStreamRecord {
                lsn: *lsn,
                data: data.as_ref().to_vec(),
            });
            max_sent_lsn = max_sent_lsn.max(*lsn);
        }
        if let Some(id) = &prepared.replica_id {
            prepared.primary.note_replica_pull(id, max_sent_lsn);
        }
        let chunk = WalStreamChunk {
            records: entries,
            current_lsn: prepared.current_lsn,
            oldest_available_lsn: prepared.oldest_available_lsn,
            partial_resync: prepared.partial_resync,
            partial_resync_count: prepared.primary.partial_resync_count(),
            needs_rebootstrap: false,
            invalidation_reason: None,
            catchup: None,
        };
        Ok(Response::new(PayloadReply {
            ok: true,
            payload: String::from_utf8(
                chunk.encode_json_with_endpoints(Some(&self.runtime.routing_endpoints())),
            )
            .expect("invariant: WAL chunk encoder emits UTF-8 JSON"),
        }))
    }
    async fn ack_replica_lsn(&self, r: JsonReq) -> PayloadRes {
        let auth_id = self
            .auth_store
            .is_enabled()
            .then(|| authorized_principal(&r).map(|p| p.to_string()))
            .transpose()?;
        let primary = self.require_primary()?;
        let mut ack = WalStreamAck::decode_json(r.into_inner().payload_json.as_bytes())
            .map_err(|e| Status::invalid_argument(e.to_string()))?;
        if let Some(id) = auth_id {
            if ack.replica_id != id {
                return Err(Status::permission_denied(
                    "replica_id does not match authenticated identity",
                ));
            }
            ack.replica_id = id;
        }
        let (rt, acked, id) = (
            self.runtime.clone(),
            Arc::clone(&primary),
            ack.replica_id.clone(),
        );
        let (applied, durable, errs, div) = (
            ack.applied_lsn,
            ack.durable_lsn,
            ack.apply_errors_total,
            ack.divergence_total,
        );
        grpc_spawn_blocking_admitted(&self.runtime, &primary.wal_read_admission, move || {
            rt.ack_primary_replica_lsn_from_rpc(&acked, &id, applied, durable, errs, div)
        })
        .await?;
        let reply = WalStreamAckReply::from_ack(&ack);
        ok_payload_bytes(reply.encode_json())
    }
    async fn replication_snapshot(&self, r: EmptyReq) -> PayloadRes {
        let meta = r.metadata();
        let replica_id = if self.auth_store.is_enabled() {
            authorized_principal(&r)?.to_string()
        } else {
            snapshot_metadata_string(meta, "x-reddb-replica-id")?
                .filter(|id| !id.trim().is_empty())
                .ok_or_else(|| {
                    Status::invalid_argument(
                        "x-reddb-replica-id is required when authentication is disabled",
                    )
                })?
        };
        let snapshot_max_bytes = snapshot_metadata_usize(meta, "x-reddb-snapshot-max-bytes")?;
        let snapshot_offset =
            snapshot_metadata_usize(meta, "x-reddb-snapshot-offset")?.unwrap_or(0);
        let requested_token = snapshot_metadata_string(meta, "x-reddb-snapshot-token")?;
        let resumed = requested_token.is_some();
        let image_only = snapshot_max_bytes.is_some()
            && snapshot_metadata_string(meta, "x-reddb-snapshot-image")?.is_some();
        let (db, repl, runtime) = (
            self.runtime.db(),
            self.require_primary()?,
            self.runtime.clone(),
        );
        let admission = repl.wal_read_admission.clone();
        let too_many_copies = || {
            Status::resource_exhausted(
                "other replicas are fetching their first copy, try again later",
            )
        };
        if image_only && !resumed && !repl.has_room_for_snapshot() {
            return Err(too_many_copies());
        }
        let copies = Arc::downgrade(&repl);
        let (payload, pinned) =
            grpc_spawn_blocking_admitted(&self.runtime, &admission, move || {
                use std::io::{Read, Seek, SeekFrom};
                let slot_restart_lsn = repl.register_replica(replica_id.clone());
                let basebackup_chunk_bytes = snapshot_max_bytes.unwrap_or(4 * 1024 * 1024).max(1);
                let resumed_lsn = requested_token
                    .as_deref()
                    .and_then(replication_snapshot_token_lsn);
                let file_plan = runtime.primary_replica_file_plan();
                let pinned_chunk = match (requested_token.as_deref(), snapshot_max_bytes) {
                    (Some(token), Some(max_bytes)) => repl
                        .read_pinned_snapshot_chunk(token, &replica_id, snapshot_offset, max_bytes)
                        .map_err(|err| {
                            if err.kind() == std::io::ErrorKind::InvalidInput {
                                Status::invalid_argument(err.to_string())
                            } else {
                                internal_status(&err)
                            }
                        })?,
                    _ => None,
                };
                if image_only && resumed && pinned_chunk.is_none() {
                    return Err(Status::failed_precondition(
                        "the primary no longer has this copy, so the replica has to start again",
                    ));
                }
                if let Some(piece) = pinned_chunk {
                    let manifest = match (resumed_lsn, &file_plan) {
                        (Some(lsn), Some(p)) if !image_only => {
                            Some(load_basebackup_manifest(p, lsn)?)
                        }
                        _ => None,
                    };
                    let mut chunk = reddb_wire::replication::BaseBackupChunk::new(
                        replica_id.clone(),
                        slot_restart_lsn,
                    );
                    chunk.snapshot_lsn = Some(piece.snapshot_lsn);
                    chunk.snapshot_checksum = piece.checksum.map(u64::from);
                    attach_basebackup_snapshot_fields(
                        &mut chunk,
                        manifest.as_ref(),
                        file_plan.as_ref(),
                        snapshot_offset,
                    )?;
                    if let Some(path) = db.path() {
                        let tok = requested_token
                            .expect("invariant: pinned chunk requires requested token");
                        record_manifest_rebootstrap(
                            &repl,
                            &replica_id,
                            &tok,
                            manifest.as_ref(),
                            resumed,
                        )?;
                        let next_off =
                            (snapshot_offset as u64).saturating_add(piece.bytes.len() as u64);
                        set_snapshot_chunk(
                            &mut chunk,
                            tok,
                            piece.total_bytes,
                            path,
                            snapshot_offset as u64,
                            next_off,
                            Some(piece.bytes),
                        );
                        if let (true, true, Some(tok)) = (
                            image_only,
                            chunk.snapshot_complete,
                            chunk.snapshot_token.as_deref(),
                        ) {
                            repl.unpin_replication_snapshot(tok);
                        }
                    }
                    return Ok::<(Vec<u8>, bool), Status>((chunk.encode_json(), false));
                }
                let store = db.store();
                let publication = store.vault_publication_lock.lock();
                let snapshot = runtime.capture_serverless_snapshot().map_err(to_status)?;
                let snapshot_lsn = primary_current_lsn(&repl);
                let manifest = if let Some(lsn) = resumed_lsn {
                    runtime
                        .primary_replica_file_plan()
                        .as_ref()
                        .map(|p| load_basebackup_manifest(p, lsn))
                        .transpose()?
                } else if image_only {
                    None
                } else {
                    runtime
                        .create_primary_replica_basebackup(basebackup_chunk_bytes)
                        .map_err(to_status)?
                };
                let mut chunk = BaseBackupChunk::new(replica_id.clone(), slot_restart_lsn);
                chunk.snapshot_lsn = Some(snapshot_lsn);
                attach_basebackup_snapshot_fields(
                    &mut chunk,
                    manifest.as_ref(),
                    runtime.primary_replica_file_plan().as_ref(),
                    snapshot_offset,
                )?;
                let mut pin_after_release: Option<(String, u64)> = None;
                if let Some(path) = db.path() {
                    let total = std::fs::metadata(snapshot.path())
                        .map_err(|e| internal_status(&e))?
                        .len();
                    let tok_lsn = manifest.as_ref().map_or(snapshot_lsn, |m| m.checkpoint_lsn);
                    let tok = requested_token.unwrap_or_else(|| {
                        format!(
                            "snapshot:{replica_id}:{tok_lsn}:{total}:{}",
                            crate::crypto::uuid::Uuid::new_v4()
                        )
                    });
                    record_manifest_rebootstrap(
                        &repl,
                        &replica_id,
                        &tok,
                        manifest.as_ref(),
                        resumed,
                    )?;
                    if let Some(max_b) = snapshot_max_bytes {
                        let off = snapshot_offset as u64;
                        if off > total {
                            return Err(Status::invalid_argument(
                                "x-reddb-snapshot-offset is beyond snapshot size",
                            ));
                        }
                        let next_off = off.saturating_add(max_b.max(1) as u64).min(total);
                        let len = usize::try_from(next_off - off).map_err(|_| {
                            Status::invalid_argument("snapshot chunk length overflow")
                        })?;
                        let mut buf = vec![0u8; len];
                        if len > 0 {
                            let mut f = std::fs::File::open(snapshot.path())
                                .map_err(|e| internal_status(&e))?;
                            f.seek(SeekFrom::Start(off))
                                .map_err(|e| internal_status(&e))?;
                            f.read_exact(&mut buf).map_err(|e| internal_status(&e))?;
                        }
                        set_snapshot_chunk(
                            &mut chunk,
                            tok.clone(),
                            total,
                            path,
                            off,
                            next_off,
                            Some(buf),
                        );
                        if !chunk.snapshot_complete
                            || manifest.as_ref().is_some_and(|m| m.chunks.len() > 1)
                        {
                            pin_after_release = Some((tok, total));
                        }
                    } else {
                        set_snapshot_chunk(&mut chunk, tok, total, path, 0, total, None);
                        chunk.snapshot_hex =
                            Some(std::fs::read(snapshot.path()).map_err(|e| internal_status(&e))?);
                    }
                    if image_only || snapshot_max_bytes.is_none() {
                        chunk.metadata_binary = read_snapshot_sidecar(
                            &PhysicalMetadataFile::metadata_binary_path_for(path),
                        )?;
                        chunk.metadata_json =
                            read_snapshot_sidecar(&PhysicalMetadataFile::metadata_path_for(path))?;
                    }
                }
                drop(publication);
                let checksum = image_only
                    .then(|| crate::replication::primary::file_checksum(snapshot.path()))
                    .transpose()
                    .map_err(|e| internal_status(&e))?;
                chunk.snapshot_checksum = checksum.map(u64::from);
                let mut pinned = false;
                if let Some((tok, total)) = pin_after_release {
                    pinned = repl.pin_replication_snapshot(
                        tok,
                        replica_id,
                        snapshot_lsn,
                        total,
                        checksum,
                        snapshot,
                    );
                    if image_only && !pinned {
                        return Err(too_many_copies());
                    }
                }
                Ok((chunk.encode_json(), pinned))
            })
            .await??;
        if pinned {
            tokio::spawn(async move {
                loop {
                    tokio::time::sleep(std::time::Duration::from_secs(60)).await;
                    if !copies
                        .upgrade()
                        .is_some_and(|repl| repl.drop_unused_snapshots())
                    {
                        return;
                    }
                }
            });
        }
        ok_payload_bytes(payload)
    }
    async fn submit_ask_side_effects(&self, r: JsonReq) -> PayloadRes {
        if !matches!(self.runtime.replication_role(), ReplicationRole::Primary) {
            return Err(Status::failed_precondition(
                "ASK side effects can only be submitted to a replication primary",
            ));
        }
        let payload = parse_json_payload(&r.into_inner().payload_json)?;
        ok_json(
            self.runtime
                .apply_primary_ask_side_effects_payload(&payload)
                .map_err(to_status)?,
        )
    }
    async fn auth_bootstrap(&self, r: JsonReq) -> PayloadRes {
        let peer = r.remote_addr().map(|addr| addr.ip());
        crate::server::handlers_auth::admit_network_bootstrap(peer, |name| {
            r.metadata()
                .get(name)
                .map(|v| v.to_str().unwrap_or_default())
        })
        .map_err(Status::permission_denied)?;
        let p = parse_json_payload(&r.into_inner().payload_json)?;
        let (username, password) = (req_str(&p, "username")?, req_str(&p, "password")?);
        let res = self
            .auth_store
            .bootstrap(&username, &password)
            .map_err(|e| Status::failed_precondition(e.to_string()))?;
        let mut map = crate::json_map!({
            "ok": true,
            "username": res.user.username,
            "role": res.user.role.as_str(),
            "api_key": res.api_key.key,
            "api_key_name": res.api_key.name,
        });
        if let Some(cert) = res.certificate {
            map.insert("certificate".into(), JsonValue::String(cert));
            map.insert(
                "message".into(),
                JsonValue::String(
                    "Save this certificate — it is the ONLY way to unseal the vault after restart."
                        .into(),
                ),
            );
        }
        self.auth_mutated_json(map)
    }
    async fn auth_login(&self, r: JsonReq) -> PayloadRes {
        self.require_auth_enabled()?;
        let source = r.remote_addr().map(|addr| addr.ip());
        let p = parse_json_payload(&r.into_inner().payload_json)?;
        let (username, password) = (req_str(&p, "username")?, req_str(&p, "password")?);
        let tenant = grpc_account_tenant(&p)?;
        let store = &self.auth_store;
        let session =
            match store.guarded_password_login(tenant.as_deref(), &username, source, || {
                store.authenticate_active(tenant.as_deref(), &username, &password)
            }) {
                Ok(s) => s,
                Err(crate::auth::AuthError::RateLimited(limited)) => {
                    let mut status = Status::resource_exhausted(
                        crate::auth::AuthError::RateLimited(limited).to_string(),
                    );
                    if let Ok(val) = limited.retry_after_secs.to_string().parse() {
                        status.metadata_mut().insert("retry-after", val);
                    }
                    return Err(status);
                }
                Err(err) => return Err(Status::unauthenticated(err.to_string())),
            };
        let mut map = crate::json_map!({
            "token": session.token,
            "username": session.username,
            "role": session.role.as_str(),
            "expires_at": session.expires_at as f64,
        });
        insert_opt_str(&mut map, "tenant_id", session.tenant_id);
        ok_json(JsonValue::Object(map))
    }
    async fn auth_create_user(&self, r: JsonReq) -> PayloadRes {
        let (caller, p) = self.auth_json_payload(r)?;
        let (user, pass, role, tenant) = (
            req_str(&p, "username")?,
            req_str(&p, "password")?,
            parse_role_or_read(&p)?,
            grpc_account_tenant(&p)?,
        );
        let user = create_user_for(
            &self.auth_store,
            &AccountCaller::Request(Some(caller)),
            tenant,
            &user,
            &pass,
            role,
        )
        .map_err(account_refusal_status)?;
        let mut map = crate::json_map!({
            "username": user.username,
            "role": user.role.as_str(),
            "enabled": user.enabled,
            "created_at": user.created_at as f64,
        });
        insert_opt_str(&mut map, "tenant_id", user.tenant_id);
        self.auth_mutated_json(map)
    }
    async fn auth_delete_user(&self, r: JsonReq) -> PayloadRes {
        let (caller, p) = self.auth_json_payload(r)?;
        let (username, tenant) = (req_str(&p, "username")?, grpc_account_tenant(&p)?);
        let deleted = delete_user_for(
            &self.auth_store,
            &AccountCaller::Request(Some(caller)),
            tenant,
            &username,
        )
        .map_err(account_refusal_status)?;
        self.runtime.invalidate_result_cache();
        let mut map = crate::json_map!({ "deleted": true, "username": deleted.username });
        insert_opt_str(&mut map, "tenant_id", deleted.tenant);
        self.auth_mutated_json(map)
    }
    async fn auth_list_users(&self, r: EmptyReq) -> PayloadRes {
        let caller = self.require_auth_caller(&r)?;
        let users = self
            .auth_store
            .list_users_scoped(caller.id.tenant.as_deref().map(Some));
        let user_list: Vec<JsonValue> = users
            .into_iter()
            .map(|u| {
                let keys: Vec<JsonValue> = u
                    .api_keys
                    .iter()
                    .map(|k| {
                        let redacted = if k.key.len() > 6 {
                            format!("{}...", &k.key[..6])
                        } else {
                            k.key.clone()
                        };
                        crate::json!({
                            "key": redacted,
                            "name": k.name.as_str(),
                            "role": k.role.as_str(),
                            "created_at": k.created_at as f64,
                        })
                    })
                    .collect();
                let mut m = crate::json_map!({
                    "username": u.username,
                    "role": u.role.as_str(),
                    "enabled": u.enabled,
                    "created_at": u.created_at as f64,
                    "updated_at": u.updated_at as f64,
                    "api_keys": JsonValue::Array(keys),
                });
                insert_opt_str(&mut m, "tenant_id", u.tenant_id);
                JsonValue::Object(m)
            })
            .collect();
        ok_json(crate::json!({ "users": JsonValue::Array(user_list) }))
    }
    async fn auth_create_api_key(&self, r: JsonReq) -> PayloadRes {
        let (caller, p) = self.auth_json_payload(r)?;
        let (username, name, role, tenant) = (
            req_str(&p, "username")?,
            req_str(&p, "name")?,
            parse_role_or_read(&p)?,
            grpc_account_tenant(&p)?,
        );
        let expires_at = api_key_deadline(&p).map_err(account_refusal_status)?;
        let api_key = create_api_key_for(
            &self.auth_store,
            &AccountCaller::Request(Some(caller)),
            tenant,
            &username,
            &name,
            role,
            expires_at,
        )
        .map_err(account_refusal_status)?;
        self.auth_mutated_json(crate::json_map!({
            "key": api_key.key,
            "expires_at": api_key.expires_at.map_or(JsonValue::Null, |d| JsonValue::Number(d as f64)),
            "name": api_key.name,
            "role": api_key.role.as_str(),
            "created_at": api_key.created_at as f64,
        }))
    }
    async fn auth_revoke_api_key(&self, r: JsonReq) -> PayloadRes {
        let (caller, p) = self.auth_json_payload(r)?;
        revoke_api_key_for(&self.auth_store, &caller, &req_str(&p, "key")?)
            .map_err(account_refusal_status)?;
        self.auth_mutated_json(crate::json_map!({ "revoked": true }))
    }
    async fn auth_change_password(&self, r: JsonReq) -> PayloadRes {
        let (caller, p) = self.auth_json_payload(r)?;
        let tenant = caller.id.tenant.clone().or(grpc_account_tenant(&p)?);
        let target_username =
            json_string_field(&p, "username").unwrap_or_else(|| caller.id.username.clone());
        let (old_pw, new_pw) = (req_str(&p, "old_password")?, req_str(&p, "new_password")?);
        let target = crate::auth::UserId::from_parts(tenant.as_deref(), &target_username);
        if target != caller.id {
            if !caller.role.can_admin() {
                return Err(Status::permission_denied("admin role required"));
            }
            self.auth_store
                .authorize_account_change(
                    &caller.id,
                    caller.role,
                    AccountChange::PasswordWithOldOne,
                    &target,
                )
                .map_err(Status::permission_denied)?;
        }
        self.auth_store
            .change_password_in_tenant(tenant.as_deref(), &target_username, &old_pw, &new_pw)
            .map_err(|e| Status::unauthenticated(e.to_string()))?;
        let mut map = crate::json_map!({ "changed": true, "username": target_username });
        insert_opt_str(&mut map, "tenant_id", tenant);
        self.auth_mutated_json(map)
    }
    async fn auth_who_am_i(&self, r: EmptyReq) -> PayloadRes {
        let mut map = match self.resolve_auth(r.metadata()) {
            AuthResult::Authenticated {
                principal,
                role,
                source,
            } => {
                let method = match source {
                    AuthSource::Password => "token",
                    AuthSource::ClientCert => "client_cert",
                    AuthSource::Oauth => "oauth",
                };
                let mut m = crate::json_map!({
                    "authenticated": true,
                    "username": principal.username,
                    "role": role.as_str(),
                    "auth_method": method,
                });
                insert_opt_str(&mut m, "tenant_id", principal.tenant);
                m
            }
            AuthResult::Anonymous => {
                crate::json_map!({ "authenticated": false, "auth_method": "anonymous" })
            }
            AuthResult::Denied(reason) => {
                crate::json_map!({ "authenticated": false, "denied": true, "reason": reason })
            }
        };
        map.insert(
            "auth_enabled".into(),
            JsonValue::Bool(self.auth_store.is_enabled()),
        );
        ok_json(JsonValue::Object(map))
    }
    async fn create_collection(&self, r: JsonReq) -> PayloadRes {
        let p = parse_json_payload(&r.into_inner().payload_json)?;
        let name = req_str(&p, "name")?;
        let ttl_ms = crate::application::ttl_payload::parse_collection_default_ttl_ms(&p)
            .map_err(entity_error_to_status)?;
        self.runtime
            .create_untyped_collection(&name, ttl_ms)
            .map_err(collection_access_status)?;
        let mut map = crate::json_map!({ "ok": true, "collection": name });
        insert_default_ttl(&mut map, ttl_ms);
        ok_json(JsonValue::Object(map))
    }
    async fn drop_collection(&self, r: JsonReq) -> OpRes {
        let p = parse_json_payload(&r.into_inner().payload_json)?;
        let name = req_str(&p, "name")?;
        let (rt, target) = (self.runtime.clone(), name.clone());
        grpc_spawn_blocking(&self.runtime, move || rt.drop_named_collection(&target))
            .await?
            .map_err(collection_access_status)?;
        ok_op(true, format!("collection '{name}' dropped"))
    }
    async fn describe_collection(&self, r: CollReq) -> PayloadRes {
        let collection = r.into_inner().collection;
        self.runtime
            .check_collection_privilege(PolicyAction::Select, &collection)
            .map_err(collection_access_status)?;
        let manager = self
            .runtime
            .db()
            .store()
            .get_collection(&collection)
            .ok_or_else(|| Status::not_found(format!("collection '{collection}' not found")))?;
        let mut map = crate::json_map!({
            "ok": true,
            "collection": collection.clone(),
            "entity_count": manager.count() as f64,
        });
        insert_default_ttl(
            &mut map,
            self.runtime.db().collection_default_ttl_ms(&collection),
        );
        if let Some(contract) = self.runtime.db().collection_contract(&collection) {
            map.insert("contract_present".into(), JsonValue::Bool(true));
            map.insert("contract".into(), cj::collection_contract_json(&contract));
        } else {
            map.insert("contract_present".into(), JsonValue::Bool(false));
        }
        ok_json(JsonValue::Object(map))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::store::PrincipalRef;
    use crate::auth::{AuthConfig, UserId};
    use crate::replication::ReplicationConfig;
    use crate::storage::query::unified::{UnifiedRecord, UnifiedResult};
    use tokio_stream::StreamExt;
    use tonic::Code;
    const ALLOW_ALL: &str = r#"{"effect":"allow","actions":["*"],"resources":["*"]}"#;
    fn test_grpc(runtime: RedDBRuntime, auth_store: Arc<AuthStore>) -> GrpcRuntime {
        GrpcRuntime {
            runtime,
            auth_store,
            prepared_registry: Arc::new(PreparedRegistry::new()),
            oauth_validator: None,
        }
    }
    fn policy_only_grpc(
        runtime: RedDBRuntime,
        policies: &[(&str, &str)],
        users: &[(&str, Role, &[&str])],
    ) -> GrpcRuntime {
        let store = Arc::new(AuthStore::new(AuthConfig::strict()));
        for &(id, stmts) in policies {
            let j = format!(r#"{{"id":"{id}","version":1,"statements":[{stmts}]}}"#);
            store
                .put_policy(crate::auth::policies::Policy::from_json_str(&j).unwrap())
                .unwrap();
        }
        for &(user, role, attached) in users {
            store.create_user(user, "p", role).unwrap();
            for &p in attached {
                store
                    .attach_policy(PrincipalRef::User(u_plat(user)), p)
                    .unwrap();
            }
        }
        store
            .set_enforcement_mode(crate::auth::enforcement_mode::PolicyEnforcementMode::PolicyOnly);
        runtime.set_auth_store(Arc::clone(&store));
        test_grpc(runtime, store)
    }
    fn u_plat(name: &str) -> UserId {
        UserId::platform(name)
    }
    fn empty_req() -> EmptyReq {
        Request::new(Empty {})
    }
    fn json_req(body: &str) -> JsonReq {
        Request::new(JsonPayloadRequest {
            payload_json: body.to_string(),
        })
    }
    fn coll_req(collection: &str) -> CollReq {
        Request::new(CollectionRequest {
            collection: collection.to_string(),
            ..Default::default()
        })
    }
    fn grpc_primary_with_wal(payloads: &[Vec<u8>]) -> (GrpcRuntime, u64) {
        let rt = RedDBRuntime::with_options(
            RedDBOptions::in_memory().with_replication(ReplicationConfig::primary()),
        )
        .unwrap();
        let primary = rt.primary_replication().unwrap();
        let service = RedDBGrpcServer::new(rt).grpc_runtime();
        let opened = primary.current_logical_lsn();
        for (lsn, data) in numbered(opened, payloads) {
            primary.append_logical_record(lsn, data);
        }
        (service, opened)
    }
    fn numbered(since_lsn: u64, payloads: &[Vec<u8>]) -> Vec<(u64, Vec<u8>)> {
        (since_lsn + 1..).zip(payloads.iter().cloned()).collect()
    }
    fn wal_stream_request(since_lsn: u64, max_chunk_bytes: u32) -> GrpcWalStreamRequest {
        GrpcWalStreamRequest {
            version: WAL_STREAM_VERSION,
            since_lsn,
            max_count: 10,
            replica_id: Some("binary-stream-test".to_string()),
            term: crate::replication::DEFAULT_REPLICATION_TERM,
            await_data: false,
            await_timeout_ms: 1,
            routing_endpoints: Default::default(),
            max_chunk_bytes,
            installed_snapshot_token: None,
        }
    }
    async fn open_wal(
        s: &GrpcRuntime,
        r: GrpcWalStreamRequest,
    ) -> <GrpcRuntime as RedDb>::StreamWalRecordsStream {
        RedDb::stream_wal_records(s, Request::new(r))
            .await
            .unwrap()
            .into_inner()
    }
    async fn wal_err(s: &GrpcRuntime, r: GrpcWalStreamRequest) -> Status {
        RedDb::stream_wal_records(s, Request::new(r))
            .await
            .err()
            .unwrap()
    }
    async fn drain_wal(s: &GrpcRuntime, r: GrpcWalStreamRequest) -> Vec<GrpcWalStreamChunk> {
        open_wal(s, r)
            .await
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<Result<_, _>>()
            .unwrap()
    }
    fn wal_chunk_fixture(
        current_lsn: u64,
        records: Vec<GrpcWalStreamRecord>,
    ) -> GrpcWalStreamChunk {
        GrpcWalStreamChunk {
            version: WAL_STREAM_VERSION,
            records,
            current_lsn,
            oldest_available_lsn: Some(1),
            partial_resync: false,
            partial_resync_count: 0,
            needs_rebootstrap: false,
            invalidation_reason: None,
            catchup: None,
            primary_endpoints: Default::default(),
        }
    }
    async fn next_ok(
        stream: &mut <GrpcRuntime as RedDb>::StreamWalRecordsStream,
    ) -> GrpcWalStreamChunk {
        stream.next().await.unwrap().unwrap()
    }
    async fn next_wal_chunk(
        stream: &mut <GrpcRuntime as RedDb>::StreamWalRecordsStream,
    ) -> GrpcWalStreamChunk {
        tokio::time::timeout(std::time::Duration::from_secs(2), next_ok(stream))
            .await
            .unwrap()
    }
    async fn fetch_snap_opts(
        service: &GrpcRuntime,
        id: &str,
        max: Option<&str>,
        off: Option<&str>,
        tok: Option<&str>,
        img: bool,
    ) -> Result<BaseBackupChunk, Status> {
        let mut req = empty_req();
        let meta = req.metadata_mut();
        meta.insert("x-reddb-replica-id", id.parse().unwrap());
        if img {
            meta.insert("x-reddb-snapshot-image", "1".parse().unwrap());
        }
        if let Some(v) = max {
            meta.insert("x-reddb-snapshot-max-bytes", v.parse().unwrap());
        }
        if let Some(v) = off {
            meta.insert("x-reddb-snapshot-offset", v.parse().unwrap());
        }
        if let Some(v) = tok {
            meta.insert("x-reddb-snapshot-token", v.parse().unwrap());
        }
        let resp = RedDb::replication_snapshot(service, req).await?;
        Ok(BaseBackupChunk::decode_json(resp.into_inner().payload.as_bytes()).unwrap())
    }
    fn seed_items_primary(path: &std::path::Path) -> RedDBRuntime {
        let rt = RedDBRuntime::with_options(
            RedDBOptions::persistent(path).with_replication(ReplicationConfig::primary()),
        )
        .unwrap();
        rt.exec("CREATE TABLE items (id INT, body TEXT)");
        let big = "x".repeat(400);
        for i in 1..=20 {
            rt.exec(&format!(
                "INSERT INTO items (id, body) VALUES ({i}, '{big}')"
            ));
        }
        rt
    }
    #[tokio::test]
    async fn b140_tokenless_grpc_bootstrap_needs_a_direct_loopback_peer() {
        if std::env::var_os("REDDB_BOOTSTRAP_TOKEN").is_some()
            || std::env::var_os("REDDB_BOOTSTRAP_TOKEN_FILE").is_some()
        {
            return;
        }
        for (peer, forwarded, admitted) in [
            (Some("203.0.113.9:4000"), false, false),
            (Some("[::ffff:10.1.2.3]:4000"), false, false),
            (None, false, false),
            (Some("127.0.0.1:4000"), true, false),
            (Some("127.0.0.1:4000"), false, true),
            (Some("[::1]:4000"), false, true),
        ] {
            let store = Arc::new(AuthStore::new(AuthConfig::strict()));
            let svc = RedDBGrpcServer::with_options(
                RedDBRuntime::mem(),
                GrpcServerOptions::default(),
                Arc::clone(&store),
            )
            .grpc_runtime();
            let mut req = json_req(r#"{"username":"admin","password":"test-password"}"#);
            if let Some(peer) = peer {
                req.extensions_mut().insert(TcpConnectInfo {
                    local_addr: None,
                    remote_addr: Some(peer.parse().unwrap()),
                });
            }
            if forwarded {
                req.metadata_mut()
                    .insert("x-forwarded-for", "203.0.113.9".parse().unwrap());
            }
            match RedDb::auth_bootstrap(&svc, req).await {
                Ok(_) => assert!(admitted),
                Err(status) => {
                    assert!(!admitted);
                    assert_eq!(status.code(), Code::PermissionDenied);
                }
            }
            assert_eq!(store.needs_bootstrap(), !admitted);
            assert_eq!(
                store.effective_policies(&u_plat("admin")).len(),
                usize::from(admitted)
            );
        }
    }
    #[tokio::test]
    async fn wal_pull_progresses_while_query_holds_the_only_bulk_slot() {
        let (svc, opened) = grpc_primary_with_wal(&[]);
        let queries = svc.runtime.configure_execution_admission(2, 0, 100);
        let _writer = queries.acquire().await.unwrap();
        let primary = svc.runtime.primary_replication().unwrap();
        let mut req = wal_stream_request(opened, 1024);
        req.await_data = true;
        req.await_timeout_ms = 5_000;
        let open = RedDb::stream_wal_records(&svc, Request::new(req));
        tokio::pin!(open);
        tokio::select! {
            biased;
            _ = &mut open => panic!(),
            _ = std::future::ready(()) => {}
        }
        assert_eq!(primary.wal_read_admission.active(), 0);
        primary.append_logical_record(opened + 1, vec![0x42]);
        let mut stream = tokio::time::timeout(std::time::Duration::from_secs(2), open)
            .await
            .unwrap()
            .unwrap()
            .into_inner();
        let first = stream.next().await.unwrap().unwrap();
        assert_eq!(first.records.len(), 1);
        assert_eq!(first.records[0].lsn, opened + 1);
        assert_eq!(first.records[0].data.as_ref(), &[0x42]);
    }
    #[tokio::test]
    async fn binary_wal_stream_is_byte_bounded_and_preserves_payloads() {
        let payloads = [vec![0x11; 600], vec![0x22; 600], vec![0x33; 600]];
        let (svc, opened) = grpc_primary_with_wal(&payloads);
        let chunks = drain_wal(&svc, wal_stream_request(opened, 1024)).await;
        let mut actual = Vec::new();
        for chunk in &chunks {
            assert_eq!(chunk.version, WAL_STREAM_VERSION);
            assert!(chunk.encoded_len() <= 1024, "{}", chunk.encoded_len());
            actual.extend(chunk.records.iter().map(|r| (r.lsn, r.data.to_vec())));
        }
        assert_eq!(actual, numbered(opened, &payloads));
        assert_eq!(chunks.len(), 3);
    }
    #[tokio::test]
    async fn binary_wal_stream_sends_a_record_larger_than_the_chunk_budget_alone() {
        let payloads = [vec![0x11; 64], vec![0x55; 2048], vec![0x33; 64]];
        let (svc, opened) = grpc_primary_with_wal(&payloads);
        let chunks: Vec<Vec<_>> = drain_wal(&svc, wal_stream_request(opened, 1024))
            .await
            .into_iter()
            .map(|c| {
                c.records
                    .into_iter()
                    .map(|r| (r.lsn, r.data.to_vec()))
                    .collect()
            })
            .collect();
        assert_eq!(chunks.len(), 3);
        assert_eq!(chunks.concat(), numbered(opened, &payloads));
    }
    #[tokio::test]
    async fn binary_wal_stream_rejects_a_record_larger_than_a_grpc_message() {
        let oversized = crate::transport::grpc_wal_stream_budget() + 1;
        let (svc, opened) = grpc_primary_with_wal(&[vec![0x55; oversized]]);
        let err = wal_err(&svc, wal_stream_request(opened, 1024)).await;
        assert_eq!(err.code(), Code::ResourceExhausted);
        assert!(err
            .message()
            .contains(&format!("logical record at LSN {} ", opened + 1)));
        assert!(err.message().contains("REDDB_GRPC_MAX_MESSAGE_BYTES"));
    }
    #[tokio::test]
    async fn binary_wal_stream_rejects_an_unknown_protocol_version() {
        let (svc, opened) = grpc_primary_with_wal(&[]);
        let mut req = wal_stream_request(opened, 1024);
        req.version = WAL_STREAM_VERSION + 1;
        assert_eq!(wal_err(&svc, req).await.code(), Code::FailedPrecondition);
    }
    #[tokio::test]
    async fn binary_wal_stream_never_sends_records_with_rebootstrap_notice() {
        let rt = RedDBRuntime::with_options(
            RedDBOptions::in_memory()
                .with_replication(ReplicationConfig::primary().with_slot_retention_max_lag_lsn(1)),
        )
        .unwrap();
        let primary = rt.primary_replication().unwrap();
        primary.ensure_replica_registered("binary-stream-test", 0);
        for lsn in 1..=3 {
            primary.append_logical_record(lsn, vec![u8::try_from(lsn).unwrap(); 32]);
        }
        primary.enforce_retention_limits(0);
        let svc = RedDBGrpcServer::new(rt).grpc_runtime();
        let chunks = drain_wal(&svc, wal_stream_request(0, 1024)).await;
        assert_eq!(chunks.len(), 1);
        assert!(chunks[0].needs_rebootstrap);
        assert!(chunks[0].records.is_empty());
    }
    #[test]
    fn protobuf_wal_payload_avoids_legacy_hex_amplification() {
        let data = vec![0xab; 1024];
        let protobuf = wal_chunk_fixture(
            1,
            vec![GrpcWalStreamRecord {
                lsn: 1,
                data: bytes::Bytes::copy_from_slice(&data),
            }],
        );
        let legacy = WalStreamChunk {
            records: vec![WalStreamRecord { lsn: 1, data }],
            current_lsn: 1,
            oldest_available_lsn: Some(1),
            partial_resync: false,
            partial_resync_count: 0,
            needs_rebootstrap: false,
            invalidation_reason: None,
            catchup: None,
        };
        assert!(protobuf.encoded_len() < legacy.encode_json().len());
    }
    #[test]
    fn protobuf_wal_record_reuses_the_primary_arc_payload() {
        let payload: Arc<[u8]> = Arc::from(vec![0x7f; 128].into_boxed_slice());
        let ptr = payload.as_ptr();
        assert_eq!(
            grpc_wal_record(1, bytes::Bytes::from_owner(payload))
                .data
                .as_ptr(),
            ptr
        );
    }
    #[test]
    fn b62_take_wal_stream_chunk_matches_prost_len_handles_oversize_and_shares_bytes() {
        for lsn in [0u64, 1, 127, 128, 16_383, 16_384, u64::MAX] {
            for len in [0usize, 1, 127, 128, 16_383, 16_384] {
                let rec = GrpcWalStreamRecord {
                    lsn,
                    data: bytes::Bytes::from(vec![0x5au8; len]),
                };
                assert_eq!(grpc_wal_record_encoded_len(lsn, len), rec.encoded_len());
            }
        }
        let meta = wal_chunk_fixture(4, Vec::new());
        let batch: Vec<(u64, bytes::Bytes)> = (1..=4u64)
            .map(|lsn| {
                (
                    lsn,
                    crate::replication::primary::owned_vec_to_bounded_bytes(vec![lsn as u8; 128]),
                )
            })
            .collect();
        let ptrs: Vec<*const u8> = batch.iter().map(|(_, b)| b.as_ptr()).collect();
        let mut two_probe: VecDeque<_> = batch[..2].iter().cloned().collect();
        let two_cap = take_wal_stream_chunk(&meta, &mut two_probe, usize::MAX, usize::MAX)
            .unwrap()
            .encoded_len();
        let mut outputs = Vec::new();
        for _ in 0..4 {
            let mut pending: VecDeque<_> = batch.iter().cloned().collect();
            let first = take_wal_stream_chunk(&meta, &mut pending, two_cap, two_cap).unwrap();
            assert_eq!(first.records.len(), 2);
            assert_eq!(first.records[0].data.as_ptr(), ptrs[0]);
            assert_eq!(first.records[1].data.as_ptr(), ptrs[1]);
            assert_eq!(pending.len(), 2);
            let second = take_wal_stream_chunk(&meta, &mut pending, two_cap, two_cap).unwrap();
            assert_eq!(second.records.len(), 2);
            assert_eq!(second.records[0].data.as_ptr(), ptrs[2]);
            assert_eq!(second.records[1].data.as_ptr(), ptrs[3]);
            assert!(pending.is_empty());
            outputs.push((first.encode_to_vec(), second.encode_to_vec()));
        }
        for pair in &outputs[1..] {
            assert_eq!(pair, &outputs[0]);
        }
        let small = meta.encoded_len() + 4;
        let mut oversize: VecDeque<_> = batch[..2].iter().cloned().collect();
        let err = take_wal_stream_chunk(&meta, &mut oversize, small, small).unwrap_err();
        assert_eq!(err.code(), Code::ResourceExhausted);
        assert_eq!(oversize.len(), 2);
        assert_eq!(oversize[0].0, 1);
        let alone = take_wal_stream_chunk(&meta, &mut oversize, small, usize::MAX).unwrap();
        assert_eq!(alone.records.len(), 1);
        assert_eq!(alone.records[0].data.as_ptr(), ptrs[0]);
        assert_eq!(oversize.len(), 1);
    }
    #[tokio::test]
    async fn a_record_without_its_row_is_completed_before_a_replica_gets_it() {
        use crate::replication::cdc::{ChangeOperation as Op, ChangeRecord};
        const GONE: u64 = 9_000_000;
        let (svc, _) = grpc_primary_with_wal(&[]);
        let rt = svc.runtime.clone();
        let primary = rt.primary_replication().unwrap();
        rt.exec("CREATE QUEUE jobs");
        rt.exec("QUEUE PUSH jobs 'a'");
        let stored = rt
            .db()
            .store()
            .get_collection("jobs")
            .unwrap()
            .query_all(|_| true)[0]
            .id
            .raw();
        let start = primary.current_logical_lsn();
        rt.cdc_emit(Op::Insert, "jobs", GONE, "queue_message")
            .unwrap();
        for (offset, collection, entity_id, range_id) in [
            (2, "jobs", GONE, None),
            (3, "jobs", stored, None),
            (4, "no_such_queue", GONE, None),
            (5, "jobs", GONE, Some(3)),
        ] {
            let record = ChangeRecord {
                term: crate::replication::DEFAULT_REPLICATION_TERM,
                lsn: start + offset,
                timestamp: 1,
                operation: Op::Insert,
                collection: collection.to_string(),
                entity_id,
                entity_kind: "queue_message".to_string(),
                range_id,
                ..Default::default()
            };
            primary.append_logical_record(start + offset, record.encode_compact());
        }
        let mut sent = Vec::new();
        for chunk in drain_wal(&svc, wal_stream_request(start, 0)).await {
            for r in chunk.records {
                let c = ChangeRecord::decode(&r.data).unwrap();
                assert_eq!(c.lsn, r.lsn);
                sent.push((
                    c.lsn - start,
                    c.operation,
                    c.entity_id,
                    c.entity_bytes.is_some(),
                ));
            }
        }
        assert_eq!(
            sent,
            [
                (1, Op::Delete, GONE, false),
                (2, Op::Delete, GONE, false),
                (3, Op::Insert, stored, true),
                (4, Op::Delete, GONE, false),
                (5, Op::Insert, GONE, false),
            ]
        );
    }
    #[tokio::test]
    async fn b62_multi_replica_live_stream_shares_bytes_and_preserves_spool_catchup_and_fencing() {
        let dir = tempfile::tempdir().unwrap();
        let rt = RedDBRuntime::with_options(
            RedDBOptions::persistent(dir.path().join("b62_stream.rdb"))
                .with_replication(ReplicationConfig::primary().with_term(7)),
        )
        .unwrap();
        let primary = rt.primary_replication().unwrap();
        let svc = test_grpc(rt.clone(), Arc::new(AuthStore::new(AuthConfig::default())));
        let opened = primary.current_logical_lsn();
        primary
            .try_append_logical_records_outbox_backed(&mut [(opened + 1, vec![0xa1u8; 64])])
            .unwrap();
        primary.sync_durable_projections().unwrap();
        assert_eq!(
            wal_err(&svc, wal_stream_request(opened, 0)).await.code(),
            Code::FailedPrecondition
        );
        let live = |id: &str| GrpcWalStreamRequest {
            term: 7,
            max_count: 16,
            replica_id: Some(id.into()),
            await_data: true,
            await_timeout_ms: 2_000,
            ..wal_stream_request(opened, 0)
        };
        let mut sa = open_wal(&svc, live("r1")).await;
        let mut sb = open_wal(&svc, live("r2")).await;
        let (mut fa, fb) = (next_ok(&mut sa).await, next_ok(&mut sb).await);
        assert!(fa.partial_resync_count <= fb.partial_resync_count);
        fa.partial_resync_count = fb.partial_resync_count;
        assert_eq!(fa.encode_to_vec(), fb.encode_to_vec());
        assert_eq!((fa.records.len(), fa.records[0].lsn), (1, opened + 1));
        let (p2, p3) = (vec![0xb2u8; 192], vec![0xc3u8; 192]);
        let (p2_ptr, p3_ptr) = (p2.as_ptr(), p3.as_ptr());
        primary
            .try_append_logical_records_outbox_backed(&mut [(opened + 2, p2), (opened + 3, p3)])
            .unwrap();
        let (ca, cb) = (next_ok(&mut sa).await, next_ok(&mut sb).await);
        assert_eq!(ca.encode_to_vec(), cb.encode_to_vec());
        assert_eq!(ca.records.len(), 2);
        assert_eq!(
            (ca.records[0].data.as_ptr(), cb.records[0].data.as_ptr()),
            (p2_ptr, p2_ptr)
        );
        assert_eq!(
            (ca.records[1].data.as_ptr(), cb.records[1].data.as_ptr()),
            (p3_ptr, p3_ptr)
        );
        primary.sync_durable_projections().unwrap();
        primary.wal_buffer.prune_through(opened + 3);
        let spooled = read_wal_records_bounded(&primary, opened, 16, usize::MAX).unwrap();
        assert_eq!(spooled.len(), 3);
        assert_eq!(spooled[1].1.as_ref(), &[0xb2u8; 192]);
        assert_eq!(spooled[2].1.as_ref(), &[0xc3u8; 192]);
        primary.shutdown();
        assert_eq!(
            sa.next().await.unwrap().unwrap_err().code(),
            Code::FailedPrecondition
        );
    }
    #[test]
    fn replication_snapshot_token_lsn_handles_colons_in_replica_id() {
        for (token, expected) in [
            (
                "snapshot:10.0.0.1:55055:42:16384:550e8400-e29b-41d4-a716-446655440000",
                Some(42),
            ),
            (
                "snapshot:[::1]:55055:9001:4096:550e8400-e29b-41d4-a716-446655440000",
                Some(9001),
            ),
            ("snapshot:10.0.0.1:55055:77:1024", Some(77)),
            (
                "snapshot:r1:12:512:550e8400-e29b-41d4-a716-446655440000",
                Some(12),
            ),
            ("not-a-snapshot:1:2:3", None),
            ("snapshot::42:1024", None),
        ] {
            assert_eq!(replication_snapshot_token_lsn(token), expected);
        }
    }
    #[tokio::test]
    async fn persistent_binary_wal_stream_delivers_multiple_batches_without_reopening() {
        let (svc, opened) = grpc_primary_with_wal(&[vec![0x11; 32]]);
        let primary = svc.runtime.primary_replication().unwrap();
        let req = GrpcWalStreamRequest {
            await_data: true,
            await_timeout_ms: 5_000,
            ..wal_stream_request(opened, 4096)
        };
        let mut stream = open_wal(&svc, req).await;
        let first = next_wal_chunk(&mut stream).await;
        assert_eq!((first.records.len(), first.records[0].lsn), (1, opened + 1));
        for (offset, byte) in [(2, 0x22), (3, 0x33)] {
            primary.append_logical_record(opened + offset, vec![byte; 32]);
            let chunk = next_wal_chunk(&mut stream).await;
            assert_eq!(
                (chunk.records.len(), chunk.records[0].lsn),
                (1, opened + offset)
            );
        }
        assert_eq!(primary.partial_resync_count(), 1);
    }
    #[tokio::test]
    async fn chunked_replication_snapshot_pins_bytes_across_shrink_and_promoted_timeline() {
        let dir = tempfile::tempdir().unwrap();
        let data_path = dir.path().join("snap_pin.rdb");
        let rt = seed_items_primary(&data_path);
        rt.record_failover_timeline_promotion("replica-promoter", 20)
            .unwrap();
        drop(rt);
        let rt = RedDBRuntime::with_options(
            RedDBOptions::persistent(&data_path).with_replication(ReplicationConfig::primary()),
        )
        .unwrap();
        assert_eq!(
            rt.primary_replica_timeline_history()
                .unwrap()
                .unwrap()
                .current(),
            Some(reddb_file::TimelineId(2))
        );
        let svc = RedDBGrpcServer::new(rt.clone()).grpc_runtime();
        let rid = "10.0.0.1:55055";
        let chunk1 = fetch_snap_opts(&svc, rid, Some("2048"), Some("0"), None, false)
            .await
            .unwrap();
        let token = chunk1.snapshot_token.clone().unwrap();
        let total_bytes = chunk1.snapshot_total_bytes.unwrap();
        assert!(total_bytes > 2048 && !chunk1.snapshot_complete);
        let next_offset = chunk1.next_snapshot_offset.unwrap();
        rt.exec("DELETE FROM items WHERE id > 1");
        rt.checkpoint().unwrap();
        let next_str = next_offset.to_string();
        let chunk2 = fetch_snap_opts(
            &svc,
            rid,
            Some("2048"),
            Some(&next_str),
            Some(&token),
            false,
        )
        .await
        .unwrap();
        assert_eq!(chunk2.snapshot_total_bytes, Some(total_bytes));
        assert_eq!(chunk2.snapshot_offset, next_offset);
        assert!(chunk2
            .snapshot_chunk
            .as_ref()
            .is_some_and(|b| !b.is_empty()));
        assert!(chunk2.basebackup_manifest.is_some());
    }
    #[tokio::test]
    async fn a_new_replica_can_fetch_the_image_in_pieces() {
        let dir = tempfile::tempdir().unwrap();
        let rt = seed_items_primary(&dir.path().join("pieces.rdb"));
        let svc = RedDBGrpcServer::new(rt.clone()).grpc_runtime();
        let fetch = |offset: usize, tok: Option<&str>| {
            let (svc, off, tok) = (&svc, offset.to_string(), tok.map(str::to_string));
            async move {
                fetch_snap_opts(
                    svc,
                    "new-replica",
                    Some("4096"),
                    Some(&off),
                    tok.as_deref(),
                    true,
                )
                .await
            }
        };
        let first = fetch(0, None).await.unwrap();
        assert!(
            !first.snapshot_complete
                && first.basebackup_manifest.is_none()
                && first.snapshot_hex.is_none()
        );
        let (token, checksum) = (
            first.snapshot_token.clone().unwrap(),
            first.snapshot_checksum.unwrap(),
        );
        let mut image = first.snapshot_chunk.unwrap();
        assert_eq!(image.len(), 4096);
        rt.exec("DELETE FROM items WHERE id > 1");
        rt.checkpoint().unwrap();
        loop {
            let p = fetch(image.len(), Some(&token)).await.unwrap();
            assert_eq!(p.snapshot_offset, image.len() as u64);
            assert_eq!(p.snapshot_token.as_deref(), Some(token.as_str()));
            assert_eq!(p.snapshot_checksum, Some(checksum));
            assert_eq!(p.snapshot_total_bytes, first.snapshot_total_bytes);
            assert_eq!(p.snapshot_lsn, first.snapshot_lsn);
            image.extend(p.snapshot_chunk.unwrap());
            if p.snapshot_complete {
                break;
            }
        }
        assert_eq!(Some(image.len() as u64), first.snapshot_total_bytes);
        assert_eq!(
            fetch(0, Some(&token)).await.unwrap_err().code(),
            Code::FailedPrecondition
        );
        let mut codes = Vec::new();
        for _ in 0..6 {
            codes.push(fetch(0, None).await.map_err(|e| e.code()).err());
        }
        assert_eq!(codes[..4], [None; 4]);
        assert_eq!(codes[4..], [Some(Code::ResourceExhausted); 2]);
        assert_eq!(
            u64::from(reddb_engine::storage::crc32::crc32(&image)),
            checksum
        );
        let stale = fetch(4096, Some("snapshot:new-replica:1:4096:gone")).await;
        assert_eq!(stale.unwrap_err().code(), Code::FailedPrecondition);
        let old = fetch_snap_opts(&svc, "old-replica", None, None, None, false)
            .await
            .unwrap();
        assert!(old.snapshot_hex.is_some() && old.snapshot_checksum.is_none());
    }
    fn ask_runtime_result(answer_tokens_json: Option<&str>) -> RuntimeQueryResult {
        let cols = "answer answer_tokens provider model mode retry_count prompt_tokens completion_tokens cost_usd cache_hit sources_count sources_flat citations validation"
            .split_whitespace()
            .map(str::to_string)
            .collect();
        let mut result = UnifiedResult::with_columns(cols);
        let mut rec = UnifiedRecord::new();
        for (k, v) in [
            ("answer", Value::text("streamed answer")),
            ("provider", Value::text("openai")),
            ("model", Value::text("test-model")),
            ("mode", Value::text("strict")),
            ("retry_count", Value::Integer(0)),
            ("prompt_tokens", Value::Integer(12)),
            ("completion_tokens", Value::Integer(2)),
            ("cost_usd", Value::Float(0.0001)),
            ("cache_hit", Value::Boolean(false)),
            ("sources_count", Value::Integer(1)),
            (
                "sources_flat",
                Value::Json(
                    br#"[{"payload":"{\"body\":\"login\"}","urn":"urn:incident:1"}]"#.to_vec(),
                ),
            ),
            (
                "citations",
                Value::Json(br#"[{"marker":1,"urn":"urn:incident:1"}]"#.to_vec()),
            ),
            (
                "validation",
                Value::Json(br#"{"ok":true,"warnings":[],"errors":[]}"#.to_vec()),
            ),
        ] {
            rec.set(k, v);
        }
        if let Some(tokens) = answer_tokens_json {
            rec.set("answer_tokens", Value::Json(tokens.as_bytes().to_vec()));
        }
        result.push(rec);
        RuntimeQueryResult {
            query: "ASK STREAM via gRPC".to_string(),
            mode: reddb_rql::modes::QueryMode::Sql,
            statement: "ask",
            engine: "runtime-ai",
            result,
            affected_rows: 0,
            statement_type: "select",
            bookmark: None,
            notice: None,
        }
    }
    #[test]
    fn ask_stream_events_preserve_answer_tokens_between_sources_and_validation() {
        let res = ask_runtime_result(Some(r#"["streamed ","answer"]"#));
        let evs = ask_stream_events_from_runtime_result(&res).unwrap();
        assert_eq!(evs.len(), 4);
        assert!(matches!(
            &evs[0].event,
            Some(ask_stream_event::Event::Sources(s)) if s.sources_flat_json.contains("urn:incident:1")
        ));
        for (idx, exp) in [(1, "streamed "), (2, "answer")] {
            assert!(
                matches!(&evs[idx].event, Some(ask_stream_event::Event::AnswerToken(t)) if t.text == exp)
            );
        }
        assert!(matches!(&evs[3].event, Some(ask_stream_event::Event::Validation(v)) if v.ok));
    }
    #[test]
    fn ask_stream_events_fall_back_to_full_answer_when_tokens_are_absent() {
        let evs = ask_stream_events_from_runtime_result(&ask_runtime_result(None)).unwrap();
        assert_eq!(evs.len(), 3);
        assert!(
            matches!(&evs[1].event, Some(ask_stream_event::Event::AnswerToken(t)) if t.text == "streamed answer")
        );
    }
    fn accounts_grpc() -> GrpcRuntime {
        let store = Arc::new(AuthStore::new(AuthConfig::strict()));
        for (tenant, name, role) in [
            (None, "root", Role::Admin),
            (Some("acme"), "boss", Role::Admin),
            (None, "twin", Role::Read),
            (Some("acme"), "twin", Role::Read),
            (Some("globex"), "twin", Role::Read),
        ] {
            store
                .create_user_in_tenant(tenant, name, "password", role)
                .unwrap();
        }
        test_grpc(RedDBRuntime::mem(), store)
    }
    fn account_req_as(tenant: Option<&str>, name: &str, role: Role, json: &str) -> JsonReq {
        let mut req = json_req(json);
        req.extensions_mut()
            .insert(catalog_dispatch::GrpcDispatchContext {
                identity: Some((UserId::from_parts(tenant, name), role)),
            });
        req
    }
    fn root_req(json: &str) -> JsonReq {
        account_req_as(None, "root", Role::Admin, json)
    }
    fn boss_req(json: &str) -> JsonReq {
        account_req_as(Some("acme"), "boss", Role::Admin, json)
    }
    async fn ok_rpc(call: impl std::future::Future<Output = PayloadRes>) -> JsonValue {
        json_from_str(&call.await.unwrap().into_inner().payload).unwrap()
    }
    async fn err_code<T>(call: impl std::future::Future<Output = RpcRes<T>>) -> Code {
        call.await.err().unwrap().code()
    }
    fn has_user(s: &AuthStore, t: Option<&str>, name: &str) -> bool {
        s.get_user(t, name).is_some()
    }
    #[tokio::test]
    async fn tenant_admin_cannot_create_platform_user() {
        let s = Arc::new(AuthStore::new(AuthConfig::strict()));
        s.create_user_in_tenant(Some("acme"), "tenant-admin", "p", Role::Admin)
            .unwrap();
        let g = test_grpc(RedDBRuntime::mem(), Arc::clone(&s));
        let body = r#"{"username":"minted","password":"password","role":"admin"}"#;
        let req = account_req_as(Some("acme"), "tenant-admin", Role::Admin, body);
        g.auth_create_user(req).await.unwrap();
        assert!(has_user(&s, Some("acme"), "minted") && !has_user(&s, None, "minted"));
    }
    #[tokio::test]
    async fn create_and_delete_user_follow_the_tenant() {
        let g = accounts_grpc();
        let s = Arc::clone(&g.auth_store);
        let body = r#"{"username":"new","password":"password","role":"admin","tenant_id":"acme"}"#;
        let r = ok_rpc(g.auth_create_user(root_req(body))).await;
        assert_eq!(json_string_field(&r, "tenant_id").as_deref(), Some("acme"));
        assert!(has_user(&s, Some("acme"), "new") && !has_user(&s, None, "new"));
        ok_rpc(g.auth_create_user(root_req(r#"{"username":"plain","password":"password"}"#))).await;
        assert!(has_user(&s, None, "plain"));
        ok_rpc(g.auth_delete_user(root_req(r#"{"username":"twin","tenant_id":"acme"}"#))).await;
        assert!(!has_user(&s, Some("acme"), "twin"));
        assert!(has_user(&s, None, "twin") && has_user(&s, Some("globex"), "twin"));
        let req = root_req(r#"{"username":"twin","tenant_id":"nowhere"}"#);
        assert_eq!(err_code(g.auth_delete_user(req)).await, Code::NotFound);
        ok_rpc(g.auth_delete_user(root_req(r#"{"username":"twin"}"#))).await;
        assert!(!has_user(&s, None, "twin") && has_user(&s, Some("globex"), "twin"));
    }
    #[tokio::test]
    async fn a_tenant_admin_stays_in_the_own_tenant() {
        let g = accounts_grpc();
        let s = Arc::clone(&g.auth_store);
        for (name, tenant) in [("one", ""), ("two", r#","tenant_id":"globex""#)] {
            let j = format!(r#"{{"username":"{name}","password":"password"{tenant}}}"#);
            ok_rpc(g.auth_create_user(boss_req(&j))).await;
            assert!(has_user(&s, Some("acme"), name));
            assert!(!has_user(&s, Some("globex"), name) && !has_user(&s, None, name));
        }
        ok_rpc(g.auth_delete_user(boss_req(r#"{"username":"twin","tenant_id":"globex"}"#))).await;
        assert!(has_user(&s, Some("globex"), "twin") && has_user(&s, None, "twin"));
    }
    #[tokio::test]
    async fn an_api_key_follows_the_tenant_and_ends() {
        let g = accounts_grpc();
        let s = Arc::clone(&g.auth_store);
        let tok_user = |r: &JsonValue| {
            let k = json_string_field(r, "key").unwrap();
            s.validate_token_full(&k).map(|x| x.0)
        };
        let b1 = r#"{"username":"twin","name":"short","tenant_id":"acme","expires_in_secs":2}"#;
        let short = ok_rpc(g.auth_create_api_key(root_req(b1))).await;
        let b2 = r#"{"username":"twin","name":"lasting"}"#;
        let lasting = ok_rpc(g.auth_create_api_key(root_req(b2))).await;
        assert_eq!(tok_user(&short), Some(UserId::scoped("acme", "twin")));
        assert_eq!(tok_user(&lasting), Some(u_plat("twin")));
        assert!(short
            .get("expires_at")
            .and_then(JsonValue::as_f64)
            .is_some());
        assert!(matches!(lasting.get("expires_at"), Some(JsonValue::Null)));
        tokio::time::sleep(std::time::Duration::from_millis(2_100)).await;
        assert!(tok_user(&short).is_none() && tok_user(&lasting).is_some());
        for wrong in ["0", "-1", "1.5", r#""60""#] {
            let j = format!(r#"{{"username":"twin","name":"k","expires_in_secs":{wrong}}}"#);
            assert_eq!(
                err_code(g.auth_create_api_key(root_req(&j))).await,
                Code::InvalidArgument
            );
        }
    }
    #[tokio::test]
    async fn a_tenant_that_is_no_name_is_refused() {
        let g = accounts_grpc();
        let s = Arc::clone(&g.auth_store);
        let users = s.list_users().len();
        for wrong in ["5", "true", r#"["acme"]"#, r#"{"a":1}"#, r#""""#] {
            let ask = |rest: &str| {
                root_req(&format!(
                    r#"{{"username":"twin","tenant_id":{wrong}{rest}}}"#
                ))
            };
            let c1 =
                err_code(g.auth_create_user(ask(r#","password":"password","role":"admin""#))).await;
            let c2 = err_code(g.auth_delete_user(ask(""))).await;
            let c3 = err_code(g.auth_create_api_key(ask(""))).await;
            let c4 = err_code(g.auth_login(ask(r#","password":"password""#))).await;
            let pw = r#","old_password":"password","new_password":"changed""#;
            let c5 = err_code(g.auth_change_password(ask(pw))).await;
            assert_eq!([c1, c2, c3, c4, c5], [Code::InvalidArgument; 5]);
        }
        assert_eq!(s.list_users().len(), users);
        assert!(s.authenticate_in_tenant(None, "twin", "password").is_ok());
        ok_rpc(g.auth_delete_user(root_req(r#"{"username":"twin","tenant_id":null}"#))).await;
        assert!(!has_user(&s, None, "twin") && has_user(&s, Some("acme"), "twin"));
    }
    #[tokio::test]
    async fn a_password_change_follows_the_tenant() {
        let g = accounts_grpc();
        let s = Arc::clone(&g.auth_store);
        let known = |t: Option<&str>, p: &str| s.authenticate_in_tenant(t, "twin", p).is_ok();
        let chg = r#"{"username":"twin","tenant_id":"acme","old_password":"password","new_password":"changed"}"#;
        ok_rpc(g.auth_change_password(root_req(chg))).await;
        assert!(known(Some("acme"), "changed") && known(None, "password"));
        assert!(known(Some("globex"), "password"));
        let req = account_req_as(None, "twin", Role::Read, chg);
        assert_eq!(
            err_code(g.auth_change_password(req)).await,
            Code::PermissionDenied
        );
    }
    #[tokio::test]
    async fn a_user_of_a_tenant_can_log_in() {
        let g = accounts_grpc();
        let login = |j: &str| g.auth_login(json_req(j));
        let b = r#"{"username":"boss","password":"password","tenant_id":"acme"}"#;
        let boss = ok_rpc(login(b)).await;
        assert_eq!(
            json_string_field(&boss, "tenant_id").as_deref(),
            Some("acme")
        );
        let tok = json_string_field(&boss, "token").unwrap();
        let who = g.auth_store.validate_token_full(&tok).unwrap().0;
        assert_eq!(who, UserId::scoped("acme", "boss"));
        let root = ok_rpc(login(r#"{"username":"root","password":"password"}"#)).await;
        assert!(root.get("tenant_id").is_none());
        let bad = login(r#"{"username":"boss","password":"password"}"#);
        assert_eq!(err_code(bad).await, Code::Unauthenticated);
    }
    async fn reply_as<T>(
        id: &UserId,
        role: Role,
        call: impl std::future::Future<Output = RpcRes<T>>,
    ) -> Result<T, Code> {
        let bundle = crate::runtime::execution_context::SnapshotBundle {
            auth: Some((id.username.clone(), role)),
            tenant: id.tenant.clone(),
            auth_principal: Some(id.clone()),
            ..Default::default()
        };
        let mut call = Box::pin(call);
        std::future::poll_fn(move |cx| {
            crate::runtime::execution_context::with_snapshot_bundle(&bundle, || {
                call.as_mut().poll(cx)
            })
        })
        .await
        .map(Response::into_inner)
        .map_err(|status| {
            eprintln!("{status}");
            status.code()
        })
    }
    async fn run_as<T>(
        id: &UserId,
        role: Role,
        call: impl std::future::Future<Output = RpcRes<T>>,
    ) -> Code {
        reply_as(id, role, call)
            .await
            .map_or_else(|c| c, |_| Code::Ok)
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn b146_grpc_collection_lifecycle_enforces_the_callers_privileges() {
        let dir = tempfile::tempdir().unwrap();
        let rt = RedDBRuntime::with_options(RedDBOptions::persistent(dir.path().join("b146.rdb")))
            .unwrap();
        let deny = r#"{"effect":"deny","actions":["*"],"resources":["collection:b146_*"]}"#;
        let g = policy_only_grpc(
            rt.clone(),
            &[("b146_allow", ALLOW_ALL), ("b146_deny", deny)],
            &[
                ("denied", Role::Admin, &["b146_allow", "b146_deny"]),
                ("writer", Role::Write, &["b146_allow"]),
            ],
        );
        rt.db().store().create_collection("b146_g").unwrap();
        let (c, j) = (coll_req, json_req);
        for (id, role) in [
            (u_plat("denied"), Role::Admin),
            (u_plat("nopolicy"), Role::Write),
            (UserId::scoped("acme", "writer"), Role::Write),
            (u_plat("reader"), Role::Read),
        ] {
            let c1 = run_as(&id, role, g.create_collection(j(r#"{"name":"b146_new"}"#))).await;
            let c2 = run_as(&id, role, g.drop_collection(j(r#"{"name":"b146_g"}"#))).await;
            let c3 = run_as(&id, role, g.describe_collection(c("b146_g"))).await;
            let c4 = run_as(&id, role, g.rebuild_indexes(c("b146_g"))).await;
            assert_eq!([c1, c2, c3, c4], [Code::PermissionDenied; 4]);
        }
        assert!(rt.db().store().get_collection("b146_g").is_some());
        assert!(rt.db().store().get_collection("b146_new").is_none());
        let (w, wr) = (u_plat("writer"), Role::Write);
        let c1 = run_as(&w, wr, g.describe_collection(c("b146_g"))).await;
        let c2 = run_as(&w, wr, g.rebuild_indexes(c("b146_g"))).await;
        let c3 = run_as(&w, wr, g.create_collection(j(r#"{"name":"b146_new"}"#))).await;
        let c4 = run_as(&w, wr, g.drop_collection(j(r#"{"name":"b146_g"}"#))).await;
        assert_eq!([c1, c2, c3, c4], [Code::Ok; 4]);
        assert!(rt.db().store().get_collection("b146_g").is_none());
    }
    #[tokio::test]
    async fn a_plan_needs_the_rights_of_its_statement() {
        let rt = RedDBRuntime::mem();
        for sql in [
            "CREATE TABLE pay (n INT, email TEXT)",
            "INSERT INTO pay (n, email) VALUES (1, 'a@example.com')",
            "CREATE TABLE side (n INT)",
        ] {
            rt.execute_query(sql).expect(sql);
        }
        let side = r#"{"effect":"allow","actions":["*"],"resources":["table:side"]}"#;
        let partial = format!(
            r#"{ALLOW_ALL},{{"effect":"deny","actions":["select"],"resources":["column:pay.email"]}}"#
        );
        let g = policy_only_grpc(
            rt,
            &[
                ("free", ALLOW_ALL),
                ("outsider", side),
                ("partial", &partial),
            ],
            &[
                ("free", Role::Write, &["free"]),
                ("outsider", Role::Write, &["outsider"]),
                ("partial", Role::Write, &["partial"]),
            ],
        );
        for (user, sql, allowed) in [
            ("free", "SELECT n FROM pay WHERE email = 'a'", true),
            ("outsider", "SELECT n FROM pay", false),
            ("outsider", "SELECT n FROM side", true),
            ("partial", "SELECT n FROM pay WHERE email = 'a'", false),
            ("partial", "SELECT n FROM pay WHERE n = 1", true),
        ] {
            let req = Request::new(QueryRequest {
                query: sql.into(),
                ..Default::default()
            });
            let code = run_as(&u_plat(user), Role::Write, g.explain_query(req)).await;
            assert_eq!(code == Code::Ok, allowed);
        }
    }
    async fn ask_meta(g: &GrpcRuntime, id: &UserId, c: &str) -> [Result<PayloadReply, Code>; 4] {
        let m = Request::new(ManifestRequest {
            collection: c.into(),
            ..Default::default()
        });
        let r = Role::Read;
        [
            reply_as(id, r, g.indexes(coll_req(c))).await,
            reply_as(id, r, g.declared_indexes(coll_req(c))).await,
            reply_as(id, r, g.operational_indexes(coll_req(c))).await,
            reply_as(id, r, g.manifest(m)).await,
        ]
    }
    async fn vec_codes(g: &GrpcRuntime, id: &UserId, c: &str) -> [Code; 2] {
        [
            run_as(
                id,
                Role::Read,
                g.inspect_native_vector_artifact(coll_req(c)),
            )
            .await,
            run_as(
                id,
                Role::Write,
                g.warmup_native_vector_artifact(coll_req(c)),
            )
            .await,
        ]
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn b161_grpc_collection_metadata_follows_the_collection_policy() {
        let dir = tempfile::tempdir().unwrap();
        let rt = RedDBRuntime::with_options(RedDBOptions::persistent(dir.path().join("b161.rdb")))
            .unwrap();
        for sql in [
            "CREATE TABLE b161_hidden (id INT)",
            "CREATE TABLE b161_open (id INT)",
            "CREATE INDEX b161_hidden_idx ON b161_hidden (id) USING BTREE",
            "CREATE INDEX b161_open_idx ON b161_open (id) USING BTREE",
        ] {
            rt.execute_query(sql).expect(sql);
        }
        rt.checkpoint().unwrap();
        let deny = r#"{"effect":"deny","actions":["*"],"resources":["collection:b161_hidden"]}"#;
        let g = policy_only_grpc(
            rt,
            &[("b161_allow", ALLOW_ALL), ("b161_deny", deny)],
            &[
                ("denied", Role::Read, &["b161_allow", "b161_deny"]),
                ("full", Role::Read, &["b161_allow"]),
            ],
        );
        let (h, r) = ("b161_hidden", Role::Read);
        for id in [
            u_plat("denied"),
            u_plat("nopolicy"),
            UserId::scoped("acme", "full"),
        ] {
            for rep in ask_meta(&g, &id, h).await {
                assert_eq!(rep.err(), Some(Code::PermissionDenied));
            }
            assert_eq!(vec_codes(&g, &id, h).await, [Code::PermissionDenied; 2]);
            for rep in ask_meta(&g, &id, "").await {
                assert!(!rep.unwrap().payload.contains(h));
            }
            let s1 = reply_as(&id, r, g.index_statuses(empty_req()))
                .await
                .unwrap();
            let s2 = reply_as(&id, r, g.index_attention(empty_req()))
                .await
                .unwrap();
            assert!(!s1.payload.contains(h) && !s2.payload.contains(h));
        }
        let full = u_plat("full");
        for name in [h, ""] {
            for rep in ask_meta(&g, &full, name).await {
                assert!(rep.unwrap().payload.contains(h));
            }
        }
        let s_full = reply_as(&full, r, g.index_statuses(empty_req()))
            .await
            .unwrap();
        let s_den = reply_as(&u_plat("denied"), r, g.index_statuses(empty_req()))
            .await
            .unwrap();
        assert!(s_full.payload.contains(h) && s_den.payload.contains("b161_open"));
        for code in vec_codes(&g, &full, h).await {
            assert_ne!(code, Code::PermissionDenied);
        }
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn b163_grpc_graph_calls_need_the_graph_privilege() {
        let rt = RedDBRuntime::mem();
        for sql in [
            "CREATE GRAPH b163_g",
            "INSERT INTO b163_g NODE (label, node_type) VALUES ('b163_label', 'person')",
        ] {
            rt.execute_query(sql).expect(sql);
        }
        let deny = format!(
            r#"{ALLOW_ALL},{{"effect":"deny","actions":["*"],"resources":["collection:b163_g"]}}"#
        );
        let g = policy_only_grpc(
            rt,
            &[("full", ALLOW_ALL), ("denied", &deny)],
            &[
                ("full", Role::Write, &["full"]),
                ("denied", Role::Write, &["denied"]),
            ],
        );
        let near = || json_req(r#"{"node":"b163_label","max_depth":1}"#);
        let walk = || json_req(r#"{"source":"b163_label","max_depth":1}"#);
        let path = |a: &str| {
            json_req(&format!(
                r#"{{"source":"b163_label","target":"b163_label","algorithm":"{a}"}}"#
            ))
        };
        let w = Role::Write;
        let ok = reply_as(&u_plat("full"), w, g.graph_neighborhood(near()))
            .await
            .unwrap();
        assert!(ok.payload.contains("b163_label"));
        assert!(reply_as(&u_plat("denied"), w, g.graph_neighborhood(near()))
            .await
            .is_err());
        for id in [u_plat("nopolicy"), UserId::scoped("acme", "full")] {
            let c1 = run_as(&id, w, g.graph_neighborhood(near())).await;
            let c2 = run_as(&id, w, g.graph_traverse(walk())).await;
            let c3 = run_as(&id, w, g.graph_shortest_path(path("bfs"))).await;
            let c4 = run_as(&id, w, g.graph_shortest_path(path("bidirectional_bfs"))).await;
            assert_eq!([c1, c2, c3, c4], [Code::PermissionDenied; 4]);
        }
    }
    #[tokio::test]
    async fn create_kv_stores_the_same_values_as_http() {
        let rt = RedDBRuntime::mem();
        let http = crate::server::RedDBServer::new(rt.clone());
        let g = RedDBGrpcServer::new(rt).grpc_runtime();
        let create = |payload_json: String| {
            g.create_kv(Request::new(JsonCreateRequest {
                collection: "items".into(),
                payload_json,
            }))
        };
        let put_http =
            |k: &str, body: String| http.handle_put_kv("items", k, body.into_bytes()).status;
        let stored = |k: &str| {
            g.entity_use_cases()
                .get_kv("items", k)
                .unwrap()
                .map(|(v, _)| v)
        };
        let json = |s: &str| Value::Json(s.as_bytes().to_vec());
        for (written, expected) in [
            ("0", Value::Integer(0)),
            ("42", Value::Integer(42)),
            ("-42", Value::Integer(-42)),
            ("2.0", Value::Integer(2)),
            ("9007199254740992", Value::Integer(9_007_199_254_740_992)),
            ("9007199254740993", Value::Integer(9_007_199_254_740_993)),
            ("-9007199254740993", Value::Integer(-9_007_199_254_740_993)),
            ("9223372036854775807", Value::Integer(i64::MAX)),
            ("-9223372036854775808", Value::Integer(i64::MIN)),
            ("9223372036854775809", json("9223372036854775809")),
            ("1e18", Value::Integer(1_000_000_000_000_000_000)),
            ("1e30", json("1e30")),
            ("1.5", Value::Float(1.5)),
            ("-1.5", Value::Float(-1.5)),
            ("1e-17", Value::Float(1e-17)),
            ("true", Value::Boolean(true)),
            ("false", Value::Boolean(false)),
            ("null", Value::Null),
            (r#""text""#, Value::text("text")),
            (r#""""#, Value::text("")),
            ("[]", json("[]")),
            (r#"[1,"a",null]"#, json(r#"[1,"a",null]"#)),
            ("{}", json("{}")),
            (r#"{"a":{"b":[1,2]}}"#, json(r#"{"a":{"b":[1,2]}}"#)),
        ] {
            let reply = create(format!(
                r#"{{"key":"grpc","value":{written},"tags":["t"]}}"#
            ))
            .await
            .expect(written);
            assert!(reply.into_inner().ok);
            let status = put_http("http", format!(r#"{{"value":{written},"tags":["t"]}}"#));
            assert!(status == 200 || status == 201);
            assert_eq!(stored("grpc"), Some(expected.clone()));
            assert_eq!(stored("http"), Some(expected));
        }
        create(r#"{"key":"no_value"}"#.to_string()).await.unwrap();
        assert_eq!(stored("no_value"), Some(Value::Null));
        for tags in [r#""red""#, "7", r#"["red",7]"#] {
            let err = create(format!(r#"{{"key":"tagged","value":1,"tags":{tags}}}"#))
                .await
                .expect_err(tags);
            assert_eq!(err.code(), Code::InvalidArgument);
            assert_eq!(
                put_http("tagged", format!(r#"{{"value":1,"tags":{tags}}}"#)),
                400
            );
            assert_eq!(stored("tagged"), None);
        }
    }
}
