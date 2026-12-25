/// Status for an endpoint that authorizes a named collection itself: a refusal
/// is reported as such instead of as an internal error.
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

impl GrpcRuntime {
    fn may_select_collection(&self, collection: &str) -> bool {
        self.runtime.caller_may_list_collection(collection)
    }

    /// Same rule as the HTTP `/physical/*` routes.
    fn require_platform_admin(&self) -> Result<(), Status> {
        if self.runtime.caller_is_platform_admin() {
            Ok(())
        } else {
            Err(Status::permission_denied("platform admin required"))
        }
    }

    /// Metadata of one named collection needs `select` on it.
    fn require_select_on_named(&self, collection: &str) -> Result<(), Status> {
        match none_if_empty(collection) {
            Some(collection) => self
                .runtime
                .check_collection_privilege(reddb_rql::ast::PolicyAction::Select, collection)
                .map_err(collection_access_status),
            None => Ok(()),
        }
    }

    /// Drop the entries of collections the caller may not select from. Entries
    /// without a collection describe the database and stay.
    fn retain_selectable<T>(&self, items: &mut Vec<T>, collection: impl Fn(&T) -> Option<&str>) {
        items.retain(|item| {
            collection(item).is_none_or(|collection| self.may_select_collection(collection))
        });
    }
}

/// Translate a shared `BatchOutcome` (HTTP-shaped JSON envelope) into
/// the typed gRPC reply or a `Status` with the row-pinpoint metadata
/// the brief asks for (`x-row-index`, `x-batch-error-code`). Used by
/// the `BatchInsert` RPC (issue #586 / slice 5 of #575).
///
/// Mapping (mirrors `BatchInsertError::http_status` / `code`):
/// * 2xx (`{"ok":true,"count":N}`) → `Ok(BatchInsertReply { ok, count })`.
/// * 413 / `BatchTooLarge` → `Status::resource_exhausted` (per the brief).
/// * anything else (`RowParseFailure`, `RowSchemaRejected`, …) →
///   `Status::failed_precondition` with the typed code + row index
///   echoed back as trailing metadata.
fn grpc_batch_outcome_to_reply(
    outcome: crate::server::handlers_entity::BatchOutcome,
) -> Result<Response<BatchInsertReply>, Status> {
    let body: JsonValue = crate::json::from_slice(&outcome.body)
        .map_err(|e| Status::internal(format!("batch outcome body not JSON: {e}")))?;
    if (200..300).contains(&outcome.status) {
        let count = body.get("count").and_then(JsonValue::as_u64).unwrap_or(0);
        return Ok(Response::new(BatchInsertReply { ok: true, count }));
    }
    let code = body
        .get("code")
        .and_then(JsonValue::as_str)
        .unwrap_or("BatchError")
        .to_string();
    let message = body
        .get("message")
        .and_then(JsonValue::as_str)
        .or_else(|| body.get("error").and_then(JsonValue::as_str))
        .unwrap_or("batch insert failed")
        .to_string();
    let row_index = body.get("row_index").and_then(JsonValue::as_u64);
    let mut status = match (outcome.status, code.as_str()) {
        (413, _) | (_, "BatchTooLarge") => Status::resource_exhausted(message),
        _ => Status::failed_precondition(message),
    };
    if let Ok(val) = code.parse() {
        status.metadata_mut().insert("x-batch-error-code", val);
    }
    if let Some(idx) = row_index {
        if let Ok(val) = idx.to_string().parse() {
            status.metadata_mut().insert("x-row-index", val);
        }
    }
    Err(status)
}

fn read_snapshot_sidecar(path: &std::path::Path) -> Result<Option<Vec<u8>>, Status> {
    if !path.exists() {
        return Ok(None);
    }
    std::fs::read(path)
        .map(Some)
        .map_err(|e| crate::grpc::control_support::internal_status(&e))
}

fn attach_basebackup_snapshot_fields(
    chunk: &mut reddb_wire::replication::BaseBackupChunk,
    manifest: &reddb_file::PrimaryReplicaBaseBackupManifest,
    parts_root: &std::path::Path,
    snapshot_offset: usize,
) -> Result<(), Status> {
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
        .map(|part| reddb_wire::replication::BaseBackupManifestChunk {
            ordinal: part.ordinal,
            snapshot_offset: part.snapshot_offset,
            bytes: part.bytes,
            checksum: u64::from(part.checksum),
            relative_path: part.relative_path.display().to_string(),
        })
        .collect();

    if let Some(part) = manifest
        .chunks
        .iter()
        .find(|part| part.snapshot_offset == snapshot_offset as u64)
    {
        let bytes = std::fs::read(parts_root.join(&part.relative_path))
            .map_err(|err| crate::grpc::control_support::internal_status(&err))?;
        manifest
            .verify_chunk_bytes(part, &bytes)
            .map_err(|err| crate::grpc::control_support::internal_status(&err))?;
        chunk.basebackup_chunk_ordinal = Some(part.ordinal);
        chunk.basebackup_chunk = Some(bytes);
    }
    Ok(())
}

fn replication_snapshot_token_lsn(token: &str) -> Option<u64> {
    let rest = token.strip_prefix("snapshot:")?;
    // Standard 5-field format: snapshot:<replica_id>:<lsn>:<bytes>:<uuid>
    // Legacy 4-field format:   snapshot:<replica_id>:<lsn>:<bytes>
    // Parse from the right so replica_id may legally contain ':' (e.g. host:port).
    let mut rparts = rest.rsplitn(4, ':');
    let last = rparts.next()?;
    let second_last = rparts.next()?;
    let third_last = rparts.next()?;
    if let Some(replica_id) = rparts.next() {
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
    let mut rparts3 = rest.rsplitn(3, ':');
    let bytes = rparts3.next()?;
    let lsn = rparts3.next()?;
    let replica_id = rparts3.next()?;
    if !replica_id.is_empty() && bytes.parse::<u64>().is_ok() {
        return lsn.parse().ok();
    }
    None
}

fn file_catchup_mode_to_wire(
    mode: reddb_file::ReplicaCatchupMode,
) -> reddb_wire::replication::CatchupMode {
    match mode {
        reddb_file::ReplicaCatchupMode::WalOnly => reddb_wire::replication::CatchupMode::Wal,
        reddb_file::ReplicaCatchupMode::BaseBackupThenWal => {
            reddb_wire::replication::CatchupMode::BaseBackupThenWal
        }
        reddb_file::ReplicaCatchupMode::Reclone => reddb_wire::replication::CatchupMode::Reclone,
    }
}

/// Parse an optional unsigned-integer replication snapshot control header
/// (issue #830 resumable transfer). Returns `Ok(None)` when the header is
/// absent so callers can fall back to whole-snapshot behaviour.
fn snapshot_metadata_usize(
    metadata: &tonic::metadata::MetadataMap,
    key: &str,
) -> Result<Option<usize>, Status> {
    let Some(value) = metadata.get(key) else {
        return Ok(None);
    };
    let raw = value
        .to_str()
        .map_err(|_| Status::invalid_argument(format!("{key} must be ascii")))?;
    raw.parse::<usize>()
        .map(Some)
        .map_err(|_| Status::invalid_argument(format!("{key} must be an unsigned integer")))
}

/// Parse an optional ASCII replication snapshot control header (issue #830).
fn snapshot_metadata_string(
    metadata: &tonic::metadata::MetadataMap,
    key: &str,
) -> Result<Option<String>, Status> {
    let Some(value) = metadata.get(key) else {
        return Ok(None);
    };
    value
        .to_str()
        .map(|value| Some(value.to_string()))
        .map_err(|_| Status::invalid_argument(format!("{key} must be ascii")))
}

fn ask_reply_from_runtime_result(result: &RuntimeQueryResult) -> Result<AskReply, Status> {
    let ask = ask_result_from_unified_result(&result.result)
        .ok_or_else(|| Status::internal("ASK runtime result did not contain an answer row"))?;
    let reply = crate::runtime::ai::grpc_ask_message::build(&ask);
    Ok(AskReply {
        answer: reply.answer,
        sources_flat_json: reply.sources_flat_json,
        citations: reply
            .citations
            .into_iter()
            .map(|citation| Citation {
                marker: citation.marker,
                urn: citation.urn,
            })
            .collect(),
        validation: Some(Validation {
            ok: reply.validation.ok,
            warnings: reply
                .validation
                .warnings
                .into_iter()
                .map(|item| ValidationItem {
                    kind: item.kind,
                    detail: item.detail,
                })
                .collect(),
            errors: reply
                .validation
                .errors
                .into_iter()
                .map(|item| ValidationItem {
                    kind: item.kind,
                    detail: item.detail,
                })
                .collect(),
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

fn ask_query_from_request(
    request: AskRequest,
    stream: bool,
) -> Result<reddb_rql::ast::AskQuery, Status> {
    if request.question.trim().is_empty() {
        return Err(Status::invalid_argument(
            "field 'question' must be a non-empty string",
        ));
    }

    Ok(reddb_rql::ast::AskQuery {
        explain: false,
        question: request.question,
        question_param: None,
        thread: None,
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
        plan_only: false,
        steps: None,
        budget_microusd: None,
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
    for token in answer_tokens {
        events.push(AskStreamEvent {
            event: Some(ask_stream_event::Event::AnswerToken(AskAnswerToken {
                text: token,
            })),
        });
    }
    events.push(AskStreamEvent {
        event: Some(ask_stream_event::Event::Validation(validation)),
    });
    Ok(events)
}

const WAL_STREAM_VERSION: u32 = 1;
const DEFAULT_WAL_STREAM_CHUNK_BYTES: usize = 1024 * 1024;

struct PreparedWalPull {
    primary: Arc<crate::replication::primary::PrimaryReplication>,
    replica_id: Option<String>,
    since_lsn: u64,
    max_count: usize,
    current_lsn: u64,
    oldest_available_lsn: Option<u64>,
    partial_resync: bool,
    partial_resync_count: u64,
    needs_rebootstrap: bool,
    invalidation_reason: Option<String>,
    catchup: Option<reddb_wire::replication::CatchupModeReply>,
}

async fn prepare_wal_pull(
    grpc: &GrpcRuntime,
    open: reddb_wire::replication::WalStreamOpen,
    routing_endpoints: Option<reddb_wire::routing::RoutingEndpoints>,
) -> Result<PreparedWalPull, Status> {
    let primary = grpc
        .runtime
        .primary_replication()
        .ok_or_else(|| Status::failed_precondition("this instance is not a replication primary"))?;
    let handshake = crate::replication::StreamHandshake::new(
        open.replica_id.as_deref().unwrap_or("<anonymous>"),
        open.term,
    );
    match grpc
        .runtime
        .term_fence()
        .classify(crate::replication::FenceBoundary::Handshake, handshake.term)
        .map_err(|err| crate::grpc::control_support::internal_status(&err))?
    {
        crate::replication::FenceVerdict::Fenced(err) => {
            return Err(Status::failed_precondition(err.to_string()));
        }
        crate::replication::FenceVerdict::Adopt { new_term } => {
            return Err(Status::failed_precondition(format!(
                "replication stream term {new_term} is ahead of primary term {}",
                grpc.runtime.current_replication_term()
            )));
        }
        crate::replication::FenceVerdict::Admit { .. } => {}
    }

    let mut since_lsn = open.since_lsn;
    let max_count = open.max_count.min(
        grpc.runtime
            .db()
            .options()
            .replication
            .max_batch_size
            .max(1),
    );
    let await_timeout_ms = open.await_timeout_ms.clamp(1, 30_000);
    let mut current_lsn = primary.current_logical_lsn();
    let mut oldest_available_lsn = primary
        .logical_wal_spool
        .as_ref()
        .and_then(|spool| spool.oldest_lsn().ok().flatten())
        .or_else(|| primary.wal_buffer.oldest_lsn());
    let installed_snapshot_token = open.installed_snapshot_token;
    let replica_id = open.replica_id;
    let mut partial_resync = false;

    if let Some(id) = &replica_id {
        primary.ensure_replica_registered(id, since_lsn);
        primary
            .accept_replica_rebootstrap_snapshot(id, installed_snapshot_token.as_deref(), since_lsn)
            .map_err(|error| Status::failed_precondition(error.to_string()))?;
        if let Some(endpoints) = routing_endpoints {
            grpc.runtime.register_routing_endpoints(id, endpoints);
        }
        match primary.plan_replica_resume(id, since_lsn, oldest_available_lsn) {
            crate::replication::primary::ResumeMode::FullRebootstrap { cause } => {
                primary.set_replica_rebootstrapping(id, true);
                let available_from_lsn = oldest_available_lsn.unwrap_or(current_lsn);
                let partial_resync_count = primary.partial_resync_count();
                let catchup = grpc
                    .runtime
                    .primary_replica_catchup_mode(available_from_lsn, since_lsn)
                    .map_err(to_status)?
                    .map(|mode| reddb_wire::replication::CatchupModeReply {
                        mode: file_catchup_mode_to_wire(mode),
                        available_from_lsn: Some(available_from_lsn),
                        replica_lsn: Some(since_lsn),
                        reason: Some(cause.as_str().to_string()),
                    });
                return Ok(PreparedWalPull {
                    primary,
                    replica_id,
                    since_lsn,
                    max_count,
                    current_lsn,
                    oldest_available_lsn,
                    partial_resync: false,
                    partial_resync_count,
                    needs_rebootstrap: true,
                    invalidation_reason: Some(cause.as_str().to_string()),
                    catchup,
                });
            }
            crate::replication::primary::ResumeMode::PartialResync { resume_lsn } => {
                since_lsn = resume_lsn;
                partial_resync = true;
            }
        }
    }

    if open.await_data && current_lsn <= since_lsn {
        let timeout = std::time::Duration::from_millis(await_timeout_ms);
        primary.await_logical_lsn_after(since_lsn, timeout).await;
        current_lsn = primary.current_logical_lsn();
        oldest_available_lsn = primary
            .logical_wal_spool
            .as_ref()
            .and_then(|spool| spool.oldest_lsn().ok().flatten())
            .or_else(|| primary.wal_buffer.oldest_lsn());
    }

    let partial_resync_count = primary.partial_resync_count();

    Ok(PreparedWalPull {
        primary,
        replica_id,
        since_lsn,
        max_count,
        current_lsn,
        oldest_available_lsn,
        partial_resync,
        partial_resync_count,
        needs_rebootstrap: false,
        invalidation_reason: None,
        catchup: None,
    })
}

fn try_read_wal_records_from_ram(
    primary: &crate::replication::primary::PrimaryReplication,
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
    primary: &crate::replication::primary::PrimaryReplication,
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
            .map_err(|error| crate::grpc::control_support::internal_status(&error))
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
    primary: &Arc<crate::replication::primary::PrimaryReplication>,
    since_lsn: u64,
    max_count: usize,
    max_payload_bytes: usize,
) -> Result<Vec<(u64, bytes::Bytes)>, Status> {
    let mut records = if let Some(records) =
        try_read_wal_records_from_ram(primary, since_lsn, max_count, max_payload_bytes)
    {
        records
    } else {
        let primary_for_read = Arc::clone(primary);
        grpc_spawn_blocking_admitted(runtime, &primary.wal_read_admission, move || {
            read_wal_records_bounded(&primary_for_read, since_lsn, max_count, max_payload_bytes)
        })
        .await??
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
    let lsn_len = if lsn == 0 {
        0
    } else {
        1 + prost::encoding::encoded_len_varint(lsn)
    };
    let data_len = if payload_len == 0 {
        0
    } else {
        1 + prost::length_delimiter_len(payload_len) + payload_len
    };
    lsn_len + data_len
}

/// Take the records that fit in `max_chunk_bytes`. A record is never split, so
/// one that needs more is sent alone, up to `max_message_bytes`.
fn take_wal_stream_chunk(
    metadata: &GrpcWalStreamChunk,
    records: &mut std::collections::VecDeque<(u64, bytes::Bytes)>,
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

fn grpc_wal_catchup(
    catchup: Option<&reddb_wire::replication::CatchupModeReply>,
) -> Option<GrpcWalCatchup> {
    catchup.map(|catchup| GrpcWalCatchup {
        mode: catchup.mode.as_str().to_string(),
        available_from_lsn: catchup.available_from_lsn,
        replica_lsn: catchup.replica_lsn,
        reason: catchup.reason.clone(),
    })
}

pub(crate) fn wire_wal_catchup(
    catchup: Option<GrpcWalCatchup>,
) -> Result<Option<reddb_wire::replication::CatchupModeReply>, Status> {
    catchup
        .map(|catchup| {
            let mode = reddb_wire::replication::CatchupMode::parse(&catchup.mode)
                .ok_or_else(|| Status::data_loss("primary returned an unknown catchup mode"))?;
            Ok(reddb_wire::replication::CatchupModeReply {
                mode,
                available_from_lsn: catchup.available_from_lsn,
                replica_lsn: catchup.replica_lsn,
                reason: catchup.reason,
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
            reddb_wire::routing::routing_endpoint(&protocol, &address)
                .map(|normalized| (protocol, normalized))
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
        Arc<crate::replication::primary::PrimaryReplication>,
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
    let requested_chunk_bytes = usize::try_from(request.max_chunk_bytes)
        .map_err(|_| Status::invalid_argument("max_chunk_bytes is too large"))?;
    let max_chunk_bytes = if requested_chunk_bytes == 0 {
        DEFAULT_WAL_STREAM_CHUNK_BYTES.min(server_budget)
    } else {
        requested_chunk_bytes.min(server_budget)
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
    let open = reddb_wire::replication::WalStreamOpen {
        since_lsn: request.since_lsn,
        max_count,
        replica_id: request.replica_id.filter(|id| !id.is_empty()),
        installed_snapshot_token: request
            .installed_snapshot_token
            .filter(|token| !token.is_empty()),
        term: open_term,
        await_data,
        await_timeout_ms: request.await_timeout_ms,
    };
    let routing_endpoints = validated_routing_endpoints(request.routing_endpoints);
    let routing_endpoints = (!routing_endpoints.is_empty()).then_some(routing_endpoints);
    let prepared = prepare_wal_pull(grpc, open, routing_endpoints).await?;
    let primary_endpoints: std::collections::HashMap<String, String> =
        grpc.runtime.routing_endpoints().into_iter().collect();
    let catchup = grpc_wal_catchup(prepared.catchup.as_ref());
    let mut metadata_probe = GrpcWalStreamChunk {
        version: WAL_STREAM_VERSION,
        records: Vec::new(),
        current_lsn: prepared.current_lsn,
        oldest_available_lsn: prepared.oldest_available_lsn,
        partial_resync: prepared.partial_resync,
        partial_resync_count: prepared.partial_resync_count,
        needs_rebootstrap: prepared.needs_rebootstrap,
        invalidation_reason: prepared.invalidation_reason.clone(),
        catchup: catchup.clone(),
        primary_endpoints: primary_endpoints.clone(),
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
    let mut pending = std::collections::VecDeque::from(first_records);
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
        let mut next_chunk = first_chunk;
        loop {
            let sent_count = next_chunk.records.len();
            let max_sent_lsn = next_chunk.records.last().map(|record| record.lsn);
            let is_rebootstrap = next_chunk.needs_rebootstrap;
            let Ok(permit) = tx.reserve().await else {
                return;
            };
            permit.send(Ok(next_chunk));
            if let (Some(replica_id), Some(lsn)) = (&replica_id, max_sent_lsn) {
                primary.note_replica_pull(replica_id, lsn);
            }
            if sent_count == 0 || is_rebootstrap {
                return;
            }
            since_lsn = max_sent_lsn.unwrap_or(since_lsn);
            remaining_count = remaining_count.saturating_sub(sent_count);
            if remaining_count == 0 {
                if !await_data {
                    return;
                }
                remaining_count = batch_max_count;
            }
            if pending.is_empty() {
                let fetched = match read_wal_records_fast_or_blocking(
                    &runtime,
                    &primary,
                    since_lsn,
                    remaining_count,
                    max_payload_bytes,
                )
                .await
                {
                    Ok(records) => records,
                    Err(error) => {
                        let _ = tx.send(Err(error)).await;
                        return;
                    }
                };
                pending = std::collections::VecDeque::from(fetched);
                if pending.is_empty() {
                    if !await_data {
                        return;
                    }
                    tokio::select! {
                        _ = tx.closed() => return,
                        _ = primary.await_logical_lsn_after(since_lsn, await_timeout) => {}
                    }
                    if tx.is_closed() {
                        return;
                    }
                    // B-39: Never park on `tokio::time::timeout(150 µs)` (Tokio's
                    // 1 ms timer wheel rounds sub-ms timeouts into 1–2 ms stalls
                    // on every concurrent wave). Wave-fused outbox publication in
                    // `transactional_replication.rs` already publishes all sibling
                    // commits from the same `.rdb` fsync in one batch; a single
                    // zero-timer cooperative yield absorbs any immediately-ready
                    // publication without stalling on a timer.
                    if runtime.has_inflight_primary_outboxes() {
                        tokio::task::yield_now().await;
                    }
                    if primary.is_demoted() {
                        let _ = tx
                            .send(Err(Status::failed_precondition(
                                "replication primary demoted",
                            )))
                            .await;
                        return;
                    }
                    if runtime.current_replication_term() != open_term {
                        let _ = tx
                            .send(Err(Status::failed_precondition(format!(
                                "replication stream term {open_term} no longer matches primary term {}",
                                runtime.current_replication_term()
                            ))))
                            .await;
                        return;
                    }
                    let current_lsn = primary.current_logical_lsn();
                    let oldest_available_lsn = primary
                        .logical_wal_spool
                        .as_ref()
                        .and_then(|spool| spool.oldest_lsn().ok().flatten())
                        .or_else(|| primary.wal_buffer.oldest_lsn());
                    metadata_probe.current_lsn = current_lsn;
                    metadata_probe.oldest_available_lsn = oldest_available_lsn;
                    metadata_probe.partial_resync_count = primary.partial_resync_count();
                    if let Some(id) = &replica_id {
                        if let Some(cause) =
                            primary.slot_rebootstrap_reason(id, since_lsn, oldest_available_lsn)
                        {
                            primary.set_replica_rebootstrapping(id, true);
                            let available_from_lsn = oldest_available_lsn.unwrap_or(current_lsn);
                            let catchup = runtime
                                .primary_replica_catchup_mode(available_from_lsn, since_lsn)
                                .ok()
                                .flatten()
                                .map(|mode| reddb_wire::replication::CatchupModeReply {
                                    mode: file_catchup_mode_to_wire(mode),
                                    available_from_lsn: Some(available_from_lsn),
                                    replica_lsn: Some(since_lsn),
                                    reason: Some(cause.as_str().to_string()),
                                });
                            metadata_probe.needs_rebootstrap = true;
                            metadata_probe.invalidation_reason = Some(cause.as_str().to_string());
                            metadata_probe.catchup = grpc_wal_catchup(catchup.as_ref());
                            next_chunk = metadata_probe.clone();
                            continue;
                        }
                    }
                    if current_lsn <= since_lsn {
                        return;
                    }
                    let fetched = match read_wal_records_fast_or_blocking(
                        &runtime,
                        &primary,
                        since_lsn,
                        remaining_count,
                        max_payload_bytes,
                    )
                    .await
                    {
                        Ok(records) => records,
                        Err(error) => {
                            let _ = tx.send(Err(error)).await;
                            return;
                        }
                    };
                    pending = std::collections::VecDeque::from(fetched);
                    if pending.is_empty() {
                        return;
                    }
                } else {
                    metadata_probe.current_lsn = primary.current_logical_lsn();
                    metadata_probe.oldest_available_lsn = primary
                        .logical_wal_spool
                        .as_ref()
                        .and_then(|spool| spool.oldest_lsn().ok().flatten())
                        .or_else(|| primary.wal_buffer.oldest_lsn());
                }
            }
            next_chunk = match take_wal_stream_chunk(
                &metadata_probe,
                &mut pending,
                max_chunk_bytes,
                server_budget,
            ) {
                Ok(chunk) => chunk,
                Err(error) => {
                    let _ = tx.send(Err(error)).await;
                    return;
                }
            };
        }
    });

    Ok((rx, primary_for_caller, replica_id_for_caller))
}

#[tonic::async_trait]
impl RedDb for GrpcRuntime {
    type KvWatchStream =
        Pin<Box<dyn tokio_stream::Stream<Item = Result<KvWatchEvent, Status>> + Send + 'static>>;
    type AskStreamStream =
        Pin<Box<dyn tokio_stream::Stream<Item = Result<AskStreamEvent, Status>> + Send + 'static>>;
    type StreamWalRecordsStream = Pin<
        Box<dyn tokio_stream::Stream<Item = Result<GrpcWalStreamChunk, Status>> + Send + 'static>,
    >;
    type StreamWalBidiStream = Pin<
        Box<dyn tokio_stream::Stream<Item = Result<GrpcWalStreamChunk, Status>> + Send + 'static>,
    >;

    async fn health(&self, request: Request<Empty>) -> Result<Response<HealthReply>, Status> {
        if request
            .metadata()
            .get(HEALTH_PROBE)
            .is_some_and(|value| value == "live")
        {
            // Match GET /health/live. Building the full catalogue and runtime
            // diagnostics can outlast the probe deadline just after recovery.
            return Ok(Response::new(HealthReply {
                healthy: true,
                state: "alive".into(),
                checked_at_unix_ms: crate::health::HealthReport::healthy().checked_at_unix_ms
                    as u64,
            }));
        }
        let report = self.native_use_cases().health();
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

    async fn kv_watch(
        &self,
        request: Request<KvWatchRequest>,
    ) -> Result<Response<Self::KvWatchStream>, Status> {
        let account = self.caller_account(&request);
        let req = request.into_inner();
        if req.collection.trim().is_empty() || req.key.trim().is_empty() {
            return Err(Status::invalid_argument("collection and key are required"));
        }
        self.runtime
            .check_collection_privilege(reddb_rql::ast::PolicyAction::Select, &req.collection)
            .map_err(to_status)?;

        let runtime = self.runtime.clone();
        let collection = req.collection;
        let (key, prefix) = req
            .key
            .strip_suffix(".*")
            .map(|prefix| (prefix.to_string(), true))
            .unwrap_or((req.key, false));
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
                // Wait for a slow client first. The changes are then sent
                // right after the checks. Also ends when the client is gone.
                let Ok(mut room) = tx.reserve_many(BATCH).await else {
                    return;
                };
                // The right to read comes last: every change in the batch is
                // older than this check. Row policies are part of the read.
                let batch =
                    crate::runtime::execution_context::with_snapshot_bundle(&bundle, || {
                        let batch = if prefix {
                            runtime.kv_watch_batch_since_prefix(&collection, &key, cursor, BATCH)
                        } else {
                            runtime.kv_watch_batch_since(&collection, &key, cursor, BATCH)
                        }?;
                        runtime
                            .check_collection_privilege(
                                reddb_rql::ast::PolicyAction::Select,
                                &collection,
                            )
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
                    let reply = KvWatchEvent {
                        key: event.key,
                        op: event.op.as_str().to_string(),
                        before_json: crate::json::to_string(
                            &event.before.unwrap_or(crate::json::Value::Null),
                        )
                        .unwrap_or_else(|_| "null".to_string()),
                        after_json: crate::json::to_string(
                            &event.after.unwrap_or(crate::json::Value::Null),
                        )
                        .unwrap_or_else(|_| "null".to_string()),
                        lsn: event.lsn,
                        committed_at: event.committed_at,
                        dropped_event_count: event.dropped_event_count,
                    };
                    slot.send(Ok(reply));
                }
                if idle {
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
            }
        });

        Ok(Response::new(catalog_dispatch::account_stream(account, rx)))
    }

    async fn ready(&self, _request: Request<Empty>) -> Result<Response<HealthReply>, Status> {
        let report = self.native_use_cases().health();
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

    async fn catalog_readiness(
        &self,
        _request: Request<Empty>,
    ) -> Result<Response<PayloadReply>, Status> {
        let native = self.native_use_cases();
        let readiness = native.readiness();
        let health = native.health();
        let authority = native.physical_authority_status();
        Ok(Response::new(json_payload_reply(
            crate::presentation::ops_json::catalog_readiness_json(
                readiness.query,
                readiness.write,
                readiness.repair,
                &health,
                &authority,
            ),
        )))
    }

    async fn deployment_profiles(
        &self,
        request: Request<DeploymentProfileRequest>,
    ) -> Result<Response<PayloadReply>, Status> {
        let profile = {
            let profile = request.into_inner().profile;
            let normalized = profile.trim().to_lowercase();
            grpc_deployment_profile_from_token(&normalized)
        };
        let payload = match profile {
        Some(profile) => crate::presentation::deployment_json::deployment_profile_json(
            match profile {
                GrpcDeploymentProfile::Embedded => crate::presentation::deployment_json::DeploymentProfileView::Embedded,
                GrpcDeploymentProfile::Server => crate::presentation::deployment_json::DeploymentProfileView::Server,
                GrpcDeploymentProfile::Serverless => crate::presentation::deployment_json::DeploymentProfileView::Serverless,
            },
        ),
        None => crate::presentation::deployment_json::deployment_profiles_catalog_json(
            &[
                crate::presentation::deployment_json::DeploymentProfileView::Embedded,
                crate::presentation::deployment_json::DeploymentProfileView::Server,
                crate::presentation::deployment_json::DeploymentProfileView::Serverless,
            ],
            "Call DeploymentProfiles with profile='serverless' for the exact serverless contract.",
        ),
    };
        Ok(Response::new(json_payload_reply(payload)))
    }

    async fn stats(&self, _request: Request<Empty>) -> Result<Response<StatsReply>, Status> {
        let stats = self.runtime.stats_for_caller();
        // The message has no value for "left out", so such a count is 0.
        let count = |count: usize| match count {
            crate::catalog::COUNT_LEFT_OUT => 0,
            count => count as u64,
        };
        Ok(Response::new(StatsReply {
            collection_count: stats.store.collection_count as u64,
            total_entities: count(stats.store.total_entities),
            total_memory_bytes: stats.store.total_memory_bytes as u64,
            cross_ref_count: count(stats.store.cross_ref_count),
            active_connections: stats.active_connections as u64,
            idle_connections: stats.idle_connections as u64,
            total_checkouts: stats.total_checkouts,
            paged_mode: stats.paged_mode,
            started_at_unix_ms: stats.started_at_unix_ms as u64,
        }))
    }

    async fn collections(
        &self,
        _request: Request<Empty>,
    ) -> Result<Response<CollectionsReply>, Status> {
        let mut collections = self.runtime.db().collections();
        self.retain_selectable(&mut collections, |name| Some(name.as_str()));
        Ok(Response::new(CollectionsReply { collections }))
    }

    async fn collection_readiness(
        &self,
        _request: Request<Empty>,
    ) -> Result<Response<PayloadReply>, Status> {
        let catalog = self.runtime.catalog_for_caller();
        Ok(Response::new(json_payload_reply(
            crate::presentation::catalog_json::catalog_collection_readiness_json(
                &catalog.collections,
            ),
        )))
    }

    async fn collection_attention(
        &self,
        _request: Request<Empty>,
    ) -> Result<Response<PayloadReply>, Status> {
        Ok(Response::new(json_payload_reply(
            crate::presentation::catalog_json::catalog_collection_attention_json(
                &self.runtime.collection_attention(),
            ),
        )))
    }

    async fn catalog_attention_summary(
        &self,
        _request: Request<Empty>,
    ) -> Result<Response<PayloadReply>, Status> {
        Ok(Response::new(json_payload_reply(
            crate::presentation::catalog_json::catalog_attention_summary_json(
                &self.runtime.catalog_attention_summary(),
            ),
        )))
    }

    async fn serverless_attach(
        &self,
        request: Request<JsonPayloadRequest>,
    ) -> Result<Response<PayloadReply>, Status> {
        let payload = parse_json_payload_allow_empty(&request.into_inner().payload_json)?;
        let required = grpc_parse_serverless_readiness_requirements(&payload)
            .map_err(Status::invalid_argument)?;
        self.native_use_cases()
            .validate_current_serverless_generation()
            .map_err(to_status)?;
        let readiness = self.native_use_cases().readiness();
        let (query_ready, write_ready, repair_ready) = (
            readiness.query_serverless,
            readiness.write_serverless,
            readiness.repair_serverless,
        );
        let missing = crate::application::serverless_payload::missing_serverless_readiness(
            &required,
            query_ready,
            write_ready,
            repair_ready,
        );
        Ok(Response::new(json_payload_reply(
            crate::presentation::serverless_json::serverless_attach_json(
                &required,
                &missing,
                query_ready,
                write_ready,
                repair_ready,
                grpc_serverless_readiness_summary_to_json(
                    query_ready,
                    write_ready,
                    repair_ready,
                    &self.native_use_cases().health(),
                    &self.native_use_cases().physical_authority_status(),
                ),
            ),
        )))
    }

    async fn serverless_warmup(
        &self,
        request: Request<JsonPayloadRequest>,
    ) -> Result<Response<PayloadReply>, Status> {
        let payload = parse_json_payload_allow_empty(&request.into_inner().payload_json)?;

        let force = json_bool_field(&payload, "force").unwrap_or(false);
        let dry_run = json_bool_field(&payload, "dry_run").unwrap_or(false);
        let scopes =
            grpc_parse_serverless_warmup_scopes(&payload).map_err(Status::invalid_argument)?;
        let readiness = self.native_use_cases().readiness();
        let (query_ready, write_ready, repair_ready) = (
            readiness.query_serverless,
            readiness.write_serverless,
            readiness.repair_serverless,
        );
        let missing =
            crate::application::serverless_payload::missing_serverless_warmup_preconditions(
                dry_run,
                query_ready,
                write_ready,
                repair_ready,
            );
        if !missing.is_empty() {
            return Err(Status::failed_precondition(format!(
                "warmup precondition not met: {}",
                missing.join(", ")
            )));
        }
        self.native_use_cases()
            .validate_current_serverless_generation()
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

        let mut ready_indexes = Vec::new();
        let mut failed_indexes = Vec::new();
        let mut ready_graph = Vec::new();
        let mut failed_graph = Vec::new();
        let mut ready_jobs = Vec::new();
        let mut failed_jobs = Vec::new();
        let mut native_artifacts = None;
        let mut failures = Vec::new();

        if !dry_run {
            for name in &plan.indexes {
                match self.admin_use_cases().warmup_index(name) {
                    Ok(index) => {
                        ready_indexes.push(crate::presentation::admin_json::index_json(&index))
                    }
                    Err(err) => {
                        let mut failure = Map::new();
                        failure.insert("kind".to_string(), JsonValue::String("index".to_string()));
                        failure.insert("name".to_string(), JsonValue::String(name.clone()));
                        failure.insert("error".to_string(), JsonValue::String(err.to_string()));
                        let failure = JsonValue::Object(failure);
                        failed_indexes.push(failure.clone());
                        failures.push(failure);
                    }
                }
            }

            for name in &plan.graph_projections {
                if let Err(err) = self
                    .admin_use_cases()
                    .mark_graph_projection_materializing(name)
                {
                    let mut failure = Map::new();
                    failure.insert(
                        "kind".to_string(),
                        JsonValue::String("graph_projection".to_string()),
                    );
                    failure.insert("name".to_string(), JsonValue::String(name.clone()));
                    failure.insert("error".to_string(), JsonValue::String(err.to_string()));
                    let failure = JsonValue::Object(failure);
                    failed_graph.push(failure.clone());
                    failures.push(failure);
                    continue;
                }

                match self.admin_use_cases().materialize_graph_projection(name) {
                    Ok(projection) => ready_graph.push(
                        crate::presentation::admin_json::graph_projection_json(&projection),
                    ),
                    Err(err) => {
                        let _ = self.admin_use_cases().fail_graph_projection(name);
                        let mut failure = Map::new();
                        failure.insert(
                            "kind".to_string(),
                            JsonValue::String("graph_projection".to_string()),
                        );
                        failure.insert("name".to_string(), JsonValue::String(name.clone()));
                        failure.insert("error".to_string(), JsonValue::String(err.to_string()));
                        let failure = JsonValue::Object(failure);
                        failed_graph.push(failure.clone());
                        failures.push(failure);
                    }
                }
            }

            for job in &plan.analytics_jobs {
                let metadata = crate::application::graph_payload::analytics_metadata(vec![(
                    "source",
                    "serverless_warmup".to_string(),
                )]);
                match self.admin_use_cases().queue_analytics_job(
                    job.kind.clone(),
                    job.projection.clone(),
                    metadata,
                ) {
                    Ok(job) => ready_jobs.push(analytics_job_json(&job)),
                    Err(err) => {
                        let mut failure = Map::new();
                        failure.insert(
                            "kind".to_string(),
                            JsonValue::String("analytics_job".to_string()),
                        );
                        failure.insert(
                            "id".to_string(),
                            JsonValue::String(match &job.projection {
                                Some(projection) => format!("{}:{}", job.kind, projection),
                                None => job.kind.clone(),
                            }),
                        );
                        failure.insert("error".to_string(), JsonValue::String(err.to_string()));
                        let failure = JsonValue::Object(failure);
                        failed_jobs.push(failure.clone());
                        failures.push(failure);
                    }
                }
            }

            if plan.includes_native_artifacts {
                match self.native_use_cases().warmup_vector_artifacts() {
                    Ok(batch) => {
                        native_artifacts = Some(JsonValue::Object({
                            let mut object = Map::new();
                            object.insert(
                                "status".to_string(),
                                JsonValue::String("executed".to_string()),
                            );
                            object.insert(
                            "batch".to_string(),
                            crate::presentation::native_state_json::native_vector_artifact_batch_json(
                                &batch,
                            ),
                        );
                            object
                        }));
                    }
                    Err(err) => {
                        let mut failure = Map::new();
                        failure.insert(
                            "kind".to_string(),
                            JsonValue::String("native_artifacts".to_string()),
                        );
                        failure.insert("error".to_string(), JsonValue::String(err.to_string()));
                        let failure = JsonValue::Object(failure);
                        failures.push(failure);
                    }
                };
            }
        }

        if native_artifacts.is_none() && plan.includes_native_artifacts {
            let status = if dry_run { "not_executed" } else { "failed" };
            native_artifacts = Some(JsonValue::Object({
                let mut object = Map::new();
                object.insert("status".to_string(), JsonValue::String(status.to_string()));
                object.insert(
                    "error".to_string(),
                    JsonValue::String(if dry_run {
                        "dry_run".to_string()
                    } else {
                        "warmup failed".to_string()
                    }),
                );
                object
            }));
        }

        let mut object = Map::new();
        object.insert("dry_run".to_string(), JsonValue::Bool(dry_run));
        object.insert("force".to_string(), JsonValue::Bool(force));
        object.insert(
            "plan".to_string(),
            crate::presentation::serverless_json::serverless_warmup_plan_json(&plan),
        );
        object.insert(
            "results".to_string(),
            JsonValue::Object({
                let mut object = Map::new();
                object.insert("indexes_ready".to_string(), JsonValue::Array(ready_indexes));
                object.insert(
                    "indexes_failed".to_string(),
                    JsonValue::Array(failed_indexes),
                );
                object.insert(
                    "graph_projections_ready".to_string(),
                    JsonValue::Array(ready_graph),
                );
                object.insert(
                    "graph_projections_failed".to_string(),
                    JsonValue::Array(failed_graph),
                );
                object.insert(
                    "analytics_jobs_queued".to_string(),
                    JsonValue::Array(ready_jobs),
                );
                object.insert(
                    "analytics_jobs_failed".to_string(),
                    JsonValue::Array(failed_jobs),
                );
                object.insert(
                    "native_artifacts".to_string(),
                    native_artifacts.unwrap_or(JsonValue::Null),
                );
                object
            }),
        );
        object.insert(
            "readiness".to_string(),
            grpc_serverless_readiness_summary_to_json(
                query_ready,
                write_ready,
                repair_ready,
                &self.native_use_cases().health(),
                &self.native_use_cases().physical_authority_status(),
            ),
        );
        object.insert("ok".to_string(), JsonValue::Bool(failures.is_empty()));
        if !failures.is_empty() {
            object.insert("failures".to_string(), JsonValue::Array(failures));
        }
        Ok(Response::new(json_payload_reply(JsonValue::Object(object))))
    }

    async fn serverless_reclaim(
        &self,
        request: Request<JsonPayloadRequest>,
    ) -> Result<Response<PayloadReply>, Status> {
        let payload = parse_json_payload_allow_empty(&request.into_inner().payload_json)?;
        let dry_run = json_bool_field(&payload, "dry_run").unwrap_or(false);
        let operations =
            grpc_parse_serverless_reclaim_operations(&payload).map_err(Status::invalid_argument)?;
        let readiness = self.native_use_cases().readiness();
        let repair_ready = readiness.repair_serverless;
        if !dry_run && !operations.is_empty() && !repair_ready {
            return Err(Status::failed_precondition(
                "reclaim precondition not met: repair",
            ));
        }

        let mut executed = Vec::new();
        let mut failures = Vec::new();

        if !dry_run {
            for operation in &operations {
                let mut result = Map::new();
                result.insert(
                    "operation".to_string(),
                    JsonValue::String(operation.clone()),
                );
                match operation.as_str() {
                    "maintenance" => match self.native_use_cases().run_maintenance() {
                        Ok(()) => {
                            result.insert("ok".to_string(), JsonValue::Bool(true));
                        }
                        Err(err) => {
                            result.insert("ok".to_string(), JsonValue::Bool(false));
                            result.insert("error".to_string(), JsonValue::String(err.to_string()));
                            failures.push(format!("{operation}: {}", err));
                        }
                    },
                    "retention" => match self.native_use_cases().apply_retention_policy() {
                        Ok(()) => {
                            result.insert("ok".to_string(), JsonValue::Bool(true));
                        }
                        Err(err) => {
                            result.insert("ok".to_string(), JsonValue::Bool(false));
                            result.insert("error".to_string(), JsonValue::String(err.to_string()));
                            failures.push(format!("{operation}: {}", err));
                        }
                    },
                    "checkpoint" => match self.native_use_cases().checkpoint() {
                        Ok(()) => {
                            result.insert("ok".to_string(), JsonValue::Bool(true));
                        }
                        Err(err) => {
                            result.insert("ok".to_string(), JsonValue::Bool(false));
                            result.insert("error".to_string(), JsonValue::String(err.to_string()));
                            failures.push(format!("{operation}: {}", err));
                        }
                    },
                    "ec_consolidate" => match self.runtime.db().ec_consolidate_all() {
                        Ok(applied) => {
                            result.insert("ok".to_string(), JsonValue::Bool(true));
                            result.insert(
                                "transactions_applied".to_string(),
                                JsonValue::Number(applied as f64),
                            );
                        }
                        Err(err) => {
                            result.insert("ok".to_string(), JsonValue::Bool(false));
                            result.insert("error".to_string(), JsonValue::String(err.to_string()));
                            failures.push(format!("{operation}: {}", err));
                        }
                    },
                    _ => {}
                }
                executed.push(JsonValue::Object(result));
            }
        }

        let mut object = Map::new();
        object.insert("dry_run".to_string(), JsonValue::Bool(dry_run));
        object.insert(
            "operations".to_string(),
            JsonValue::Array(
                operations
                    .iter()
                    .map(|op| JsonValue::String(op.clone()))
                    .collect(),
            ),
        );
        object.insert(
            "results".to_string(),
            JsonValue::Object({
                let mut object = Map::new();
                if dry_run {
                    object.insert(
                        "status".to_string(),
                        JsonValue::String("not_executed".to_string()),
                    );
                } else {
                    object.insert("executed".to_string(), JsonValue::Array(executed));
                    object.insert(
                        "failure_count".to_string(),
                        JsonValue::Number(failures.len() as f64),
                    );
                }
                object
            }),
        );
        object.insert(
            "readiness".to_string(),
            grpc_serverless_readiness_summary_to_json(
                readiness.query_serverless,
                readiness.write_serverless,
                readiness.repair_serverless,
                &self.native_use_cases().health(),
                &self.native_use_cases().physical_authority_status(),
            ),
        );
        object.insert("ok".to_string(), JsonValue::Bool(failures.is_empty()));
        Ok(Response::new(json_payload_reply(JsonValue::Object(object))))
    }
    async fn catalog_consistency(
        &self,
        _request: Request<Empty>,
    ) -> Result<Response<PayloadReply>, Status> {
        Ok(Response::new(json_payload_reply(
            crate::presentation::catalog_json::catalog_consistency_json(
                &self.runtime.catalog_consistency_report(),
            ),
        )))
    }

    async fn physical_metadata(
        &self,
        _request: Request<Empty>,
    ) -> Result<Response<PayloadReply>, Status> {
        self.require_platform_admin()?;
        let metadata = self
            .native_use_cases()
            .physical_metadata()
            .map_err(to_status)?;
        let payload =
            json_to_string(&metadata.to_json_value()).unwrap_or_else(|_| "{}".to_string());
        Ok(Response::new(PayloadReply { ok: true, payload }))
    }

    async fn native_header(
        &self,
        _request: Request<Empty>,
    ) -> Result<Response<PayloadReply>, Status> {
        self.require_platform_admin()?;
        let header = self.native_use_cases().native_header().map_err(to_status)?;
        Ok(Response::new(json_payload_reply(
            crate::presentation::native_json::native_header_json(header),
        )))
    }

    async fn native_collection_roots(
        &self,
        _request: Request<Empty>,
    ) -> Result<Response<PayloadReply>, Status> {
        self.require_platform_admin()?;
        let roots = self
            .native_use_cases()
            .native_collection_roots()
            .map_err(to_status)?;
        Ok(Response::new(json_payload_reply(
            crate::presentation::native_json::collection_roots_json(&roots),
        )))
    }

    async fn native_manifest_summary(
        &self,
        _request: Request<Empty>,
    ) -> Result<Response<PayloadReply>, Status> {
        self.require_platform_admin()?;
        let summary = self
            .native_use_cases()
            .native_manifest_summary()
            .map_err(to_status)?;
        Ok(Response::new(json_payload_reply(
            crate::presentation::native_json::native_manifest_summary_json(&summary),
        )))
    }

    async fn native_registry_summary(
        &self,
        _request: Request<Empty>,
    ) -> Result<Response<PayloadReply>, Status> {
        self.require_platform_admin()?;
        let summary = self
            .native_use_cases()
            .native_registry_summary()
            .map_err(to_status)?;
        Ok(Response::new(json_payload_reply(
            crate::presentation::ops_json::native_registry_summary_json(&summary),
        )))
    }

    async fn native_recovery_summary(
        &self,
        _request: Request<Empty>,
    ) -> Result<Response<PayloadReply>, Status> {
        self.require_platform_admin()?;
        let summary = self
            .native_use_cases()
            .native_recovery_summary()
            .map_err(to_status)?;
        Ok(Response::new(json_payload_reply(
            crate::presentation::native_state_json::native_recovery_summary_json(&summary),
        )))
    }

    async fn native_catalog_summary(
        &self,
        _request: Request<Empty>,
    ) -> Result<Response<PayloadReply>, Status> {
        self.require_platform_admin()?;
        let summary = self
            .native_use_cases()
            .native_catalog_summary()
            .map_err(to_status)?;
        Ok(Response::new(json_payload_reply(
            crate::presentation::native_state_json::native_catalog_summary_json(&summary),
        )))
    }

    async fn native_metadata_state_summary(
        &self,
        _request: Request<Empty>,
    ) -> Result<Response<PayloadReply>, Status> {
        self.require_platform_admin()?;
        let summary = self
            .native_use_cases()
            .native_metadata_state_summary()
            .map_err(to_status)?;
        Ok(Response::new(json_payload_reply(
            crate::presentation::native_state_json::native_metadata_state_summary_json(&summary),
        )))
    }

    async fn physical_authority(
        &self,
        _request: Request<Empty>,
    ) -> Result<Response<PayloadReply>, Status> {
        self.require_platform_admin()?;
        Ok(Response::new(json_payload_reply(
            crate::presentation::ops_json::physical_authority_status_json(
                &self.native_use_cases().physical_authority_status(),
            ),
        )))
    }

    async fn native_physical_state(
        &self,
        _request: Request<Empty>,
    ) -> Result<Response<PayloadReply>, Status> {
        self.require_platform_admin()?;
        let state = self
            .native_use_cases()
            .native_physical_state()
            .map_err(to_status)?;
        Ok(Response::new(json_payload_reply(
            crate::presentation::native_state_json::native_physical_state_json(
                &state,
                crate::presentation::native_json::native_header_json,
                crate::presentation::native_json::collection_roots_json,
                crate::presentation::native_json::native_manifest_summary_json,
                crate::presentation::ops_json::native_registry_summary_json,
            ),
        )))
    }

    async fn native_vector_artifacts(
        &self,
        _request: Request<Empty>,
    ) -> Result<Response<PayloadReply>, Status> {
        self.require_platform_admin()?;
        let summaries = self
            .native_use_cases()
            .native_vector_artifact_pages()
            .map_err(to_status)?;
        Ok(Response::new(json_payload_reply(
            crate::presentation::native_state_json::native_vector_artifact_pages_json(&summaries),
        )))
    }

    async fn inspect_native_vector_artifacts(
        &self,
        _request: Request<Empty>,
    ) -> Result<Response<PayloadReply>, Status> {
        self.require_platform_admin()?;
        let batch = self
            .native_use_cases()
            .inspect_vector_artifacts()
            .map_err(to_status)?;
        Ok(Response::new(json_payload_reply(
            crate::presentation::native_state_json::native_vector_artifact_batch_json(&batch),
        )))
    }

    async fn inspect_native_vector_artifact(
        &self,
        request: Request<CollectionRequest>,
    ) -> Result<Response<PayloadReply>, Status> {
        let request = request.into_inner();
        self.require_select_on_named(&request.collection)?;
        let artifact = self
            .native_use_cases()
            .inspect_vector_artifact(InspectNativeArtifactInput {
                collection: request.collection,
                artifact_kind: none_if_empty(&request.artifact_kind).map(str::to_string),
            })
            .map_err(to_status)?;
        Ok(Response::new(json_payload_reply(
            crate::presentation::native_state_json::native_vector_artifact_inspection_json(
                &artifact,
            ),
        )))
    }

    async fn native_header_repair_policy(
        &self,
        _request: Request<Empty>,
    ) -> Result<Response<PayloadReply>, Status> {
        self.require_platform_admin()?;
        let policy = self
            .native_use_cases()
            .native_header_repair_policy()
            .map_err(to_status)?;
        Ok(Response::new(json_payload_reply(
            crate::presentation::native_json::repair_policy_json(&policy),
        )))
    }

    async fn repair_native_header(
        &self,
        _request: Request<Empty>,
    ) -> Result<Response<OperationReply>, Status> {
        let policy = self
            .native_use_cases()
            .repair_native_header_from_metadata()
            .map_err(to_status)?;
        Ok(Response::new(OperationReply {
            ok: true,
            message: format!("native header repair policy applied: {policy}"),
        }))
    }

    async fn warmup_native_vector_artifact(
        &self,
        request: Request<CollectionRequest>,
    ) -> Result<Response<PayloadReply>, Status> {
        let request = request.into_inner();
        self.require_select_on_named(&request.collection)?;
        let artifact = self
            .native_use_cases()
            .warmup_vector_artifact(InspectNativeArtifactInput {
                collection: request.collection,
                artifact_kind: none_if_empty(&request.artifact_kind).map(str::to_string),
            })
            .map_err(to_status)?;
        Ok(Response::new(json_payload_reply(
            crate::presentation::native_state_json::native_vector_artifact_inspection_json(
                &artifact,
            ),
        )))
    }

    async fn warmup_native_vector_artifacts(
        &self,
        _request: Request<Empty>,
    ) -> Result<Response<PayloadReply>, Status> {
        let batch = self
            .native_use_cases()
            .warmup_vector_artifacts()
            .map_err(to_status)?;
        Ok(Response::new(json_payload_reply(
            crate::presentation::native_state_json::native_vector_artifact_batch_json(&batch),
        )))
    }

    async fn repair_native_physical_state(
        &self,
        _request: Request<Empty>,
    ) -> Result<Response<OperationReply>, Status> {
        let repaired = self
            .native_use_cases()
            .repair_native_physical_state_from_metadata()
            .map_err(to_status)?;
        Ok(Response::new(OperationReply {
            ok: repaired,
            message: if repaired {
                "native physical state republished from physical metadata".to_string()
            } else {
                "native physical state repair is not available in this mode".to_string()
            },
        }))
    }

    async fn rebuild_physical_metadata(
        &self,
        _request: Request<Empty>,
    ) -> Result<Response<OperationReply>, Status> {
        let rebuilt = self
            .native_use_cases()
            .rebuild_physical_metadata_from_native_state()
            .map_err(to_status)?;
        Ok(Response::new(OperationReply {
            ok: rebuilt,
            message: if rebuilt {
                "physical metadata rebuilt from native state".to_string()
            } else {
                "native state is not available for metadata rebuild".to_string()
            },
        }))
    }

    async fn manifest(
        &self,
        request: Request<ManifestRequest>,
    ) -> Result<Response<PayloadReply>, Status> {
        let request = request.into_inner();
        self.require_select_on_named(&request.collection)?;
        let mut events = self
            .native_use_cases()
            .manifest_events_filtered(
                none_if_empty(&request.collection),
                none_if_empty(&request.kind),
                request.since_snapshot,
            )
            .map_err(to_status)?;
        self.retain_selectable(&mut events, |event| Some(event.collection.as_str()));
        Ok(Response::new(json_payload_reply(
            crate::presentation::native_json::manifest_events_json(&events),
        )))
    }

    async fn roots(&self, _request: Request<Empty>) -> Result<Response<PayloadReply>, Status> {
        let mut roots = self
            .native_use_cases()
            .collection_roots()
            .map_err(to_status)?;
        roots.retain(|name, _| self.may_select_collection(name));
        Ok(Response::new(json_payload_reply(
            crate::presentation::native_json::collection_roots_json(&roots),
        )))
    }

    async fn snapshots(&self, _request: Request<Empty>) -> Result<Response<PayloadReply>, Status> {
        let snapshots = self.native_use_cases().snapshots().map_err(to_status)?;
        // Round-trip through the JSON guard rather than emit raw
        // `Debug` text — the inner snapshot struct can carry user-
        // supplied collection / path strings. ADR 0010 §3 / #178.
        let payload = format!("{snapshots:?}");
        Ok(Response::new(json_payload_reply(
            crate::json_field::SerializedJsonField::tainted(&payload),
        )))
    }

    async fn exports(&self, _request: Request<Empty>) -> Result<Response<PayloadReply>, Status> {
        let exports = self.native_use_cases().exports().map_err(to_status)?;
        // See `snapshots` above — `exports` Debug text can carry user
        // path fragments. ADR 0010 §3 / #178.
        let payload = format!("{exports:?}");
        Ok(Response::new(json_payload_reply(
            crate::json_field::SerializedJsonField::tainted(&payload),
        )))
    }

    async fn indexes(
        &self,
        request: Request<CollectionRequest>,
    ) -> Result<Response<PayloadReply>, Status> {
        let request = request.into_inner();
        self.require_select_on_named(&request.collection)?;
        let mut indexes = match none_if_empty(&request.collection) {
            Some(collection) => self.runtime.indexes_for_collection(collection),
            None => self.runtime.indexes(),
        };
        self.retain_selectable(&mut indexes, |index| index.collection.as_deref());
        self.runtime.leave_out_index_counts(&mut indexes);
        Ok(Response::new(json_payload_reply(
            crate::presentation::admin_json::indexes_json(&indexes),
        )))
    }

    async fn declared_indexes(
        &self,
        request: Request<CollectionRequest>,
    ) -> Result<Response<PayloadReply>, Status> {
        let request = request.into_inner();
        self.require_select_on_named(&request.collection)?;
        let mut indexes = match none_if_empty(&request.collection) {
            Some(collection) => self.runtime.declared_indexes_for_collection(collection),
            None => self.runtime.declared_indexes(),
        };
        self.retain_selectable(&mut indexes, |index| index.collection.as_deref());
        self.runtime.leave_out_index_counts(&mut indexes);
        Ok(Response::new(json_payload_reply(
            crate::presentation::admin_json::indexes_json(&indexes),
        )))
    }

    async fn operational_indexes(
        &self,
        request: Request<CollectionRequest>,
    ) -> Result<Response<PayloadReply>, Status> {
        let request = request.into_inner();
        self.require_select_on_named(&request.collection)?;
        let mut indexes = match none_if_empty(&request.collection) {
            Some(collection) => self.runtime.indexes_for_collection(collection),
            None => self.runtime.indexes(),
        };
        self.retain_selectable(&mut indexes, |index| index.collection.as_deref());
        self.runtime.leave_out_index_counts(&mut indexes);
        Ok(Response::new(json_payload_reply(
            crate::presentation::admin_json::indexes_json(&indexes),
        )))
    }

    async fn index_statuses(
        &self,
        _request: Request<Empty>,
    ) -> Result<Response<PayloadReply>, Status> {
        let mut statuses = self.runtime.index_statuses();
        self.retain_selectable(&mut statuses, |status| status.collection.as_deref());
        Ok(Response::new(json_payload_reply(
            crate::presentation::catalog_json::catalog_index_statuses_json(&statuses),
        )))
    }

    async fn index_attention(
        &self,
        _request: Request<Empty>,
    ) -> Result<Response<PayloadReply>, Status> {
        let mut statuses = self.runtime.index_attention();
        self.retain_selectable(&mut statuses, |status| status.collection.as_deref());
        Ok(Response::new(json_payload_reply(
            crate::presentation::catalog_json::catalog_index_attention_json(&statuses),
        )))
    }

    async fn set_index_enabled(
        &self,
        request: Request<IndexToggleRequest>,
    ) -> Result<Response<PayloadReply>, Status> {
        let request = request.into_inner();
        if request.name.trim().is_empty() {
            return Err(Status::invalid_argument("index name cannot be empty"));
        }
        self.runtime
            .authorize_named_index_maintenance(request.name.trim())
            .map_err(collection_access_status)?;
        let index = self
            .admin_use_cases()
            .set_index_enabled(request.name.trim(), request.enabled)
            .map_err(to_status)?;
        Ok(Response::new(json_payload_reply(
            crate::presentation::admin_json::index_json(&index),
        )))
    }

    async fn mark_index_building(
        &self,
        request: Request<IndexNameRequest>,
    ) -> Result<Response<PayloadReply>, Status> {
        let request = request.into_inner();
        if request.name.trim().is_empty() {
            return Err(Status::invalid_argument("index name cannot be empty"));
        }
        self.runtime
            .authorize_named_index_maintenance(request.name.trim())
            .map_err(collection_access_status)?;
        let index = self
            .admin_use_cases()
            .mark_index_building(request.name.trim())
            .map_err(to_status)?;
        Ok(Response::new(json_payload_reply(
            crate::presentation::admin_json::index_json(&index),
        )))
    }

    async fn mark_index_ready(
        &self,
        request: Request<IndexNameRequest>,
    ) -> Result<Response<PayloadReply>, Status> {
        let request = request.into_inner();
        if request.name.trim().is_empty() {
            return Err(Status::invalid_argument("index name cannot be empty"));
        }
        self.runtime
            .authorize_named_index_maintenance(request.name.trim())
            .map_err(collection_access_status)?;
        let index = self
            .admin_use_cases()
            .mark_index_ready(request.name.trim())
            .map_err(to_status)?;
        Ok(Response::new(json_payload_reply(
            crate::presentation::admin_json::index_json(&index),
        )))
    }

    async fn fail_index(
        &self,
        request: Request<IndexNameRequest>,
    ) -> Result<Response<PayloadReply>, Status> {
        let request = request.into_inner();
        if request.name.trim().is_empty() {
            return Err(Status::invalid_argument("index name cannot be empty"));
        }
        self.runtime
            .authorize_named_index_maintenance(request.name.trim())
            .map_err(collection_access_status)?;
        let index = self
            .admin_use_cases()
            .fail_index(request.name.trim())
            .map_err(to_status)?;
        Ok(Response::new(json_payload_reply(
            crate::presentation::admin_json::index_json(&index),
        )))
    }

    async fn mark_index_stale(
        &self,
        request: Request<IndexNameRequest>,
    ) -> Result<Response<PayloadReply>, Status> {
        let request = request.into_inner();
        if request.name.trim().is_empty() {
            return Err(Status::invalid_argument("index name cannot be empty"));
        }
        self.runtime
            .authorize_named_index_maintenance(request.name.trim())
            .map_err(collection_access_status)?;
        let index = self
            .admin_use_cases()
            .mark_index_stale(request.name.trim())
            .map_err(to_status)?;
        Ok(Response::new(json_payload_reply(
            crate::presentation::admin_json::index_json(&index),
        )))
    }

    async fn warmup_index(
        &self,
        request: Request<IndexNameRequest>,
    ) -> Result<Response<PayloadReply>, Status> {
        let request = request.into_inner();
        if request.name.trim().is_empty() {
            return Err(Status::invalid_argument("index name cannot be empty"));
        }
        self.runtime
            .authorize_named_index_maintenance(request.name.trim())
            .map_err(collection_access_status)?;
        let index = self
            .admin_use_cases()
            .warmup_index(request.name.trim())
            .map_err(to_status)?;
        Ok(Response::new(json_payload_reply(
            crate::presentation::admin_json::index_json(&index),
        )))
    }

    async fn rebuild_indexes(
        &self,
        request: Request<CollectionRequest>,
    ) -> Result<Response<PayloadReply>, Status> {
        let request = request.into_inner();
        self.runtime
            .authorize_index_maintenance(none_if_empty(&request.collection))
            .map_err(collection_access_status)?;
        let mut indexes = self
            .admin_use_cases()
            .rebuild_indexes(none_if_empty(&request.collection))
            .map_err(to_status)?;
        self.runtime.leave_out_index_counts(&mut indexes);
        Ok(Response::new(json_payload_reply(
            crate::presentation::admin_json::indexes_json(&indexes),
        )))
    }
    async fn graph_projections(
        &self,
        _request: Request<Empty>,
    ) -> Result<Response<PayloadReply>, Status> {
        let projections = self.runtime.catalog_for_caller().declared_graph_projections;
        Ok(Response::new(json_payload_reply(
            crate::presentation::admin_json::graph_projections_json(&projections),
        )))
    }

    async fn declared_graph_projections(
        &self,
        request: Request<Empty>,
    ) -> Result<Response<PayloadReply>, Status> {
        self.graph_projections(request).await
    }

    async fn operational_graph_projections(
        &self,
        _request: Request<Empty>,
    ) -> Result<Response<PayloadReply>, Status> {
        Ok(Response::new(json_payload_reply(
            crate::presentation::admin_json::graph_projections_json(
                &self
                    .runtime
                    .catalog_for_caller()
                    .operational_graph_projections,
            ),
        )))
    }

    async fn graph_projection_statuses(
        &self,
        _request: Request<Empty>,
    ) -> Result<Response<PayloadReply>, Status> {
        Ok(Response::new(json_payload_reply(
            crate::presentation::catalog_json::catalog_graph_projection_statuses_json(
                &self.runtime.catalog_for_caller().graph_projection_statuses,
            ),
        )))
    }

    async fn graph_projection_attention(
        &self,
        _request: Request<Empty>,
    ) -> Result<Response<PayloadReply>, Status> {
        Ok(Response::new(json_payload_reply(
            crate::presentation::catalog_json::catalog_graph_projection_attention_json(
                &self.runtime.graph_projection_attention(),
            ),
        )))
    }

    async fn save_graph_projection(
        &self,
        request: Request<GraphProjectionUpsertRequest>,
    ) -> Result<Response<PayloadReply>, Status> {
        let request = request.into_inner();
        let input = crate::application::admin_payload::finalize_graph_projection_upsert_input(
            request.name,
            crate::application::admin_payload::graph_projection_from_parts(
                request.node_labels,
                request.node_types,
                request.edge_labels,
            ),
            Some(request.source),
            "graph projection requires at least one of node_labels, node_types or edge_labels",
        )
        .map_err(to_status)?;

        let saved = self
            .admin_use_cases()
            .save_graph_projection(input.name, input.projection, input.source)
            .map_err(to_status)?;
        Ok(Response::new(json_payload_reply(
            crate::presentation::admin_json::graph_projection_json(&saved),
        )))
    }

    async fn materialize_graph_projection(
        &self,
        request: Request<IndexNameRequest>,
    ) -> Result<Response<PayloadReply>, Status> {
        let request = request.into_inner();
        if request.name.trim().is_empty() {
            return Err(Status::invalid_argument(
                "graph projection name cannot be empty",
            ));
        }
        self.admin_use_cases()
            .mark_graph_projection_materializing(request.name.trim())
            .map_err(to_status)?;
        let projection = match self
            .admin_use_cases()
            .materialize_graph_projection(request.name.trim())
        {
            Ok(projection) => projection,
            Err(err) => {
                let _ = self
                    .admin_use_cases()
                    .fail_graph_projection(request.name.trim());
                return Err(to_status(err));
            }
        };
        Ok(Response::new(json_payload_reply(
            crate::presentation::admin_json::graph_projection_json(&projection),
        )))
    }

    async fn mark_graph_projection_materializing(
        &self,
        request: Request<IndexNameRequest>,
    ) -> Result<Response<PayloadReply>, Status> {
        let request = request.into_inner();
        if request.name.trim().is_empty() {
            return Err(Status::invalid_argument(
                "graph projection name cannot be empty",
            ));
        }
        let projection = self
            .admin_use_cases()
            .mark_graph_projection_materializing(request.name.trim())
            .map_err(to_status)?;
        Ok(Response::new(json_payload_reply(
            crate::presentation::admin_json::graph_projection_json(&projection),
        )))
    }

    async fn fail_graph_projection(
        &self,
        request: Request<IndexNameRequest>,
    ) -> Result<Response<PayloadReply>, Status> {
        let request = request.into_inner();
        if request.name.trim().is_empty() {
            return Err(Status::invalid_argument(
                "graph projection name cannot be empty",
            ));
        }
        let projection = self
            .admin_use_cases()
            .fail_graph_projection(request.name.trim())
            .map_err(to_status)?;
        Ok(Response::new(json_payload_reply(
            crate::presentation::admin_json::graph_projection_json(&projection),
        )))
    }

    async fn mark_graph_projection_stale(
        &self,
        request: Request<IndexNameRequest>,
    ) -> Result<Response<PayloadReply>, Status> {
        let request = request.into_inner();
        if request.name.trim().is_empty() {
            return Err(Status::invalid_argument(
                "graph projection name cannot be empty",
            ));
        }
        let projection = self
            .admin_use_cases()
            .mark_graph_projection_stale(request.name.trim())
            .map_err(to_status)?;
        Ok(Response::new(json_payload_reply(
            crate::presentation::admin_json::graph_projection_json(&projection),
        )))
    }

    async fn save_analytics_job(
        &self,
        request: Request<JsonPayloadRequest>,
    ) -> Result<Response<PayloadReply>, Status> {
        let payload = parse_json_payload(&request.into_inner().payload_json)?;
        let input = crate::application::admin_payload::parse_analytics_job_mutation_input(&payload)
            .map_err(to_status)?;
        let job = self
            .admin_use_cases()
            .save_analytics_job(input.kind, input.projection, input.metadata)
            .map_err(to_status)?;
        Ok(Response::new(json_payload_reply(analytics_job_json(&job))))
    }

    async fn queue_analytics_job(
        &self,
        request: Request<JsonPayloadRequest>,
    ) -> Result<Response<PayloadReply>, Status> {
        let payload = parse_json_payload(&request.into_inner().payload_json)?;
        let input = crate::application::admin_payload::parse_analytics_job_mutation_input(&payload)
            .map_err(to_status)?;
        let job = self
            .admin_use_cases()
            .queue_analytics_job(input.kind, input.projection, input.metadata)
            .map_err(to_status)?;
        Ok(Response::new(json_payload_reply(analytics_job_json(&job))))
    }

    async fn start_analytics_job(
        &self,
        request: Request<JsonPayloadRequest>,
    ) -> Result<Response<PayloadReply>, Status> {
        let payload = parse_json_payload(&request.into_inner().payload_json)?;
        let input = crate::application::admin_payload::parse_analytics_job_mutation_input(&payload)
            .map_err(to_status)?;
        let job = self
            .admin_use_cases()
            .start_analytics_job(input.kind, input.projection, input.metadata)
            .map_err(to_status)?;
        Ok(Response::new(json_payload_reply(analytics_job_json(&job))))
    }

    async fn complete_analytics_job(
        &self,
        request: Request<JsonPayloadRequest>,
    ) -> Result<Response<PayloadReply>, Status> {
        let payload = parse_json_payload(&request.into_inner().payload_json)?;
        let input = crate::application::admin_payload::parse_analytics_job_mutation_input(&payload)
            .map_err(to_status)?;
        let job = self
            .admin_use_cases()
            .complete_analytics_job(input.kind, input.projection, input.metadata)
            .map_err(to_status)?;
        Ok(Response::new(json_payload_reply(analytics_job_json(&job))))
    }

    async fn fail_analytics_job(
        &self,
        request: Request<JsonPayloadRequest>,
    ) -> Result<Response<PayloadReply>, Status> {
        let payload = parse_json_payload(&request.into_inner().payload_json)?;
        let input = crate::application::admin_payload::parse_analytics_job_mutation_input(&payload)
            .map_err(to_status)?;
        let job = self
            .admin_use_cases()
            .fail_analytics_job(input.kind, input.projection, input.metadata)
            .map_err(to_status)?;
        Ok(Response::new(json_payload_reply(analytics_job_json(&job))))
    }

    async fn mark_analytics_job_stale(
        &self,
        request: Request<JsonPayloadRequest>,
    ) -> Result<Response<PayloadReply>, Status> {
        let payload = parse_json_payload(&request.into_inner().payload_json)?;
        let input = crate::application::admin_payload::parse_analytics_job_mutation_input(&payload)
            .map_err(to_status)?;
        let job = self
            .admin_use_cases()
            .mark_analytics_job_stale(input.kind, input.projection, input.metadata)
            .map_err(to_status)?;
        Ok(Response::new(json_payload_reply(analytics_job_json(&job))))
    }
    async fn analytics_jobs(
        &self,
        _request: Request<Empty>,
    ) -> Result<Response<PayloadReply>, Status> {
        let jobs = self.runtime.catalog_for_caller().declared_analytics_jobs;
        Ok(Response::new(json_payload_reply(
            crate::presentation::admin_json::analytics_jobs_json(&jobs),
        )))
    }

    async fn declared_analytics_jobs(
        &self,
        request: Request<Empty>,
    ) -> Result<Response<PayloadReply>, Status> {
        self.analytics_jobs(request).await
    }

    async fn operational_analytics_jobs(
        &self,
        _request: Request<Empty>,
    ) -> Result<Response<PayloadReply>, Status> {
        Ok(Response::new(json_payload_reply(
            crate::presentation::admin_json::analytics_jobs_json(
                &self.runtime.catalog_for_caller().operational_analytics_jobs,
            ),
        )))
    }

    async fn analytics_job_statuses(
        &self,
        _request: Request<Empty>,
    ) -> Result<Response<PayloadReply>, Status> {
        Ok(Response::new(json_payload_reply(
            crate::presentation::catalog_json::catalog_analytics_job_statuses_json(
                &self.runtime.catalog_for_caller().analytics_job_statuses,
            ),
        )))
    }

    async fn analytics_job_attention(
        &self,
        _request: Request<Empty>,
    ) -> Result<Response<PayloadReply>, Status> {
        Ok(Response::new(json_payload_reply(
            crate::presentation::catalog_json::catalog_analytics_job_attention_json(
                &self.runtime.analytics_job_attention(),
            ),
        )))
    }

    async fn scan(&self, request: Request<ScanRequest>) -> Result<Response<ScanReply>, Status> {
        let request = request.into_inner();
        let runtime = self.runtime.clone();
        let page = grpc_spawn_blocking(&self.runtime, move || {
            runtime.scan(crate::application::ScanCollectionInput {
                collection: request.collection,
                offset: request.offset as usize,
                limit: request.limit.max(1) as usize,
            })
        })
        .await?
        .map_err(to_status)?;
        Ok(Response::new(scan_reply(page)))
    }

    async fn query(&self, request: Request<QueryRequest>) -> Result<Response<QueryReply>, Status> {
        let commit_policy = grpc_commit_policy_from_metadata(request.metadata())?;
        let identity = grpc_request_identity(&request);
        let request = request.into_inner();
        let (entity_types, capabilities) = grpc_parse_query_filters(&request)?;
        let runtime = self.runtime.clone();
        let prepared_registry = Arc::clone(&self.prepared_registry);
        // WAIT and storage I/O must not park the async worker that drives
        // producer requests. Install request identity inside the blocking task.
        let result = grpc_spawn_blocking(&self.runtime, move || {
            let result = execute_grpc_query_request(
                &runtime,
                &prepared_registry,
                identity,
                request.query,
                request.params,
                commit_policy,
            )?;
            refuse_open_transaction(&runtime)?;
            Ok::<_, Status>(result)
        })
        .await??;
        Ok(Response::new(owned_query_reply(
            result,
            &entity_types,
            &capabilities,
        )))
    }

    async fn query_causal(
        &self,
        request: Request<CausalQueryRequest>,
    ) -> Result<Response<CausalQueryReply>, Status> {
        let identity = grpc_request_identity(&request);
        let CausalQueryRequest {
            query,
            bookmark,
            wait_timeout_ms,
        } = request.into_inner();
        let query = query.ok_or_else(|| Status::invalid_argument("query field is required"))?;
        let bookmark = crate::replication::CausalBookmark::decode(&bookmark)
            .map_err(|error| Status::invalid_argument(error.to_string()))?;
        let (entity_types, capabilities) = grpc_parse_query_filters(&query)?;
        // Bound how long a remote caller can hold an engine execution slot.
        let timeout = std::time::Duration::from_millis(wait_timeout_ms.min(30_000));
        let runtime = self.runtime.clone();
        let prepared_registry = Arc::clone(&self.prepared_registry);
        let (result, bookmark_wait_us, execution_us) =
            grpc_spawn_blocking(&self.runtime, move || {
                let read = crate::runtime::causal_select_text(&query.query)
                    .map_err(grpc_query_request_error)?
                    .ok_or_else(|| Status::invalid_argument("causal queries require SELECT"))?;
                runtime
                    .require_fresh_causal_snapshot(read)
                    .map_err(|error| Status::failed_precondition(error.to_string()))?;

                let started = std::time::Instant::now();
                runtime
                    .wait_for_causal_replay(&bookmark, timeout)
                    .map_err(to_status)?
                    .map_err(|error| {
                        if error.is_timeout() {
                            Status::deadline_exceeded(error.to_string())
                        } else {
                            Status::failed_precondition(error.to_string())
                        }
                    })?;
                let bookmark_wait_us = started.elapsed().as_micros() as u64;
                let started = std::time::Instant::now();
                let result = execute_grpc_query_request(
                    &runtime,
                    &prepared_registry,
                    identity,
                    query.query,
                    query.params,
                    None,
                )?;
                Ok::<_, Status>((
                    result,
                    bookmark_wait_us,
                    started.elapsed().as_micros() as u64,
                ))
            })
            .await??;
        Ok(Response::new(CausalQueryReply {
            query: Some(owned_query_reply(result, &entity_types, &capabilities)),
            bookmark_wait_us,
            execution_us,
        }))
    }

    async fn batch_query(
        &self,
        request: Request<BatchQueryRequest>,
    ) -> Result<Response<BatchQueryReply>, Status> {
        let commit_policy = grpc_commit_policy_from_metadata(request.metadata())?;
        let identity = grpc_request_identity(&request);
        let queries = request.into_inner().queries;
        let no_filter: Option<Vec<String>> = None;
        let runtime = self.runtime.clone();
        let prepared_registry = Arc::clone(&self.prepared_registry);
        let results = grpc_spawn_blocking(&self.runtime, move || {
            let mut results = Vec::with_capacity(queries.len());
            for sql in queries {
                let result = execute_grpc_query_request(
                    &runtime,
                    &prepared_registry,
                    identity.clone(),
                    sql,
                    Vec::new(),
                    commit_policy,
                )?;
                results.push(owned_query_reply(result, &no_filter, &no_filter));
            }
            refuse_open_transaction(&runtime)?;
            Ok::<_, Status>(results)
        })
        .await??;
        Ok(Response::new(BatchQueryReply { results }))
    }

    async fn prepare_query(
        &self,
        request: Request<PrepareQueryRequest>,
    ) -> Result<Response<PrepareQueryReply>, Status> {
        // The users of this listener share one registry.
        let owner = grpc_request_identity(&request).map(|(user, _)| user);
        let sql = request.into_inner().query;
        let runtime = self.runtime.clone();
        let prepared_registry = Arc::clone(&self.prepared_registry);
        let prepared = grpc_spawn_blocking(&self.runtime, move || {
            prepared_registry.prepare_for(&runtime, &sql, owner)
        })
        .await?
        .map_err(grpc_query_request_error)?;
        Ok(Response::new(PrepareQueryReply {
            prepared_id: prepared.id.into_raw(),
            parameter_count: prepared.parameter_count as u32,
        }))
    }

    async fn execute_prepared(
        &self,
        request: Request<ExecutePreparedRequest>,
    ) -> Result<Response<QueryReply>, Status> {
        let commit_policy = grpc_commit_policy_from_metadata(request.metadata())?;
        let identity = grpc_request_identity(&request);
        let inner = request.into_inner();
        let params = inner
            .bind_json
            .iter()
            .map(|value| grpc_json_bind_to_param_value(value))
            .collect::<Result<Vec<_>, _>>()?;
        let id = PreparedId::from_raw(inner.prepared_id);
        self.prepared_registry
            .check_owner(id, identity.as_ref().map(|(user, _)| user))
            .map_err(grpc_query_request_error)?;
        let mut request = RuntimeQueryRequest::prepared(id, params);
        if let Some(commit_policy) = commit_policy {
            request = request.with_commit_policy(commit_policy);
        }
        let runtime = self.runtime.clone();
        let prepared_registry = Arc::clone(&self.prepared_registry);
        let result = grpc_spawn_blocking(&self.runtime, move || {
            let auth_enabled = runtime.auth_store().is_some_and(|store| store.is_enabled());
            let _identity = GrpcIdentityGuard::install(identity, auth_enabled);
            let result = QueryRequestExecutor::new(&runtime, &prepared_registry)
                .execute(request)
                .map_err(grpc_query_request_error)?;
            refuse_open_transaction(&runtime)?;
            Ok::<_, Status>(result)
        })
        .await??;
        let no_filter: Option<Vec<String>> = None;
        Ok(Response::new(owned_query_reply(
            result, &no_filter, &no_filter,
        )))
    }

    async fn explain_query(
        &self,
        request: Request<QueryRequest>,
    ) -> Result<Response<PayloadReply>, Status> {
        let result = self
            .runtime
            .explain_query(&(request.into_inner().query))
            .map_err(to_status)?;
        let universal_mode = crate::presentation::query_plan_json::logical_plan_uses_universal_mode(
            &result.logical_plan.root,
        );
        Ok(Response::new(json_payload_reply(
            crate::presentation::query_plan_json::query_explain_json(
                &result,
                &format!("{:?}", result.mode).to_lowercase(),
                None,
                false,
                universal_mode,
            ),
        )))
    }

    async fn search(
        &self,
        request: Request<JsonPayloadRequest>,
    ) -> Result<Response<PayloadReply>, Status> {
        let payload = parse_json_payload(&request.into_inner().payload_json)?;
        let input = crate::application::query_payload::parse_unified_search_input(&payload)
            .map_err(to_status)?;
        let response = match input {
            crate::application::query_payload::UnifiedSearchInput::Hybrid(input) => {
                let selection = crate::presentation::query_view::search_selection_json(
                    &input.entity_types,
                    &input.capabilities,
                );
                let result = self.runtime.search_hybrid_input(input).map_err(to_status)?;
                crate::presentation::query_json::dsl_query_result_json(&result, selection, |item| {
                    crate::presentation::query_json::scored_match_json(
                        item,
                        crate::presentation::entity_json::entity_json,
                    )
                })
            }
            crate::application::query_payload::UnifiedSearchInput::Multimodal(input) => {
                let selection = crate::presentation::query_view::search_selection_json(
                    &input.entity_types,
                    &input.capabilities,
                );
                let result = self
                    .runtime
                    .search_multimodal_input(input)
                    .map_err(to_status)?;
                crate::presentation::query_json::dsl_query_result_json(&result, selection, |item| {
                    crate::presentation::query_json::scored_match_json(
                        item,
                        crate::presentation::entity_json::entity_json,
                    )
                })
            }
            crate::application::query_payload::UnifiedSearchInput::Index(input) => {
                let selection = crate::presentation::query_view::search_selection_json(
                    &input.entity_types,
                    &input.capabilities,
                );
                let result = self.runtime.search_index_input(input).map_err(to_status)?;
                crate::presentation::query_json::dsl_query_result_json(&result, selection, |item| {
                    crate::presentation::query_json::scored_match_json(
                        item,
                        crate::presentation::entity_json::entity_json,
                    )
                })
            }
        };
        Ok(Response::new(json_payload_reply(response)))
    }

    async fn text_search(
        &self,
        request: Request<JsonPayloadRequest>,
    ) -> Result<Response<PayloadReply>, Status> {
        let payload = parse_json_payload(&request.into_inner().payload_json)?;
        let input = crate::application::query_payload::parse_text_search_input(&payload)
            .map_err(to_status)?;
        let selection = crate::presentation::query_view::search_selection_json(
            &input.entity_types,
            &input.capabilities,
        );

        let result = self.runtime.search_text_input(input).map_err(to_status)?;
        Ok(Response::new(json_payload_reply(
            crate::presentation::query_json::dsl_query_result_json(&result, selection, |item| {
                crate::presentation::query_json::scored_match_json(
                    item,
                    crate::presentation::entity_json::entity_json,
                )
            }),
        )))
    }

    async fn multimodal_search(
        &self,
        request: Request<JsonPayloadRequest>,
    ) -> Result<Response<PayloadReply>, Status> {
        let payload = parse_json_payload(&request.into_inner().payload_json)?;
        let input = crate::application::query_payload::parse_multimodal_search_input(&payload)
            .map_err(to_status)?;
        let selection = crate::presentation::query_view::search_selection_json(
            &input.entity_types,
            &input.capabilities,
        );

        let result = self
            .runtime
            .search_multimodal_input(input)
            .map_err(to_status)?;
        Ok(Response::new(json_payload_reply(
            crate::presentation::query_json::dsl_query_result_json(&result, selection, |item| {
                crate::presentation::query_json::scored_match_json(
                    item,
                    crate::presentation::entity_json::entity_json,
                )
            }),
        )))
    }

    async fn hybrid_search(
        &self,
        request: Request<JsonPayloadRequest>,
    ) -> Result<Response<PayloadReply>, Status> {
        let payload = parse_json_payload(&request.into_inner().payload_json)?;
        let input = crate::application::query_payload::parse_unified_search_input(&payload)
            .map_err(to_status)?;
        let response = match input {
            crate::application::query_payload::UnifiedSearchInput::Hybrid(input) => {
                let selection = crate::presentation::query_view::search_selection_json(
                    &input.entity_types,
                    &input.capabilities,
                );
                let result = self.runtime.search_hybrid_input(input).map_err(to_status)?;
                crate::presentation::query_json::dsl_query_result_json(&result, selection, |item| {
                    crate::presentation::query_json::scored_match_json(
                        item,
                        crate::presentation::entity_json::entity_json,
                    )
                })
            }
            crate::application::query_payload::UnifiedSearchInput::Multimodal(input) => {
                let selection = crate::presentation::query_view::search_selection_json(
                    &input.entity_types,
                    &input.capabilities,
                );
                let result = self
                    .runtime
                    .search_multimodal_input(input)
                    .map_err(to_status)?;
                crate::presentation::query_json::dsl_query_result_json(&result, selection, |item| {
                    crate::presentation::query_json::scored_match_json(
                        item,
                        crate::presentation::entity_json::entity_json,
                    )
                })
            }
            crate::application::query_payload::UnifiedSearchInput::Index(input) => {
                let selection = crate::presentation::query_view::search_selection_json(
                    &input.entity_types,
                    &input.capabilities,
                );
                let result = self.runtime.search_index_input(input).map_err(to_status)?;
                crate::presentation::query_json::dsl_query_result_json(&result, selection, |item| {
                    crate::presentation::query_json::scored_match_json(
                        item,
                        crate::presentation::entity_json::entity_json,
                    )
                })
            }
        };
        Ok(Response::new(json_payload_reply(response)))
    }

    async fn similar(
        &self,
        request: Request<JsonCreateRequest>,
    ) -> Result<Response<PayloadReply>, Status> {
        let request = request.into_inner();
        let payload = parse_json_payload(&request.payload_json)?;
        let input = crate::application::query_payload::parse_similar_search_input(
            request.collection,
            &payload,
        )
        .map_err(to_status)?;
        let response_collection = input.collection.clone();
        let k = input.k;
        let min_score = input.min_score;
        let result = self
            .runtime
            .search_similar_input(input)
            .map_err(to_status)?;
        Ok(Response::new(json_payload_reply(
            crate::presentation::query_json::similar_results_json(
                &response_collection,
                k,
                min_score,
                &result,
                crate::presentation::entity_json::entity_json,
            ),
        )))
    }

    async fn ivf_search(
        &self,
        request: Request<JsonCreateRequest>,
    ) -> Result<Response<PayloadReply>, Status> {
        let request = request.into_inner();
        let payload = parse_json_payload(&request.payload_json)?;
        let input =
            crate::application::query_payload::parse_ivf_search_input(request.collection, &payload)
                .map_err(to_status)?;
        let result = self.runtime.search_ivf_input(input).map_err(to_status)?;
        Ok(Response::new(json_payload_reply(
            crate::presentation::query_json::runtime_ivf_json(
                &result,
                crate::presentation::entity_json::entity_json,
            ),
        )))
    }

    async fn graph_neighborhood(
        &self,
        request: Request<JsonPayloadRequest>,
    ) -> Result<Response<PayloadReply>, Status> {
        let payload = parse_json_payload(&request.into_inner().payload_json)?;
        let projection = resolve_projection_payload(self, &payload)?;
        let input =
            crate::application::graph_payload::parse_graph_neighborhood_input(&payload, projection)
                .map_err(to_status)?;
        let result = self
            .graph_use_cases()
            .neighborhood(input)
            .map_err(collection_access_status)?;
        Ok(Response::new(json_payload_reply(
            crate::presentation::graph_json::graph_neighborhood_json(&result),
        )))
    }

    async fn graph_traverse(
        &self,
        request: Request<JsonPayloadRequest>,
    ) -> Result<Response<PayloadReply>, Status> {
        let payload = parse_json_payload(&request.into_inner().payload_json)?;
        let projection = resolve_projection_payload(self, &payload)?;
        let input =
            crate::application::graph_payload::parse_graph_traversal_input(&payload, projection)
                .map_err(to_status)?;
        let result = self
            .graph_use_cases()
            .traverse(input)
            .map_err(collection_access_status)?;
        Ok(Response::new(json_payload_reply(
            crate::presentation::graph_json::graph_traversal_json(&result),
        )))
    }

    async fn graph_shortest_path(
        &self,
        request: Request<JsonPayloadRequest>,
    ) -> Result<Response<PayloadReply>, Status> {
        let payload = parse_json_payload(&request.into_inner().payload_json)?;
        let projection = resolve_projection_payload(self, &payload)?;
        let (input, bidirectional) =
            crate::application::graph_payload::parse_graph_shortest_path_input(
                &payload, projection,
            )
            .map_err(to_status)?;
        let result = self
            .graph_use_cases()
            .shortest_path_for_transport(input, bidirectional)
            .map_err(collection_access_status)?;
        Ok(Response::new(json_payload_reply(
            crate::presentation::graph_json::graph_path_result_json(&result, bidirectional),
        )))
    }

    async fn graph_components(
        &self,
        request: Request<JsonPayloadRequest>,
    ) -> Result<Response<PayloadReply>, Status> {
        let payload = parse_json_payload_allow_empty(&request.into_inner().payload_json)?;
        let projection_name = json_string_field(&payload, "projection_name");
        let projection = resolve_projection_payload(self, &payload)?;
        let input =
            crate::application::graph_payload::parse_graph_components_input(&payload, projection);
        let metadata = crate::application::graph_payload::graph_components_metadata(&input);
        self.start_graph_analytics_job(
            "graph.components",
            projection_name.clone(),
            metadata.clone(),
        )?;
        let result = match self.graph_use_cases().components(input) {
            Ok(result) => result,
            Err(err) => {
                let _ = self.fail_graph_analytics_job(
                    "graph.components",
                    projection_name.clone(),
                    metadata.clone(),
                );
                return Err(collection_access_status(err));
            }
        };
        self.complete_graph_analytics_job("graph.components", projection_name, metadata)?;
        Ok(Response::new(json_payload_reply(
            crate::presentation::graph_json::graph_components_json(&result),
        )))
    }

    async fn graph_centrality(
        &self,
        request: Request<JsonPayloadRequest>,
    ) -> Result<Response<PayloadReply>, Status> {
        let payload = parse_json_payload_allow_empty(&request.into_inner().payload_json)?;
        let projection_name = json_string_field(&payload, "projection_name");
        let projection = resolve_projection_payload(self, &payload)?;
        let input =
            crate::application::graph_payload::parse_graph_centrality_input(&payload, projection);
        let kind = crate::application::graph_payload::graph_centrality_kind(input.algorithm);
        let metadata = crate::application::graph_payload::graph_centrality_metadata(&input);
        self.start_graph_analytics_job(&kind, projection_name.clone(), metadata.clone())?;
        let result = match self.graph_use_cases().centrality(input) {
            Ok(result) => result,
            Err(err) => {
                let _ =
                    self.fail_graph_analytics_job(&kind, projection_name.clone(), metadata.clone());
                return Err(collection_access_status(err));
            }
        };
        self.complete_graph_analytics_job(&kind, projection_name, metadata)?;
        Ok(Response::new(json_payload_reply(
            crate::presentation::graph_json::graph_centrality_json(&result),
        )))
    }

    async fn graph_community(
        &self,
        request: Request<JsonPayloadRequest>,
    ) -> Result<Response<PayloadReply>, Status> {
        let payload = parse_json_payload_allow_empty(&request.into_inner().payload_json)?;
        let projection_name = json_string_field(&payload, "projection_name");
        let projection = resolve_projection_payload(self, &payload)?;
        let input =
            crate::application::graph_payload::parse_graph_communities_input(&payload, projection);
        let kind = crate::application::graph_payload::graph_communities_kind(input.algorithm);
        let metadata = crate::application::graph_payload::graph_communities_metadata(&input);
        self.start_graph_analytics_job(&kind, projection_name.clone(), metadata.clone())?;
        let result = match self.graph_use_cases().communities(input) {
            Ok(result) => result,
            Err(err) => {
                let _ =
                    self.fail_graph_analytics_job(&kind, projection_name.clone(), metadata.clone());
                return Err(collection_access_status(err));
            }
        };
        self.complete_graph_analytics_job(&kind, projection_name, metadata)?;
        Ok(Response::new(json_payload_reply(
            crate::presentation::graph_json::graph_community_json(&result),
        )))
    }
    async fn graph_clustering(
        &self,
        request: Request<JsonPayloadRequest>,
    ) -> Result<Response<PayloadReply>, Status> {
        let payload = parse_json_payload_allow_empty(&request.into_inner().payload_json)?;
        let projection_name = json_string_field(&payload, "projection_name");
        let projection = resolve_projection_payload(self, &payload)?;
        let input =
            crate::application::graph_payload::parse_graph_clustering_input(&payload, projection);
        let metadata = crate::application::graph_payload::graph_clustering_metadata(&input);
        self.start_graph_analytics_job(
            "graph.clustering",
            projection_name.clone(),
            metadata.clone(),
        )?;
        let result = match self.graph_use_cases().clustering(input) {
            Ok(result) => result,
            Err(err) => {
                let _ = self.fail_graph_analytics_job(
                    "graph.clustering",
                    projection_name.clone(),
                    metadata.clone(),
                );
                return Err(collection_access_status(err));
            }
        };
        self.complete_graph_analytics_job("graph.clustering", projection_name, metadata)?;
        Ok(Response::new(json_payload_reply(
            crate::presentation::graph_json::graph_clustering_json(&result),
        )))
    }

    async fn graph_personalized_pagerank(
        &self,
        request: Request<JsonPayloadRequest>,
    ) -> Result<Response<PayloadReply>, Status> {
        let payload = parse_json_payload(&request.into_inner().payload_json)?;
        let projection_name = json_string_field(&payload, "projection_name");
        let projection = resolve_projection_payload(self, &payload)?;
        let input = crate::application::graph_payload::parse_graph_personalized_pagerank_input(
            &payload, projection,
        )
        .map_err(to_status)?;
        let metadata =
            crate::application::graph_payload::graph_personalized_pagerank_metadata(&input);
        self.start_graph_analytics_job(
            "graph.pagerank.personalized",
            projection_name.clone(),
            metadata.clone(),
        )?;
        let result = match self.graph_use_cases().personalized_pagerank(input) {
            Ok(result) => result,
            Err(err) => {
                let _ = self.fail_graph_analytics_job(
                    "graph.pagerank.personalized",
                    projection_name.clone(),
                    metadata.clone(),
                );
                return Err(collection_access_status(err));
            }
        };
        self.complete_graph_analytics_job(
            "graph.pagerank.personalized",
            projection_name,
            metadata,
        )?;
        Ok(Response::new(json_payload_reply(
            crate::presentation::graph_json::graph_centrality_json(&result),
        )))
    }

    async fn graph_hits(
        &self,
        request: Request<JsonPayloadRequest>,
    ) -> Result<Response<PayloadReply>, Status> {
        let payload = parse_json_payload_allow_empty(&request.into_inner().payload_json)?;
        let projection_name = json_string_field(&payload, "projection_name");
        let projection = resolve_projection_payload(self, &payload)?;
        let input = crate::application::graph_payload::parse_graph_hits_input(&payload, projection);
        let metadata = crate::application::graph_payload::graph_hits_metadata(&input);
        self.start_graph_analytics_job("graph.hits", projection_name.clone(), metadata.clone())?;
        let result = match self.graph_use_cases().hits(input) {
            Ok(result) => result,
            Err(err) => {
                let _ = self.fail_graph_analytics_job(
                    "graph.hits",
                    projection_name.clone(),
                    metadata.clone(),
                );
                return Err(collection_access_status(err));
            }
        };
        self.complete_graph_analytics_job("graph.hits", projection_name, metadata)?;
        Ok(Response::new(json_payload_reply(
            crate::presentation::graph_json::graph_hits_json(&result),
        )))
    }

    async fn graph_cycles(
        &self,
        request: Request<JsonPayloadRequest>,
    ) -> Result<Response<PayloadReply>, Status> {
        let payload = parse_json_payload_allow_empty(&request.into_inner().payload_json)?;
        let projection_name = json_string_field(&payload, "projection_name");
        let projection = resolve_projection_payload(self, &payload)?;
        let input =
            crate::application::graph_payload::parse_graph_cycles_input(&payload, projection);
        let metadata = crate::application::graph_payload::graph_cycles_metadata(&input);
        self.start_graph_analytics_job("graph.cycles", projection_name.clone(), metadata.clone())?;
        let result = match self.graph_use_cases().cycles(input) {
            Ok(result) => result,
            Err(err) => {
                let _ = self.fail_graph_analytics_job(
                    "graph.cycles",
                    projection_name.clone(),
                    metadata.clone(),
                );
                return Err(collection_access_status(err));
            }
        };
        self.complete_graph_analytics_job("graph.cycles", projection_name, metadata)?;
        Ok(Response::new(json_payload_reply(
            crate::presentation::graph_json::graph_cycles_json(&result),
        )))
    }

    async fn graph_topological_sort(
        &self,
        request: Request<JsonPayloadRequest>,
    ) -> Result<Response<PayloadReply>, Status> {
        let payload = parse_json_payload_allow_empty(&request.into_inner().payload_json)?;
        let projection_name = json_string_field(&payload, "projection_name");
        let projection = resolve_projection_payload(self, &payload)?;
        let input =
            crate::application::graph_payload::parse_graph_topological_sort_input(projection);
        let metadata = BTreeMap::new();
        self.start_graph_analytics_job(
            "graph.topological_sort",
            projection_name.clone(),
            metadata.clone(),
        )?;
        let result = match self.graph_use_cases().topological_sort(input) {
            Ok(result) => result,
            Err(err) => {
                let _ = self.fail_graph_analytics_job(
                    "graph.topological_sort",
                    projection_name.clone(),
                    metadata.clone(),
                );
                return Err(collection_access_status(err));
            }
        };
        self.complete_graph_analytics_job("graph.topological_sort", projection_name, metadata)?;
        Ok(Response::new(json_payload_reply(
            crate::presentation::graph_json::graph_topological_sort_json(&result),
        )))
    }

    async fn create_row(
        &self,
        request: Request<JsonCreateRequest>,
    ) -> Result<Response<EntityReply>, Status> {
        let request = request.into_inner();
        let rt = self.clone();
        let reply = self
            .replicated_write(move || create_row_reply(&rt, request))
            .await?;
        Ok(Response::new(reply))
    }

    async fn create_row_typed(
        &self,
        request: Request<TypedCreateRowRequest>,
    ) -> Result<Response<EntityReply>, Status> {
        let request = request.into_inner();
        let rt = self.clone();
        let reply = self
            .replicated_write(move || create_row_typed_reply(&rt, request))
            .await?;
        Ok(Response::new(reply))
    }

    async fn create_node(
        &self,
        request: Request<JsonCreateRequest>,
    ) -> Result<Response<EntityReply>, Status> {
        let request = request.into_inner();
        let rt = self.clone();
        let reply = self
            .replicated_write(move || create_node_reply(&rt, request))
            .await?;
        Ok(Response::new(reply))
    }

    async fn create_edge(
        &self,
        request: Request<JsonCreateRequest>,
    ) -> Result<Response<EntityReply>, Status> {
        let request = request.into_inner();
        let rt = self.clone();
        let reply = self
            .replicated_write(move || create_edge_reply(&rt, request))
            .await?;
        Ok(Response::new(reply))
    }

    async fn create_vector(
        &self,
        request: Request<JsonCreateRequest>,
    ) -> Result<Response<EntityReply>, Status> {
        let request = request.into_inner();
        let rt = self.clone();
        let reply = self
            .replicated_write(move || create_vector_reply(&rt, request))
            .await?;
        Ok(Response::new(reply))
    }

    async fn create_document(
        &self,
        request: Request<JsonCreateRequest>,
    ) -> Result<Response<EntityReply>, Status> {
        let request = request.into_inner();
        let rt = self.clone();
        let reply = self
            .replicated_write(move || create_document_reply(&rt, request))
            .await?;
        Ok(Response::new(reply))
    }

    async fn create_kv(
        &self,
        request: Request<JsonCreateRequest>,
    ) -> Result<Response<EntityReply>, Status> {
        let request = request.into_inner();
        let rt = self.clone();
        let reply = self
            .replicated_write(move || create_kv_reply(&rt, request))
            .await?;
        Ok(Response::new(reply))
    }

    async fn bulk_create_rows(
        &self,
        request: Request<JsonBulkCreateRequest>,
    ) -> Result<Response<BulkEntityReply>, Status> {
        let request = request.into_inner();
        // spawn_blocking: bulk_create_rows_fast acquires segment_arc.write() internally.
        // Running it directly inside an async fn would block the Tokio worker thread,
        // starving other concurrent requests under high write concurrency.
        let rt = self.clone();
        let reply = self
            .replicated_write(move || bulk_create_rows_fast(&rt, request))
            .await?;
        Ok(Response::new(reply))
    }

    async fn bulk_insert_binary(
        &self,
        request: Request<proto::BinaryBulkInsertRequest>,
    ) -> Result<Response<proto::BulkInsertReply>, Status> {
        let request = request.into_inner();
        let rt = self.clone();
        let reply = self
            .replicated_write(move || bulk_insert_binary(&rt, request))
            .await?;
        Ok(Response::new(reply))
    }

    /// Issue #586 — Analytics slice 5: gRPC mirror of HTTP
    /// `BatchInsertEndpoint` (slice 4 / #582). The shared
    /// `process_batch_insert` pipeline holds the all-or-nothing commit,
    /// `AnalyticsSchemaRegistry` validation, and the process-wide
    /// durable idempotency receipts that this RPC shares with the HTTP
    /// (#582) and RedWire (#587) transports.
    ///
    /// Streaming contract:
    /// * First chunk MUST set `collection`. Subsequent chunks MAY omit it.
    ///   Switching `collection` mid-stream is rejected with
    ///   `INVALID_ARGUMENT` — one stream = one batch = one collection.
    /// * Initial-metadata `idempotency-key` (lowercase, gRPC convention)
    ///   flips dedup. Empty value treated as absent.
    /// * Oversize batches surface as `RESOURCE_EXHAUSTED` before any
    ///   storage write (mirrors HTTP 413).
    /// * Row K parse/schema failure surfaces as `FAILED_PRECONDITION`
    ///   with `x-row-index` + `x-batch-error-code` trailing metadata so
    ///   the caller can pinpoint the broken row without re-parsing the
    ///   message text. Storage is untouched on failure.
    async fn batch_insert(
        &self,
        request: Request<tonic::Streaming<BatchInsertChunk>>,
    ) -> Result<Response<BatchInsertReply>, Status> {
        let idempotency_key = request
            .metadata()
            .get("idempotency-key")
            .and_then(|v| v.to_str().ok())
            .map(|s| s.to_string())
            .filter(|s| !s.is_empty());

        let mut stream = request.into_inner();
        let mut collection: Option<String> = None;
        let mut rows: Vec<JsonValue> = Vec::new();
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
                collection = Some(chunk.collection.clone());
            }
            if chunk.row_json.is_empty() {
                continue;
            }
            let value: JsonValue = json_from_str(&chunk.row_json).map_err(|err| {
                Status::invalid_argument(format!("row_json is not valid JSON: {err}"))
            })?;
            rows.push(value);
        }
        let collection = collection.ok_or_else(|| {
            Status::invalid_argument("BatchInsert stream must contain at least one chunk")
        })?;

        let runtime = self.runtime.clone();
        let key = idempotency_key.clone();
        let outcome = self
            .replicated_write(move || {
                Ok(crate::server::handlers_entity::process_batch_insert(
                    &runtime,
                    &collection,
                    &rows,
                    key.as_deref(),
                ))
            })
            .await?;

        grpc_batch_outcome_to_reply(outcome)
    }

    async fn bulk_create_nodes(
        &self,
        request: Request<JsonBulkCreateRequest>,
    ) -> Result<Response<BulkEntityReply>, Status> {
        let request = request.into_inner();
        let rt = self.clone();
        let reply = self
            .replicated_write(move || bulk_create_reply(&rt, request, create_node_reply))
            .await?;
        Ok(Response::new(reply))
    }

    async fn bulk_create_edges(
        &self,
        request: Request<JsonBulkCreateRequest>,
    ) -> Result<Response<BulkEntityReply>, Status> {
        let request = request.into_inner();
        let rt = self.clone();
        let reply = self
            .replicated_write(move || bulk_create_reply(&rt, request, create_edge_reply))
            .await?;
        Ok(Response::new(reply))
    }

    async fn bulk_create_vectors(
        &self,
        request: Request<JsonBulkCreateRequest>,
    ) -> Result<Response<BulkEntityReply>, Status> {
        let request = request.into_inner();
        let rt = self.clone();
        let reply = self
            .replicated_write(move || bulk_create_reply(&rt, request, create_vector_reply))
            .await?;
        Ok(Response::new(reply))
    }

    async fn bulk_create_documents(
        &self,
        request: Request<JsonBulkCreateRequest>,
    ) -> Result<Response<BulkEntityReply>, Status> {
        let request = request.into_inner();
        let rt = self.clone();
        let reply = self
            .replicated_write(move || bulk_create_reply(&rt, request, create_document_reply))
            .await?;
        Ok(Response::new(reply))
    }

    async fn ask(&self, request: Request<AskRequest>) -> Result<Response<AskReply>, Status> {
        let ask_query = ask_query_from_request(request.into_inner(), false)?;
        let runtime = self.runtime.clone();

        let result = grpc_spawn_blocking(&self.runtime, move || {
            runtime
                .execute_ask("ASK via gRPC", &ask_query)
                .map_err(to_status)
        })
        .await??;
        Ok(Response::new(ask_reply_from_runtime_result(&result)?))
    }

    async fn ask_stream(
        &self,
        request: Request<AskRequest>,
    ) -> Result<Response<Self::AskStreamStream>, Status> {
        let ask_query = ask_query_from_request(request.into_inner(), true)?;
        let runtime = self.runtime.clone();
        let events = grpc_spawn_blocking(&self.runtime, move || {
            let result = runtime
                .execute_ask("ASK STREAM via gRPC", &ask_query)
                .map_err(to_status)?;
            ask_stream_events_from_runtime_result(&result)
        })
        .await??;
        let stream = tokio_stream::iter(events.into_iter().map(Ok));
        Ok(Response::new(Box::pin(stream) as Self::AskStreamStream))
    }

    async fn context_search(
        &self,
        request: Request<JsonPayloadRequest>,
    ) -> Result<Response<PayloadReply>, Status> {
        let payload = parse_json_payload(&request.into_inner().payload_json)?;
        let input = crate::application::query_payload::parse_context_search_input(&payload)
            .map_err(to_status)?;
        let result = self
            .runtime
            .search_context_input(input)
            .map_err(to_status)?;
        Ok(Response::new(json_payload_reply(
            crate::presentation::query_json::context_search_result_json(&result),
        )))
    }

    async fn embeddings(
        &self,
        request: Request<JsonPayloadRequest>,
    ) -> Result<Response<PayloadReply>, Status> {
        let payload = parse_json_payload(&request.into_inner().payload_json)?;
        let result = crate::ai::grpc_embeddings(&self.runtime, &payload).map_err(to_status)?;
        Ok(Response::new(json_payload_reply(result)))
    }

    async fn ai_prompt(
        &self,
        request: Request<JsonPayloadRequest>,
    ) -> Result<Response<PayloadReply>, Status> {
        let payload = parse_json_payload(&request.into_inner().payload_json)?;
        let result = crate::ai::grpc_prompt(&self.runtime, &payload).map_err(to_status)?;
        Ok(Response::new(json_payload_reply(result)))
    }

    async fn ai_credentials(
        &self,
        request: Request<JsonPayloadRequest>,
    ) -> Result<Response<PayloadReply>, Status> {
        let payload = parse_json_payload(&request.into_inner().payload_json)?;
        let result = crate::ai::grpc_credentials(&self.runtime, &payload).map_err(to_status)?;
        Ok(Response::new(json_payload_reply(result)))
    }

    async fn patch_entity(
        &self,
        request: Request<UpdateEntityRequest>,
    ) -> Result<Response<EntityReply>, Status> {
        let request = request.into_inner();
        let service = self.clone();
        self.replicated_write(move || patch_entity_reply(&service, request))
            .await
            .map(Response::new)
    }

    async fn create_snapshot(
        &self,
        _request: Request<Empty>,
    ) -> Result<Response<PayloadReply>, Status> {
        let snapshot = self
            .native_use_cases()
            .create_snapshot()
            .map_err(to_status)?;
        Ok(Response::new(PayloadReply {
            ok: true,
            payload: format!("{snapshot:?}"),
        }))
    }

    async fn create_export(
        &self,
        request: Request<ExportRequest>,
    ) -> Result<Response<PayloadReply>, Status> {
        let request = request.into_inner();
        if request.name.trim().is_empty() {
            return Err(Status::invalid_argument("export name cannot be empty"));
        }
        let export = self
            .native_use_cases()
            .create_export(request.name)
            .map_err(to_status)?;
        Ok(Response::new(PayloadReply {
            ok: true,
            payload: format!("{export:?}"),
        }))
    }

    async fn apply_retention(
        &self,
        _request: Request<Empty>,
    ) -> Result<Response<OperationReply>, Status> {
        self.native_use_cases()
            .apply_retention_policy()
            .map_err(to_status)?;
        Ok(Response::new(OperationReply {
            ok: true,
            message: "retention policy applied".to_string(),
        }))
    }

    async fn delete_entity(
        &self,
        request: Request<DeleteEntityRequest>,
    ) -> Result<Response<OperationReply>, Status> {
        let request = request.into_inner();
        let rt = self.clone();
        let request_id = request.id;
        self.replicated_write(move || {
            let output = rt
                .entity_use_cases()
                .delete(DeleteEntityInput {
                    collection: request.collection,
                    id: EntityId::new(request.id),
                })
                .map_err(entity_error_to_status)?;
            if !output.deleted {
                return Err(Status::not_found(format!(
                    "entity not found: {}",
                    request_id
                )));
            }
            Ok(())
        })
        .await?;
        Ok(Response::new(OperationReply {
            ok: true,
            message: format!("entity {request_id} deleted"),
        }))
    }

    async fn checkpoint(
        &self,
        _request: Request<Empty>,
    ) -> Result<Response<OperationReply>, Status> {
        self.native_use_cases().checkpoint().map_err(to_status)?;
        Ok(Response::new(OperationReply {
            ok: true,
            message: "checkpoint completed".to_string(),
        }))
    }

    async fn exchange_replica_volumes(
        &self,
        request: Request<crate::grpc::proto::ReplicaVolume>,
    ) -> Result<Response<crate::grpc::proto::ReplicaVolumes>, Status> {
        if self.auth_store.is_enabled()
            && authorized_principal(&request)?.to_string() != request.get_ref().node_id
        {
            return Err(Status::permission_denied("replica identity mismatch"));
        }
        let runtime = self.runtime.clone();
        let report = request.into_inner();
        tokio::task::spawn_blocking(move || runtime.exchange_volumes(report))
            .await
            .map_err(|_| Status::internal("volume observation unavailable"))?
            .map(Response::new)
    }

    async fn topology(
        &self,
        request: Request<TopologyRequest>,
    ) -> Result<Response<TopologyReply>, Status> {
        // Issue #167: the advertiser is the deep module — this RPC
        // resolves the auth context, snapshots the replica registry,
        // and hands the inputs over. The capability gate (ADR 0008 §1)
        // is enforced inside `TopologyAdvertiser::advertise`; we don't
        // duplicate it here.
        let auth = self.resolve_auth(request.metadata());
        if let Some(protocol) = request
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
        let primary_repl = self.runtime.primary_replication();
        let (replicas, current_lsn, epoch) = match primary_repl.as_ref() {
            Some(repl) => (
                repl.replica_snapshots(),
                repl.wal_buffer.current_lsn(),
                repl.topology_epoch(),
            ),
            // Standalone / replica role: advertise the primary slot
            // empty and zero replicas. The consumer falls back to
            // URI-only routing.
            None => (Vec::new(), 0, 0),
        };
        let lag = crate::replication::LagConfig::from_now();
        let topology = crate::replication::TopologyAdvertiser::advertise(
            &replicas,
            &auth,
            epoch,
            primary_endpoint,
            current_lsn,
            &lag,
        );
        let bytes = reddb_wire::encode_topology(&topology);
        Ok(Response::new(TopologyReply {
            topology_bytes: bytes,
        }))
    }

    async fn replication_status(
        &self,
        _request: Request<Empty>,
    ) -> Result<Response<PayloadReply>, Status> {
        let role = self.runtime.replication_role();
        let mut map = crate::json::Map::new();
        map.insert(
            "current_term".into(),
            JsonValue::Number(self.runtime.current_replication_term() as f64),
        );

        match role {
            crate::replication::ReplicationRole::Standalone => {
                map.insert("role".into(), JsonValue::String("standalone".into()));
            }
            crate::replication::ReplicationRole::Primary => {
                map.insert("role".into(), JsonValue::String("primary".into()));
                // Leader identity + resync counters (issue #839) — mirror
                // the HTTP `/replication/status` surface so a gRPC consumer
                // sees the same observability fields.
                map.insert("is_leader".into(), JsonValue::Bool(true));
                map.insert("leader".into(), JsonValue::String(self.runtime.node_id()));
                map.insert(
                    "full_resync_count".into(),
                    JsonValue::Number(self.runtime.replication_full_resync_count() as f64),
                );
                map.insert(
                    "partial_resync_count".into(),
                    JsonValue::Number(self.runtime.replication_partial_resync_count() as f64),
                );
                if let Some(repl) = self.runtime.primary_replication() {
                    let lsn = repl.current_logical_lsn();
                    map.insert("current_lsn".into(), JsonValue::Number(lsn as f64));
                    map.insert(
                        "commit_watermark".into(),
                        JsonValue::Number(self.runtime.commit_watermark() as f64),
                    );
                    map.insert(
                        "replica_count".into(),
                        JsonValue::Number(repl.replica_count() as f64),
                    );
                    // Per-replica lag in LSN-offset and wall-clock (#839).
                    let head_lsn = repl.current_logical_lsn();
                    let now_ms = crate::utils::now_unix_millis() as u128;
                    let replicas = repl
                        .replica_snapshots()
                        .into_iter()
                        .map(|replica| {
                            let mut replica_json = crate::json::Map::new();
                            replica_json.insert("id".into(), JsonValue::String(replica.id.clone()));
                            replica_json.insert(
                                "last_acked_lsn".into(),
                                JsonValue::Number(replica.last_acked_lsn as f64),
                            );
                            replica_json.insert(
                                "last_sent_lsn".into(),
                                JsonValue::Number(replica.last_sent_lsn as f64),
                            );
                            replica_json.insert(
                                "lag_lsn".into(),
                                JsonValue::Number(
                                    head_lsn.saturating_sub(replica.last_acked_lsn) as f64
                                ),
                            );
                            let lag_ms = now_ms.saturating_sub(replica.last_seen_at_unix_ms);
                            replica_json.insert(
                                "lag_seconds".into(),
                                JsonValue::Number((lag_ms as f64) / 1000.0),
                            );
                            replica_json.insert(
                                "rebootstrapping".into(),
                                JsonValue::Bool(replica.rebootstrapping),
                            );
                            JsonValue::Object(replica_json)
                        })
                        .collect();
                    map.insert("replicas".into(), JsonValue::Array(replicas));
                    if let Some(progress) = repl.replication_progress() {
                        map.insert(
                            "replication_lag_lsn".into(),
                            JsonValue::Number(progress.lag_lsn as f64),
                        );
                        map.insert(
                            "safe_replay_lsn".into(),
                            JsonValue::Number(progress.safe_replay_lsn as f64),
                        );
                    }
                    if let Some(floor) = repl.retention_floor_lsn() {
                        map.insert(
                            "retention_floor_lsn".into(),
                            JsonValue::Number(floor as f64),
                        );
                    }
                    let slots = repl
                        .slot_snapshots()
                        .into_iter()
                        .map(|slot| {
                            let mut slot_json = crate::json::Map::new();
                            slot_json
                                .insert("id".into(), JsonValue::String(slot.replica_id.clone()));
                            slot_json.insert(
                                "restart_lsn".into(),
                                JsonValue::Number(slot.restart_lsn as f64),
                            );
                            slot_json.insert(
                                "confirmed_lsn".into(),
                                JsonValue::Number(slot.confirmed_lsn() as f64),
                            );
                            slot_json.insert(
                                "invalidated".into(),
                                JsonValue::Bool(slot.invalidation_reason.is_some()),
                            );
                            if let Some(reason) = slot.invalidation_reason {
                                slot_json.insert(
                                    "invalidation_reason".into(),
                                    JsonValue::String(reason.as_str().to_string()),
                                );
                            }
                            JsonValue::Object(slot_json)
                        })
                        .collect();
                    map.insert("slots".into(), JsonValue::Array(slots));
                    if let Some(oldest) = repl
                        .logical_wal_spool
                        .as_ref()
                        .and_then(|spool| spool.oldest_lsn().ok().flatten())
                        .or_else(|| repl.wal_buffer.oldest_lsn())
                    {
                        map.insert(
                            "oldest_available_lsn".into(),
                            JsonValue::Number(oldest as f64),
                        );
                    }
                }
            }
            crate::replication::ReplicationRole::Replica { primary_addr } => {
                map.insert("role".into(), JsonValue::String("replica".into()));
                map.insert("is_leader".into(), JsonValue::Bool(false));
                map.insert("leader".into(), JsonValue::String(primary_addr.clone()));
                map.insert(
                    "primary_addr".into(),
                    JsonValue::String(primary_addr.clone()),
                );
                map.insert(
                    "last_applied_lsn".into(),
                    JsonValue::Number(
                        self.runtime.config_u64("replication.last_applied_lsn", 0) as f64
                    ),
                );
                map.insert(
                    "state".into(),
                    JsonValue::String(self.runtime.config_string("replication.state", "idle")),
                );
                let last_error = self.runtime.config_string("replication.last_error", "");
                if !last_error.is_empty() {
                    map.insert("last_error".into(), JsonValue::String(last_error));
                }
                map.insert(
                    "last_seen_primary_lsn".into(),
                    JsonValue::Number(
                        self.runtime
                            .config_u64("replication.last_seen_primary_lsn", 0)
                            as f64,
                    ),
                );
                map.insert(
                    "last_seen_oldest_lsn".into(),
                    JsonValue::Number(
                        self.runtime
                            .config_u64("replication.last_seen_oldest_lsn", 0)
                            as f64,
                    ),
                );
            }
        }

        Ok(Response::new(json_payload_reply(JsonValue::Object(map))))
    }

    async fn stream_wal_records(
        &self,
        request: Request<GrpcWalStreamRequest>,
    ) -> Result<Response<Self::StreamWalRecordsStream>, Status> {
        let account = self.caller_account(&request);
        let (rx, _, _) = start_wal_stream_sender(self, request.into_inner()).await?;
        Ok(Response::new(catalog_dispatch::account_stream(account, rx)))
    }

    async fn stream_wal_bidi(
        &self,
        request: Request<tonic::Streaming<crate::grpc::proto::WalStreamBidiRequest>>,
    ) -> Result<Response<Self::StreamWalBidiStream>, Status> {
        let account = self.caller_account(&request);
        let mut acking_account = account.clone();
        let (authenticated_replica_id, inline_ack_allowed) = if self.auth_store.is_enabled() {
            let principal = authorized_principal(&request)?;
            let can_ack =
                catalog_dispatch::principal_can_ack_replication(&self.auth_store, principal);
            (Some(principal.to_string()), can_ack)
        } else {
            (None, true)
        };
        let mut inbound = request.into_inner();
        let first = inbound.message().await?.ok_or_else(|| {
            Status::invalid_argument("StreamWalBidi requires an initial open frame")
        })?;
        let mut open_req = first.open.ok_or_else(|| {
            Status::invalid_argument("StreamWalBidi first frame must include open")
        })?;
        if let Some(auth_id) = &authenticated_replica_id {
            if let Some(req_id) = open_req.replica_id.as_deref().filter(|id| !id.is_empty()) {
                if req_id != auth_id {
                    return Err(Status::permission_denied(
                        "replica_id does not match authenticated identity",
                    ));
                }
            }
            open_req.replica_id = Some(auth_id.clone());
        }
        let (rx, primary, resolved_replica_id) = start_wal_stream_sender(self, open_req).await?;
        let effective_replica_id = authenticated_replica_id.or(resolved_replica_id);
        let runtime = self.runtime.clone();
        // Process inline binary replica ACKs directly on the same HTTP/2
        // stream, waking `commit_waiter` in sub-microsecond time without JSON
        // serialization, unary RPC overhead, or `spawn_blocking` thread hops
        // on steady-state ACKs (offloading only rare segment/spool prunes).
        tokio::spawn(async move {
            let Some(replica_id) = effective_replica_id else {
                return;
            };
            while let Ok(Some(frame)) = inbound.message().await {
                if primary.is_demoted()
                    || acking_account
                        .as_mut()
                        .is_some_and(|account| account.ended())
                {
                    break;
                }
                let Some(ack) = frame.ack else {
                    continue;
                };
                if !inline_ack_allowed {
                    continue;
                }
                primary.ack_replica_lsn_from_rpc(
                    &replica_id,
                    ack.applied_lsn,
                    ack.durable_lsn,
                    ack.apply_errors_total,
                    ack.divergence_total,
                );
                runtime.refresh_replication_flow_control();
                let current_lsn = runtime
                    .primary_logical_head_lsn()
                    .max(runtime.replication_commit_lsn())
                    .max(ack.applied_lsn)
                    .max(ack.durable_lsn);
                let needs_wal_prune = primary.wal_segment_bytes().is_some_and(|segment_bytes| {
                    primary.should_check_wal_segment_prune(current_lsn, segment_bytes)
                });
                let needs_spool_prune = primary.spool_prune_candidate();
                if needs_wal_prune || needs_spool_prune {
                    // B-39: Offload WAL segment / `logical.wal` spool pruning
                    // fire-and-forget behind a single-flight atomic gate so
                    // 30–60 ms spool rewrites NEVER block inline binary ACKs on
                    // the `StreamWalBidi` HTTP/2 reader task.
                    if let Some(prune_guard) = primary.try_begin_background_prune() {
                        let rt_prune = runtime.clone();
                        let rid_prune = replica_id.clone();
                        let applied_lsn = ack.applied_lsn;
                        let durable_lsn = ack.durable_lsn;
                        let apply_errors_total = ack.apply_errors_total;
                        let divergence_total = ack.divergence_total;
                        tokio::task::spawn_blocking(move || {
                            let _guard = prune_guard;
                            let _ = rt_prune.ack_primary_replica_lsn_from_rpc(
                                &rid_prune,
                                applied_lsn,
                                durable_lsn,
                                apply_errors_total,
                                divergence_total,
                            );
                        });
                    }
                }
            }
        });
        Ok(Response::new(catalog_dispatch::account_stream(account, rx)))
    }

    async fn pull_wal_records(
        &self,
        request: Request<JsonPayloadRequest>,
    ) -> Result<Response<PayloadReply>, Status> {
        let repl = self.runtime.primary_replication().ok_or_else(|| {
            Status::failed_precondition("this instance is not a replication primary")
        })?;

        let payload = request.into_inner().payload_json;
        let (open, routing_endpoints) =
            reddb_wire::replication::WalStreamOpen::decode_json_with_endpoints(payload.as_bytes())
                .map_err(|err| Status::invalid_argument(err.to_string()))?;
        let handshake = crate::replication::StreamHandshake::new(
            open.replica_id.as_deref().unwrap_or("<anonymous>"),
            open.term,
        );
        match self
            .runtime
            .term_fence()
            .classify(crate::replication::FenceBoundary::Handshake, handshake.term)
            .map_err(|err| crate::grpc::control_support::internal_status(&err))?
        {
            crate::replication::FenceVerdict::Fenced(err) => {
                return Err(Status::failed_precondition(err.to_string()));
            }
            crate::replication::FenceVerdict::Adopt { new_term } => {
                return Err(Status::failed_precondition(format!(
                    "replication stream term {new_term} is ahead of primary term {}",
                    self.runtime.current_replication_term()
                )));
            }
            crate::replication::FenceVerdict::Admit { .. } => {}
        }
        let mut since_lsn = open.since_lsn;
        let max_count = open.max_count;
        let await_data = open.await_data;
        let await_timeout_ms = open.await_timeout_ms.clamp(1, 30_000);
        // The records can be ahead of the log file, which is written later.
        let mut current_lsn = repl.current_logical_lsn();
        let mut oldest_available_lsn = repl
            .logical_wal_spool
            .as_ref()
            .and_then(|spool| spool.oldest_lsn().ok().flatten())
            .or_else(|| repl.wal_buffer.oldest_lsn());
        // PLAN.md Phase 11.4 — caller may identify itself so primary can
        // track per-replica `last_sent_lsn` and `last_seen_at_unix_ms`.
        let installed_snapshot_token = open.installed_snapshot_token;
        let replica_id = open.replica_id;

        // A replica that fell behind within the retention window resumes
        // via a partial resync from its slot position; one past the
        // retention cap is told to re-bootstrap (issue #832).
        let mut partial_resync = false;
        if let Some(id) = &replica_id {
            repl.ensure_replica_registered(id, since_lsn);
            repl.accept_replica_rebootstrap_snapshot(
                id,
                installed_snapshot_token.as_deref(),
                since_lsn,
            )
            .map_err(|error| Status::failed_precondition(error.to_string()))?;
            if let Some(endpoints) = routing_endpoints {
                self.runtime.register_routing_endpoints(id, endpoints);
            }
            match repl.plan_replica_resume(id, since_lsn, oldest_available_lsn) {
                crate::replication::primary::ResumeMode::FullRebootstrap { cause } => {
                    repl.set_replica_rebootstrapping(id, true);
                    let available_from_lsn = oldest_available_lsn.unwrap_or(current_lsn);
                    let catchup = self
                        .runtime
                        .primary_replica_catchup_mode(available_from_lsn, since_lsn)
                        .map_err(to_status)?
                        .map(|mode| reddb_wire::replication::CatchupModeReply {
                            mode: file_catchup_mode_to_wire(mode),
                            available_from_lsn: Some(available_from_lsn),
                            replica_lsn: Some(since_lsn),
                            reason: Some(cause.as_str().to_string()),
                        });
                    let chunk = reddb_wire::replication::WalStreamChunk {
                        records: Vec::new(),
                        current_lsn,
                        oldest_available_lsn,
                        partial_resync: false,
                        partial_resync_count: repl.partial_resync_count(),
                        needs_rebootstrap: true,
                        invalidation_reason: Some(cause.as_str().to_string()),
                        catchup,
                    };
                    return Ok(Response::new(PayloadReply {
                        ok: true,
                        payload: String::from_utf8(chunk.encode_json())
                            .unwrap_or_else(|_| "{}".to_string()),
                    }));
                }
                crate::replication::primary::ResumeMode::PartialResync { resume_lsn } => {
                    since_lsn = resume_lsn;
                    partial_resync = true;
                }
            }
        }

        if await_data && current_lsn <= since_lsn {
            let timeout = std::time::Duration::from_millis(await_timeout_ms);
            repl.await_logical_lsn_after(since_lsn, timeout).await;
            current_lsn = repl.current_logical_lsn();
            oldest_available_lsn = repl
                .logical_wal_spool
                .as_ref()
                .and_then(|spool| spool.oldest_lsn().ok().flatten())
                .or_else(|| repl.wal_buffer.oldest_lsn());
        }

        // Fan-out reads share ref-counted payloads: caught-up replicas read
        // straight from the in-memory WAL buffer without disk I/O (issue #832),
        // falling back to the durable spool only when lagging beyond RAM.
        let records = read_wal_records_fast_or_blocking(
            &self.runtime,
            &repl,
            since_lsn,
            max_count,
            usize::MAX,
        )
        .await?;
        let mut entries = Vec::with_capacity(records.len());
        let mut max_sent_lsn = since_lsn;
        // JSON hex doubles each payload; reserve envelope/protobuf/routing
        // overhead and never split a transaction record across replies.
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
            entries.push(reddb_wire::replication::WalStreamRecord {
                lsn: *lsn,
                data: data.as_ref().to_vec(),
            });
            if *lsn > max_sent_lsn {
                max_sent_lsn = *lsn;
            }
        }

        if let Some(id) = &replica_id {
            // Issue #812 — the replica identifies itself on every pull. The
            // first identified pull self-registers it (production path) so
            // the primary is no longer blind to its existence; reconnects are
            // idempotent. Per-replica `last_sent_lsn` then advances on pull.
            repl.note_replica_pull(id, max_sent_lsn);
        }

        let chunk = reddb_wire::replication::WalStreamChunk {
            records: entries,
            current_lsn,
            oldest_available_lsn,
            partial_resync,
            partial_resync_count: repl.partial_resync_count(),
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

    /// PLAN.md Phase 11.4 — replica reports applied + durable LSN to the
    /// primary after persisting a WAL batch. The request/reply payload
    /// contracts live in `reddb-wire`.
    /// Idempotent — older LSN values are clamped to the existing maximum.
    async fn ack_replica_lsn(
        &self,
        request: Request<JsonPayloadRequest>,
    ) -> Result<Response<PayloadReply>, Status> {
        let authenticated_replica_id = if self.auth_store.is_enabled() {
            Some(authorized_principal(&request)?.to_string())
        } else {
            None
        };
        let primary = self.runtime.primary_replication().ok_or_else(|| {
            Status::failed_precondition("this instance is not a replication primary")
        })?;

        let ack = reddb_wire::replication::WalStreamAck::decode_json(
            request.into_inner().payload_json.as_bytes(),
        )
        .map_err(|err| Status::invalid_argument(err.to_string()))?;
        let replica_id = ack.replica_id;
        if let Some(authenticated_replica_id) = &authenticated_replica_id {
            if replica_id != *authenticated_replica_id {
                return Err(Status::permission_denied(
                    "replica_id does not match authenticated identity",
                ));
            }
        }
        let effective_replica_id = authenticated_replica_id.unwrap_or(replica_id);
        let applied_lsn = ack.applied_lsn;
        let durable_lsn = ack.durable_lsn;
        let apply_errors_total = ack.apply_errors_total;
        let divergence_total = ack.divergence_total;

        let runtime = self.runtime.clone();
        let replica_id_for_ack = effective_replica_id.clone();
        grpc_spawn_blocking_admitted(&self.runtime, &primary.wal_read_admission, move || {
            runtime
                .ack_primary_replica_lsn_from_rpc(
                    &replica_id_for_ack,
                    applied_lsn,
                    durable_lsn,
                    apply_errors_total,
                    divergence_total,
                )
                .map_err(to_status)
        })
        .await??;

        let reply = reddb_wire::replication::WalStreamAckReply::from_ack(
            &reddb_wire::replication::WalStreamAck {
                replica_id: effective_replica_id,
                applied_lsn,
                durable_lsn,
                apply_errors_total,
                divergence_total,
            },
        );
        Ok(Response::new(PayloadReply {
            ok: true,
            payload: String::from_utf8(reply.encode_json()).unwrap_or_else(|_| "{}".to_string()),
        }))
    }

    async fn replication_snapshot(
        &self,
        request: Request<Empty>,
    ) -> Result<Response<PayloadReply>, Status> {
        let replica_id = if self.auth_store.is_enabled() {
            authorized_principal(&request)?.to_string()
        } else {
            snapshot_metadata_string(request.metadata(), "x-reddb-replica-id")?
                .filter(|replica_id| !replica_id.trim().is_empty())
                .ok_or_else(|| {
                    Status::invalid_argument(
                        "x-reddb-replica-id is required when authentication is disabled",
                    )
                })?
        };
        // Issue #830 resumable transfer control headers (all optional — their
        // absence preserves the legacy whole-snapshot envelope).
        let snapshot_max_bytes =
            snapshot_metadata_usize(request.metadata(), "x-reddb-snapshot-max-bytes")?;
        let snapshot_offset =
            snapshot_metadata_usize(request.metadata(), "x-reddb-snapshot-offset")?.unwrap_or(0);
        let requested_snapshot_token =
            snapshot_metadata_string(request.metadata(), "x-reddb-snapshot-token")?;
        let resumed_snapshot_transfer = requested_snapshot_token.is_some();
        // A new replica needs only the image and its side files, not the base
        // backup, which has the same rows again in another form (B-508).
        let image_only = snapshot_max_bytes.is_some()
            && snapshot_metadata_string(request.metadata(), "x-reddb-snapshot-image")?.is_some();
        let db = self.runtime.db();
        let repl = self.runtime.primary_replication().ok_or_else(|| {
            Status::failed_precondition("this instance is not a replication primary")
        })?;
        let runtime = self.runtime.clone();
        let admission = repl.wal_read_admission.clone();
        let too_many_copies = || {
            Status::resource_exhausted(
                "other replicas are fetching their first copy, try again later",
            )
        };
        if image_only && !resumed_snapshot_transfer && !repl.has_room_for_snapshot() {
            return Err(too_many_copies());
        }
        let copies = Arc::downgrade(&repl);
        let reply = grpc_spawn_blocking_admitted(&self.runtime, &admission, move || {
            use std::io::{Read, Seek, SeekFrom};

            // Pin a replication slot for this replica at bootstrap start so the WAL
            // frontier it needs is retained until catch-up finishes (issue #830 —
            // kills the initial-sync-vs-retention race that produces stalled_gap).
            let slot_restart_lsn = repl.register_replica(replica_id.clone());

            let basebackup_chunk_bytes = snapshot_max_bytes.unwrap_or(4 * 1024 * 1024).max(1);
            let resumed_basebackup_lsn = requested_snapshot_token
                .as_deref()
                .and_then(replication_snapshot_token_lsn);
            let file_plan = runtime.primary_replica_file_plan();

            // Fast path for resumed chunked transfers: serve directly from the
            // pinned snapshot file without taking `vault_publication_lock`,
            // re-capturing the live DB, or failing if the live DB shrank.
            let pinned_chunk = match (requested_snapshot_token.as_deref(), snapshot_max_bytes) {
                (Some(token), Some(max_bytes)) => repl
                    .read_pinned_snapshot_chunk(token, &replica_id, snapshot_offset, max_bytes)
                    .map_err(|err| {
                        if err.kind() == std::io::ErrorKind::InvalidInput {
                            Status::invalid_argument(err.to_string())
                        } else {
                            crate::grpc::control_support::internal_status(&err)
                        }
                    })?,
                _ => None,
            };

            if image_only && resumed_snapshot_transfer && pinned_chunk.is_none() {
                // Another copy could have other bytes at the same place.
                return Err(Status::failed_precondition(
                    "the primary no longer has this copy, so the replica has to start again",
                ));
            }
            if let Some(piece) = pinned_chunk {
                let (chunk_bytes, total_bytes) = (piece.bytes, piece.total_bytes);
                let basebackup_manifest = match (resumed_basebackup_lsn, &file_plan) {
                    (Some(checkpoint_lsn), Some(plan)) if !image_only => {
                        let backup =
                            reddb_file::BaseBackupPlan::new(plan.timeline, 0, checkpoint_lsn);
                        Some(
                            reddb_file::PrimaryReplicaBaseBackupManifest::read_from_path(
                                plan.basebackup_path(&backup),
                            )
                            .map_err(|err| {
                                Status::failed_precondition(format!(
                                    "snapshot token basebackup is not available: {err}"
                                ))
                            })?,
                        )
                    }
                    _ => None,
                };
                let mut chunk = reddb_wire::replication::BaseBackupChunk::new(
                    replica_id.clone(),
                    slot_restart_lsn,
                );
                chunk.snapshot_lsn = Some(piece.snapshot_lsn);
                chunk.snapshot_checksum = piece.checksum.map(u64::from);
                if let (Some(manifest), Some(plan)) = (&basebackup_manifest, &file_plan) {
                    attach_basebackup_snapshot_fields(
                        &mut chunk,
                        manifest,
                        &plan.basebackup_dir(),
                        snapshot_offset,
                    )?;
                }
                if let Some(path) = db.path() {
                    let snapshot_token = requested_snapshot_token
                        .expect("invariant: pinned chunk requires requested token");
                    if let Some(manifest) = &basebackup_manifest {
                        repl.record_replica_rebootstrap_snapshot(
                            &replica_id,
                            &snapshot_token,
                            manifest.timeline,
                            manifest.checkpoint_lsn,
                            resumed_snapshot_transfer,
                        )
                        .map_err(|error| Status::failed_precondition(error.to_string()))?;
                    }
                    let next_offset =
                        (snapshot_offset as u64).saturating_add(chunk_bytes.len() as u64);
                    chunk.snapshot_token = Some(snapshot_token);
                    chunk.snapshot_total_bytes = Some(total_bytes);
                    chunk.snapshot_path = Some(path.display().to_string());
                    chunk.snapshot_offset = snapshot_offset as u64;
                    chunk.snapshot_chunk = Some(chunk_bytes);
                    chunk.next_snapshot_offset = Some(next_offset);
                    chunk.snapshot_complete = next_offset == total_bytes;
                    if let (true, true, Some(token)) = (
                        image_only,
                        chunk.snapshot_complete,
                        chunk.snapshot_token.as_deref(),
                    ) {
                        repl.unpin_replication_snapshot(token);
                    }
                }
                return Ok::<(Vec<u8>, bool), Status>((chunk.encode_json(), false));
            }

            // Keep the native image and its logical cursor on one publication
            // boundary. The pager owns the lifetime file lock; a second handle
            // cannot read that live file on Windows.
            let store = db.store();
            let publication = store.vault_publication_lock.lock();
            let snapshot = runtime.capture_serverless_snapshot().map_err(to_status)?;

            let snapshot_lsn = repl.position_for_copy();
            let basebackup_manifest = if let Some(checkpoint_lsn) = resumed_basebackup_lsn {
                if let Some(plan) = runtime.primary_replica_file_plan() {
                    let backup = reddb_file::BaseBackupPlan::new(plan.timeline, 0, checkpoint_lsn);
                    Some(
                        reddb_file::PrimaryReplicaBaseBackupManifest::read_from_path(
                            plan.basebackup_path(&backup),
                        )
                        .map_err(|err| {
                            Status::failed_precondition(format!(
                                "snapshot token basebackup is not available: {err}"
                            ))
                        })?,
                    )
                } else {
                    None
                }
            } else if image_only {
                // It would hold all rows in memory, and nothing reads it.
                None
            } else {
                runtime
                    .create_primary_replica_basebackup(basebackup_chunk_bytes)
                    .map_err(to_status)?
            };

            let mut chunk =
                reddb_wire::replication::BaseBackupChunk::new(replica_id.clone(), slot_restart_lsn);
            chunk.snapshot_lsn = Some(snapshot_lsn);
            if let Some(manifest) = &basebackup_manifest {
                if let Some(plan) = runtime.primary_replica_file_plan() {
                    attach_basebackup_snapshot_fields(
                        &mut chunk,
                        manifest,
                        &plan.basebackup_dir(),
                        snapshot_offset,
                    )?;
                }
            }
            let mut pin_after_release: Option<(String, u64)> = None;
            if let Some(path) = db.path() {
                let total_bytes = std::fs::metadata(snapshot.path())
                    .map_err(|e| crate::grpc::control_support::internal_status(&e))?
                    .len();
                let token_lsn = basebackup_manifest
                    .as_ref()
                    .map(|manifest| manifest.checkpoint_lsn)
                    .unwrap_or(snapshot_lsn);
                let snapshot_token = requested_snapshot_token.unwrap_or_else(|| {
                    format!(
                        "snapshot:{replica_id}:{token_lsn}:{total_bytes}:{}",
                        crate::crypto::uuid::Uuid::new_v4()
                    )
                });
                if let Some(manifest) = &basebackup_manifest {
                    repl.record_replica_rebootstrap_snapshot(
                        &replica_id,
                        &snapshot_token,
                        manifest.timeline,
                        manifest.checkpoint_lsn,
                        resumed_snapshot_transfer,
                    )
                    .map_err(|error| Status::failed_precondition(error.to_string()))?;
                }
                chunk.snapshot_token = Some(snapshot_token.clone());
                chunk.snapshot_total_bytes = Some(total_bytes);
                chunk.snapshot_path = Some(path.display().to_string());

                if let Some(max_bytes) = snapshot_max_bytes {
                    let max_bytes = max_bytes.max(1);
                    let offset_u64 = snapshot_offset as u64;
                    if offset_u64 > total_bytes {
                        return Err(Status::invalid_argument(
                            "x-reddb-snapshot-offset is beyond snapshot size",
                        ));
                    }
                    let next_offset = offset_u64.saturating_add(max_bytes as u64).min(total_bytes);
                    let read_len = usize::try_from(next_offset - offset_u64)
                        .map_err(|_| Status::invalid_argument("snapshot chunk length overflow"))?;
                    let mut buf = vec![0u8; read_len];
                    if read_len > 0 {
                        let mut file = std::fs::File::open(snapshot.path())
                            .map_err(|e| crate::grpc::control_support::internal_status(&e))?;
                        file.seek(SeekFrom::Start(offset_u64))
                            .map_err(|e| crate::grpc::control_support::internal_status(&e))?;
                        file.read_exact(&mut buf)
                            .map_err(|e| crate::grpc::control_support::internal_status(&e))?;
                    }
                    chunk.snapshot_offset = offset_u64;
                    chunk.snapshot_chunk = Some(buf);
                    chunk.next_snapshot_offset = Some(next_offset);
                    chunk.snapshot_complete = next_offset == total_bytes;
                    let has_more_basebackup_chunks = basebackup_manifest
                        .as_ref()
                        .is_some_and(|manifest| manifest.chunks.len() > 1);
                    if !chunk.snapshot_complete || has_more_basebackup_chunks {
                        pin_after_release = Some((snapshot_token, total_bytes));
                    }
                } else {
                    let bytes = std::fs::read(snapshot.path())
                        .map_err(|e| crate::grpc::control_support::internal_status(&e))?;
                    chunk.snapshot_hex = Some(bytes);
                    chunk.snapshot_offset = 0;
                    chunk.next_snapshot_offset = chunk.snapshot_total_bytes;
                    chunk.snapshot_complete = true;
                }
                if image_only || snapshot_max_bytes.is_none() {
                    chunk.metadata_binary = read_snapshot_sidecar(
                        &crate::physical::PhysicalMetadataFile::metadata_binary_path_for(path),
                    )?;
                    chunk.metadata_json = read_snapshot_sidecar(
                        &crate::physical::PhysicalMetadataFile::metadata_path_for(path),
                    )?;
                }
            }
            drop(publication);
            let checksum = image_only
                .then(|| crate::replication::primary::file_checksum(snapshot.path()))
                .transpose()
                .map_err(|e| crate::grpc::control_support::internal_status(&e))?;
            chunk.snapshot_checksum = checksum.map(u64::from);
            let mut pinned = false;
            if let Some((token, total_bytes)) = pin_after_release {
                pinned = repl.pin_replication_snapshot(
                    token,
                    replica_id,
                    snapshot_lsn,
                    total_bytes,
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
        let (payload, pinned) = reply;
        if pinned {
            // Without this, the copy of a replica that never comes back stays
            // on the disk until another one asks.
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
        Ok(Response::new(PayloadReply {
            ok: true,
            payload: String::from_utf8(payload).unwrap_or_else(|_| "{}".to_string()),
        }))
    }

    async fn submit_ask_side_effects(
        &self,
        request: Request<JsonPayloadRequest>,
    ) -> Result<Response<PayloadReply>, Status> {
        if !matches!(
            self.runtime.replication_role(),
            crate::replication::ReplicationRole::Primary
        ) {
            return Err(Status::failed_precondition(
                "ASK side effects can only be submitted to a replication primary",
            ));
        }

        let payload = parse_json_payload(&request.into_inner().payload_json)?;
        let applied = self
            .runtime
            .apply_primary_ask_side_effects_payload(&payload)
            .map_err(to_status)?;
        Ok(Response::new(json_payload_reply(applied)))
    }

    // =========================================================================
    // Auth RPCs
    // =========================================================================

    async fn auth_bootstrap(
        &self,
        request: Request<JsonPayloadRequest>,
    ) -> Result<Response<PayloadReply>, Status> {
        let peer = request.remote_addr().map(|addr| addr.ip());
        crate::server::handlers_auth::admit_network_bootstrap(peer, |name| {
            // Present but not ASCII still counts as present.
            request
                .metadata()
                .get(name)
                .map(|value| value.to_str().unwrap_or_default())
        })
        .map_err(Status::permission_denied)?;
        let payload = parse_json_payload(&request.into_inner().payload_json)?;
        let username = json_string_field(&payload, "username")
            .ok_or_else(|| Status::invalid_argument("missing field: username"))?;
        let password = json_string_field(&payload, "password")
            .ok_or_else(|| Status::invalid_argument("missing field: password"))?;

        let result = self
            .auth_store
            .bootstrap(&username, &password)
            .map_err(|e| Status::failed_precondition(e.to_string()))?;

        let mut map = Map::new();
        map.insert("ok".into(), JsonValue::Bool(true));
        map.insert("username".into(), JsonValue::String(result.user.username));
        map.insert(
            "role".into(),
            JsonValue::String(result.user.role.as_str().to_string()),
        );
        map.insert("api_key".into(), JsonValue::String(result.api_key.key));
        map.insert(
            "api_key_name".into(),
            JsonValue::String(result.api_key.name),
        );
        if let Some(cert) = result.certificate {
            map.insert("certificate".into(), JsonValue::String(cert));
            map.insert(
                "message".into(),
                JsonValue::String(
                    "Save this certificate — it is the ONLY way to unseal the vault after restart."
                        .into(),
                ),
            );
        }
        crate::auth::unsaved_accounts::add_unsaved_change_warning(&self.auth_store, &mut map);

        Ok(Response::new(json_payload_reply(JsonValue::Object(map))))
    }

    async fn auth_login(
        &self,
        request: Request<JsonPayloadRequest>,
    ) -> Result<Response<PayloadReply>, Status> {
        if !self.auth_store.is_enabled() {
            return Err(Status::failed_precondition("authentication is disabled"));
        }

        let source = request.remote_addr().map(|addr| addr.ip());
        let payload = parse_json_payload(&request.into_inner().payload_json)?;
        let username = json_string_field(&payload, "username")
            .ok_or_else(|| Status::invalid_argument("missing field: username"))?;
        let password = json_string_field(&payload, "password")
            .ok_or_else(|| Status::invalid_argument("missing field: password"))?;

        let tenant = grpc_account_tenant(&payload)?;
        let tenant = tenant.as_deref();

        let store = &self.auth_store;
        let session = match store.guarded_password_login(tenant, &username, source, || {
            store.authenticate_active(tenant, &username, &password)
        }) {
            Ok(session) => session,
            Err(crate::auth::AuthError::RateLimited(limited)) => {
                let message = crate::auth::AuthError::RateLimited(limited).to_string();
                let mut status = Status::resource_exhausted(message);
                if let Ok(value) = limited.retry_after_secs.to_string().parse() {
                    status.metadata_mut().insert("retry-after", value);
                }
                return Err(status);
            }
            Err(err) => return Err(Status::unauthenticated(err.to_string())),
        };

        let mut map = Map::new();
        map.insert("token".into(), JsonValue::String(session.token));
        map.insert("username".into(), JsonValue::String(session.username));
        if let Some(tenant) = session.tenant_id {
            map.insert("tenant_id".into(), JsonValue::String(tenant));
        }
        map.insert(
            "role".into(),
            JsonValue::String(session.role.as_str().to_string()),
        );
        map.insert(
            "expires_at".into(),
            JsonValue::Number(session.expires_at as f64),
        );

        Ok(Response::new(json_payload_reply(JsonValue::Object(map))))
    }

    async fn auth_create_user(
        &self,
        request: Request<JsonPayloadRequest>,
    ) -> Result<Response<PayloadReply>, Status> {
        if !self.auth_store.is_enabled() {
            return Err(Status::failed_precondition("authentication is disabled"));
        }

        let (actor, actor_role) = grpc_request_identity(&request)
            .ok_or_else(|| Status::unauthenticated("authentication required"))?;

        let payload = parse_json_payload(&request.into_inner().payload_json)?;
        let username = json_string_field(&payload, "username")
            .ok_or_else(|| Status::invalid_argument("missing field: username"))?;
        let password = json_string_field(&payload, "password")
            .ok_or_else(|| Status::invalid_argument("missing field: password"))?;
        let role_str = json_string_field(&payload, "role").unwrap_or_else(|| "read".to_string());
        let role = crate::auth::Role::from_str(&role_str)
            .ok_or_else(|| Status::invalid_argument(format!("invalid role: {role_str}")))?;

        let tenant = grpc_account_tenant(&payload)?;
        let caller = AccountCaller::Request(Some(AuthCaller {
            id: actor,
            role: actor_role,
        }));
        let user = create_user_for(
            &self.auth_store,
            &caller,
            tenant,
            &username,
            &password,
            role,
        )
        .map_err(account_refusal_status)?;

        let mut map = Map::new();
        map.insert("username".into(), JsonValue::String(user.username));
        if let Some(tenant) = user.tenant_id {
            map.insert("tenant_id".into(), JsonValue::String(tenant));
        }
        map.insert(
            "role".into(),
            JsonValue::String(user.role.as_str().to_string()),
        );
        map.insert("enabled".into(), JsonValue::Bool(user.enabled));
        map.insert(
            "created_at".into(),
            JsonValue::Number(user.created_at as f64),
        );
        crate::auth::unsaved_accounts::add_unsaved_change_warning(&self.auth_store, &mut map);

        Ok(Response::new(json_payload_reply(JsonValue::Object(map))))
    }

    async fn auth_delete_user(
        &self,
        request: Request<JsonPayloadRequest>,
    ) -> Result<Response<PayloadReply>, Status> {
        if !self.auth_store.is_enabled() {
            return Err(Status::failed_precondition("authentication is disabled"));
        }

        let (actor, actor_role) = grpc_request_identity(&request)
            .ok_or_else(|| Status::unauthenticated("authentication required"))?;

        let payload = parse_json_payload(&request.into_inner().payload_json)?;
        let username = json_string_field(&payload, "username")
            .ok_or_else(|| Status::invalid_argument("missing field: username"))?;

        let tenant = grpc_account_tenant(&payload)?;
        let caller = AccountCaller::Request(Some(AuthCaller {
            id: actor,
            role: actor_role,
        }));
        let deleted = delete_user_for(&self.auth_store, &caller, tenant, &username)
            .map_err(account_refusal_status)?;
        // See `handle_auth_delete_user`.
        self.runtime.invalidate_result_cache();

        let mut map = Map::new();
        map.insert("deleted".into(), JsonValue::Bool(true));
        map.insert("username".into(), JsonValue::String(deleted.username));
        if let Some(tenant) = deleted.tenant {
            map.insert("tenant_id".into(), JsonValue::String(tenant));
        }
        crate::auth::unsaved_accounts::add_unsaved_change_warning(&self.auth_store, &mut map);

        Ok(Response::new(json_payload_reply(JsonValue::Object(map))))
    }

    async fn auth_list_users(
        &self,
        request: Request<Empty>,
    ) -> Result<Response<PayloadReply>, Status> {
        if !self.auth_store.is_enabled() {
            return Err(Status::failed_precondition("authentication is disabled"));
        }
        let (actor, _) = grpc_request_identity(&request)
            .ok_or_else(|| Status::unauthenticated("authentication required"))?;
        let tenant_filter = actor.tenant.as_deref().map(Some);
        let users = self.auth_store.list_users_scoped(tenant_filter);
        let user_list: Vec<JsonValue> = users
            .into_iter()
            .map(|u| {
                let mut m = Map::new();
                m.insert("username".into(), JsonValue::String(u.username));
                if let Some(tenant) = u.tenant_id {
                    m.insert("tenant_id".into(), JsonValue::String(tenant));
                }
                m.insert(
                    "role".into(),
                    JsonValue::String(u.role.as_str().to_string()),
                );
                m.insert("enabled".into(), JsonValue::Bool(u.enabled));
                m.insert("created_at".into(), JsonValue::Number(u.created_at as f64));
                m.insert("updated_at".into(), JsonValue::Number(u.updated_at as f64));

                let keys: Vec<JsonValue> = u
                    .api_keys
                    .iter()
                    .map(|k| {
                        let mut km = Map::new();
                        let redacted = if k.key.len() > 6 {
                            format!("{}...", &k.key[..6])
                        } else {
                            k.key.clone()
                        };
                        km.insert("key".into(), JsonValue::String(redacted));
                        km.insert("name".into(), JsonValue::String(k.name.clone()));
                        km.insert(
                            "role".into(),
                            JsonValue::String(k.role.as_str().to_string()),
                        );
                        km.insert("created_at".into(), JsonValue::Number(k.created_at as f64));
                        JsonValue::Object(km)
                    })
                    .collect();
                m.insert("api_keys".into(), JsonValue::Array(keys));

                JsonValue::Object(m)
            })
            .collect();

        let mut map = Map::new();
        map.insert("users".into(), JsonValue::Array(user_list));

        Ok(Response::new(json_payload_reply(JsonValue::Object(map))))
    }

    async fn auth_create_api_key(
        &self,
        request: Request<JsonPayloadRequest>,
    ) -> Result<Response<PayloadReply>, Status> {
        if !self.auth_store.is_enabled() {
            return Err(Status::failed_precondition("authentication is disabled"));
        }
        let (actor, actor_role) = grpc_request_identity(&request)
            .ok_or_else(|| Status::unauthenticated("authentication required"))?;
        let payload = parse_json_payload(&request.into_inner().payload_json)?;
        let username = json_string_field(&payload, "username")
            .ok_or_else(|| Status::invalid_argument("missing field: username"))?;
        let name = json_string_field(&payload, "name")
            .ok_or_else(|| Status::invalid_argument("missing field: name"))?;
        let role_str = json_string_field(&payload, "role").unwrap_or_else(|| "read".to_string());
        let role = crate::auth::Role::from_str(&role_str)
            .ok_or_else(|| Status::invalid_argument(format!("invalid role: {role_str}")))?;

        let expires_at = api_key_deadline(&payload).map_err(account_refusal_status)?;
        let tenant = grpc_account_tenant(&payload)?;
        let caller = AccountCaller::Request(Some(AuthCaller {
            id: actor,
            role: actor_role,
        }));
        let api_key = create_api_key_for(
            &self.auth_store,
            &caller,
            tenant,
            &username,
            &name,
            role,
            expires_at,
        )
        .map_err(account_refusal_status)?;

        let mut map = Map::new();
        map.insert("key".into(), JsonValue::String(api_key.key));
        map.insert(
            "expires_at".into(),
            api_key.expires_at.map_or(JsonValue::Null, |deadline| {
                JsonValue::Number(deadline as f64)
            }),
        );
        map.insert("name".into(), JsonValue::String(api_key.name));
        map.insert(
            "role".into(),
            JsonValue::String(api_key.role.as_str().to_string()),
        );
        map.insert(
            "created_at".into(),
            JsonValue::Number(api_key.created_at as f64),
        );
        crate::auth::unsaved_accounts::add_unsaved_change_warning(&self.auth_store, &mut map);

        Ok(Response::new(json_payload_reply(JsonValue::Object(map))))
    }

    async fn auth_revoke_api_key(
        &self,
        request: Request<JsonPayloadRequest>,
    ) -> Result<Response<PayloadReply>, Status> {
        if !self.auth_store.is_enabled() {
            return Err(Status::failed_precondition("authentication is disabled"));
        }
        let (actor, actor_role) = grpc_request_identity(&request)
            .ok_or_else(|| Status::unauthenticated("authentication required"))?;
        let payload = parse_json_payload(&request.into_inner().payload_json)?;
        let key = json_string_field(&payload, "key")
            .ok_or_else(|| Status::invalid_argument("missing field: key"))?;

        let caller = AuthCaller {
            id: actor,
            role: actor_role,
        };
        revoke_api_key_for(&self.auth_store, &caller, &key).map_err(account_refusal_status)?;

        let mut map = Map::new();
        map.insert("revoked".into(), JsonValue::Bool(true));
        crate::auth::unsaved_accounts::add_unsaved_change_warning(&self.auth_store, &mut map);

        Ok(Response::new(json_payload_reply(JsonValue::Object(map))))
    }

    async fn auth_change_password(
        &self,
        request: Request<JsonPayloadRequest>,
    ) -> Result<Response<PayloadReply>, Status> {
        if !self.auth_store.is_enabled() {
            return Err(Status::failed_precondition("authentication is disabled"));
        }

        let (actor, actor_role) = grpc_request_identity(&request)
            .ok_or_else(|| Status::unauthenticated("authentication required"))?;

        let payload = parse_json_payload(&request.into_inner().payload_json)?;
        let named = grpc_account_tenant(&payload)?;
        // Only a caller without a tenant can name one, as in the calls above.
        let tenant = actor.tenant.clone().or(named);
        let target_username =
            json_string_field(&payload, "username").unwrap_or_else(|| actor.username.clone());
        let old_password = json_string_field(&payload, "old_password")
            .ok_or_else(|| Status::invalid_argument("missing field: old_password"))?;
        let new_password = json_string_field(&payload, "new_password")
            .ok_or_else(|| Status::invalid_argument("missing field: new_password"))?;

        let target = crate::auth::UserId::from_parts(tenant.as_deref(), &target_username);
        if target != actor {
            if !actor_role.can_admin() {
                return Err(Status::permission_denied("admin role required"));
            }
            self.auth_store
                .authorize_account_change(
                    &actor,
                    actor_role,
                    crate::auth::account_changes::AccountChange::PasswordWithOldOne,
                    &target,
                )
                .map_err(Status::permission_denied)?;
        }

        self.auth_store
            .change_password_in_tenant(
                tenant.as_deref(),
                &target_username,
                &old_password,
                &new_password,
            )
            .map_err(|e| Status::unauthenticated(e.to_string()))?;

        let mut map = Map::new();
        map.insert("changed".into(), JsonValue::Bool(true));
        map.insert("username".into(), JsonValue::String(target_username));
        if let Some(tenant) = tenant {
            map.insert("tenant_id".into(), JsonValue::String(tenant));
        }
        crate::auth::unsaved_accounts::add_unsaved_change_warning(&self.auth_store, &mut map);

        Ok(Response::new(json_payload_reply(JsonValue::Object(map))))
    }

    async fn auth_who_am_i(
        &self,
        request: Request<Empty>,
    ) -> Result<Response<PayloadReply>, Status> {
        let auth = self.resolve_auth(request.metadata());

        let mut map = Map::new();
        match &auth {
            AuthResult::Authenticated {
                principal,
                role,
                source,
            } => {
                map.insert("authenticated".into(), JsonValue::Bool(true));
                map.insert(
                    "username".into(),
                    JsonValue::String(principal.username.clone()),
                );
                if let Some(tenant) = &principal.tenant {
                    map.insert("tenant_id".into(), JsonValue::String(tenant.clone()));
                }
                map.insert("role".into(), JsonValue::String(role.as_str().to_string()));
                let method = match source {
                    crate::auth::middleware::AuthSource::Password => "token",
                    crate::auth::middleware::AuthSource::ClientCert => "client_cert",
                    crate::auth::middleware::AuthSource::Oauth => "oauth",
                };
                map.insert("auth_method".into(), JsonValue::String(method.to_string()));
            }
            AuthResult::Anonymous => {
                map.insert("authenticated".into(), JsonValue::Bool(false));
                map.insert(
                    "auth_method".into(),
                    JsonValue::String("anonymous".to_string()),
                );
            }
            AuthResult::Denied(reason) => {
                map.insert("authenticated".into(), JsonValue::Bool(false));
                map.insert("denied".into(), JsonValue::Bool(true));
                map.insert("reason".into(), JsonValue::String(reason.clone()));
            }
        }

        map.insert(
            "auth_enabled".into(),
            JsonValue::Bool(self.auth_store.is_enabled()),
        );

        Ok(Response::new(json_payload_reply(JsonValue::Object(map))))
    }

    // =========================================================================
    // DDL: Create / Drop / Describe Collection
    // =========================================================================

    async fn create_collection(
        &self,
        request: Request<JsonPayloadRequest>,
    ) -> Result<Response<PayloadReply>, Status> {
        let payload = parse_json_payload(&request.into_inner().payload_json)?;
        let name = json_string_field(&payload, "name")
            .ok_or_else(|| Status::invalid_argument("missing field: name"))?;
        let default_ttl_ms =
            crate::application::ttl_payload::parse_collection_default_ttl_ms(&payload)
                .map_err(entity_error_to_status)?;

        self.runtime
            .create_untyped_collection(&name, default_ttl_ms)
            .map_err(collection_access_status)?;

        let mut map = Map::new();
        map.insert("ok".into(), JsonValue::Bool(true));
        map.insert("collection".into(), JsonValue::String(name));
        if let Some(default_ttl_ms) = default_ttl_ms {
            map.insert(
                "default_ttl_ms".into(),
                JsonValue::Number(default_ttl_ms as f64),
            );
            map.insert(
                "default_ttl".into(),
                JsonValue::String(crate::application::ttl_payload::format_ttl_ms(
                    default_ttl_ms,
                )),
            );
        }
        Ok(Response::new(json_payload_reply(JsonValue::Object(map))))
    }

    async fn drop_collection(
        &self,
        request: Request<JsonPayloadRequest>,
    ) -> Result<Response<OperationReply>, Status> {
        let payload = parse_json_payload(&request.into_inner().payload_json)?;
        let name = json_string_field(&payload, "name")
            .ok_or_else(|| Status::invalid_argument("missing field: name"))?;

        let runtime = self.runtime.clone();
        let target = name.clone();
        grpc_spawn_blocking(&self.runtime, move || {
            runtime.drop_named_collection(&target)
        })
        .await?
        .map_err(collection_access_status)?;

        Ok(Response::new(OperationReply {
            ok: true,
            message: format!("collection '{}' dropped", name),
        }))
    }

    async fn describe_collection(
        &self,
        request: Request<CollectionRequest>,
    ) -> Result<Response<PayloadReply>, Status> {
        let collection = &request.into_inner().collection;
        self.runtime
            .check_collection_privilege(reddb_rql::ast::PolicyAction::Select, collection)
            .map_err(collection_access_status)?;
        let store = self.runtime.db().store();

        let manager = store
            .get_collection(collection)
            .ok_or_else(|| Status::not_found(format!("collection '{}' not found", collection)))?;

        let count = manager.count();
        let mut map = Map::new();
        map.insert("ok".into(), JsonValue::Bool(true));
        map.insert("collection".into(), JsonValue::String(collection.clone()));
        map.insert("entity_count".into(), JsonValue::Number(count as f64));
        if let Some(default_ttl_ms) = self.runtime.db().collection_default_ttl_ms(collection) {
            map.insert(
                "default_ttl_ms".into(),
                JsonValue::Number(default_ttl_ms as f64),
            );
            map.insert(
                "default_ttl".into(),
                JsonValue::String(crate::application::ttl_payload::format_ttl_ms(
                    default_ttl_ms,
                )),
            );
        }
        if let Some(contract) = self.runtime.db().collection_contract(collection) {
            map.insert("contract_present".into(), JsonValue::Bool(true));
            map.insert(
                "contract".into(),
                crate::presentation::catalog_json::collection_contract_json(&contract),
            );
        } else {
            map.insert("contract_present".into(), JsonValue::Bool(false));
        }
        Ok(Response::new(json_payload_reply(JsonValue::Object(map))))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::query::unified::{UnifiedRecord, UnifiedResult};
    use tokio_stream::StreamExt;

    /// A primary that has sent `payloads`, and the position before them: when
    /// a primary opens, it sends the rules of its vault.
    fn grpc_primary_with_wal(payloads: &[Vec<u8>]) -> (GrpcRuntime, u64) {
        let runtime = RedDBRuntime::with_options(
            RedDBOptions::in_memory()
                .with_replication(crate::replication::ReplicationConfig::primary()),
        )
        .expect("primary runtime");
        let primary = runtime.primary_replication().expect("primary replication");
        let service = RedDBGrpcServer::new(runtime).grpc_runtime();
        let opened = primary.current_logical_lsn();
        for (lsn, data) in numbered(opened, payloads) {
            primary.append_logical_record(lsn, data);
        }
        (service, opened)
    }

    /// `payloads` with the positions that follow `since_lsn`.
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
            let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
            let auth_store = Arc::new(AuthStore::new(crate::auth::AuthConfig {
                enabled: true,
                require_auth: true,
                ..crate::auth::AuthConfig::default()
            }));
            let service = RedDBGrpcServer::with_options(
                runtime,
                GrpcServerOptions::default(),
                Arc::clone(&auth_store),
            )
            .grpc_runtime();
            let mut request = Request::new(JsonPayloadRequest {
                payload_json: r#"{"username":"admin","password":"test-password"}"#.to_string(),
            });
            if let Some(peer) = peer {
                request
                    .extensions_mut()
                    .insert(tonic::transport::server::TcpConnectInfo {
                        local_addr: None,
                        remote_addr: Some(peer.parse().expect("peer address")),
                    });
            }
            if forwarded {
                request
                    .metadata_mut()
                    .insert("x-forwarded-for", "203.0.113.9".parse().expect("metadata"));
            }
            let result = RedDb::auth_bootstrap(&service, request).await;
            match result {
                Ok(_) => assert!(admitted, "{peer:?} forwarded={forwarded}"),
                Err(status) => {
                    assert!(!admitted, "{peer:?} forwarded={forwarded}: {status}");
                    assert_eq!(status.code(), tonic::Code::PermissionDenied);
                }
            }
            assert_eq!(auth_store.needs_bootstrap(), !admitted, "{peer:?}");
            let policies = auth_store.effective_policies(&crate::auth::UserId::platform("admin"));
            assert_eq!(policies.len(), usize::from(admitted), "{peer:?}");
        }
    }

    #[tokio::test]
    async fn wal_pull_progresses_while_query_holds_the_only_bulk_slot() {
        let (service, opened) = grpc_primary_with_wal(&[]);
        let queries = service.runtime.configure_execution_admission(2, 0, 100);
        let _writer = queries.acquire().await.expect("writer admission");
        let primary = service.runtime.primary_replication().expect("primary");
        let mut request = wal_stream_request(opened, 1024);
        request.await_data = true;
        request.await_timeout_ms = 5_000;
        let open = RedDb::stream_wal_records(&service, Request::new(request));
        tokio::pin!(open);
        tokio::select! {
            biased;
            _ = &mut open => panic!("empty WAL should still be waiting for publication"),
            _ = std::future::ready(()) => {}
        }
        assert_eq!(primary.wal_read_admission.active(), 0);
        primary.append_logical_record(opened + 1, vec![0x42]);
        let response = tokio::time::timeout(std::time::Duration::from_secs(2), open)
            .await
            .expect("a waiting writer must not stall replication")
            .expect("WAL stream");
        let mut stream = response.into_inner();
        let first = stream
            .next()
            .await
            .expect("published chunk")
            .expect("read WAL");
        assert_eq!(first.records.len(), 1);
        assert_eq!(first.records[0].lsn, opened + 1);
        assert_eq!(first.records[0].data.as_ref(), &[0x42]);
    }

    #[tokio::test]
    async fn binary_wal_stream_is_byte_bounded_and_preserves_payloads() {
        let payloads = [vec![0x11; 600], vec![0x22; 600], vec![0x33; 600]];
        let (service, opened) = grpc_primary_with_wal(&payloads);
        let expected = numbered(opened, &payloads);

        let request = Request::new(wal_stream_request(opened, 1024));
        let response = RedDb::stream_wal_records(&service, request)
            .await
            .expect("binary WAL stream");
        let mut stream = response.into_inner();
        let mut actual = Vec::new();
        let mut chunk_count = 0;
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.expect("WAL chunk");
            assert_eq!(chunk.version, WAL_STREAM_VERSION);
            assert!(
                chunk.encoded_len() <= 1024,
                "encoded chunk exceeded byte bound: {}",
                chunk.encoded_len()
            );
            actual.extend(
                chunk
                    .records
                    .into_iter()
                    .map(|record| (record.lsn, record.data.to_vec())),
            );
            chunk_count += 1;
        }

        assert_eq!(actual, expected);
        assert_eq!(chunk_count, 3, "each 600-byte record needs its own chunk");
    }

    #[tokio::test]
    async fn binary_wal_stream_sends_a_record_larger_than_the_chunk_budget_alone() {
        let payloads = [vec![0x11; 64], vec![0x55; 2048], vec![0x33; 64]];
        let (service, opened) = grpc_primary_with_wal(&payloads);
        let expected = numbered(opened, &payloads);

        let request = Request::new(wal_stream_request(opened, 1024));
        let mut stream = RedDb::stream_wal_records(&service, request)
            .await
            .expect("open stream")
            .into_inner();
        let mut chunks = Vec::new();
        while let Some(chunk) = stream.next().await {
            let records = chunk.expect("chunk").records;
            chunks.push(
                records
                    .into_iter()
                    .map(|record| (record.lsn, record.data.to_vec()))
                    .collect::<Vec<_>>(),
            );
        }

        assert_eq!(chunks.len(), 3, "the large record needs its own message");
        assert_eq!(chunks.concat(), expected);
    }

    #[tokio::test]
    async fn binary_wal_stream_rejects_a_record_larger_than_a_grpc_message() {
        let oversized = crate::transport::grpc_wal_stream_budget() + 1;
        let (service, opened) = grpc_primary_with_wal(&[vec![0x55; oversized]]);

        let request = Request::new(wal_stream_request(opened, 1024));
        let error = match RedDb::stream_wal_records(&service, request).await {
            Ok(_) => panic!("a record above the gRPC limit cannot be sent"),
            Err(error) => error,
        };

        assert_eq!(error.code(), tonic::Code::ResourceExhausted);
        let record = format!("logical record at LSN {} ", opened + 1);
        assert!(error.message().contains(&record), "{}", error.message());
        assert!(error.message().contains("REDDB_GRPC_MAX_MESSAGE_BYTES"));
    }

    #[tokio::test]
    async fn binary_wal_stream_rejects_an_unknown_protocol_version() {
        let (service, opened) = grpc_primary_with_wal(&[]);
        let mut request = wal_stream_request(opened, 1024);
        request.version = WAL_STREAM_VERSION + 1;

        let error = match RedDb::stream_wal_records(&service, Request::new(request)).await {
            Ok(_) => panic!("unknown protocol version must fail closed"),
            Err(error) => error,
        };

        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    }

    #[tokio::test]
    async fn binary_wal_stream_never_sends_records_with_rebootstrap_notice() {
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory().with_replication(
            crate::replication::ReplicationConfig::primary().with_slot_retention_max_lag_lsn(1),
        ))
        .expect("primary runtime");
        let primary = runtime.primary_replication().expect("primary replication");
        primary.ensure_replica_registered("binary-stream-test", 0);
        for lsn in 1..=3 {
            primary.append_logical_record(
                lsn,
                vec![u8::try_from(lsn).expect("fixture LSN fits in u8"); 32],
            );
        }
        primary.enforce_retention_limits(0);
        let service = RedDBGrpcServer::new(runtime).grpc_runtime();

        let request = Request::new(wal_stream_request(0, 1024));
        let response = RedDb::stream_wal_records(&service, request)
            .await
            .expect("rebootstrap stream");
        let chunks: Vec<_> = response
            .into_inner()
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<Result<_, _>>()
            .expect("rebootstrap chunks");

        assert_eq!(chunks.len(), 1);
        assert!(chunks[0].needs_rebootstrap);
        assert!(chunks[0].records.is_empty());
    }

    #[test]
    fn protobuf_wal_payload_avoids_legacy_hex_amplification() {
        let data = vec![0xab; 1024];
        let protobuf = GrpcWalStreamChunk {
            version: WAL_STREAM_VERSION,
            records: vec![GrpcWalStreamRecord {
                lsn: 1,
                data: bytes::Bytes::copy_from_slice(&data),
            }],
            current_lsn: 1,
            oldest_available_lsn: Some(1),
            partial_resync: false,
            partial_resync_count: 0,
            needs_rebootstrap: false,
            invalidation_reason: None,
            catchup: None,
            primary_endpoints: Default::default(),
        };
        let legacy = reddb_wire::replication::WalStreamChunk {
            records: vec![reddb_wire::replication::WalStreamRecord { lsn: 1, data }],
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
        let payload_ptr = payload.as_ptr();

        let record = grpc_wal_record(1, bytes::Bytes::from_owner(payload));

        assert_eq!(record.data.as_ptr(), payload_ptr);
    }

    #[test]
    fn b62_take_wal_stream_chunk_matches_prost_len_handles_oversize_and_shares_bytes() {
        // 1. Exact prost wire length parity across all varint/length boundaries.
        for lsn in [0u64, 1, 127, 128, 16_383, 16_384, u64::MAX] {
            for len in [0usize, 1, 127, 128, 16_383, 16_384] {
                let data = bytes::Bytes::from(vec![0x5au8; len]);
                let expected = GrpcWalStreamRecord { lsn, data }.encoded_len();
                assert_eq!(
                    grpc_wal_record_encoded_len(lsn, len),
                    expected,
                    "length mismatch for lsn={lsn} len={len}"
                );
            }
        }

        // 2. Partial chunk boundaries, indivisible oversize rejection, and
        //    multi-replica (1R/2R/4R) zero-copy pointer & wire-byte identity.
        let metadata = GrpcWalStreamChunk {
            version: 1,
            records: Vec::new(),
            current_lsn: 4,
            oldest_available_lsn: Some(1),
            partial_resync: false,
            partial_resync_count: 0,
            needs_rebootstrap: false,
            invalidation_reason: None,
            catchup: None,
            primary_endpoints: std::collections::HashMap::new(),
        };
        let batch: Vec<(u64, bytes::Bytes)> = (1..=4u64)
            .map(|lsn| {
                let v = vec![lsn as u8; 128];
                (
                    lsn,
                    crate::replication::primary::owned_vec_to_bounded_bytes(v),
                )
            })
            .collect();
        let ptrs: Vec<*const u8> = batch.iter().map(|(_, b)| b.as_ptr()).collect();

        // Exact cap for 2 records splits 4 records cleanly into 2 chunks of 2.
        let mut two_probe: std::collections::VecDeque<_> = batch[..2].iter().cloned().collect();
        let two_chunk = take_wal_stream_chunk(&metadata, &mut two_probe, usize::MAX, usize::MAX)
            .expect("two-record probe");
        let two_cap = two_chunk.encoded_len();

        let mut replica_wire_outputs = Vec::new();
        for _replica in 0..4 {
            let mut pending: std::collections::VecDeque<_> = batch.iter().cloned().collect();
            let first = take_wal_stream_chunk(&metadata, &mut pending, two_cap, two_cap)
                .expect("first partial chunk");
            assert_eq!(first.records.len(), 2);
            assert_eq!(first.records[0].data.as_ptr(), ptrs[0]);
            assert_eq!(first.records[1].data.as_ptr(), ptrs[1]);
            assert_eq!(pending.len(), 2);

            let second = take_wal_stream_chunk(&metadata, &mut pending, two_cap, two_cap)
                .expect("second partial chunk");
            assert_eq!(second.records.len(), 2);
            assert_eq!(second.records[0].data.as_ptr(), ptrs[2]);
            assert_eq!(second.records[1].data.as_ptr(), ptrs[3]);
            assert!(pending.is_empty());

            replica_wire_outputs.push((first.encode_to_vec(), second.encode_to_vec()));
        }
        for pair in &replica_wire_outputs[1..] {
            assert_eq!(pair, &replica_wire_outputs[0]);
        }

        // An indivisible record above the chunk size is sent alone. Above the
        // message size it returns ResourceExhausted without being dropped.
        let small = metadata.encoded_len() + 4;
        let mut oversize_pending: std::collections::VecDeque<_> =
            batch[..2].iter().cloned().collect();
        let err = take_wal_stream_chunk(&metadata, &mut oversize_pending, small, small)
            .expect_err("a record above the message size must fail with resource_exhausted");
        assert_eq!(err.code(), tonic::Code::ResourceExhausted);
        assert_eq!(oversize_pending.len(), 2);
        assert_eq!(oversize_pending[0].0, 1);
        let alone = take_wal_stream_chunk(&metadata, &mut oversize_pending, small, usize::MAX)
            .expect("a record above the chunk size is sent alone");
        assert_eq!(alone.records.len(), 1);
        assert_eq!(alone.records[0].data.as_ptr(), ptrs[0]);
        assert_eq!(oversize_pending.len(), 1);
    }

    /// The row of a record is read after the write, and a consumer can be faster.
    /// Its replicas stopped for good at a record without a row.
    #[tokio::test]
    async fn a_record_without_its_row_is_completed_before_a_replica_gets_it() {
        use crate::replication::cdc::{ChangeOperation, ChangeRecord};
        const GONE: u64 = 9_000_000;
        let (service, _) = grpc_primary_with_wal(&[]);
        let runtime = service.runtime.clone();
        let primary = runtime.primary_replication().expect("primary");
        runtime.execute_query("CREATE QUEUE jobs").expect("queue");
        runtime.execute_query("QUEUE PUSH jobs 'a'").expect("push");
        let store = runtime.db().store();
        let stored = store
            .get_collection("jobs")
            .expect("jobs")
            .query_all(|_| true)[0]
            .id
            .raw();
        let start = primary.current_logical_lsn();

        // Written by this version.
        runtime
            .cdc_emit(ChangeOperation::Insert, "jobs", GONE, "queue_message")
            .expect("log the insert");
        // Written by an earlier one.
        let old = |lsn, collection: &str, entity_id, range_id| {
            let record = ChangeRecord {
                term: crate::replication::DEFAULT_REPLICATION_TERM,
                lsn,
                timestamp: 1,
                operation: ChangeOperation::Insert,
                collection: collection.to_string(),
                entity_id,
                entity_kind: "queue_message".to_string(),
                entity_bytes: None,
                metadata: None,
                publication: None,
                old_key: None,
                refresh_records: None,
                range_id,
                ownership_epoch: None,
            };
            primary.append_logical_record(lsn, record.encode_compact());
        };
        old(start + 2, "jobs", GONE, None);
        old(start + 3, "jobs", stored, None);
        old(start + 4, "no_such_queue", GONE, None);
        old(start + 5, "jobs", GONE, Some(3));

        let request = Request::new(wal_stream_request(start, 0));
        let mut stream = RedDb::stream_wal_records(&service, request)
            .await
            .expect("open stream")
            .into_inner();
        let mut sent = Vec::new();
        while let Some(chunk) = stream.next().await {
            for record in chunk.expect("chunk").records {
                let change = ChangeRecord::decode(&record.data).expect("record");
                assert_eq!(change.lsn, record.lsn);
                sent.push((
                    change.lsn - start,
                    change.operation,
                    change.entity_id,
                    change.entity_bytes.is_some(),
                ));
            }
        }
        assert_eq!(
            sent,
            [
                (1, ChangeOperation::Delete, GONE, false),
                (2, ChangeOperation::Delete, GONE, false),
                (3, ChangeOperation::Insert, stored, true),
                (4, ChangeOperation::Delete, GONE, false),
                (5, ChangeOperation::Insert, GONE, false),
            ]
        );
    }

    #[tokio::test]
    async fn b62_multi_replica_live_stream_shares_bytes_and_preserves_spool_catchup_and_fencing() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db_path = dir.path().join("b62_stream.rdb");
        let runtime = RedDBRuntime::with_options(
            RedDBOptions::persistent(&db_path)
                .with_replication(crate::replication::ReplicationConfig::primary().with_term(7)),
        )
        .expect("open primary");
        let primary = runtime.primary_replication().expect("primary");
        let service = GrpcRuntime {
            runtime: runtime.clone(),
            auth_store: Arc::new(AuthStore::new(crate::auth::AuthConfig::default())),
            prepared_registry: Arc::new(PreparedRegistry::new()),
            oauth_validator: None,
        };

        // A primary sends the rules of its vault when it opens.
        let opened = primary.current_logical_lsn();

        // Seed 1 record while 0 streams are active (no-stream path).
        let mut initial = [(opened + 1, vec![0xa1u8; 64])];
        primary
            .try_append_logical_records_outbox_backed(&mut initial)
            .expect("seed the first record");
        primary
            .sync_durable_projections()
            .expect("sync the first record");

        // Stale-term handshake (term 1 < primary term 7) must be fenced cleanly.
        let stale = Request::new(wal_stream_request(opened, 0));
        let stale_err = match RedDb::stream_wal_records(&service, stale).await {
            Ok(_) => panic!("stale term must be fenced"),
            Err(err) => err,
        };
        assert_eq!(stale_err.code(), tonic::Code::FailedPrecondition);

        // Open 2 concurrent streaming replicas before that record in term 7.
        let mut req_a = wal_stream_request(opened, 0);
        req_a.term = 7;
        req_a.max_count = 16;
        req_a.replica_id = Some("r1".into());
        req_a.await_data = true;
        req_a.await_timeout_ms = 2_000;
        let mut req_b = wal_stream_request(opened, 0);
        req_b.term = 7;
        req_b.max_count = 16;
        req_b.replica_id = Some("r2".into());
        req_b.await_data = true;
        req_b.await_timeout_ms = 2_000;
        let mut stream_a = RedDb::stream_wal_records(&service, Request::new(req_a))
            .await
            .expect("stream r1")
            .into_inner();
        let mut stream_b = RedDb::stream_wal_records(&service, Request::new(req_b))
            .await
            .expect("stream r2")
            .into_inner();

        let mut first_a = stream_a.next().await.expect("a1").expect("ok a1");
        let first_b = stream_b.next().await.expect("b1").expect("ok b1");
        // `stream_a` may emit its initial chunk before `stream_b` increments `partial_resync_count`.
        assert!(first_a.partial_resync_count <= first_b.partial_resync_count);
        first_a.partial_resync_count = first_b.partial_resync_count;
        assert_eq!(first_a.encode_to_vec(), first_b.encode_to_vec());
        assert_eq!(first_a.records.len(), 1);
        assert_eq!(first_a.records[0].lsn, opened + 1);

        // Publish live records while 2 streams are active -> single Vec -> Bytes
        // handoff shared across both replicas with identical pointer & wire bytes.
        let p2 = vec![0xb2u8; 192];
        let p2_ptr = p2.as_ptr();
        let p3 = vec![0xc3u8; 192];
        let p3_ptr = p3.as_ptr();
        let mut live = [(opened + 2, p2), (opened + 3, p3)];
        primary
            .try_append_logical_records_outbox_backed(&mut live)
            .expect("append live batch");

        let chunk_a = stream_a.next().await.expect("a2").expect("ok a2");
        let chunk_b = stream_b.next().await.expect("b2").expect("ok b2");
        assert_eq!(chunk_a.encode_to_vec(), chunk_b.encode_to_vec());
        assert_eq!(chunk_a.records.len(), 2);
        assert_eq!(chunk_a.records[0].data.as_ptr(), p2_ptr);
        assert_eq!(chunk_b.records[0].data.as_ptr(), p2_ptr);
        assert_eq!(chunk_a.records[1].data.as_ptr(), p3_ptr);
        assert_eq!(chunk_b.records[1].data.as_ptr(), p3_ptr);

        // Evict RAM ring and confirm a late-joining replica catches up cleanly
        // from the durable spool via `owned_vec_to_bounded_bytes`.
        primary.sync_durable_projections().expect("sync spool");
        primary.wal_buffer.prune_through(opened + 3);
        let spooled = read_wal_records_bounded(&primary, opened, 16, usize::MAX)
            .expect("spool catch-up after RAM eviction");
        assert_eq!(spooled.len(), 3);
        assert_eq!(spooled[1].1.as_ref(), &[0xb2u8; 192]);
        assert_eq!(spooled[2].1.as_ref(), &[0xc3u8; 192]);

        // Demoting the primary fences both active streams immediately.
        primary.shutdown();
        let fenced_a = stream_a
            .next()
            .await
            .expect("fenced a")
            .expect_err("demoted primary must fence stream a");
        assert_eq!(fenced_a.code(), tonic::Code::FailedPrecondition);
    }

    #[test]
    fn replication_snapshot_token_lsn_handles_colons_in_replica_id() {
        assert_eq!(
            replication_snapshot_token_lsn(
                "snapshot:10.0.0.1:55055:42:16384:550e8400-e29b-41d4-a716-446655440000"
            ),
            Some(42)
        );
        assert_eq!(
            replication_snapshot_token_lsn(
                "snapshot:[::1]:55055:9001:4096:550e8400-e29b-41d4-a716-446655440000"
            ),
            Some(9001)
        );
        assert_eq!(
            replication_snapshot_token_lsn("snapshot:10.0.0.1:55055:77:1024"),
            Some(77)
        );
        assert_eq!(
            replication_snapshot_token_lsn(
                "snapshot:r1:12:512:550e8400-e29b-41d4-a716-446655440000"
            ),
            Some(12)
        );
        assert_eq!(replication_snapshot_token_lsn("not-a-snapshot:1:2:3"), None);
        assert_eq!(replication_snapshot_token_lsn("snapshot::42:1024"), None);
    }

    #[tokio::test]
    async fn persistent_binary_wal_stream_delivers_multiple_batches_without_reopening() {
        let (service, opened) = grpc_primary_with_wal(&[vec![0x11; 32]]);
        let primary = service
            .runtime
            .primary_replication()
            .expect("primary replication");
        let mut request = wal_stream_request(opened, 4096);
        request.await_data = true;
        request.await_timeout_ms = 5_000;

        let response = RedDb::stream_wal_records(&service, Request::new(request))
            .await
            .expect("open persistent WAL stream");
        let mut stream = response.into_inner();

        let first = tokio::time::timeout(std::time::Duration::from_secs(2), stream.next())
            .await
            .expect("first chunk timely")
            .expect("first chunk present")
            .expect("first chunk ok");
        assert_eq!(first.records.len(), 1);
        assert_eq!(first.records[0].lsn, opened + 1);

        // Append two more batches while the same gRPC stream stays open.
        primary.append_logical_record(opened + 2, vec![0x22; 32]);
        let second = tokio::time::timeout(std::time::Duration::from_secs(2), stream.next())
            .await
            .expect("second chunk timely")
            .expect("second chunk present")
            .expect("second chunk ok");
        assert_eq!(second.records.len(), 1);
        assert_eq!(second.records[0].lsn, opened + 2);

        primary.append_logical_record(opened + 3, vec![0x33; 32]);
        let third = tokio::time::timeout(std::time::Duration::from_secs(2), stream.next())
            .await
            .expect("third chunk timely")
            .expect("third chunk present")
            .expect("third chunk ok");
        assert_eq!(third.records.len(), 1);
        assert_eq!(third.records[0].lsn, opened + 3);

        // Only the initial open counted as a partial resync, not every live batch.
        assert_eq!(primary.partial_resync_count(), 1);
    }

    #[tokio::test]
    async fn chunked_replication_snapshot_pins_bytes_across_shrink_and_promoted_timeline() {
        let dir = tempfile::tempdir().expect("tempdir");
        let data_path = dir.path().join("snap_pin.rdb");
        let runtime = RedDBRuntime::with_options(
            RedDBOptions::persistent(&data_path)
                .with_replication(crate::replication::ReplicationConfig::primary()),
        )
        .expect("primary runtime");
        runtime
            .execute_query("CREATE TABLE items (id INT, body TEXT)")
            .expect("create table");
        let big = "x".repeat(400);
        for i in 1..=20 {
            runtime
                .execute_query(&format!(
                    "INSERT INTO items (id, body) VALUES ({i}, '{big}')"
                ))
                .expect("insert");
        }
        // Promote timeline to 2 and reopen as the promoted primary on timeline 2,
        // matching real failover boot (`new_with_store` aligns `slot_timeline` to 2).
        runtime
            .record_failover_timeline_promotion("replica-promoter", 20)
            .expect("promote timeline to 2");
        drop(runtime);
        let runtime = RedDBRuntime::with_options(
            RedDBOptions::persistent(&data_path)
                .with_replication(crate::replication::ReplicationConfig::primary()),
        )
        .expect("reopen promoted primary runtime on timeline 2");
        let history = runtime
            .primary_replica_timeline_history()
            .expect("timeline history")
            .expect("history present");
        assert_eq!(history.current(), Some(reddb_file::TimelineId(2)));

        let service = RedDBGrpcServer::new(runtime.clone()).grpc_runtime();
        let replica_id = "10.0.0.1:55055";
        let mut req1 = Request::new(Empty {});
        req1.metadata_mut()
            .insert("x-reddb-replica-id", replica_id.parse().unwrap());
        req1.metadata_mut()
            .insert("x-reddb-snapshot-max-bytes", "2048".parse().unwrap());
        req1.metadata_mut()
            .insert("x-reddb-snapshot-offset", "0".parse().unwrap());
        let resp1 = RedDb::replication_snapshot(&service, req1)
            .await
            .expect("chunk 1");
        let chunk1 = reddb_wire::replication::BaseBackupChunk::decode_json(
            resp1.into_inner().payload.as_bytes(),
        )
        .expect("decode chunk 1");
        let token = chunk1.snapshot_token.clone().expect("snapshot token");
        let total_bytes = chunk1.snapshot_total_bytes.expect("total bytes");
        assert!(total_bytes > 2048, "snapshot must span multiple chunks");
        assert!(!chunk1.snapshot_complete);
        let next_offset = chunk1.next_snapshot_offset.expect("next offset");

        // Mutate and shrink the live DB before requesting chunk 2.
        runtime
            .execute_query("DELETE FROM items WHERE id > 1")
            .expect("delete rows");
        runtime.checkpoint().expect("checkpoint after shrink");

        let mut req2 = Request::new(Empty {});
        req2.metadata_mut()
            .insert("x-reddb-replica-id", replica_id.parse().unwrap());
        req2.metadata_mut()
            .insert("x-reddb-snapshot-max-bytes", "2048".parse().unwrap());
        req2.metadata_mut().insert(
            "x-reddb-snapshot-offset",
            next_offset.to_string().parse().unwrap(),
        );
        req2.metadata_mut()
            .insert("x-reddb-snapshot-token", token.parse().unwrap());
        let resp2 = RedDb::replication_snapshot(&service, req2)
            .await
            .expect("resumed chunk 2 must succeed on timeline 2 and pinned snapshot");
        let chunk2 = reddb_wire::replication::BaseBackupChunk::decode_json(
            resp2.into_inner().payload.as_bytes(),
        )
        .expect("decode chunk 2");
        assert_eq!(chunk2.snapshot_total_bytes, Some(total_bytes));
        assert_eq!(chunk2.snapshot_offset, next_offset);
        assert!(chunk2
            .snapshot_chunk
            .as_ref()
            .is_some_and(|b| !b.is_empty()));
        assert!(
            chunk2.basebackup_manifest.is_some(),
            "resumed chunk on timeline 2 must still resolve its basebackup manifest"
        );
    }

    #[tokio::test]
    async fn a_new_replica_can_fetch_the_image_in_pieces() {
        let dir = tempfile::tempdir().expect("tempdir");
        let runtime = RedDBRuntime::with_options(
            RedDBOptions::persistent(dir.path().join("pieces.rdb"))
                .with_replication(crate::replication::ReplicationConfig::primary()),
        )
        .expect("primary runtime");
        runtime
            .execute_query("CREATE TABLE items (id INT, body TEXT)")
            .expect("create table");
        for i in 1..=20 {
            runtime
                .execute_query(&format!(
                    "INSERT INTO items (id, body) VALUES ({i}, '{}')",
                    "x".repeat(400)
                ))
                .expect("insert");
        }
        let service = RedDBGrpcServer::new(runtime.clone()).grpc_runtime();
        let fetch = |headers: Vec<(&'static str, String)>| {
            let mut request = Request::new(Empty {});
            for (name, value) in headers {
                request.metadata_mut().insert(name, value.parse().unwrap());
            }
            let service = &service;
            async move {
                let answer = RedDb::replication_snapshot(service, request).await?;
                Ok::<_, Status>(
                    reddb_wire::replication::BaseBackupChunk::decode_json(
                        answer.into_inner().payload.as_bytes(),
                    )
                    .expect("decode piece"),
                )
            }
        };
        let headers = |offset: usize, token: Option<&str>| {
            let mut headers = vec![
                ("x-reddb-replica-id", "new-replica".to_string()),
                ("x-reddb-snapshot-image", "1".to_string()),
                ("x-reddb-snapshot-max-bytes", "4096".to_string()),
                ("x-reddb-snapshot-offset", offset.to_string()),
            ];
            headers.extend(token.map(|token| ("x-reddb-snapshot-token", token.to_string())));
            headers
        };

        let first = fetch(headers(0, None)).await.expect("first piece");
        assert!(
            !first.snapshot_complete,
            "the image must need several pieces"
        );
        assert!(first.basebackup_manifest.is_none() && first.snapshot_hex.is_none());
        let token = first.snapshot_token.clone().expect("token");
        let checksum = first.snapshot_checksum.expect("checksum");
        let mut image = first.snapshot_chunk.expect("bytes");
        assert_eq!(image.len(), 4096);
        // Later writes must not reach the copy that is on its way.
        runtime
            .execute_query("DELETE FROM items WHERE id > 1")
            .expect("delete rows");
        runtime.checkpoint().expect("checkpoint");
        loop {
            let piece = fetch(headers(image.len(), Some(&token)))
                .await
                .expect("next piece");
            assert_eq!(piece.snapshot_offset, image.len() as u64);
            assert_eq!(piece.snapshot_token.as_deref(), Some(token.as_str()));
            assert_eq!(piece.snapshot_checksum, Some(checksum));
            assert_eq!(piece.snapshot_total_bytes, first.snapshot_total_bytes);
            assert_eq!(piece.snapshot_lsn, first.snapshot_lsn);
            image.extend(piece.snapshot_chunk.expect("bytes"));
            if piece.snapshot_complete {
                break;
            }
        }
        assert_eq!(Some(image.len() as u64), first.snapshot_total_bytes);
        // The last piece ends the copy.
        let ended = fetch(headers(0, Some(&token))).await.expect_err("ended");
        assert_eq!(ended.code(), tonic::Code::FailedPrecondition);

        // Many requests can't make the primary keep many copies.
        let mut codes = Vec::new();
        for _ in 0..6 {
            codes.push(
                fetch(headers(0, None))
                    .await
                    .map_err(|error| error.code())
                    .err(),
            );
        }
        assert_eq!(codes[..4], [None; 4]);
        assert_eq!(codes[4..], [Some(tonic::Code::ResourceExhausted); 2]);
        assert_eq!(
            u64::from(reddb_engine::storage::crc32::crc32(&image)),
            checksum
        );

        // A copy the primary no longer has can't be continued from another one.
        let lost = fetch(headers(4096, Some("snapshot:new-replica:1:4096:gone")))
            .await
            .expect_err("a lost copy");
        assert_eq!(lost.code(), tonic::Code::FailedPrecondition);

        // Replicas of earlier versions don't send the header.
        let old = fetch(vec![("x-reddb-replica-id", "old-replica".to_string())])
            .await
            .expect("whole image");
        assert!(old.snapshot_hex.is_some() && old.snapshot_checksum.is_none());
    }

    /// B-1124: the image has the rows of statements whose records still wait
    /// for the log file, so the position with it has to have them too. A replica
    /// that gets such records a second time ends with the same rows.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_first_copy_names_the_position_of_its_rows() {
        use crate::replication::logical::{ApplyMode, LogicalChangeApplier};
        use crate::replication::ReplicationConfig;
        let dir = tempfile::tempdir().expect("tempdir");
        let open = |name: &str, replication| {
            RedDBRuntime::with_options(
                RedDBOptions::persistent(dir.path().join(name)).with_replication(replication),
            )
            .expect("runtime")
        };
        let run = |runtime: &RedDBRuntime, statements: &[&str]| {
            for sql in statements {
                runtime.execute_query(sql).expect(sql);
            }
        };
        let runtime = open("primary.rdb", ReplicationConfig::primary());
        let primary = runtime.primary_replication().expect("primary");
        let opened = primary.current_logical_lsn();
        run(
            &runtime,
            &[
                "CREATE TABLE items (id INT, n INT)",
                "CREATE TABLE again (id INT)",
                "CREATE KV cache",
                "CREATE QUEUE jobs",
                "CREATE HYPERTABLE cpu TIME_COLUMN ts CHUNK_INTERVAL '1h'",
                "INSERT INTO items (id, n) VALUES (1, 1), (2, 1), (3, 1)",
                "INSERT INTO again (id) VALUES (1), (2)",
                "KV INCR cache.hits",
                "QUEUE PUSH jobs 'one'",
                "DROP TABLE again",
                "CREATE TABLE again (id INT)",
                "INSERT INTO again (id) VALUES (7)",
            ],
        );
        let service = RedDBGrpcServer::new(runtime.clone()).grpc_runtime();
        let copy = |id: &'static str| {
            let service = &service;
            async move {
                let mut request = Request::new(Empty {});
                let headers = request.metadata_mut();
                headers.insert("x-reddb-replica-id", id.parse().unwrap());
                headers.insert("x-reddb-snapshot-image", "1".parse().unwrap());
                headers.insert("x-reddb-snapshot-max-bytes", "67108864".parse().unwrap());
                headers.insert("x-reddb-snapshot-offset", "0".parse().unwrap());
                let answer = RedDb::replication_snapshot(service, request).await;
                let answer = answer.expect("first copy").into_inner();
                reddb_wire::replication::BaseBackupChunk::decode_json(answer.payload.as_bytes())
                    .expect("decode the copy")
            }
        };
        // The replica is known already when the files are held.
        copy("replica").await;

        let (held, holds) = std::sync::mpsc::channel();
        let (release, released) = std::sync::mpsc::channel::<()>();
        let files = runtime.primary_replication().expect("primary");
        let holder = std::thread::spawn(move || {
            let _files = files.hold_files();
            held.send(()).unwrap();
            released
                .recv_timeout(std::time::Duration::from_secs(30))
                .expect("no statement may wait for the files");
            // The copy begins in this time.
            std::thread::sleep(std::time::Duration::from_secs(2));
        });
        holds.recv().unwrap();
        run(
            &runtime,
            &[
                "UPDATE items SET n = n + 1 WHERE id < 3",
                "UPDATE items SET n = n + 1 WHERE id = 1",
                "DELETE FROM items WHERE id = 3",
                "INSERT INTO items (id, n) VALUES (4, 1), (5, 1)",
                "DELETE FROM items WHERE id = 5",
                "INSERT INTO again (id) VALUES (8)",
                "KV INCR cache.hits",
                "KV INCR cache.hits",
                "QUEUE POP jobs",
                "QUEUE PUSH jobs 'two'",
                "INSERT INTO cpu (ts, v) VALUES (1000, 1), (5000000000000, 2)",
            ],
        );
        release.send(()).unwrap();
        let answer = copy("replica").await;
        holder.join().unwrap();
        assert_eq!(answer.snapshot_lsn, Some(primary.current_logical_lsn()));
        assert!(answer.snapshot_complete);

        std::fs::write(
            dir.path().join("replica.rdb"),
            answer.snapshot_chunk.expect("image"),
        )
        .expect("write the image");
        let replica = open(
            "replica.rdb",
            ReplicationConfig::replica("http://127.0.0.1:1"),
        );
        let same = |when: &str| {
            for sql in [
                "SELECT id, n FROM items ORDER BY id",
                "SELECT COUNT(*) AS c FROM items",
                "SELECT id FROM again ORDER BY id",
                "SELECT key, value FROM cache ORDER BY key",
                "SELECT ts, v FROM cpu ORDER BY ts",
                "SELECT COUNT(*) AS c FROM cpu",
                "QUEUE PEEK jobs 10",
            ] {
                let rows = |runtime: &RedDBRuntime| {
                    let result = runtime.execute_query(sql).expect(sql).result;
                    assert!(!result.records.is_empty(), "{sql}");
                    let columns = &result.columns;
                    let row = |record: &UnifiedRecord| -> Vec<_> {
                        columns
                            .iter()
                            .map(|name| record.get(name).cloned())
                            .collect()
                    };
                    result.records.iter().map(row).collect::<Vec<_>>()
                };
                assert_eq!(rows(&replica), rows(&runtime), "{when}: {sql}");
            }
        };
        same("the copy alone");
        let applier = LogicalChangeApplier::new(opened);
        let records = primary.wal_buffer.read_since(opened, usize::MAX);
        assert!(records.len() > 20, "{} records", records.len());
        for (_, bytes) in records {
            let record = crate::replication::cdc::ChangeRecord::decode(&bytes).expect("record");
            applier
                .apply(&replica.db(), &record, ApplyMode::Replica)
                .expect("apply a second time");
        }
        same("every record a second time");
    }

    fn ask_runtime_result(answer_tokens_json: Option<&str>) -> RuntimeQueryResult {
        let mut result = UnifiedResult::with_columns(vec![
            "answer".into(),
            "answer_tokens".into(),
            "provider".into(),
            "model".into(),
            "mode".into(),
            "retry_count".into(),
            "prompt_tokens".into(),
            "completion_tokens".into(),
            "cost_usd".into(),
            "cache_hit".into(),
            "sources_count".into(),
            "sources_flat".into(),
            "citations".into(),
            "validation".into(),
        ]);
        let mut record = UnifiedRecord::new();
        record.set("answer", Value::text("streamed answer"));
        if let Some(tokens) = answer_tokens_json {
            record.set("answer_tokens", Value::Json(tokens.as_bytes().to_vec()));
        }
        record.set("provider", Value::text("openai"));
        record.set("model", Value::text("test-model"));
        record.set("mode", Value::text("strict"));
        record.set("retry_count", Value::Integer(0));
        record.set("prompt_tokens", Value::Integer(12));
        record.set("completion_tokens", Value::Integer(2));
        record.set("cost_usd", Value::Float(0.0001));
        record.set("cache_hit", Value::Boolean(false));
        record.set("sources_count", Value::Integer(1));
        record.set(
            "sources_flat",
            Value::Json(br#"[{"payload":"{\"body\":\"login\"}","urn":"urn:incident:1"}]"#.to_vec()),
        );
        record.set(
            "citations",
            Value::Json(br#"[{"marker":1,"urn":"urn:incident:1"}]"#.to_vec()),
        );
        record.set(
            "validation",
            Value::Json(br#"{"ok":true,"warnings":[],"errors":[]}"#.to_vec()),
        );
        result.push(record);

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
        let result = ask_runtime_result(Some(r#"["streamed ","answer"]"#));

        let events = ask_stream_events_from_runtime_result(&result).expect("events");

        assert_eq!(events.len(), 4);
        match &events[0].event {
            Some(ask_stream_event::Event::Sources(sources)) => {
                assert!(sources.sources_flat_json.contains("urn:incident:1"));
            }
            other => panic!("expected sources event, got {other:?}"),
        }
        match &events[1].event {
            Some(ask_stream_event::Event::AnswerToken(token)) => {
                assert_eq!(token.text, "streamed ");
            }
            other => panic!("expected first answer_token event, got {other:?}"),
        }
        match &events[2].event {
            Some(ask_stream_event::Event::AnswerToken(token)) => {
                assert_eq!(token.text, "answer");
            }
            other => panic!("expected second answer_token event, got {other:?}"),
        }
        match &events[3].event {
            Some(ask_stream_event::Event::Validation(validation)) => {
                assert!(validation.ok);
            }
            other => panic!("expected validation event, got {other:?}"),
        }
    }

    #[test]
    fn ask_stream_events_fall_back_to_full_answer_when_tokens_are_absent() {
        let result = ask_runtime_result(None);

        let events = ask_stream_events_from_runtime_result(&result).expect("events");

        assert_eq!(events.len(), 3);
        match &events[1].event {
            Some(ask_stream_event::Event::AnswerToken(token)) => {
                assert_eq!(token.text, "streamed answer");
            }
            other => panic!("expected answer_token event, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn tenant_admin_cannot_create_platform_user() {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        let auth_store = Arc::new(AuthStore::new(crate::auth::AuthConfig {
            enabled: true,
            require_auth: true,
            ..crate::auth::AuthConfig::default()
        }));
        auth_store
            .create_user_in_tenant(Some("acme"), "tenant-admin", "p", Role::Admin)
            .expect("tenant admin");
        let grpc = GrpcRuntime {
            runtime,
            auth_store: Arc::clone(&auth_store),
            prepared_registry: Arc::new(PreparedRegistry::new()),
            oauth_validator: None,
        };
        let mut request = Request::new(JsonPayloadRequest {
            payload_json: r#"{"username":"minted","password":"password","role":"admin"}"#
                .to_string(),
        });
        request
            .extensions_mut()
            .insert(catalog_dispatch::GrpcDispatchContext {
                identity: Some((
                    crate::auth::UserId::scoped("acme", "tenant-admin"),
                    Role::Admin,
                )),
            });

        grpc.auth_create_user(request)
            .await
            .expect("tenant-scoped user creation");

        assert!(auth_store.get_user(Some("acme"), "minted").is_some());
        assert!(auth_store.get_user(None, "minted").is_none());
    }

    fn accounts_grpc() -> GrpcRuntime {
        let auth_store = Arc::new(AuthStore::new(crate::auth::AuthConfig {
            enabled: true,
            require_auth: true,
            ..crate::auth::AuthConfig::default()
        }));
        for (tenant, name, role) in [
            (None, "root", Role::Admin),
            (Some("acme"), "boss", Role::Admin),
            (None, "twin", Role::Read),
            (Some("acme"), "twin", Role::Read),
            (Some("globex"), "twin", Role::Read),
        ] {
            auth_store
                .create_user_in_tenant(tenant, name, "password", role)
                .expect("user");
        }
        GrpcRuntime {
            runtime: RedDBRuntime::in_memory().expect("runtime"),
            auth_store,
            prepared_registry: Arc::new(PreparedRegistry::new()),
            oauth_validator: None,
        }
    }

    fn account_request(
        tenant: Option<&str>,
        name: &str,
        json: &str,
    ) -> Request<JsonPayloadRequest> {
        let mut request = Request::new(JsonPayloadRequest {
            payload_json: json.to_string(),
        });
        request
            .extensions_mut()
            .insert(catalog_dispatch::GrpcDispatchContext {
                identity: Some((crate::auth::UserId::from_parts(tenant, name), Role::Admin)),
            });
        request
    }

    fn account_reply(reply: Result<Response<PayloadReply>, Status>) -> JsonValue {
        json_from_str(&reply.expect("accepted").into_inner().payload).expect("json")
    }

    #[tokio::test]
    async fn create_and_delete_user_follow_the_tenant() {
        let grpc = accounts_grpc();
        let store = Arc::clone(&grpc.auth_store);

        // A platform admin names the tenant, or leaves it out.
        let reply = account_reply(
            grpc.auth_create_user(account_request(
                None,
                "root",
                r#"{"username":"new","password":"password","role":"admin","tenant_id":"acme"}"#,
            ))
            .await,
        );
        assert_eq!(
            json_string_field(&reply, "tenant_id").as_deref(),
            Some("acme")
        );
        assert!(store.get_user(Some("acme"), "new").is_some());
        assert!(store.get_user(None, "new").is_none());
        account_reply(
            grpc.auth_create_user(account_request(
                None,
                "root",
                r#"{"username":"plain","password":"password"}"#,
            ))
            .await,
        );
        assert!(store.get_user(None, "plain").is_some());

        // Three users share a name: only the named one goes.
        account_reply(
            grpc.auth_delete_user(account_request(
                None,
                "root",
                r#"{"username":"twin","tenant_id":"acme"}"#,
            ))
            .await,
        );
        assert!(store.get_user(Some("acme"), "twin").is_none());
        assert!(store.get_user(None, "twin").is_some());
        assert!(store.get_user(Some("globex"), "twin").is_some());
        let missing = grpc
            .auth_delete_user(account_request(
                None,
                "root",
                r#"{"username":"twin","tenant_id":"nowhere"}"#,
            ))
            .await
            .expect_err("no such tenant");
        assert_eq!(missing.code(), tonic::Code::NotFound);
        account_reply(
            grpc.auth_delete_user(account_request(None, "root", r#"{"username":"twin"}"#))
                .await,
        );
        assert!(store.get_user(None, "twin").is_none());
        assert!(store.get_user(Some("globex"), "twin").is_some());
    }

    #[tokio::test]
    async fn a_tenant_admin_stays_in_the_own_tenant() {
        let grpc = accounts_grpc();
        let store = Arc::clone(&grpc.auth_store);
        for (name, tenant) in [("one", ""), ("two", r#","tenant_id":"globex""#)] {
            let json = format!(r#"{{"username":"{name}","password":"password"{tenant}}}"#);
            account_reply(
                grpc.auth_create_user(account_request(Some("acme"), "boss", &json))
                    .await,
            );
            assert!(store.get_user(Some("acme"), name).is_some());
            assert!(store.get_user(Some("globex"), name).is_none());
            assert!(store.get_user(None, name).is_none());
        }
        account_reply(
            grpc.auth_delete_user(account_request(
                Some("acme"),
                "boss",
                r#"{"username":"twin","tenant_id":"globex"}"#,
            ))
            .await,
        );
        assert!(store.get_user(Some("globex"), "twin").is_some());
        assert!(store.get_user(None, "twin").is_some());
    }

    #[tokio::test]
    async fn an_api_key_follows_the_tenant_and_ends() {
        let grpc = accounts_grpc();
        let store = Arc::clone(&grpc.auth_store);
        let key = |reply: &JsonValue| json_string_field(reply, "key").expect("key");

        let short = account_reply(
            grpc.auth_create_api_key(account_request(
                None,
                "root",
                r#"{"username":"twin","name":"short","tenant_id":"acme","expires_in_secs":2}"#,
            ))
            .await,
        );
        let lasting = account_reply(
            grpc.auth_create_api_key(account_request(
                None,
                "root",
                r#"{"username":"twin","name":"lasting"}"#,
            ))
            .await,
        );
        let (owner, _) = store.validate_token_full(&key(&short)).expect("valid now");
        assert_eq!(owner, crate::auth::UserId::scoped("acme", "twin"));
        let (owner, _) = store.validate_token_full(&key(&lasting)).expect("valid");
        assert_eq!(owner, crate::auth::UserId::platform("twin".to_string()));
        assert!(short
            .get("expires_at")
            .and_then(JsonValue::as_f64)
            .is_some());
        assert!(matches!(lasting.get("expires_at"), Some(JsonValue::Null)));

        tokio::time::sleep(std::time::Duration::from_millis(2_100)).await;
        assert!(store.validate_token_full(&key(&short)).is_none());
        assert!(store.validate_token_full(&key(&lasting)).is_some());

        for wrong in ["0", "-1", "1.5", r#""60""#] {
            let json = format!(r#"{{"username":"twin","name":"k","expires_in_secs":{wrong}}}"#);
            let refused = grpc
                .auth_create_api_key(account_request(None, "root", &json))
                .await
                .expect_err(wrong);
            assert_eq!(refused.code(), tonic::Code::InvalidArgument, "{wrong}");
        }
    }

    #[tokio::test]
    async fn a_tenant_that_is_no_name_is_refused() {
        let grpc = accounts_grpc();
        let store = Arc::clone(&grpc.auth_store);
        let users = store.list_users().len();
        for wrong in ["5", "true", r#"["acme"]"#, r#"{"a":1}"#, r#""""#] {
            let ask = |rest: &str| {
                let json = format!(r#"{{"username":"twin","tenant_id":{wrong}{rest}}}"#);
                account_request(None, "root", &json)
            };
            for (call, refused) in [
                (
                    "create",
                    grpc.auth_create_user(ask(r#","password":"password","role":"admin""#))
                        .await,
                ),
                ("delete", grpc.auth_delete_user(ask("")).await),
                ("key", grpc.auth_create_api_key(ask("")).await),
                (
                    "login",
                    grpc.auth_login(ask(r#","password":"password""#)).await,
                ),
                (
                    "password",
                    grpc.auth_change_password(ask(
                        r#","old_password":"password","new_password":"changed""#,
                    ))
                    .await,
                ),
            ] {
                let refused = refused.expect_err(call);
                assert_eq!(
                    refused.code(),
                    tonic::Code::InvalidArgument,
                    "{call} {wrong}"
                );
            }
        }
        assert_eq!(store.list_users().len(), users);
        assert!(store
            .authenticate_in_tenant(None, "twin", "password")
            .is_ok());

        // `null` is no tenant, as without the field.
        account_reply(
            grpc.auth_delete_user(account_request(
                None,
                "root",
                r#"{"username":"twin","tenant_id":null}"#,
            ))
            .await,
        );
        assert!(store.get_user(None, "twin").is_none());
        assert!(store.get_user(Some("acme"), "twin").is_some());
    }

    #[tokio::test]
    async fn a_password_change_follows_the_tenant() {
        let grpc = accounts_grpc();
        let store = Arc::clone(&grpc.auth_store);
        let known = |tenant: Option<&str>, password: &str| {
            store
                .authenticate_in_tenant(tenant, "twin", password)
                .is_ok()
        };
        let change = r#"{"username":"twin","tenant_id":"acme","old_password":"password","new_password":"changed"}"#;
        account_reply(
            grpc.auth_change_password(account_request(None, "root", change))
                .await,
        );
        assert!(known(Some("acme"), "changed"));
        assert!(known(None, "password"));
        assert!(known(Some("globex"), "password"));

        // The same name in another tenant is another user.
        let mut request = account_request(None, "twin", change);
        request
            .extensions_mut()
            .insert(catalog_dispatch::GrpcDispatchContext {
                identity: Some((
                    crate::auth::UserId::platform("twin".to_string()),
                    Role::Read,
                )),
            });
        let refused = grpc
            .auth_change_password(request)
            .await
            .expect_err("not the caller");
        assert_eq!(refused.code(), tonic::Code::PermissionDenied);
    }

    #[tokio::test]
    async fn a_user_of_a_tenant_can_log_in() {
        let grpc = accounts_grpc();
        let login = |json: &str| {
            grpc.auth_login(Request::new(JsonPayloadRequest {
                payload_json: json.to_string(),
            }))
        };
        let boss = account_reply(
            login(r#"{"username":"boss","password":"password","tenant_id":"acme"}"#).await,
        );
        assert_eq!(
            json_string_field(&boss, "tenant_id").as_deref(),
            Some("acme")
        );
        let token = json_string_field(&boss, "token").expect("token");
        let (id, _) = grpc
            .auth_store
            .validate_token_full(&token)
            .expect("session");
        assert_eq!(id, crate::auth::UserId::scoped("acme", "boss"));

        let root = account_reply(login(r#"{"username":"root","password":"password"}"#).await);
        assert!(root.get("tenant_id").is_none());
        let refused = login(r#"{"username":"boss","password":"password"}"#)
            .await
            .expect_err("boss belongs to acme");
        assert_eq!(refused.code(), tonic::Code::Unauthenticated);
    }

    // Poll under the caller's identity, as the dispatch layer does.
    async fn reply_as<T>(
        id: crate::auth::UserId,
        role: Role,
        call: impl std::future::Future<Output = Result<Response<T>, Status>>,
    ) -> Result<T, tonic::Code> {
        let bundle = crate::runtime::execution_context::SnapshotBundle {
            anonymous: false,
            peer: Default::default(),
            snapshot: None,
            auth: Some((id.username.clone(), role)),
            tenant: id.tenant.clone(),
            auth_principal: Some(id),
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
        id: crate::auth::UserId,
        role: Role,
        call: impl std::future::Future<Output = Result<Response<T>, Status>>,
    ) -> tonic::Code {
        reply_as(id, role, call)
            .await
            .map_or_else(|code| code, |_| tonic::Code::Ok)
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn b146_grpc_collection_lifecycle_enforces_the_callers_privileges() {
        use crate::auth::store::PrincipalRef;
        use crate::auth::UserId;

        let dir = tempfile::tempdir().expect("temporary directory");
        let runtime =
            RedDBRuntime::with_options(RedDBOptions::persistent(dir.path().join("b146.rdb")))
                .expect("runtime");
        let auth_store = Arc::new(AuthStore::new(crate::auth::AuthConfig {
            enabled: true,
            require_auth: true,
            ..crate::auth::AuthConfig::default()
        }));
        for (id, statement) in [
            (
                "b146_allow",
                r#"{"effect":"allow","actions":["*"],"resources":["*"]}"#,
            ),
            (
                "b146_deny",
                r#"{"effect":"deny","actions":["*"],"resources":["collection:b146_*"]}"#,
            ),
        ] {
            let policy = format!(r#"{{"id":"{id}","version":1,"statements":[{statement}]}}"#);
            auth_store
                .put_policy(crate::auth::policies::Policy::from_json_str(&policy).expect("policy"))
                .expect("install policy");
        }
        for (user, role, policies) in [
            ("denied", Role::Admin, &["b146_allow", "b146_deny"][..]),
            ("writer", Role::Write, &["b146_allow"][..]),
        ] {
            auth_store.create_user(user, "p", role).expect("user");
            for policy in policies {
                auth_store
                    .attach_policy(PrincipalRef::User(UserId::platform(user)), policy)
                    .expect("attach policy");
            }
        }
        auth_store
            .set_enforcement_mode(crate::auth::enforcement_mode::PolicyEnforcementMode::PolicyOnly);
        runtime.set_auth_store(Arc::clone(&auth_store));
        runtime
            .db()
            .store()
            .create_collection("b146_g")
            .expect("collection");
        let grpc = GrpcRuntime {
            runtime: runtime.clone(),
            auth_store,
            prepared_registry: Arc::new(PreparedRegistry::new()),
            oauth_validator: None,
        };

        let json = |body: &str| {
            Request::new(JsonPayloadRequest {
                payload_json: body.to_string(),
            })
        };
        let named = || {
            Request::new(CollectionRequest {
                collection: "b146_g".to_string(),
                ..Default::default()
            })
        };

        for (id, role) in [
            (UserId::platform("denied"), Role::Admin),
            (UserId::platform("nopolicy"), Role::Write),
            (UserId::scoped("acme", "writer"), Role::Write),
            (UserId::platform("reader"), Role::Read),
        ] {
            let codes = [
                run_as(
                    id.clone(),
                    role,
                    grpc.create_collection(json(r#"{"name":"b146_new"}"#)),
                )
                .await,
                run_as(
                    id.clone(),
                    role,
                    grpc.drop_collection(json(r#"{"name":"b146_g"}"#)),
                )
                .await,
                run_as(id.clone(), role, grpc.describe_collection(named())).await,
                run_as(id.clone(), role, grpc.rebuild_indexes(named())).await,
            ];
            assert_eq!(codes, [tonic::Code::PermissionDenied; 4], "{id}");
        }
        assert!(runtime.db().store().get_collection("b146_g").is_some());
        assert!(runtime.db().store().get_collection("b146_new").is_none());

        let writer = || UserId::platform("writer");
        for code in [
            run_as(writer(), Role::Write, grpc.describe_collection(named())).await,
            run_as(writer(), Role::Write, grpc.rebuild_indexes(named())).await,
            run_as(
                writer(),
                Role::Write,
                grpc.create_collection(json(r#"{"name":"b146_new"}"#)),
            )
            .await,
            run_as(
                writer(),
                Role::Write,
                grpc.drop_collection(json(r#"{"name":"b146_g"}"#)),
            )
            .await,
        ] {
            assert_eq!(code, tonic::Code::Ok);
        }
        assert!(runtime.db().store().get_collection("b146_g").is_none());
    }

    #[tokio::test]
    async fn a_plan_needs_the_rights_of_its_statement() {
        use crate::auth::store::PrincipalRef;
        use crate::auth::UserId;

        let runtime = RedDBRuntime::in_memory().expect("runtime");
        for sql in [
            "CREATE TABLE pay (n INT, email TEXT)",
            "INSERT INTO pay (n, email) VALUES (1, 'a@example.com')",
            "CREATE TABLE side (n INT)",
        ] {
            runtime.execute_query(sql).expect(sql);
        }
        let auth_store = Arc::new(AuthStore::new(crate::auth::AuthConfig {
            enabled: true,
            require_auth: true,
            ..crate::auth::AuthConfig::default()
        }));
        let all = r#"{"effect":"allow","actions":["*"],"resources":["*"]}"#;
        let side = r#"{"effect":"allow","actions":["*"],"resources":["table:side"]}"#;
        let no_email = r#"{"effect":"deny","actions":["select"],"resources":["column:pay.email"]}"#;
        for (user, statements) in [
            ("free", all.to_string()),
            ("outsider", side.to_string()),
            ("partial", format!("{all},{no_email}")),
        ] {
            auth_store
                .create_user(user, "p", Role::Write)
                .expect("user");
            let policy = format!(r#"{{"id":"{user}","version":1,"statements":[{statements}]}}"#);
            auth_store
                .put_policy(crate::auth::policies::Policy::from_json_str(&policy).expect("policy"))
                .expect("install policy");
            auth_store
                .attach_policy(PrincipalRef::User(UserId::platform(user)), user)
                .expect("attach policy");
        }
        auth_store
            .set_enforcement_mode(crate::auth::enforcement_mode::PolicyEnforcementMode::PolicyOnly);
        runtime.set_auth_store(Arc::clone(&auth_store));
        let grpc = GrpcRuntime {
            runtime,
            auth_store,
            prepared_registry: Arc::new(PreparedRegistry::new()),
            oauth_validator: None,
        };

        for (user, sql, allowed) in [
            ("free", "SELECT n FROM pay WHERE email = 'a'", true),
            ("outsider", "SELECT n FROM pay", false),
            ("outsider", "SELECT n FROM side", true),
            ("partial", "SELECT n FROM pay WHERE email = 'a'", false),
            ("partial", "SELECT n FROM pay WHERE n = 1", true),
        ] {
            let request = Request::new(QueryRequest {
                query: sql.to_string(),
                ..Default::default()
            });
            let plan = grpc.explain_query(request);
            let code = run_as(UserId::platform(user), Role::Write, plan).await;
            assert_eq!(code == tonic::Code::Ok, allowed, "{user}: {sql}: {code:?}");
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn b161_grpc_collection_metadata_follows_the_collection_policy() {
        use crate::auth::store::PrincipalRef;
        use crate::auth::UserId;

        let dir = tempfile::tempdir().expect("temporary directory");
        let runtime =
            RedDBRuntime::with_options(RedDBOptions::persistent(dir.path().join("b161.rdb")))
                .expect("runtime");
        for statement in [
            "CREATE TABLE b161_hidden (id INT)",
            "CREATE TABLE b161_open (id INT)",
            "CREATE INDEX b161_hidden_idx ON b161_hidden (id) USING BTREE",
            "CREATE INDEX b161_open_idx ON b161_open (id) USING BTREE",
        ] {
            runtime.execute_query(statement).expect(statement);
        }
        runtime.checkpoint().expect("checkpoint");
        let auth_store = Arc::new(AuthStore::new(crate::auth::AuthConfig {
            enabled: true,
            require_auth: true,
            ..crate::auth::AuthConfig::default()
        }));
        for (id, statement) in [
            (
                "b161_allow",
                r#"{"effect":"allow","actions":["*"],"resources":["*"]}"#,
            ),
            (
                "b161_deny",
                r#"{"effect":"deny","actions":["*"],"resources":["collection:b161_hidden"]}"#,
            ),
        ] {
            let policy = format!(r#"{{"id":"{id}","version":1,"statements":[{statement}]}}"#);
            auth_store
                .put_policy(crate::auth::policies::Policy::from_json_str(&policy).expect("policy"))
                .expect("install policy");
        }
        for (user, policies) in [
            ("denied", &["b161_allow", "b161_deny"][..]),
            ("full", &["b161_allow"][..]),
        ] {
            auth_store.create_user(user, "p", Role::Read).expect("user");
            for policy in policies {
                auth_store
                    .attach_policy(PrincipalRef::User(UserId::platform(user)), policy)
                    .expect("attach policy");
            }
        }
        auth_store
            .set_enforcement_mode(crate::auth::enforcement_mode::PolicyEnforcementMode::PolicyOnly);
        runtime.set_auth_store(Arc::clone(&auth_store));
        let grpc = GrpcRuntime {
            runtime,
            auth_store,
            prepared_registry: Arc::new(PreparedRegistry::new()),
            oauth_validator: None,
        };
        let named = |collection: &str| {
            Request::new(CollectionRequest {
                collection: collection.to_string(),
                ..Default::default()
            })
        };
        let manifest = |collection: &str| {
            Request::new(ManifestRequest {
                collection: collection.to_string(),
                ..Default::default()
            })
        };
        // (method, reply) for every metadata method, asked about `collection`;
        // an empty name asks about the whole database.
        macro_rules! ask {
            ($id:expr, $collection:expr) => {{
                let id = || $id;
                let name = $collection;
                [
                    (
                        "indexes",
                        reply_as(id(), Role::Read, grpc.indexes(named(name))).await,
                    ),
                    (
                        "declared_indexes",
                        reply_as(id(), Role::Read, grpc.declared_indexes(named(name))).await,
                    ),
                    (
                        "operational_indexes",
                        reply_as(id(), Role::Read, grpc.operational_indexes(named(name))).await,
                    ),
                    (
                        "manifest",
                        reply_as(id(), Role::Read, grpc.manifest(manifest(name))).await,
                    ),
                ]
            }};
        }

        for id in [
            UserId::platform("denied"),
            UserId::platform("nopolicy"),
            UserId::scoped("acme", "full"),
        ] {
            for (method, reply) in ask!(id.clone(), "b161_hidden") {
                assert_eq!(
                    reply.err(),
                    Some(tonic::Code::PermissionDenied),
                    "{id} {method}"
                );
            }
            for code in [
                run_as(
                    id.clone(),
                    Role::Read,
                    grpc.inspect_native_vector_artifact(named("b161_hidden")),
                )
                .await,
                run_as(
                    id.clone(),
                    Role::Write,
                    grpc.warmup_native_vector_artifact(named("b161_hidden")),
                )
                .await,
            ] {
                assert_eq!(code, tonic::Code::PermissionDenied, "{id}");
            }
            for (method, reply) in ask!(id.clone(), "") {
                let payload = reply.expect(method).payload;
                assert!(!payload.contains("b161_hidden"), "{id} {method}: {payload}");
            }
            for reply in [
                reply_as(
                    id.clone(),
                    Role::Read,
                    grpc.index_statuses(Request::new(Empty {})),
                )
                .await,
                reply_as(
                    id.clone(),
                    Role::Read,
                    grpc.index_attention(Request::new(Empty {})),
                )
                .await,
            ] {
                let payload = reply.expect("index status").payload;
                assert!(!payload.contains("b161_hidden"), "{id}: {payload}");
            }
        }

        // The refusals above only mean something if the data is there.
        let full = || UserId::platform("full");
        for name in ["b161_hidden", ""] {
            for (method, reply) in ask!(full(), name) {
                let payload = reply.expect(method).payload;
                assert!(payload.contains("b161_hidden"), "{method}: {payload}");
            }
        }
        let statuses = |id| reply_as(id, Role::Read, grpc.index_statuses(Request::new(Empty {})));
        let payload = statuses(full()).await.expect("index statuses").payload;
        assert!(payload.contains("b161_hidden"), "{payload}");
        let payload = statuses(UserId::platform("denied"))
            .await
            .expect("index statuses")
            .payload;
        assert!(payload.contains("b161_open"), "{payload}");
        for code in [
            run_as(
                full(),
                Role::Read,
                grpc.inspect_native_vector_artifact(named("b161_hidden")),
            )
            .await,
            run_as(
                full(),
                Role::Write,
                grpc.warmup_native_vector_artifact(named("b161_hidden")),
            )
            .await,
        ] {
            assert_ne!(code, tonic::Code::PermissionDenied);
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn b163_grpc_graph_calls_need_the_graph_privilege() {
        use crate::auth::store::PrincipalRef;
        use crate::auth::UserId;

        let runtime = RedDBRuntime::in_memory().expect("runtime");
        for statement in [
            "CREATE GRAPH b163_g",
            "INSERT INTO b163_g NODE (label, node_type) VALUES ('b163_label', 'person')",
        ] {
            runtime.execute_query(statement).expect(statement);
        }
        let auth_store = Arc::new(AuthStore::new(crate::auth::AuthConfig {
            enabled: true,
            require_auth: true,
            ..crate::auth::AuthConfig::default()
        }));
        for (user, statements) in [
            (
                "full",
                r#"{"effect":"allow","actions":["*"],"resources":["*"]}"#,
            ),
            (
                "denied",
                r#"{"effect":"allow","actions":["*"],"resources":["*"]},{"effect":"deny","actions":["*"],"resources":["collection:b163_g"]}"#,
            ),
        ] {
            let policy = format!(r#"{{"id":"{user}","version":1,"statements":[{statements}]}}"#);
            auth_store
                .put_policy(crate::auth::policies::Policy::from_json_str(&policy).expect("policy"))
                .expect("install policy");
            auth_store
                .create_user(user, "p", Role::Write)
                .expect("user");
            auth_store
                .attach_policy(PrincipalRef::User(UserId::platform(user)), user)
                .expect("attach policy");
        }
        auth_store
            .set_enforcement_mode(crate::auth::enforcement_mode::PolicyEnforcementMode::PolicyOnly);
        runtime.set_auth_store(Arc::clone(&auth_store));
        let grpc = GrpcRuntime {
            runtime,
            auth_store,
            prepared_registry: Arc::new(PreparedRegistry::new()),
            oauth_validator: None,
        };
        let json = |body: &str| {
            Request::new(JsonPayloadRequest {
                payload_json: body.to_string(),
            })
        };
        let near = || json(r#"{"node":"b163_label","max_depth":1}"#);
        let walk = || json(r#"{"source":"b163_label","max_depth":1}"#);
        let path = |algorithm: &str| {
            json(&format!(
                r#"{{"source":"b163_label","target":"b163_label","algorithm":"{algorithm}"}}"#
            ))
        };

        let full = || UserId::platform("full");
        let reply = reply_as(full(), Role::Write, grpc.graph_neighborhood(near()))
            .await
            .expect("full grant");
        assert!(reply.payload.contains("b163_label"), "{}", reply.payload);

        // The collection's nodes are gone, so the label resolves to nothing.
        let denied = UserId::platform("denied");
        assert!(
            reply_as(denied, Role::Write, grpc.graph_neighborhood(near()))
                .await
                .is_err()
        );

        for id in [UserId::platform("nopolicy"), UserId::scoped("acme", "full")] {
            for code in [
                run_as(id.clone(), Role::Write, grpc.graph_neighborhood(near())).await,
                run_as(id.clone(), Role::Write, grpc.graph_traverse(walk())).await,
                run_as(
                    id.clone(),
                    Role::Write,
                    grpc.graph_shortest_path(path("bfs")),
                )
                .await,
                run_as(
                    id.clone(),
                    Role::Write,
                    grpc.graph_shortest_path(path("bidirectional_bfs")),
                )
                .await,
            ] {
                assert_eq!(code, tonic::Code::PermissionDenied, "{id}");
            }
        }
    }
    /// B-738: `CreateKv` stored whole numbers, lists and objects as `NULL`.
    #[tokio::test]
    async fn create_kv_stores_the_same_values_as_http() {
        use reddb_types::Value;
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("runtime");
        let http = crate::server::RedDBServer::new(runtime.clone());
        let grpc = RedDBGrpcServer::new(runtime.clone()).grpc_runtime();
        let create = |payload: String| {
            grpc.create_kv(Request::new(JsonCreateRequest {
                collection: "items".to_string(),
                payload_json: payload,
            }))
        };
        let stored = |key: &str| {
            grpc.entity_use_cases()
                .get_kv("items", key)
                .expect("read")
                .map(|(value, _)| value)
        };
        let json = |text: &str| Value::Json(text.as_bytes().to_vec());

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
            assert!(reply.into_inner().ok, "{written}");
            let body = format!(r#"{{"value":{written},"tags":["t"]}}"#);
            let status = http
                .handle_put_kv("items", "http", body.into_bytes())
                .status;
            assert!(status == 200 || status == 201, "{written}: {status}");
            assert_eq!(stored("grpc"), Some(expected.clone()), "gRPC: {written}");
            assert_eq!(stored("http"), Some(expected), "HTTP: {written}");
        }

        create(r#"{"key":"no_value"}"#.to_string())
            .await
            .expect("a key without a value");
        assert_eq!(stored("no_value"), Some(Value::Null));

        for tags in [r#""red""#, "7", r#"["red",7]"#] {
            let refused = create(format!(r#"{{"key":"tagged","value":1,"tags":{tags}}}"#))
                .await
                .expect_err(tags);
            assert_eq!(refused.code(), tonic::Code::InvalidArgument, "{tags}");
            let body = format!(r#"{{"value":1,"tags":{tags}}}"#);
            let status = http
                .handle_put_kv("items", "tagged", body.into_bytes())
                .status;
            assert_eq!(status, 400, "{tags}");
            assert_eq!(stored("tagged"), None, "{tags}");
        }
    }
}
