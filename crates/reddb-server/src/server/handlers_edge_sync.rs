use ::serde_json::{Map as SerdeMap, Value as SerdeValue};
use reddb_types::encoding::hex;
use reddb_wire::edge_sync::{
    EdgeSyncError, RelayEnvelope, SampleRecord, StreamIdentity, StreamStatus, SyncBatch,
    EDGE_BATCH_RECORDS_MAX,
};

use super::route_catalog::RouteRequest;
use super::*;
use crate::edge_sync::{
    CommitBatchOutcome, CustodyAuthority, EdgeCoordinatorError, EdgeReceiverError, EdgeSyncService,
    IngestOutcome, LiveGatewayDrainOutcome, LiveGatewayIngestOutcome, LiveRelayAcceptOutcome,
    LiveRelayDrainOutcome, DEFAULT_EDGE_DRAIN_BATCH_RECORDS,
};

const DEFAULT_GENERATION: u64 = 1;
mod sensor;
const DEFAULT_SAMPLES_LIMIT: usize = 1000;

const _: () = {
    assert!(DEFAULT_GENERATION >= 1);
    assert!(DEFAULT_SAMPLES_LIMIT >= 1);
    assert!(DEFAULT_SAMPLES_LIMIT <= EDGE_BATCH_RECORDS_MAX);
};

impl RedDBServer {
    pub(crate) fn handle_edge_custody_key(&self) -> HttpResponse {
        let service = match self.edge_sync_service() {
            Ok(service) => service,
            Err(err) => return map_edge_coordinator_error(&err),
        };
        match service {
            EdgeSyncService::Cloud(receiver) => encode_custody_key_response(receiver.authority()),
            EdgeSyncService::Gateway(gateway) => encode_custody_key_response(gateway.authority()),
            EdgeSyncService::PeerRelay(_) => json_error_code(
                404,
                "EDGE_RELAY_NO_CUSTODY",
                "peer relay nodes do not hold a custody signing authority",
            ),
        }
    }
    pub(crate) fn handle_edge_stream_status(&self, req: &RouteRequest<'_>) -> HttpResponse {
        let (device, stream_name) = match extract_edge_path_ids(req) {
            Ok(ids) => ids,
            Err(response) => return response,
        };
        let generation = match parse_u64_query_param(req.query, "generation", DEFAULT_GENERATION) {
            Ok(generation) => generation,
            Err(response) => return response,
        };
        let caller_tenant = self.stream_tenant_for(req.headers);
        let identity =
            match StreamIdentity::new(caller_tenant.clone(), device, stream_name, generation) {
                Ok(identity) => identity,
                Err(err) => return map_edge_wire_error(&err),
            };
        let service = match self.edge_sync_service() {
            Ok(service) => service,
            Err(err) => return map_edge_coordinator_error(&err),
        };
        let status = match service {
            EdgeSyncService::Cloud(receiver) => {
                match receiver.stream_status(&caller_tenant, &identity) {
                    Ok(status) => status,
                    Err(err) => return map_edge_receiver_error(&err),
                }
            }
            EdgeSyncService::Gateway(gateway) => {
                let caller_auth = extract_auth_header(req.headers);
                match gateway.quorum_status(&caller_tenant, &identity, caller_auth) {
                    Ok(status) => status,
                    Err(err) => return map_edge_coordinator_error(&err),
                }
            }
            EdgeSyncService::PeerRelay(_) => return self.sensor_view(&identity, None),
        };
        assert!(
            status.read_only,
            "invariant: edge stream status always reports read_only=true"
        );
        match status.to_json_value() {
            Ok(value) => serde_json_response(200, value),
            Err(err) => json_error(500, format!("failed to encode stream status: {err}")),
        }
    }
    pub(crate) fn handle_edge_stream_samples(&self, req: &RouteRequest<'_>) -> HttpResponse {
        let (device, stream_name) = match extract_edge_path_ids(req) {
            Ok(ids) => ids,
            Err(response) => return response,
        };
        let generation = match parse_u64_query_param(req.query, "generation", DEFAULT_GENERATION) {
            Ok(generation) => generation,
            Err(response) => return response,
        };
        let after_seq = match parse_u64_query_param(req.query, "after_seq", 0) {
            Ok(after_seq) => after_seq,
            Err(response) => return response,
        };
        let limit = match parse_limit_query_param(req.query) {
            Ok(limit) => limit,
            Err(response) => return response,
        };
        let caller_tenant = self.stream_tenant_for(req.headers);
        let identity =
            match StreamIdentity::new(caller_tenant.clone(), device, stream_name, generation) {
                Ok(identity) => identity,
                Err(err) => return map_edge_wire_error(&err),
            };
        let service = match self.edge_sync_service() {
            Ok(service) => service,
            Err(err) => return map_edge_coordinator_error(&err),
        };
        match service {
            EdgeSyncService::Cloud(receiver) => {
                let status = match receiver.stream_status(&caller_tenant, &identity) {
                    Ok(status) => status,
                    Err(err) => return map_edge_receiver_error(&err),
                };
                let samples = match receiver
                    .store()
                    .committed_samples_checked(&identity, after_seq, limit)
                {
                    Ok(samples) => samples,
                    Err(err) => return map_edge_receiver_error(&err),
                };
                encode_samples_response(&status, &samples, None)
            }
            EdgeSyncService::Gateway(gateway) => {
                let status = match gateway.local_status(&caller_tenant, &identity) {
                    Ok(status) => status,
                    Err(err) => return map_edge_coordinator_error(&err),
                };
                let samples = match gateway
                    .store()
                    .committed_samples_checked(&identity, after_seq, limit)
                {
                    Ok(samples) => samples,
                    Err(err) => return map_edge_receiver_error(&err),
                };
                let cloud_acked_seq = match gateway.store().cloud_acked_seq(&identity) {
                    Ok(seq) => seq,
                    Err(err) => return map_edge_receiver_error(&err),
                };
                encode_samples_response(&status, &samples, Some(cloud_acked_seq))
            }
            EdgeSyncService::PeerRelay(_) => self.sensor_view(&identity, Some((after_seq, limit))),
        }
    }
    pub(crate) fn handle_edge_ingest_batch(&self, req: &RouteRequest<'_>) -> HttpResponse {
        let (device, stream_name) = match extract_edge_path_ids(req) {
            Ok(ids) => ids,
            Err(response) => return response,
        };
        let parsed = match parse_serde_json_body(req.body) {
            Ok(value) => value,
            Err(response) => return response,
        };
        let batch = match SyncBatch::from_json_value(&parsed) {
            Ok(batch) => batch,
            Err(err) => return map_edge_wire_error(&err),
        };
        if let Some(mismatch) = check_path_matches_stream(&device, &stream_name, &batch.stream) {
            return mismatch;
        }
        let caller_tenant = self.stream_tenant_for(req.headers);
        if let Some(response) = self.reject_sensor_relay(&batch.stream, req) {
            return response;
        }
        let service = match self.edge_sync_service() {
            Ok(service) => service,
            Err(err) => return map_edge_coordinator_error(&err),
        };
        let now_ms = crate::utils::now_unix_millis();
        let compact = req.query.get("receipt").is_some_and(|v| v == "required");
        match service {
            EdgeSyncService::Cloud(receiver) => {
                match receiver.ingest_batch(&caller_tenant, &batch, now_ms) {
                    Ok(outcome) if compact => compact_receipt(&outcome.receipt),
                    Ok(outcome) => encode_ingest_response(&batch.stream, &outcome, None),
                    Err(err) => map_edge_receiver_error(&err),
                }
            }
            EdgeSyncService::Gateway(gateway) => {
                let caller_auth = extract_auth_header(req.headers);
                match gateway.ingest_batch(&caller_tenant, &batch, caller_auth, now_ms) {
                    Ok(outcome) if compact => compact_receipt(&outcome.receipt),
                    Ok(outcome) => encode_gateway_ingest_response(&batch.stream, &outcome, None),
                    Err(err) => map_edge_coordinator_error(&err),
                }
            }
            EdgeSyncService::PeerRelay(relay) if compact => {
                if let Some(response) = self.queue_sensor_batch(&batch, 0, "", true) {
                    return response;
                }
                match relay.forward_for_receipt(
                    &caller_tenant,
                    batch,
                    0,
                    self.sensor
                        .is_none()
                        .then(|| extract_auth_header(req.headers))
                        .flatten(),
                ) {
                    Ok(receipt) => compact_receipt(&receipt),
                    Err(err) => map_edge_coordinator_error(&err),
                }
            }
            EdgeSyncService::PeerRelay(_) => peer_relay_no_custody_response(),
        }
    }
    pub(crate) fn handle_edge_ingest_relay(&self, req: &RouteRequest<'_>) -> HttpResponse {
        let (device, stream_name) = match extract_edge_path_ids(req) {
            Ok(ids) => ids,
            Err(response) => return response,
        };
        let parsed = match parse_serde_json_body(req.body) {
            Ok(value) => value,
            Err(response) => return response,
        };
        let envelope = match RelayEnvelope::from_json_value(&parsed) {
            Ok(envelope) => envelope,
            Err(err) => return map_edge_wire_error(&err),
        };
        assert!(
            !envelope.authorizes_eviction(),
            "invariant: peer relay envelope never authorizes local eviction"
        );
        if let Some(mismatch) =
            check_path_matches_stream(&device, &stream_name, &envelope.batch.stream)
        {
            return mismatch;
        }
        let caller_tenant = self.stream_tenant_for(req.headers);
        if let Some(response) = self.reject_sensor_relay(&envelope.batch.stream, req) {
            return response;
        }
        let compact = req.query.get("receipt").is_some_and(|v| v == "required")
            && req.query.get("compact").is_some_and(|v| v == "1");
        let service = match self.edge_sync_service() {
            Ok(service) => service,
            Err(err) => return map_edge_coordinator_error(&err),
        };
        let now_ms = crate::utils::now_unix_millis();
        match service {
            EdgeSyncService::Cloud(receiver) => {
                match receiver.ingest_relayed(&caller_tenant, &envelope, now_ms) {
                    Ok(outcome) if compact => compact_receipt(&outcome.receipt),
                    Ok(outcome) => encode_ingest_response(
                        &envelope.batch.stream,
                        &outcome,
                        Some((envelope.relay_peer_id.as_str(), envelope.hop_count)),
                    ),
                    Err(err) => map_edge_receiver_error(&err),
                }
            }
            EdgeSyncService::Gateway(gateway) => {
                let caller_auth = extract_auth_header(req.headers);
                match gateway.ingest_batch(&caller_tenant, &envelope.batch, caller_auth, now_ms) {
                    Ok(outcome) if compact => compact_receipt(&outcome.receipt),
                    Ok(outcome) => encode_gateway_ingest_response(
                        &envelope.batch.stream,
                        &outcome,
                        Some((envelope.relay_peer_id.as_str(), envelope.hop_count)),
                    ),
                    Err(err) => map_edge_coordinator_error(&err),
                }
            }
            EdgeSyncService::PeerRelay(relay) => {
                let caller_auth = self
                    .sensor
                    .is_none()
                    .then(|| extract_auth_header(req.headers))
                    .flatten();
                if req.query.get("receipt").is_some_and(|v| v == "required") {
                    if let Some(response) = self.queue_sensor_batch(
                        &envelope.batch,
                        envelope.hop_count,
                        &envelope.relay_peer_id,
                        compact,
                    ) {
                        return response;
                    }
                    return match relay.forward_for_receipt(
                        &caller_tenant,
                        envelope.batch,
                        envelope.hop_count,
                        caller_auth,
                    ) {
                        Ok(receipt) if compact => compact_receipt(&receipt),
                        Ok(receipt) => match receipt.to_json_value() {
                            Ok(value) => {
                                serde_json_response(200, ::serde_json::json!({"receipt": value}))
                            }
                            Err(err) => map_edge_wire_error(&err),
                        },
                        Err(err) => map_edge_coordinator_error(&err),
                    };
                }
                match relay.accept_and_maybe_forward(&caller_tenant, &envelope, caller_auth) {
                    Ok(outcome) => encode_relay_accept_response(&outcome),
                    Err(err) => map_edge_coordinator_error(&err),
                }
            }
        }
    }
    pub(crate) fn handle_edge_internal_replicate(&self, req: &RouteRequest<'_>) -> HttpResponse {
        let (device, stream_name) = match extract_edge_path_ids(req) {
            Ok(ids) => ids,
            Err(response) => return response,
        };
        let parsed = match parse_serde_json_body(req.body) {
            Ok(value) => value,
            Err(response) => return response,
        };
        let batch = match SyncBatch::from_json_value(&parsed) {
            Ok(batch) => batch,
            Err(err) => return map_edge_wire_error(&err),
        };
        if let Some(mismatch) = check_path_matches_stream(&device, &stream_name, &batch.stream) {
            return mismatch;
        }
        let caller_tenant = self.stream_tenant_for(req.headers);
        let service = match self.edge_sync_service() {
            Ok(service) => service,
            Err(err) => return map_edge_coordinator_error(&err),
        };
        let EdgeSyncService::Gateway(gateway) = service else {
            return json_error_code(
                403,
                "EDGE_INTERNAL_REPLICATE_NOT_GATEWAY",
                "internal edge replication is only enabled on redundant_gateway nodes",
            );
        };
        let now_ms = crate::utils::now_unix_millis();
        match gateway.commit_internal_replica(&caller_tenant, &batch, now_ms) {
            Ok(commit) => encode_internal_commit_response(&commit, gateway.authority()),
            Err(err) => map_edge_coordinator_error(&err),
        }
    }
    pub(crate) fn handle_edge_internal_status(&self, req: &RouteRequest<'_>) -> HttpResponse {
        let (device, stream_name) = match extract_edge_path_ids(req) {
            Ok(ids) => ids,
            Err(response) => return response,
        };
        let generation = match parse_u64_query_param(req.query, "generation", DEFAULT_GENERATION) {
            Ok(generation) => generation,
            Err(response) => return response,
        };
        let caller_tenant = self.stream_tenant_for(req.headers);
        let identity =
            match StreamIdentity::new(caller_tenant.clone(), device, stream_name, generation) {
                Ok(identity) => identity,
                Err(err) => return map_edge_wire_error(&err),
            };
        let service = match self.edge_sync_service() {
            Ok(service) => service,
            Err(err) => return map_edge_coordinator_error(&err),
        };
        let EdgeSyncService::Gateway(gateway) = service else {
            return json_error_code(
                403,
                "EDGE_INTERNAL_STATUS_NOT_GATEWAY",
                "internal edge status is only enabled on redundant_gateway nodes",
            );
        };
        let status = match gateway.local_status(&caller_tenant, &identity) {
            Ok(status) => status,
            Err(err) => return map_edge_coordinator_error(&err),
        };
        match status.to_json_value() {
            Ok(value) => internal_replica_response(value, gateway.authority()),
            Err(err) => json_error(500, format!("failed to encode stream status: {err}")),
        }
    }
    pub(crate) fn handle_edge_drain(&self, req: &RouteRequest<'_>) -> HttpResponse {
        if self.sensor.is_some() {
            return peer_relay_no_custody_response();
        }
        let (device, stream_name) = match extract_edge_path_ids(req) {
            Ok(ids) => ids,
            Err(response) => return response,
        };
        let (generation, batch_records_max) = match parse_drain_params(req.query, req.body) {
            Ok(params) => params,
            Err(response) => return response,
        };
        let caller_tenant = self.stream_tenant_for(req.headers);
        let identity =
            match StreamIdentity::new(caller_tenant.clone(), device, stream_name, generation) {
                Ok(identity) => identity,
                Err(err) => return map_edge_wire_error(&err),
            };
        let service = match self.edge_sync_service() {
            Ok(service) => service,
            Err(err) => return map_edge_coordinator_error(&err),
        };
        let caller_auth = extract_auth_header(req.headers);
        match service {
            EdgeSyncService::Gateway(gateway) => {
                match gateway.drain_stream_to_cloud(
                    &caller_tenant,
                    &identity,
                    batch_records_max,
                    caller_auth,
                ) {
                    Ok(outcome) => encode_gateway_drain_response(&outcome),
                    Err(err) => map_edge_coordinator_error(&err),
                }
            }
            EdgeSyncService::PeerRelay(relay) => {
                match relay.drain_stream(&caller_tenant, &identity, caller_auth) {
                    Ok(outcome) => encode_relay_drain_response(&outcome),
                    Err(err) => map_edge_coordinator_error(&err),
                }
            }
            EdgeSyncService::Cloud(_) => json_error_code(
                400,
                "EDGE_DRAIN_UNSUPPORTED_ROLE",
                "cloud nodes are terminal custody receivers and do not drain upstream",
            ),
        }
    }
    pub(crate) fn handle_edge_reject_cloud_mutation(&self) -> HttpResponse {
        json_error_code(
            403,
            "EDGE_STREAM_READ_ONLY",
            "device streams are read-only from the cloud",
        )
    }
}

fn compact_receipt(receipt: &reddb_wire::edge_sync::CustodyReceipt) -> HttpResponse {
    match receipt.to_json_value() {
        Ok(value) => serde_json_response(200, value),
        Err(err) => map_edge_wire_error(&err),
    }
}

fn peer_relay_no_custody_response() -> HttpResponse {
    json_error_code(
        403,
        "EDGE_RELAY_NO_CUSTODY",
        "peer relay nodes cannot hold custody or issue custody receipts; forward non-evicting \
         envelopes to /relay",
    )
}

fn encode_custody_key_response(authority: &CustodyAuthority) -> HttpResponse {
    let verifying_key_hex = hex::encode(authority.verifying_key().to_bytes());
    assert_eq!(
        verifying_key_hex.len(),
        64,
        "invariant: Ed25519 verifying key hex is exactly 64 characters"
    );
    let mut body = SerdeMap::new();
    body.insert(
        "authority_id".to_string(),
        SerdeValue::String(authority.authority_id().to_string()),
    );
    body.insert(
        "key_id".to_string(),
        SerdeValue::String(authority.key_id().to_string()),
    );
    body.insert(
        "custody_tier".to_string(),
        SerdeValue::String(authority.custody_tier().as_wire_str().to_string()),
    );
    body.insert(
        "verifying_key_hex".to_string(),
        SerdeValue::String(verifying_key_hex),
    );
    serde_json_response(200, SerdeValue::Object(body))
}

fn encode_samples_response(
    status: &StreamStatus,
    samples: &[SampleRecord],
    cloud_acked_seq: Option<u64>,
) -> HttpResponse {
    let status_json = match status.to_json_value() {
        Ok(value) => value,
        Err(err) => return json_error(500, format!("failed to encode stream status: {err}")),
    };
    let stream_json = match status.stream.to_json_value() {
        Ok(value) => value,
        Err(err) => return json_error(500, format!("failed to encode stream identity: {err}")),
    };
    let mut gaps_json = Vec::with_capacity(status.known_gaps.len());
    for gap in &status.known_gaps {
        match gap.to_json_value() {
            Ok(value) => gaps_json.push(value),
            Err(err) => return json_error(500, format!("failed to encode gap range: {err}")),
        }
    }
    let mut samples_json = Vec::with_capacity(samples.len());
    for sample in samples {
        match sample.to_json_value() {
            Ok(value) => samples_json.push(value),
            Err(err) => {
                return json_error(500, format!("failed to encode sample record: {err}"));
            }
        }
    }
    let mut body = SerdeMap::new();
    body.insert("stream".to_string(), stream_json);
    body.insert(
        "last_contiguous_seq".to_string(),
        SerdeValue::Number(status.last_contiguous_seq.into()),
    );
    body.insert(
        "last_contact_ms".to_string(),
        SerdeValue::Number(status.last_contact_ms.into()),
    );
    body.insert("known_gaps".to_string(), SerdeValue::Array(gaps_json));
    body.insert("read_only".to_string(), SerdeValue::Bool(true));
    body.insert("status".to_string(), status_json);
    body.insert("samples".to_string(), SerdeValue::Array(samples_json));
    if let Some(acked_seq) = cloud_acked_seq {
        body.insert(
            "cloud_acked_seq".to_string(),
            SerdeValue::Number(acked_seq.into()),
        );
    }
    serde_json_response(200, SerdeValue::Object(body))
}

fn extract_auth_header(headers: &BTreeMap<String, String>) -> Option<&str> {
    headers
        .get("authorization")
        .or_else(|| {
            headers
                .iter()
                .find(|(key, _)| key.eq_ignore_ascii_case("authorization"))
                .map(|(_, value)| value)
        })
        .map(String::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
}

fn extract_edge_path_ids(req: &RouteRequest<'_>) -> Result<(String, String), HttpResponse> {
    let raw_device = req
        .matched
        .params
        .get("device")
        .ok_or_else(|| json_error(400, "missing path parameter 'device'"))?;
    let raw_stream = req
        .matched
        .params
        .get("stream")
        .ok_or_else(|| json_error(400, "missing path parameter 'stream'"))?;
    let device = percent_decode_path_segment(raw_device)
        .map_err(|err| json_error(400, format!("invalid 'device' path segment: {err}")))?;
    let stream = percent_decode_path_segment(raw_stream)
        .map_err(|err| json_error(400, format!("invalid 'stream' path segment: {err}")))?;
    Ok((device, stream))
}

fn check_path_matches_stream(
    path_device: &str,
    path_stream: &str,
    identity: &StreamIdentity,
) -> Option<HttpResponse> {
    if identity.device != path_device || identity.stream != path_stream {
        return Some(json_error_code(
            400,
            "EDGE_STREAM_PATH_MISMATCH",
            format!(
                "path device/stream `{path_device}/{path_stream}` does not match batch stream \
                 `{}/{}`",
                identity.device, identity.stream
            ),
        ));
    }
    None
}

fn parse_u64_query_param(
    query: &BTreeMap<String, String>,
    name: &'static str,
    default: u64,
) -> Result<u64, HttpResponse> {
    let Some(raw) = query.get(name) else {
        return Ok(default);
    };
    raw.parse::<u64>().map_err(|_| {
        json_error(
            400,
            format!("query parameter '{name}' must be an unsigned u64"),
        )
    })
}

fn parse_limit_query_param(query: &BTreeMap<String, String>) -> Result<usize, HttpResponse> {
    let Some(raw) = query.get("limit") else {
        return Ok(DEFAULT_SAMPLES_LIMIT);
    };
    let parsed = raw
        .parse::<usize>()
        .map_err(|_| json_error(400, "query parameter 'limit' must be a positive integer"))?;
    if parsed == 0 {
        return Err(json_error(400, "query parameter 'limit' must be >= 1"));
    }
    Ok(parsed.min(EDGE_BATCH_RECORDS_MAX))
}

fn parse_drain_params(
    query: &BTreeMap<String, String>,
    body: &[u8],
) -> Result<(u64, usize), HttpResponse> {
    let mut generation = if query.contains_key("generation") {
        Some(parse_u64_query_param(
            query,
            "generation",
            DEFAULT_GENERATION,
        )?)
    } else {
        None
    };
    let mut batch_records_max = if let Some(raw) = query.get("batch_records_max") {
        let parsed = raw.parse::<usize>().map_err(|_| {
            json_error(
                400,
                "query parameter 'batch_records_max' must be a positive integer",
            )
        })?;
        Some(parsed)
    } else {
        None
    };
    if !body.iter().all(u8::is_ascii_whitespace) {
        let parsed = parse_serde_json_body(body)?;
        let obj = parsed
            .as_object()
            .ok_or_else(|| json_error(400, "drain request body must be a JSON object"))?;
        if let Some(gen_val) = obj.get("generation") {
            let body_gen = gen_val
                .as_u64()
                .ok_or_else(|| json_error(400, "field 'generation' must be an unsigned u64"))?;
            if let Some(query_gen) = generation {
                if query_gen != body_gen {
                    return Err(json_error(
                        400,
                        "conflicting 'generation' between query parameter and JSON body",
                    ));
                }
            } else {
                generation = Some(body_gen);
            }
        }
        if let Some(batch_val) = obj.get("batch_records_max") {
            let raw_u64 = batch_val.as_u64().ok_or_else(|| {
                json_error(400, "field 'batch_records_max' must be a positive integer")
            })?;
            let parsed = usize::try_from(raw_u64).map_err(|_| {
                json_error(400, "field 'batch_records_max' exceeds platform bounds")
            })?;
            batch_records_max = Some(parsed);
        }
    }
    let resolved_gen = generation.unwrap_or(DEFAULT_GENERATION);
    let resolved_batch = batch_records_max.unwrap_or(DEFAULT_EDGE_DRAIN_BATCH_RECORDS);
    if resolved_batch == 0 || resolved_batch > EDGE_BATCH_RECORDS_MAX {
        return Err(json_error(
            400,
            format!("'batch_records_max' must be in 1..={EDGE_BATCH_RECORDS_MAX}"),
        ));
    }
    Ok((resolved_gen, resolved_batch))
}

fn parse_serde_json_body(body: &[u8]) -> Result<SerdeValue, HttpResponse> {
    ::serde_json::from_slice(body)
        .map_err(|err| json_error(400, format!("invalid JSON request body: {err}")))
}

fn encode_ingest_response(
    stream: &StreamIdentity,
    outcome: &IngestOutcome,
    relay_meta: Option<(&str, u8)>,
) -> HttpResponse {
    let status = StreamStatus {
        stream: stream.clone(),
        last_contiguous_seq: outcome.commit.contiguous_seq,
        last_contact_ms: outcome.commit.last_contact_ms,
        known_gaps: outcome.commit.known_gaps.clone(),
        read_only: true,
    };
    let receipt_json = match outcome.receipt.to_json_value() {
        Ok(value) => value,
        Err(err) => return json_error(500, format!("failed to encode custody receipt: {err}")),
    };
    let status_json = match status.to_json_value() {
        Ok(value) => value,
        Err(err) => return json_error(500, format!("failed to encode stream status: {err}")),
    };
    let mut body = SerdeMap::new();
    body.insert("receipt".to_string(), receipt_json);
    body.insert("status".to_string(), status_json);
    body.insert(
        "accepted_count".to_string(),
        SerdeValue::Number(outcome.commit.accepted_records.into()),
    );
    body.insert(
        "deduplicated_count".to_string(),
        SerdeValue::Number(outcome.commit.deduplicated_records.into()),
    );
    if let Some((relay_peer_id, hop_count)) = relay_meta {
        body.insert(
            "relay_peer_id".to_string(),
            SerdeValue::String(relay_peer_id.to_string()),
        );
        body.insert(
            "hop_count".to_string(),
            SerdeValue::Number(hop_count.into()),
        );
    }
    serde_json_response(200, SerdeValue::Object(body))
}

fn encode_gateway_ingest_response(
    stream: &StreamIdentity,
    outcome: &LiveGatewayIngestOutcome,
    relay_meta: Option<(&str, u8)>,
) -> HttpResponse {
    let status = StreamStatus {
        stream: stream.clone(),
        last_contiguous_seq: outcome.contiguous_seq,
        last_contact_ms: outcome.last_contact_ms,
        known_gaps: outcome.known_gaps.clone(),
        read_only: true,
    };
    let receipt_json = match outcome.receipt.to_json_value() {
        Ok(value) => value,
        Err(err) => return json_error(500, format!("failed to encode custody receipt: {err}")),
    };
    let status_json = match status.to_json_value() {
        Ok(value) => value,
        Err(err) => return json_error(500, format!("failed to encode stream status: {err}")),
    };
    let mut body = SerdeMap::new();
    body.insert("receipt".to_string(), receipt_json);
    body.insert("status".to_string(), status_json);
    body.insert(
        "accepted_count".to_string(),
        SerdeValue::Number(outcome.accepted_records.into()),
    );
    body.insert(
        "deduplicated_count".to_string(),
        SerdeValue::Number(outcome.deduplicated_records.into()),
    );
    body.insert(
        "acked_replicas".to_string(),
        SerdeValue::Number(outcome.acked_replicas.into()),
    );
    body.insert(
        "durable_replica_count".to_string(),
        SerdeValue::Number(outcome.durable_replica_count.into()),
    );
    if let Some((relay_peer_id, hop_count)) = relay_meta {
        body.insert(
            "relay_peer_id".to_string(),
            SerdeValue::String(relay_peer_id.to_string()),
        );
        body.insert(
            "hop_count".to_string(),
            SerdeValue::Number(hop_count.into()),
        );
    }
    serde_json_response(200, SerdeValue::Object(body))
}

fn internal_replica_response(mut value: SerdeValue, authority: &CustodyAuthority) -> HttpResponse {
    value["replica_key"] = SerdeValue::String(hex::encode(authority.verifying_key().to_bytes()));
    value["custody_tier"] = SerdeValue::String(authority.custody_tier().as_wire_str().into());
    serde_json_response(200, value)
}

fn encode_internal_commit_response(
    commit: &CommitBatchOutcome,
    authority: &CustodyAuthority,
) -> HttpResponse {
    let mut gaps_json = Vec::with_capacity(commit.known_gaps.len());
    for gap in &commit.known_gaps {
        match gap.to_json_value() {
            Ok(value) => gaps_json.push(value),
            Err(err) => return json_error(500, format!("failed to encode gap range: {err}")),
        }
    }
    let mut body = SerdeMap::new();
    body.insert(
        "accepted_records".to_string(),
        SerdeValue::Number(commit.accepted_records.into()),
    );
    body.insert(
        "deduplicated_records".to_string(),
        SerdeValue::Number(commit.deduplicated_records.into()),
    );
    body.insert(
        "contiguous_seq".to_string(),
        SerdeValue::Number(commit.contiguous_seq.into()),
    );
    body.insert(
        "last_contact_ms".to_string(),
        SerdeValue::Number(commit.last_contact_ms.into()),
    );
    body.insert("known_gaps".to_string(), SerdeValue::Array(gaps_json));
    internal_replica_response(SerdeValue::Object(body), authority)
}

fn encode_gateway_drain_response(outcome: &LiveGatewayDrainOutcome) -> HttpResponse {
    let receipt_json = match &outcome.cloud_receipt {
        Some(receipt) => match receipt.to_json_value() {
            Ok(value) => value,
            Err(err) => {
                return json_error(
                    500,
                    format!("failed to encode cloud custody receipt: {err}"),
                );
            }
        },
        None => SerdeValue::Null,
    };
    let mut body = SerdeMap::new();
    body.insert(
        "forwarded_records".to_string(),
        SerdeValue::Number(outcome.forwarded_records.into()),
    );
    body.insert(
        "reclaimed_records".to_string(),
        SerdeValue::Number(outcome.reclaimed_records.into()),
    );
    body.insert(
        "cloud_acked_seq".to_string(),
        SerdeValue::Number(outcome.cloud_acked_seq.into()),
    );
    body.insert("cloud_receipt".to_string(), receipt_json);
    serde_json_response(200, SerdeValue::Object(body))
}

fn encode_relay_accept_response(outcome: &LiveRelayAcceptOutcome) -> HttpResponse {
    assert!(
        !outcome.authorizes_eviction,
        "invariant: peer relay HTTP response never authorizes eviction"
    );
    let mut body = SerdeMap::new();
    body.insert(
        "status".to_string(),
        SerdeValue::String(outcome.status.as_wire_str().to_string()),
    );
    body.insert(
        "authorizes_eviction".to_string(),
        SerdeValue::Bool(outcome.authorizes_eviction),
    );
    body.insert(
        "relay_peer_id".to_string(),
        SerdeValue::String(outcome.relay_peer_id.clone()),
    );
    body.insert(
        "hop_count".to_string(),
        SerdeValue::Number(outcome.hop_count.into()),
    );
    body.insert(
        "forwarded_upstream".to_string(),
        SerdeValue::Bool(outcome.forwarded_upstream),
    );
    body.insert(
        "forwarded_count".to_string(),
        SerdeValue::Number(outcome.forwarded_count.into()),
    );
    body.insert(
        "buffered_batches".to_string(),
        SerdeValue::Number(outcome.buffered_batches.into()),
    );
    assert!(
        !body.contains_key("receipt"),
        "invariant: peer relay response never includes a custody receipt"
    );
    serde_json_response(202, SerdeValue::Object(body))
}

fn encode_relay_drain_response(outcome: &LiveRelayDrainOutcome) -> HttpResponse {
    assert!(
        !outcome.authorizes_eviction,
        "invariant: peer relay drain response never authorizes eviction"
    );
    let mut body = SerdeMap::new();
    body.insert(
        "status".to_string(),
        SerdeValue::String(outcome.status.as_wire_str().to_string()),
    );
    body.insert(
        "authorizes_eviction".to_string(),
        SerdeValue::Bool(outcome.authorizes_eviction),
    );
    body.insert(
        "relay_peer_id".to_string(),
        SerdeValue::String(outcome.relay_peer_id.clone()),
    );
    body.insert(
        "forwarded_batches".to_string(),
        SerdeValue::Number(outcome.forwarded_batches.into()),
    );
    body.insert(
        "remaining_buffered".to_string(),
        SerdeValue::Number(outcome.remaining_buffered.into()),
    );
    assert!(
        !body.contains_key("receipt"),
        "invariant: peer relay drain response never includes a custody receipt"
    );
    serde_json_response(200, SerdeValue::Object(body))
}

fn map_edge_wire_error(err: &EdgeSyncError) -> HttpResponse {
    json_error_code(400, "EDGE_SYNC_INVALID_REQUEST", err.to_string())
}

fn map_edge_receiver_error(err: &EdgeReceiverError) -> HttpResponse {
    match err {
        EdgeReceiverError::TenantMismatch { .. } => {
            json_error_code(403, "EDGE_TENANT_MISMATCH", err.to_string())
        }
        EdgeReceiverError::DeviceStreamReadOnly { .. } => {
            json_error_code(403, "EDGE_STREAM_READ_ONLY", err.to_string())
        }
        EdgeReceiverError::ConflictingPayload { .. } => {
            json_error_code(409, "EDGE_PAYLOAD_CONFLICT", err.to_string())
        }
        EdgeReceiverError::Wire(_)
        | EdgeReceiverError::OutOfOrderWindowExceeded { .. }
        | EdgeReceiverError::TooManyPendingGaps { .. }
        | EdgeReceiverError::SequenceOverflow => {
            json_error_code(400, "EDGE_SYNC_INVALID_REQUEST", err.to_string())
        }
        EdgeReceiverError::StoreUnavailable { .. } => {
            json_error_code(503, "EDGE_STORE_UNAVAILABLE", err.to_string())
        }
        EdgeReceiverError::Custody(_) => {
            json_error_code(500, "EDGE_CUSTODY_ERROR", err.to_string())
        }
    }
}

fn map_edge_coordinator_error(err: &EdgeCoordinatorError) -> HttpResponse {
    match err {
        EdgeCoordinatorError::Receiver(inner) => map_edge_receiver_error(inner),
        EdgeCoordinatorError::Wire(inner) => map_edge_wire_error(inner),
        EdgeCoordinatorError::InvalidConfig { .. } => {
            json_error_code(500, "EDGE_SYNC_INVALID_CONFIG", err.to_string())
        }
        EdgeCoordinatorError::GatewayQuorumUnavailable { .. } => {
            json_error_code(503, "EDGE_GATEWAY_QUORUM_UNAVAILABLE", err.to_string())
        }
        EdgeCoordinatorError::UpstreamTrustUnconfigured => {
            json_error_code(503, "EDGE_UPSTREAM_TRUST_UNCONFIGURED", err.to_string())
        }
        EdgeCoordinatorError::UpstreamUnconfigured => {
            json_error_code(503, "EDGE_UPSTREAM_UNCONFIGURED", err.to_string())
        }
        EdgeCoordinatorError::UpstreamUnavailable { .. } => {
            json_error_code(503, "EDGE_UPSTREAM_UNAVAILABLE", err.to_string())
        }
        EdgeCoordinatorError::UpstreamReceiptInvalid { .. } => {
            json_error_code(502, "EDGE_UPSTREAM_RECEIPT_INVALID", err.to_string())
        }
        EdgeCoordinatorError::PeerFatalStatus {
            status,
            code,
            message,
        } => json_error_code(*status, code.clone(), message.clone()),
        EdgeCoordinatorError::RelayHopLimitExceeded { .. } => {
            json_error_code(400, "EDGE_RELAY_HOP_LIMIT_EXCEEDED", err.to_string())
        }
        EdgeCoordinatorError::RelayBufferFull => {
            json_error_code(503, "EDGE_RELAY_BUFFER_FULL", err.to_string())
        }
    }
}

fn serde_json_response(status: u16, value: SerdeValue) -> HttpResponse {
    match ::serde_json::to_vec(&value) {
        Ok(bytes) => HttpResponse {
            status,
            body: bytes.into(),
            content_type: "application/json",
            extra_headers: Vec::new(),
        },
        Err(err) => json_error(
            500,
            format!("failed to serialize edge JSON response: {err}"),
        ),
    }
}
