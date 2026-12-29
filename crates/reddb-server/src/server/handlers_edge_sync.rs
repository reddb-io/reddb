//! HTTP handlers for ADR 0089 Step 8 live edge synchronization endpoints
//! mounted under `/v1/edge/...`.
//!
//! Enforces:
//! - Persistent Ed25519 cloud custody key discovery (`GET /v1/edge/custody-key`).
//! - Tenant-isolated read-only stream status and committed sample inspection
//!   (`GET /v1/edge/streams/:device/:stream/status` and `.../samples`).
//! - Atomic batch ingest and peer-relay ingest with cloud-signed Ed25519
//!   [`reddb_wire::edge_sync::CustodyReceipt`] replies
//!   (`POST /v1/edge/streams/:device/:stream/batches` and `.../relay`).
//! - Fail-closed `403 Forbidden` rejection on cloud `PUT` / `DELETE` mutation
//!   attempts against device-owned streams.

use ::serde_json::{Map as SerdeMap, Value as SerdeValue};
use reddb_types::encoding::hex;
use reddb_wire::edge_sync::{
    EdgeSyncError, RelayEnvelope, StreamIdentity, StreamStatus, SyncBatch, EDGE_BATCH_RECORDS_MAX,
};

use super::route_catalog::RouteRequest;
use super::*;
use crate::edge_sync::{EdgeReceiverError, IngestOutcome};

const DEFAULT_GENERATION: u64 = 1;
const DEFAULT_SAMPLES_LIMIT: usize = 1000;

const _: () = {
    assert!(DEFAULT_GENERATION >= 1);
    assert!(DEFAULT_SAMPLES_LIMIT >= 1);
    assert!(DEFAULT_SAMPLES_LIMIT <= EDGE_BATCH_RECORDS_MAX);
};

impl RedDBServer {
    /// `GET /v1/edge/custody-key` — expose the server's durable Ed25519 public
    /// verifying key so edge uploaders can pin cloud custody trust across
    /// restarts.
    pub(crate) fn handle_edge_custody_key(&self) -> HttpResponse {
        let receiver = match self.edge_custody_authority() {
            Ok(receiver) => receiver,
            Err(err) => return map_edge_receiver_error(&err),
        };
        let authority = receiver.authority();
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

    /// `GET /v1/edge/streams/:device/:stream/status?generation=<u64>`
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

        let receiver = match self.edge_custody_authority() {
            Ok(receiver) => receiver,
            Err(err) => return map_edge_receiver_error(&err),
        };
        let status = match receiver.stream_status(&caller_tenant, &identity) {
            Ok(status) => status,
            Err(err) => return map_edge_receiver_error(&err),
        };
        assert!(
            status.read_only,
            "invariant: cloud edge stream status always reports read_only=true"
        );
        match status.to_json_value() {
            Ok(value) => serde_json_response(200, value),
            Err(err) => json_error(500, format!("failed to encode stream status: {err}")),
        }
    }

    /// `GET /v1/edge/streams/:device/:stream/samples` with optional
    /// `generation`, `after_seq`, and `limit` query parameters.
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

        let receiver = match self.edge_custody_authority() {
            Ok(receiver) => receiver,
            Err(err) => return map_edge_receiver_error(&err),
        };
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
        for sample in &samples {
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
        serde_json_response(200, SerdeValue::Object(body))
    }

    /// `POST /v1/edge/streams/:device/:stream/batches`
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
        let receiver = match self.edge_custody_authority() {
            Ok(receiver) => receiver,
            Err(err) => return map_edge_receiver_error(&err),
        };
        let now_ms = crate::utils::now_unix_millis();
        let outcome = match receiver.ingest_batch(&caller_tenant, &batch, now_ms) {
            Ok(outcome) => outcome,
            Err(err) => return map_edge_receiver_error(&err),
        };
        encode_ingest_response(&batch.stream, &outcome, None)
    }

    /// `POST /v1/edge/streams/:device/:stream/relay`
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
        let receiver = match self.edge_custody_authority() {
            Ok(receiver) => receiver,
            Err(err) => return map_edge_receiver_error(&err),
        };
        let now_ms = crate::utils::now_unix_millis();
        let outcome = match receiver.ingest_relayed(&caller_tenant, &envelope, now_ms) {
            Ok(outcome) => outcome,
            Err(err) => return map_edge_receiver_error(&err),
        };
        encode_ingest_response(
            &envelope.batch.stream,
            &outcome,
            Some((envelope.relay_peer_id.as_str(), envelope.hop_count)),
        )
    }

    /// `PUT` / `DELETE /v1/edge/streams/:device/:stream/samples` — fail closed
    /// enforcing ADR 0089's cloud read-only guarantee for device-owned streams.
    pub(crate) fn handle_edge_reject_cloud_mutation(&self) -> HttpResponse {
        json_error_code(
            403,
            "EDGE_STREAM_READ_ONLY",
            "device streams are read-only from the cloud",
        )
    }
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
