use super::*;
use reddb_file::edge_journal::EdgeJournalError;
use reddb_mcu::edge::MAX_BATCH_BYTES;
use reddb_types::encoding::base64::Base64;

fn wrong_stream() -> HttpResponse {
    json_error_code(404, "SENSOR_STREAM_NOT_FOUND", "sensor stream not found")
}

fn journal_error(err: EdgeJournalError) -> HttpResponse {
    match err {
        EdgeJournalError::BufferFull { .. } => {
            json_error_code(507, "SENSOR_FULL", "no space for another sample")
        }
        EdgeJournalError::RecordTooLarge { .. } => json_error_code(
            413,
            "SENSOR_SAMPLE_TOO_LARGE",
            "maximum payload is 1024 bytes",
        ),
        _ => json_error_code(
            503,
            "SENSOR_STORAGE_UNAVAILABLE",
            "sensor journal unavailable",
        ),
    }
}

impl RedDBServer {
    pub(super) fn queue_sensor_batch(
        &self,
        batch: &SyncBatch,
        hops: u8,
        previous: &str,
        compact: bool,
    ) -> Option<HttpResponse> {
        let sensor = self.sensor.as_ref()?;
        if hops >= crate::edge_sync::EDGE_RELAY_MAX_HOPS {
            return Some(map_edge_coordinator_error(
                &EdgeCoordinatorError::RelayHopLimitExceeded {
                    hop_count: hops,
                    max_hops: crate::edge_sync::EDGE_RELAY_MAX_HOPS,
                },
            ));
        }
        let result = sensor.queue_relay(batch, hops, previous)?;
        Some(match result {
            Ok(Some(receipt)) if compact => compact_receipt(&receipt),
            Ok(Some(receipt)) => match receipt.to_json_value() {
                Ok(value) => serde_json_response(200, ::serde_json::json!({"receipt":value})),
                Err(err) => map_edge_wire_error(&err),
            },
            Ok(None) => serde_json_response(
                202,
                ::serde_json::json!({
                    "status":"queued", "authorizes_eviction":false
                }),
            ),
            Err(err) => {
                tracing::warn!(error=%err, "relay queue refused batch");
                json_error_code(
                    503,
                    "SENSOR_RELAY_UNAVAILABLE",
                    "relay could not queue batch",
                )
            }
        })
    }

    pub(super) fn reject_sensor_relay(
        &self,
        origin: &StreamIdentity,
        req: &RouteRequest<'_>,
    ) -> Option<HttpResponse> {
        let sensor = self.sensor.as_ref()?;
        if !sensor.relay_enabled() {
            return Some(json_error_code(
                503,
                "SENSOR_RELAY_DISABLED",
                "sensor relay disabled",
            ));
        }
        if !sensor.accepts_relay(origin) || origin.tenant != self.stream_tenant_for(req.headers) {
            return Some(json_error_code(
                403,
                "SENSOR_RELAY_SCOPE",
                "relay requires another device in the same tenant",
            ));
        }
        if !req.query.get("receipt").is_some_and(|v| v == "required") {
            return Some(json_error_code(
                400,
                "SENSOR_RECEIPT_REQUIRED",
                "sensor forwarding requires receipt=required",
            ));
        }
        None
    }

    pub(super) fn sensor_view(
        &self,
        stream: &StreamIdentity,
        page: Option<(u64, usize)>,
    ) -> HttpResponse {
        let Some(sensor) = &self.sensor else {
            return peer_relay_no_custody_response();
        };
        if sensor.stream() != stream {
            return wrong_stream();
        }
        let identity = match stream.to_json_value() {
            Ok(value) => value,
            Err(err) => return map_edge_wire_error(&err),
        };
        if let Some((after, limit)) = page {
            let rows = match sensor.pending(after, limit) {
                Ok(rows) => rows,
                Err(err) => return journal_error(err),
            };
            let samples = rows
                .into_iter()
                .map(|row| {
                    SampleRecord::new(row.sequence, row.event_time_ns, row.payload)?.to_json_value()
                })
                .collect::<Result<Vec<_>, _>>();
            return match samples {
                Ok(samples) => serde_json_response(
                    200,
                    ::serde_json::json!({
                        "stream": identity, "pending_only": true, "samples": samples
                    }),
                ),
                Err(err) => map_edge_wire_error(&err),
            };
        }
        match sensor.status() {
            Ok((stats, progress)) => {
                let mut status = ::serde_json::json!({
                    "role": "sensor", "relay": sensor.relay_enabled(), "stream": identity,
                    "pending": stats.unacked_sample_count, "confirmed_seq": stats.durable_receipt_seq,
                    "next_seq": stats.next_seq, "used_segment_bytes": stats.used_segment_bytes,
                    "usable_budget_bytes": stats.usable_budget_bytes, "sync": progress,
                    "authorizes_eviction": false
                });
                if let Some(pending) = sensor.relay_pending() {
                    status["relay_pending"] = pending.into();
                }
                serde_json_response(200, status)
            }
            Err(err) => journal_error(err),
        }
    }

    pub(crate) fn handle_sensor_append(&self, req: &RouteRequest<'_>) -> HttpResponse {
        let Some(sensor) = &self.sensor else {
            return self.handle_edge_reject_cloud_mutation();
        };
        let (device, name) = match extract_edge_path_ids(req) {
            Ok(ids) => ids,
            Err(err) => return err,
        };
        let generation = match parse_u64_query_param(req.query, "generation", DEFAULT_GENERATION) {
            Ok(value) => value,
            Err(err) => return err,
        };
        let stream = sensor.stream();
        if stream.device != device
            || stream.stream != name
            || stream.generation != generation
            || stream.tenant != self.stream_tenant_for(req.headers)
        {
            return wrong_stream();
        }
        if self
            .runtime
            .write_gate()
            .check(crate::runtime::write_gate::WriteKind::Dml)
            .is_err()
        {
            return json_error_code(503, "SENSOR_WRITE_UNAVAILABLE", "sensor writes are paused");
        }
        if req.body.len() > 2048 {
            return json_error(413, "sample body exceeds 2048 bytes");
        }
        let parsed = match parse_serde_json_body(req.body) {
            Ok(value) => value,
            Err(err) => return err,
        };
        let (Some(time), Some(payload), Some(2)) = (
            parsed.get("event_time_ns").and_then(SerdeValue::as_i64),
            parsed.get("payload").and_then(SerdeValue::as_str),
            parsed.as_object().map(|o| o.len()),
        ) else {
            return json_error(400, "expected event_time_ns and base64 payload");
        };
        if payload.len() > MAX_BATCH_BYTES.div_ceil(3) * 4 {
            return json_error(413, "maximum payload is 1024 bytes");
        }
        let Some(bytes) = Base64::Standard.decode(payload) else {
            return json_error(400, "invalid base64 payload");
        };
        match sensor.append(time, &bytes) {
            Ok(sequence) => serde_json_response(
                202,
                ::serde_json::json!({
                    "sequence": sequence, "authorizes_eviction": false
                }),
            ),
            Err(err) => journal_error(err),
        }
    }
}
