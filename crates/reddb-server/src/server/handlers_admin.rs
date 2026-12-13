//! Lifecycle / admin HTTP endpoints (PLAN.md Phase 1).
//!
//! Universal contract surface consumed by orchestrators (K8s preStop,
//! Fly autostop, ECS drain, systemd, custom).
//!
//! - `POST /admin/shutdown` — flush + checkpoint + optional backup,
//!   200 only when safe to die. Idempotent.
//! - `POST /admin/drain` — stop accepting new writes, in-flight finish,
//!   200 once drain complete. Soft pre-shutdown step.
//! - `GET  /health/live` — process responsive (always cheap).
//! - `GET  /health/ready` — accepts queries (WAL replay + restore done).
//! - `GET  /health/startup` — same logic as ready, K8s-style longer
//!   timeout window.

use super::*;
use crate::runtime::lifecycle::Phase;
use std::path::{Path, PathBuf};

/// Path to the persistent runtime-toggle file kept beside the
/// `.rdb` data file. Operators can prep a fresh deploy by writing
/// `{"read_only": true}` before first boot to come up locked.
pub(crate) fn runtime_state_path(data_path: &Path) -> PathBuf {
    let parent = data_path.parent().unwrap_or_else(|| Path::new("."));
    parent.join(".runtime-state.json")
}

/// Atomically persist the read_only toggle. Writes to a sibling
/// `.tmp` file then renames to defeat torn writes — same pattern
/// the snapshot publish path uses.
pub(crate) fn persist_runtime_readonly(state_path: &Path, enabled: bool) -> std::io::Result<()> {
    use std::io::Write;
    let body = crate::serde_json::to_string_pretty(&crate::json!({ "read_only": enabled }))
        .map_err(|err| std::io::Error::other(err.to_string()))?;
    if let Some(parent) = state_path.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent)?;
        }
    }
    let tmp = state_path.with_extension("json.tmp");
    {
        let mut f = std::fs::File::create(&tmp)?;
        f.write_all(body.as_bytes())?;
        f.sync_all()?;
    }
    std::fs::rename(&tmp, state_path)?;
    Ok(())
}

/// Read a previously-persisted read_only toggle. Returns `None`
/// when the file doesn't exist or doesn't parse — boot continues
/// from the env-var / RedDBOptions value in that case.
pub fn load_runtime_readonly(data_path: &Path) -> Option<bool> {
    let state_path = runtime_state_path(data_path);
    let bytes = std::fs::read(&state_path).ok()?;
    let parsed: crate::json::Value = crate::json::from_slice(&bytes).ok()?;
    parsed.get("read_only").and_then(|v| v.as_bool())
}

/// Sanitize replica IDs for use as Prometheus label values.
/// Replaces double quotes, backslashes, and newlines so the resulting
/// metric line stays parseable. Operators picking aggressive replica
/// IDs is rare but malicious input must not break /metrics.
pub(crate) fn sanitize_label(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for ch in value.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            _ => out.push(ch),
        }
    }
    out
}

/// Standard base64 decode (RFC 4648 §4, alphabet `A-Za-z0-9+/`).
/// Returns `Err` on any invalid character; padding `=` is optional.
fn b64_decode(input: &str) -> Result<Vec<u8>, String> {
    let input = input.trim_end_matches('=');
    let mut buf = Vec::with_capacity(input.len() * 3 / 4 + 1);
    let lookup = |c: u8| -> Result<u32, String> {
        match c {
            b'A'..=b'Z' => Ok((c - b'A') as u32),
            b'a'..=b'z' => Ok((c - b'a' + 26) as u32),
            b'0'..=b'9' => Ok((c - b'0' + 52) as u32),
            b'+' => Ok(62),
            b'/' => Ok(63),
            other => Err(format!("invalid base64 character: {}", other as char)),
        }
    };
    let bytes: Vec<u8> = input.bytes().collect();
    for chunk in bytes.chunks(4) {
        let v: Vec<u32> = chunk.iter().map(|&b| lookup(b)).collect::<Result<_, _>>()?;
        match v.len() {
            4 => {
                let n = (v[0] << 18) | (v[1] << 12) | (v[2] << 6) | v[3];
                buf.extend_from_slice(&[(n >> 16) as u8, (n >> 8) as u8, n as u8]);
            }
            3 => {
                let n = (v[0] << 18) | (v[1] << 12) | (v[2] << 6);
                buf.extend_from_slice(&[(n >> 16) as u8, (n >> 8) as u8]);
            }
            2 => {
                let n = (v[0] << 18) | (v[1] << 12);
                buf.push((n >> 16) as u8);
            }
            _ => {}
        }
    }
    Ok(buf)
}

/// Reject CR, LF, and NUL bytes in caller-controlled strings that flow into
/// audit logs and response envelopes (ADR 0010).
fn reject_smuggling_bytes(field: &str, value: &str) -> Option<HttpResponse> {
    for (idx, byte) in value.as_bytes().iter().enumerate() {
        match *byte {
            b'\0' => {
                return Some(json_error(
                    400,
                    format!("field `{field}` contains forbidden NUL byte at index {idx}"),
                ));
            }
            b'\r' | b'\n' => {
                return Some(json_error(
                    400,
                    format!("field `{field}` contains forbidden CR/LF byte at index {idx}"),
                ));
            }
            _ => {}
        }
    }
    None
}

fn require_nonempty_str(parsed: &JsonValue, field: &str) -> Result<String, HttpResponse> {
    match parsed.get(field).and_then(|v| v.as_str()) {
        Some(s) if !s.is_empty() => Ok(s.to_string()),
        Some(_) => Err(json_error(
            400,
            format!("field `{field}` must not be empty"),
        )),
        None => Err(json_error(
            400,
            format!("field `{field}` is required and must be a string"),
        )),
    }
}

impl RedDBServer {
    fn admin_audit(&self, action: &str, outcome: &str, details: JsonValue) {
        self.runtime
            .audit_log()
            .record(action, "operator", "instance", outcome, details);
    }

    fn audit_and_ok_details(&self, action: &str, details: JsonValue) -> HttpResponse {
        self.admin_audit(action, "ok", details.clone());
        let JsonValue::Object(mut obj) = details else {
            unreachable!()
        };
        obj.insert("ok".to_string(), JsonValue::Bool(true));
        json_response(200, JsonValue::Object(obj))
    }

    /// `POST /admin/shutdown` — graceful shutdown coordinator.
    /// Returns 200 with the shutdown report when complete; 200 with
    /// the cached report when already shut down (idempotent); 500
    /// on flush failure (process should still exit afterwards).
    ///
    /// The HTTP layer does not own process exit — that's the
    /// signal-handler / `run_server` driver. This handler reports
    /// state; orchestrators that posted SIGTERM separately will see
    /// the process die when their grace window elapses.
    pub(crate) fn handle_admin_shutdown(&self) -> HttpResponse {
        let backup_on_shutdown = std::env::var("RED_BACKUP_ON_SHUTDOWN")
            .ok()
            .map(|v| matches!(v.to_ascii_lowercase().as_str(), "1" | "true" | "yes" | "on"))
            .unwrap_or(true);

        match self.runtime.graceful_shutdown(backup_on_shutdown) {
            Ok(report) => {
                // PLAN.md Phase 6.5 — audit operator-triggered
                // shutdown. Recorded as "ok" + duration so the log
                // shipper can graph shutdown latency over time.
                self.admin_audit(
                    "admin/shutdown",
                    "ok",
                    crate::json!({
                        "backup_uploaded": report.backup_uploaded,
                        "duration_ms": report.duration_ms as f64,
                    }),
                );
                json_response(
                    200,
                    crate::json!({
                        "ok": true,
                        "phase": self.runtime.lifecycle().phase().as_str(),
                        "flushed_wal": report.flushed_wal,
                        "final_checkpoint": report.final_checkpoint,
                        "backup_uploaded": report.backup_uploaded,
                        "duration_ms": report.duration_ms as f64,
                    }),
                )
            }
            Err(err) => json_error(500, err.to_string()),
        }
    }

    /// `POST /admin/restore` — operator-triggered restore from the
    /// configured remote backend (PLAN.md Phase 3.2). Refuses unless
    /// the runtime is read_only / replica so live writes can't race
    /// the swap. Body fields are optional:
    /// `{"to_lsn": u64, "to_timestamp_ms": u64, "snapshot_id": str}`.
    /// Empty body restores to latest.
    pub(crate) fn handle_admin_restore(&self, body: Vec<u8>) -> HttpResponse {
        if !self.runtime.write_gate().is_read_only() {
            return json_error(
                409,
                "POST /admin/restore requires the runtime to be read_only or replica-role; \
                 toggle via RED_READONLY=true or POST /admin/readonly first",
            );
        }
        let db = self.runtime.db();
        let Some(backend) = db.options().remote_backend.clone() else {
            return json_error(412, "no remote backend configured (RED_BACKEND=none)");
        };
        let Some(local_path) = db.path().map(|p| p.to_path_buf()) else {
            return json_error(412, "in-memory runtime cannot be restored from remote");
        };
        let snapshot_prefix = db.options().default_snapshot_prefix();
        let wal_prefix = db.options().default_wal_archive_prefix();
        let target_time_ms = if body.is_empty() {
            0u64
        } else {
            match crate::serde_json::from_slice::<crate::serde_json::Value>(&body) {
                Ok(v) => v
                    .get("to_timestamp_ms")
                    .and_then(|n| n.as_u64())
                    .or_else(|| {
                        v.get("to_timestamp")
                            .and_then(|n| n.as_u64())
                            .map(|s| s.saturating_mul(1000))
                    })
                    .unwrap_or(0),
                Err(err) => return json_error(400, format!("invalid JSON body: {err}")),
            }
        };
        let recovery =
            crate::storage::wal::PointInTimeRecovery::new(backend, snapshot_prefix, wal_prefix);
        match recovery.restore_to(target_time_ms, &local_path) {
            Ok(report) => self.audit_and_ok_details(
                "admin/restore",
                crate::json!({
                    "snapshot_used": report.snapshot_used as f64,
                    "wal_segments_replayed": report.wal_segments_replayed as f64,
                    "records_applied": report.records_applied as f64,
                    "recovered_to_lsn": report.recovered_to_lsn as f64,
                    "recovered_to_time": report.recovered_to_time as f64,
                }),
            ),
            Err(err) => {
                let err_outcome = format!("err: {err}");
                self.admin_audit("admin/restore", &err_outcome, JsonValue::Null);
                json_error(500, err.to_string())
            }
        }
    }

    /// `POST /admin/backup` — operator-triggered backup, alias of
    /// `/backup/trigger` placed under the universal `/admin/*`
    /// namespace per PLAN.md Phase 3.3.
    pub(crate) fn handle_admin_backup(
        &self,
        _query: &std::collections::BTreeMap<String, String>,
    ) -> HttpResponse {
        match self.runtime.trigger_backup() {
            Ok(result) => self.audit_and_ok_details(
                "admin/backup",
                crate::json!({
                    "snapshot_id": result.snapshot_id as f64,
                    "uploaded": result.uploaded,
                    "duration_ms": result.duration_ms as f64,
                }),
            ),
            Err(err) => {
                let err_outcome = format!("err: {err}");
                self.admin_audit("admin/backup", &err_outcome, JsonValue::Null);
                json_error(500, err.to_string())
            }
        }
    }

    /// `POST /admin/blob_cache/sweep` — bounded sweep of expired L1
    /// entries on the runtime result Blob Cache (issue #148 follow-up,
    /// closing the deferred half wired by sweeper.rs flag #4).
    ///
    /// Body (JSON, all fields optional):
    /// `{ "limit_entries": 1000, "limit_millis": 100 }`.
    pub(crate) fn handle_admin_blob_cache_sweep(&self, body: Vec<u8>) -> HttpResponse {
        use crate::storage::cache::sweeper::{BlobCacheSweeper, SweepLimit};

        let (limit_entries, limit_millis) = if body.is_empty() {
            (None, None)
        } else {
            match crate::serde_json::from_slice::<crate::serde_json::Value>(&body) {
                Ok(v) => (
                    v.get("limit_entries")
                        .and_then(|n| n.as_u64())
                        .map(|n| usize::try_from(n).unwrap_or(usize::MAX)),
                    v.get("limit_millis")
                        .and_then(|n| n.as_u64())
                        .map(|n| u32::try_from(n).unwrap_or(u32::MAX)),
                ),
                Err(err) => return json_error(400, format!("invalid JSON body: {err}")),
            }
        };

        let limit = match (limit_entries, limit_millis) {
            (None, None) => SweepLimit::Either {
                entries: usize::MAX,
                millis: u32::MAX,
            },
            (Some(e), None) => SweepLimit::Entries(e),
            (None, Some(m)) => SweepLimit::Millis(m),
            (Some(e), Some(m)) => SweepLimit::Either {
                entries: e,
                millis: m,
            },
        };

        let report = BlobCacheSweeper::sweep_expired(self.runtime.result_blob_cache(), limit);
        self.admin_audit(
            "admin/blob_cache/sweep",
            "ok",
            crate::json!({
                "entries_evicted": report.entries_evicted as f64,
                "bytes_reclaimed": report.bytes_reclaimed as f64,
                "elapsed_ms": report.elapsed_ms as f64,
            }),
        );
        json_response(
            200,
            crate::json!({
                "ok": true,
                "entries_scanned": report.entries_scanned as f64,
                "entries_evicted": report.entries_evicted as f64,
                "bytes_reclaimed": report.bytes_reclaimed as f64,
                "elapsed_ms": report.elapsed_ms as f64,
                "truncated_due_to_limit": report.truncated_due_to_limit,
            }),
        )
    }

    /// `POST /admin/blob_cache/flush_namespace` — foreground-fast
    /// namespace flush on the runtime result Blob Cache (issue #148
    /// follow-up, closing sweeper.rs flag #4).
    pub(crate) fn handle_admin_blob_cache_flush_namespace(&self, body: Vec<u8>) -> HttpResponse {
        use crate::storage::cache::sweeper::BlobCacheSweeper;

        if body.is_empty() {
            return json_error(400, "missing JSON body with required `namespace` field");
        }
        let parsed: crate::serde_json::Value = match crate::serde_json::from_slice(&body) {
            Ok(v) => v,
            Err(err) => return json_error(400, format!("invalid JSON body: {err}")),
        };
        let namespace = try_response!(require_nonempty_str(&parsed, "namespace"));
        if let Some(err) = reject_smuggling_bytes("namespace", &namespace) {
            return err;
        }

        let report =
            BlobCacheSweeper::flush_namespace(self.runtime.result_blob_cache(), &namespace);
        let tainted_ns = crate::json_field::SerializedJsonField::tainted(&report.namespace);
        self.admin_audit(
            "admin/blob_cache/flush_namespace",
            "ok",
            crate::json!({
                "namespace": tainted_ns,
                "elapsed_micros": report.elapsed_micros as f64,
            }),
        );
        json_response(
            200,
            crate::json!({
                "ok": true,
                "namespace": tainted_ns,
                "generation_before": report.generation_before as f64,
                "generation_after": report.generation_after as f64,
                "elapsed_micros": report.elapsed_micros as f64,
            }),
        )
    }

    /// `POST /admin/cache/compare-and-set` — optimistic-lock put on the
    /// runtime result Blob Cache (issue #195).
    ///
    /// Returns:
    /// - 200 `{ committed: true, current_version }`
    /// - 409 `{ committed: false, current_version, reason: "VersionMismatch" }`
    /// - 400 malformed body / CRLF/NUL injection / bad base64
    /// - 401 missing or wrong admin bearer token
    pub(crate) fn handle_admin_blob_cache_compare_and_set(&self, body: Vec<u8>) -> HttpResponse {
        use crate::storage::cache::blob::{BlobCachePolicy, BlobCachePut, CacheError};

        if body.is_empty() {
            return json_error(400, "missing JSON body");
        }
        let parsed: crate::serde_json::Value = match crate::serde_json::from_slice(&body) {
            Ok(v) => v,
            Err(err) => return json_error(400, format!("invalid JSON body: {err}")),
        };
        let namespace = try_response!(require_nonempty_str(&parsed, "namespace"));
        let key = try_response!(require_nonempty_str(&parsed, "key"));
        let Some(new_value_b64) = parsed.get("new_value_b64").and_then(|v| v.as_str()) else {
            return json_error(
                400,
                "field `new_value_b64` is required and must be a string",
            );
        };
        let Some(new_version) = parsed.get("new_version").and_then(|v| v.as_u64()) else {
            return json_error(
                400,
                "field `new_version` is required and must be a non-negative integer",
            );
        };
        // expected_version is optional and informational; validate type if present.
        if parsed
            .get("expected_version")
            .is_some_and(|ev| ev.as_u64().is_none())
        {
            return json_error(
                400,
                "field `expected_version` must be a non-negative integer",
            );
        }
        let ttl_ms = parsed.get("ttl_ms").and_then(|v| v.as_u64());

        if let Some(err) = reject_smuggling_bytes("namespace", &namespace) {
            return err;
        }
        if let Some(err) = reject_smuggling_bytes("key", &key) {
            return err;
        }
        let bytes = match b64_decode(new_value_b64) {
            Ok(b) => b,
            Err(e) => return json_error(400, format!("invalid base64 in `new_value_b64`: {e}")),
        };

        let mut policy = BlobCachePolicy::default().version(new_version);
        if let Some(ttl) = ttl_ms {
            policy = policy.ttl_ms(ttl);
        }
        let put = BlobCachePut::new(bytes).with_policy(policy);

        match self.runtime.result_blob_cache().put(&namespace, &key, put) {
            Ok(()) => {
                self.admin_audit(
                    "admin/cache/compare_and_set",
                    "ok",
                    crate::json!({
                        "namespace": crate::json_field::SerializedJsonField::tainted(&namespace),
                        "key": crate::json_field::SerializedJsonField::tainted(&key),
                        "new_version": new_version as f64,
                    }),
                );
                json_response(
                    200,
                    crate::json!({
                        "committed": true,
                        "current_version": new_version as f64,
                    }),
                )
            }
            Err(CacheError::VersionMismatch { existing, .. }) => json_response(
                409,
                crate::json!({
                    "committed": false,
                    "current_version": existing as f64,
                    "reason": "VersionMismatch",
                }),
            ),
            Err(err) => json_error(500, format!("cache put failed: {err:?}")),
        }
    }

    /// `GET /admin/blob_cache/stats` — blob cache telemetry snapshot.
    ///
    /// Returns a JSON object with the global [`BlobCacheStats`] counters.
    /// Optional query parameter `namespace` is reserved for future
    /// per-namespace filtering; the current implementation ignores it
    /// and always returns instance-global counters.
    pub(crate) fn handle_admin_blob_cache_stats(
        &self,
        _query: &std::collections::BTreeMap<String, String>,
    ) -> HttpResponse {
        let s = self.runtime.result_blob_cache().stats();
        json_response(
            200,
            crate::json!({
                "ok": true,
                "hits": s.hits() as f64,
                "misses": s.misses() as f64,
                "insertions": s.insertions() as f64,
                "evictions": s.evictions() as f64,
                "expirations": s.expirations() as f64,
                "invalidations": s.invalidations() as f64,
                "namespace_flushes": s.namespace_flushes() as f64,
                "version_mismatches": s.version_mismatches() as f64,
                "entries": s.entries() as f64,
                "bytes_in_use": s.bytes_in_use() as f64,
                "l1_bytes_max": s.l1_bytes_max() as f64,
                "namespace_bytes_max": s.namespace_bytes_max() as f64,
                "l2_bytes_in_use": s.l2_bytes_in_use() as f64,
                "l2_bytes_max": s.l2_bytes_max() as f64,
                "l2_full_rejections": s.l2_full_rejections() as f64,
                "l2_metadata_reads": s.l2_metadata_reads() as f64,
                "l2_negative_skips": s.l2_negative_skips() as f64,
                "synopsis_metadata_reads": s.synopsis_metadata_reads() as f64,
                "synopsis_bytes": s.synopsis_bytes() as f64,
                "namespaces": s.namespaces() as f64,
                "max_namespaces": s.max_namespaces() as f64,
                "promotion_queued": s.promotion_queued() as f64,
                "promotion_dropped": s.promotion_dropped() as f64,
                "promotion_completed": s.promotion_completed() as f64,
                "promotion_queue_depth": s.promotion_queue_depth() as f64,
                "l2_compression_ratio_observed": s.l2_compression_ratio_observed(),
                "l2_compression_skipped_total": s.l2_compression_skipped_total() as f64,
                "l2_bytes_saved_total": s.l2_bytes_saved_total() as f64,
            }),
        )
    }

    /// `POST /admin/readonly` — flip the public-mutation gate
    /// (PLAN.md Phase 4.3).
    ///
    /// Body: `{"enabled": true|false}`. Returns the new state. Useful
    /// for orchestrators that need to suspend writes (maintenance,
    /// billing suspension, hot key rotation) without killing the
    /// process or detaching the volume. Replicas reject writes
    /// regardless of this flag — the replication-role gate fires
    /// first.
    ///
    /// Persistence: the new state is written to
    /// `<data_dir>/.runtime-state.json` so a subsequent restart
    /// re-applies it. Failure to persist returns 500 — the in-memory
    /// flag is reverted so caller and disk stay consistent.
    pub(crate) fn handle_admin_readonly(&self, body: Vec<u8>) -> HttpResponse {
        let enabled = if body.is_empty() {
            true
        } else {
            match crate::serde_json::from_slice::<crate::serde_json::Value>(&body) {
                Ok(v) => v.get("enabled").and_then(|n| n.as_bool()).unwrap_or(true),
                Err(err) => return json_error(400, format!("invalid JSON body: {err}")),
            }
        };

        let previous = self.runtime.write_gate().set_read_only(enabled);

        if let Some(data_path) = self.runtime.db().path() {
            let state_path = runtime_state_path(data_path);
            if let Err(err) = persist_runtime_readonly(&state_path, enabled) {
                self.runtime.write_gate().set_read_only(previous);
                return json_error(
                    500,
                    format!("read_only persisted to {state_path:?} failed: {err}"),
                );
            }
        }

        self.admin_audit(
            "admin/readonly",
            "ok",
            crate::json!({ "enabled": enabled, "previous": previous }),
        );
        json_response(
            200,
            crate::json!({
                "ok": true,
                "read_only": enabled,
                "previous": previous,
            }),
        )
    }

    /// `GET /admin/audit` — structured audit log query for compliance
    /// (SOC 2 / HIPAA / ISO 27001). Reads the active `.audit.log`
    /// plus rotated `.audit.log.<ms>.zst` archives, applies the
    /// query filters, and returns the matching events as a JSON
    /// object: `{"count": n, "events": [...]}`.
    pub(crate) fn handle_admin_audit_query(
        &self,
        query: &std::collections::BTreeMap<String, String>,
    ) -> HttpResponse {
        use crate::runtime::audit_log::Outcome;
        use crate::runtime::audit_query::{
            events_to_json_array, parse_time_arg, run_query, AuditQuery,
        };

        let mut q = AuditQuery::new();
        if let Some(s) = query.get("since") {
            q.since_ms = parse_time_arg(s);
            if q.since_ms.is_none() {
                return json_error(400, format!("invalid 'since' value: {s}"));
            }
        }
        if let Some(u) = query.get("until") {
            q.until_ms = parse_time_arg(u);
            if q.until_ms.is_none() {
                return json_error(400, format!("invalid 'until' value: {u}"));
            }
        }
        if let Some(p) = query.get("principal").filter(|s| !s.is_empty()) {
            q.principal = Some(p.clone());
        }
        if let Some(t) = query.get("tenant").filter(|s| !s.is_empty()) {
            q.tenant = Some(t.clone());
        }
        if let Some(a) = query.get("action").filter(|s| !s.is_empty()) {
            q.action_prefix = Some(a.clone());
        }
        if let Some(o) = query.get("outcome") {
            if let Some(parsed) = Outcome::parse(o) {
                q.outcome = Some(parsed);
            } else {
                return json_error(
                    400,
                    format!("invalid 'outcome' value: {o} (expected success|denied|error)"),
                );
            }
        }
        if let Some(l) = query.get("limit") {
            match l.parse::<usize>() {
                Ok(n) if n > 0 => q.limit = n.min(1000),
                _ => return json_error(400, format!("invalid 'limit' value: {l}")),
            }
        } else {
            q.limit = 100;
        }

        let format = query
            .get("format")
            .map(|s| s.to_ascii_lowercase())
            .unwrap_or_default();

        let path = self.runtime.audit_log().path().to_path_buf();
        let events = run_query(&path, &q);

        if format == "jsonl" || format == "ndjson" {
            let mut body = String::new();
            for ev in &events {
                body.push_str(&ev.to_json_line(None));
                body.push('\n');
            }
            return HttpResponse {
                status: 200,
                content_type: "application/x-ndjson",
                body: body.into_bytes().into(),
                extra_headers: Vec::new(),
            };
        }

        json_response(200, events_to_json_array(&events))
    }

    /// `POST /admin/drain` — flip to Draining phase. Subsequent
    /// `WriteGate`-checked writes will be rejected until shutdown
    /// completes or another phase override re-enables Ready.
    /// Idempotent.
    pub(crate) fn handle_admin_drain(&self) -> HttpResponse {
        self.runtime.lifecycle().mark_draining();
        self.admin_audit("admin/drain", "ok", JsonValue::Null);
        json_response(
            200,
            crate::json!({
                "ok": true,
                "phase": self.runtime.lifecycle().phase().as_str(),
            }),
        )
    }

    /// `GET /health/live` — process is alive and responsive. Always
    /// 200 once the runtime is constructed; 503 only after Stopped.
    /// Never touches I/O.
    pub(crate) fn handle_health_live(&self) -> HttpResponse {
        let phase = self.runtime.lifecycle().phase();
        let alive = !matches!(phase, Phase::Stopped);
        json_response(
            if alive { 200 } else { 503 },
            crate::json!({
                "status": if alive { "alive" } else { "stopped" },
                "phase": phase.as_str(),
            }),
        )
    }

    /// `GET /health/ready` — runtime is fully past WAL replay /
    /// restore-from-remote and accepts queries.
    pub(crate) fn handle_health_ready(&self) -> HttpResponse {
        self.health_ready_response("ready")
    }

    /// `GET /health/startup` — Kubernetes startup probe variant.
    /// Same readiness logic as `/health/ready`; orchestrator gives
    /// it a longer grace window before failing the pod.
    pub(crate) fn handle_health_startup(&self) -> HttpResponse {
        self.health_ready_response("startup")
    }

    fn health_ready_response(&self, probe: &str) -> HttpResponse {
        let lifecycle = self.runtime.lifecycle();
        let phase = lifecycle.phase();
        let since_secs = ((crate::auth::now_ms() as u64).saturating_sub(lifecycle.started_at_ms())
            as f64)
            / 1000.0;
        let JsonValue::Object(mut object) = crate::json!({
            "probe": probe,
            "transport_listeners": self.transport_readiness_json(),
            "phase": phase.as_str(),
            "since_secs": (since_secs * 1000.0).round() / 1000.0,
        }) else {
            unreachable!()
        };
        if let Some(ready_at) = lifecycle.ready_at_ms() {
            object.insert(
                "ready_at_unix_ms".to_string(),
                JsonValue::Number(ready_at as f64),
            );
        }

        let execution_ready = self.runtime.execution_watchdog().is_ready();
        if phase.accepts_queries() && execution_ready {
            object.insert("status".to_string(), JsonValue::String("ready".to_string()));
            return json_response(200, JsonValue::Object(object));
        }

        object.insert(
            "status".to_string(),
            JsonValue::String(
                if execution_ready {
                    phase.as_str()
                } else {
                    "unready"
                }
                .to_string(),
            ),
        );
        if !execution_ready {
            object.insert(
                "reason".to_string(),
                JsonValue::String("handler_deadline_exceeded".to_string()),
            );
            object.insert(
                "overdue_executions".to_string(),
                overdue_executions_json(self.runtime.execution_watchdog()),
            );
        } else {
            let reason = lifecycle.not_ready_reason().unwrap_or_else(|| {
                match phase {
                    Phase::Starting => "starting",
                    Phase::ShuttingDown => "shutting_down",
                    Phase::Stopped => "stopped",
                    Phase::Draining => "draining",
                    Phase::Ready => "ready",
                }
                .to_string()
            });
            object.insert("reason".to_string(), JsonValue::String(reason));
        }
        json_response(503, JsonValue::Object(object))
    }
}

/// What is holding readiness down: how many executions outlived their
/// deadline, and where the longest-running ones came from. Statement text
/// stays in the `reddb::watchdog` log; this probe is public.
fn overdue_executions_json(
    watchdog: &crate::runtime::execution_watchdog::ExecutionWatchdog,
) -> JsonValue {
    let (count, listed) = watchdog.overdue_executions();
    let longest_running: Vec<JsonValue> = listed
        .into_iter()
        .map(|execution| {
            crate::json!({
                "origin": execution.origin,
                "running_secs": execution.running_secs as f64,
            })
        })
        .collect();
    let JsonValue::Object(mut object) = crate::json!({ "count": count as f64 }) else {
        unreachable!()
    };
    object.insert(
        "longest_running".to_string(),
        JsonValue::Array(longest_running),
    );
    JsonValue::Object(object)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_server() -> RedDBServer {
        let runtime =
            crate::runtime::RedDBRuntime::with_options(crate::api::RedDBOptions::in_memory())
                .expect("runtime");
        RedDBServer::new(runtime)
    }

    fn auth_enabled_server() -> RedDBServer {
        let auth = std::sync::Arc::new(crate::auth::store::AuthStore::new(
            crate::auth::AuthConfig {
                enabled: true,
                ..Default::default()
            },
        ));
        test_server().with_auth(auth)
    }

    fn parse_body(resp: &HttpResponse) -> JsonValue {
        let s = std::str::from_utf8(&resp.body).expect("utf8 body");
        crate::serde_json::from_str::<JsonValue>(s).expect("JSON body")
    }

    fn cap_state<'a>(section: &'a JsonValue, key: &str) -> &'a str {
        section
            .get(key)
            .and_then(|c| c.get("state"))
            .and_then(JsonValue::as_str)
            .unwrap_or_else(|| panic!("missing capability state for `{key}`"))
    }

    fn post_route(
        server: &RedDBServer,
        path: &str,
        bearer: Option<&str>,
        body: Vec<u8>,
    ) -> HttpResponse {
        let mut headers = std::collections::BTreeMap::new();
        if let Some(tok) = bearer {
            headers.insert("authorization".to_string(), format!("Bearer {tok}"));
        }
        server.route(crate::server::transport::HttpRequest {
            method: "POST".to_string(),
            path: path.to_string(),
            query: std::collections::BTreeMap::new(),
            headers,
            body,
        })
    }

    fn with_admin_token(token: &str, f: impl FnOnce()) {
        struct Guard {
            prev: Option<String>,
            _lock: std::sync::MutexGuard<'static, ()>,
        }
        impl Drop for Guard {
            fn drop(&mut self) {
                unsafe {
                    match &self.prev {
                        Some(v) => std::env::set_var("RED_ADMIN_TOKEN", v),
                        None => std::env::remove_var("RED_ADMIN_TOKEN"),
                    }
                }
            }
        }
        let lock = crate::server::RED_ADMIN_TOKEN_ENV_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let prev = std::env::var("RED_ADMIN_TOKEN").ok();
        unsafe {
            std::env::set_var("RED_ADMIN_TOKEN", token);
        }
        let _guard = Guard { prev, _lock: lock };
        f();
    }

    fn cas_body(namespace: &str, key: &str, new_value: &[u8], new_version: u64) -> Vec<u8> {
        const CHARS: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
        let mut b64 = String::new();
        for chunk in new_value.chunks(3) {
            let n = ((chunk[0] as u32) << 16)
                | ((chunk.get(1).copied().unwrap_or(0) as u32) << 8)
                | (chunk.get(2).copied().unwrap_or(0) as u32);
            b64.push(CHARS[((n >> 18) & 63) as usize] as char);
            b64.push(CHARS[((n >> 12) & 63) as usize] as char);
            b64.push(if chunk.len() > 1 {
                CHARS[((n >> 6) & 63) as usize] as char
            } else {
                '='
            });
            b64.push(if chunk.len() > 2 {
                CHARS[(n & 63) as usize] as char
            } else {
                '='
            });
        }
        format!(
            r#"{{"namespace":"{namespace}","key":"{key}","expected_version":0,"new_value_b64":"{b64}","new_version":{new_version}}}"#
        )
        .into_bytes()
    }

    fn assert_cas_400(body: &[u8], needle: &str) {
        let resp = test_server().handle_admin_blob_cache_compare_and_set(body.to_vec());
        assert_eq!(resp.status, 400);
        let parsed = parse_body(&resp);
        let msg = parsed.get("error").and_then(|v| v.as_str()).unwrap_or("");
        assert!(msg.contains(needle), "expected {needle} error, got: {msg}");
    }

    #[test]
    fn metrics_expose_result_blob_cache_label_set() {
        let runtime =
            crate::runtime::RedDBRuntime::with_options(crate::api::RedDBOptions::in_memory())
                .expect("runtime");
        runtime
            .db()
            .store()
            .set_config_tree("runtime.result_cache.backend", &crate::json!("blob_cache"));

        runtime.execute_query("SELECT 1").expect("populate miss");
        runtime.execute_query("SELECT 1").expect("blob hit");
        runtime.invalidate_result_cache();

        let body =
            String::from_utf8(RedDBServer::new(runtime).handle_metrics().body.to_vec()).unwrap();
        for needle in [
            "reddb_cache_blob_get_total{namespace=\"__all__\",result=\"hit_l1\"}",
            "reddb_cache_blob_get_total{namespace=\"__all__\",result=\"hit_l2\"}",
            "reddb_cache_blob_get_total{namespace=\"__all__\",result=\"miss\"}",
            "reddb_cache_blob_put_total{namespace=\"__all__\",outcome=\"ok\"}",
            "reddb_cache_blob_put_total{namespace=\"__all__\",outcome=\"version_mismatch\"}",
            "reddb_cache_blob_put_total{namespace=\"__all__\",outcome=\"too_large\"}",
            "reddb_cache_blob_put_total{namespace=\"__all__\",outcome=\"metadata_too_large\"}",
            "reddb_cache_blob_invalidate_total{namespace=\"__all__\",kind=\"all\"}",
            "reddb_cache_blob_invalidate_total{namespace=\"__all__\",kind=\"namespace\"}",
            "reddb_cache_blob_evict_total{namespace=\"__all__\",reason=\"capacity\"}",
            "reddb_cache_blob_evict_total{namespace=\"__all__\",reason=\"expiry\"}",
            "reddb_cache_blob_evict_total{namespace=\"__all__\",reason=\"policy\"}",
            "reddb_cache_blob_l1_bytes_in_use{namespace=\"__all__\"}",
            "reddb_cache_blob_namespace_bytes_max",
            "reddb_cache_blob_l1_entries{namespace=\"__all__\"}",
            "reddb_cache_blob_l2_bytes_in_use{namespace=\"__all__\"}",
            "reddb_cache_blob_l2_full_rejections_total{namespace=\"__all__\"}",
            "reddb_cache_blob_version_mismatch_total{namespace=\"__all__\"}",
        ] {
            assert!(
                body.contains(needle),
                "missing metric line for {needle}\n{body}"
            );
        }
    }

    #[test]
    fn metrics_expose_replication_resync_alert_counters() {
        let runtime = crate::runtime::RedDBRuntime::with_options(
            crate::api::RedDBOptions::in_memory()
                .with_replication(crate::replication::ReplicationConfig::primary()),
        )
        .expect("runtime");
        let body =
            String::from_utf8(RedDBServer::new(runtime).handle_metrics().body.to_vec()).unwrap();
        for needle in [
            "# TYPE reddb_replication_full_resync_total counter",
            "reddb_replication_full_resync_total 0",
            "# TYPE reddb_replication_partial_resync_total counter",
            "reddb_replication_partial_resync_total 0",
        ] {
            assert!(
                body.contains(needle),
                "missing metric line for {needle}\n{body}"
            );
        }
    }

    #[test]
    fn capabilities_baseline_standalone_reports_supported_contract() {
        let resp = test_server().handle_capabilities();
        assert_eq!(resp.status, 200);
        let body = parse_body(&resp);
        assert!(body
            .get("discovery_version")
            .and_then(JsonValue::as_u64)
            .is_some());
        assert!(body.get("version").and_then(JsonValue::as_str).is_some());

        let repl = body.get("replication").expect("replication");
        assert_eq!(
            repl.get("role").and_then(JsonValue::as_str),
            Some("standalone")
        );
        assert!(repl
            .get("commit_policy")
            .and_then(JsonValue::as_str)
            .is_some());

        let simd = body
            .get("vector")
            .and_then(|v| v.get("simd"))
            .expect("simd");
        assert_eq!(
            simd.get("state").and_then(JsonValue::as_str),
            Some("supported")
        );
        assert!(simd.get("level").and_then(JsonValue::as_str).is_some());

        let auth = body.get("auth").expect("auth");
        assert_eq!(
            auth.get("enabled").and_then(JsonValue::as_bool),
            Some(false)
        );
        assert_eq!(
            cap_state(auth.get("methods").expect("methods"), "bearer"),
            "disabled"
        );

        for section in [
            "build",
            "vector",
            "ai",
            "auth",
            "replication",
            "api_contracts",
            "preview_features",
        ] {
            assert!(body.get(section).is_some(), "missing section `{section}`");
        }
        let providers = body
            .get("ai")
            .and_then(|a| a.get("providers"))
            .expect("providers");
        assert_eq!(cap_state(providers, "anthropic"), "supported");
    }

    #[test]
    fn capabilities_auth_enabled_marks_password_and_bearer_supported() {
        let resp = auth_enabled_server().handle_capabilities();
        assert_eq!(resp.status, 200);
        let body = parse_body(&resp);
        let auth = body.get("auth").expect("auth");
        assert_eq!(auth.get("enabled").and_then(JsonValue::as_bool), Some(true));
        let methods = auth.get("methods").expect("methods");
        assert_eq!(cap_state(methods, "password"), "supported");
        assert_eq!(cap_state(methods, "bearer"), "supported");
        assert_eq!(cap_state(methods, "mtls"), "disabled");
    }

    #[test]
    fn capabilities_failed_transport_is_unavailable_with_reason() {
        let runtime =
            crate::runtime::RedDBRuntime::with_options(crate::api::RedDBOptions::in_memory())
                .expect("runtime");
        let mut options = crate::server::ServerOptions::default();
        options.transport_readiness = crate::service_cli::TransportReadiness {
            active: vec![crate::service_cli::TransportListenerState {
                transport: "http".to_string(),
                bind_addr: "127.0.0.1:5055".to_string(),
                explicit: false,
            }],
            failed: vec![crate::service_cli::TransportListenerFailure {
                transport: "grpc".to_string(),
                bind_addr: "127.0.0.1:50051".to_string(),
                explicit: true,
                reason: "address in use".to_string(),
            }],
        };
        let resp = RedDBServer::with_options(runtime, options).handle_capabilities();
        assert_eq!(resp.status, 200);
        let body = parse_body(&resp);
        let contracts = body.get("api_contracts").expect("api_contracts");
        assert_eq!(cap_state(contracts, "http"), "supported");
        let grpc = contracts.get("grpc").expect("grpc contract");
        assert_eq!(
            grpc.get("state").and_then(JsonValue::as_str),
            Some("unavailable")
        );
        assert_eq!(
            grpc.get("reason").and_then(JsonValue::as_str),
            Some("address in use")
        );
    }

    #[test]
    fn auth_capabilities_anonymous_no_auth_grants_open_access() {
        let resp = test_server().handle_auth_capabilities(&BTreeMap::new());
        assert_eq!(resp.status, 200);
        let body = parse_body(&resp);
        assert_eq!(
            body.get("auth_enabled").and_then(JsonValue::as_bool),
            Some(false)
        );
        assert_eq!(
            body.get("authenticated").and_then(JsonValue::as_bool),
            Some(false)
        );
        let eff = body.get("effective").expect("effective");
        assert_eq!(cap_state(eff, "read"), "supported");
        assert_eq!(cap_state(eff, "write"), "supported");
    }

    #[test]
    fn auth_capabilities_enabled_anonymous_is_unauthenticated() {
        let resp = auth_enabled_server().handle_auth_capabilities(&BTreeMap::new());
        assert_eq!(resp.status, 200);
        let body = parse_body(&resp);
        assert_eq!(
            body.get("auth_enabled").and_then(JsonValue::as_bool),
            Some(true)
        );
        assert_eq!(
            body.get("authenticated").and_then(JsonValue::as_bool),
            Some(false)
        );
        let eff = body.get("effective").expect("effective");
        assert_eq!(cap_state(eff, "read"), "supported");
        assert_eq!(cap_state(eff, "write"), "disabled");
        assert_eq!(cap_state(eff, "admin"), "disabled");
    }

    #[test]
    fn admin_blob_cache_sweep_happy_path_returns_well_formed_report() {
        let resp = test_server().handle_admin_blob_cache_sweep(
            br#"{"limit_entries": 100, "limit_millis": 50}"#.to_vec(),
        );
        assert_eq!(resp.status, 200);
        let parsed = parse_body(&resp);
        assert_eq!(parsed.get("ok").and_then(|v| v.as_bool()), Some(true));
        for field in [
            "entries_scanned",
            "entries_evicted",
            "bytes_reclaimed",
            "elapsed_ms",
            "truncated_due_to_limit",
        ] {
            assert!(
                parsed.get(field).is_some(),
                "missing field {field} in response: {parsed:?}"
            );
        }
    }

    #[test]
    fn admin_blob_cache_stats_exposes_global_and_namespace_memory_limits() {
        let resp = test_server().handle_admin_blob_cache_stats(&BTreeMap::new());
        assert_eq!(resp.status, 200);
        let parsed = parse_body(&resp);
        assert!(parsed.get("l1_bytes_max").is_some());
        assert!(parsed.get("namespace_bytes_max").is_some());
    }

    #[test]
    fn admin_blob_cache_sweep_empty_body_uses_unbounded_default() {
        let resp = test_server().handle_admin_blob_cache_sweep(Vec::new());
        assert_eq!(resp.status, 200);
        assert_eq!(
            parse_body(&resp).get("ok").and_then(|v| v.as_bool()),
            Some(true)
        );
    }

    #[test]
    fn admin_blob_cache_sweep_invalid_json_returns_400() {
        assert_eq!(
            test_server()
                .handle_admin_blob_cache_sweep(b"not json".to_vec())
                .status,
            400
        );
    }

    #[test]
    fn admin_blob_cache_flush_namespace_happy_path() {
        let resp = test_server().handle_admin_blob_cache_flush_namespace(
            br#"{"namespace": "tenant-42:results"}"#.to_vec(),
        );
        assert_eq!(resp.status, 200);
        let parsed = parse_body(&resp);
        assert_eq!(parsed.get("ok").and_then(|v| v.as_bool()), Some(true));
        assert_eq!(
            parsed.get("namespace").and_then(|v| v.as_str()),
            Some("tenant-42:results")
        );
        assert!(parsed.get("elapsed_micros").is_some());
        assert!(parsed.get("generation_before").is_some());
        assert!(parsed.get("generation_after").is_some());
    }

    #[test]
    fn admin_blob_cache_flush_namespace_missing_body_returns_400() {
        let resp = test_server().handle_admin_blob_cache_flush_namespace(Vec::new());
        assert_eq!(resp.status, 400);
        assert!(parse_body(&resp)
            .get("error")
            .and_then(|v| v.as_str())
            .is_some_and(|s| s.contains("namespace")));
    }

    #[test]
    fn admin_blob_cache_flush_namespace_missing_field_returns_400() {
        let resp =
            test_server().handle_admin_blob_cache_flush_namespace(br#"{"other": "x"}"#.to_vec());
        assert_eq!(resp.status, 400);
    }

    #[test]
    fn admin_blob_cache_flush_namespace_empty_string_returns_400() {
        let resp =
            test_server().handle_admin_blob_cache_flush_namespace(br#"{"namespace": ""}"#.to_vec());
        assert_eq!(resp.status, 400);
    }

    #[test]
    fn admin_blob_cache_flush_namespace_rejects_crlf_smuggling_attempt() {
        let resp = test_server().handle_admin_blob_cache_flush_namespace(
            br#"{"namespace": "real-ns\r\nfake-audit: spliced"}"#.to_vec(),
        );
        assert_eq!(resp.status, 400);
        let msg = parse_body(&resp)
            .get("error")
            .and_then(|v| v.as_str())
            .unwrap_or_default()
            .to_string();
        assert!(msg.contains("CR/LF"), "unexpected error: {msg}");
    }

    #[test]
    fn admin_blob_cache_flush_namespace_rejects_nul_byte() {
        // JSON `\u0000` decodes to a literal NUL byte after parse;
        // the guard must reject it (NUL truncates downstream sinks).
        let resp = test_server().handle_admin_blob_cache_flush_namespace(
            b"{\"namespace\": \"with-nul-\\u0000-here\"}".to_vec(),
        );
        assert_eq!(resp.status, 400);
        let msg = parse_body(&resp)
            .get("error")
            .and_then(|v| v.as_str())
            .unwrap_or_default()
            .to_string();
        assert!(msg.contains("NUL"), "unexpected error: {msg}");
    }

    #[test]
    fn admin_blob_cache_flush_namespace_response_round_trips_unicode() {
        let resp = test_server().handle_admin_blob_cache_flush_namespace(
            r#"{"namespace": "日本語-ns-🦀"}"#.as_bytes().to_vec(),
        );
        assert_eq!(resp.status, 200);
        assert_eq!(
            parse_body(&resp).get("namespace").and_then(|v| v.as_str()),
            Some("日本語-ns-🦀")
        );
    }

    #[test]
    fn cas_happy_first_write() {
        let resp = test_server()
            .handle_admin_blob_cache_compare_and_set(cas_body("ns1", "k1", b"hello", 1));
        assert_eq!(resp.status, 200);
        let parsed = parse_body(&resp);
        assert_eq!(
            parsed.get("committed").and_then(|v| v.as_bool()),
            Some(true)
        );
        assert_eq!(
            parsed.get("current_version").and_then(|v| v.as_u64()),
            Some(1)
        );
    }

    #[test]
    fn cas_happy_update_increments_version() {
        let server = test_server();
        server.handle_admin_blob_cache_compare_and_set(cas_body("ns2", "k2", b"v1", 1));
        let resp = server.handle_admin_blob_cache_compare_and_set(cas_body("ns2", "k2", b"v2", 2));
        assert_eq!(resp.status, 200);
        let parsed = parse_body(&resp);
        assert_eq!(
            parsed.get("committed").and_then(|v| v.as_bool()),
            Some(true)
        );
        assert_eq!(
            parsed.get("current_version").and_then(|v| v.as_u64()),
            Some(2)
        );
    }

    #[test]
    fn cas_conflict_same_version_returns_409() {
        let server = test_server();
        server.handle_admin_blob_cache_compare_and_set(cas_body("ns3", "k3", b"v1", 5));
        let resp = server.handle_admin_blob_cache_compare_and_set(cas_body("ns3", "k3", b"v2", 5));
        assert_eq!(resp.status, 409);
        let parsed = parse_body(&resp);
        assert_eq!(
            parsed.get("committed").and_then(|v| v.as_bool()),
            Some(false)
        );
        assert_eq!(
            parsed.get("reason").and_then(|v| v.as_str()),
            Some("VersionMismatch")
        );
    }

    #[test]
    fn cas_stale_expected_version_returns_409() {
        let server = test_server();
        server.handle_admin_blob_cache_compare_and_set(cas_body("ns4", "k4", b"v1", 10));
        let resp = server.handle_admin_blob_cache_compare_and_set(cas_body("ns4", "k4", b"v2", 9));
        assert_eq!(resp.status, 409);
        assert_eq!(
            parse_body(&resp)
                .get("current_version")
                .and_then(|v| v.as_u64()),
            Some(10)
        );
    }

    #[test]
    fn cas_crlf_in_namespace_returns_400() {
        assert_cas_400(
            b"{\"namespace\":\"real\\r\\ninjected\",\"key\":\"k\",\"expected_version\":0,\"new_value_b64\":\"aGk=\",\"new_version\":1}",
            "CR/LF",
        );
    }

    #[test]
    fn cas_nul_in_key_returns_400() {
        assert_cas_400(
            b"{\"namespace\":\"ns\",\"key\":\"k\\u0000nul\",\"expected_version\":0,\"new_value_b64\":\"aGk=\",\"new_version\":1}",
            "NUL",
        );
    }

    #[test]
    fn cas_bad_base64_returns_400() {
        assert_cas_400(
            br#"{"namespace":"ns","key":"k","expected_version":0,"new_value_b64":"!!!invalid!!!","new_version":1}"#,
            "base64",
        );
    }

    #[test]
    fn cas_missing_bearer_returns_401_via_route() {
        with_admin_token("test-token-195", || {
            let resp = post_route(
                &test_server(),
                "/admin/cache/compare-and-set",
                None,
                cas_body("ns", "k", b"v", 1),
            );
            assert_eq!(resp.status, 401);
        });
    }

    #[test]
    fn cas_wrong_bearer_returns_401_via_route() {
        with_admin_token("correct-token", || {
            let resp = post_route(
                &test_server(),
                "/admin/cache/compare-and-set",
                Some("wrong-token"),
                cas_body("ns", "k", b"v", 1),
            );
            assert_eq!(resp.status, 401);
        });
    }

    #[test]
    fn cas_concurrent_race_exactly_one_commits() {
        use std::sync::{Arc, Mutex};
        let server = Arc::new(Mutex::new(test_server()));
        let committed = Arc::new(Mutex::new(0u32));
        let conflicted = Arc::new(Mutex::new(0u32));

        let handles: Vec<_> = (0..8)
            .map(|_| {
                let (server, committed, conflicted) = (
                    Arc::clone(&server),
                    Arc::clone(&committed),
                    Arc::clone(&conflicted),
                );
                std::thread::spawn(move || {
                    let body = cas_body("race-ns", "race-key", b"payload", 1);
                    let resp = server
                        .lock()
                        .unwrap()
                        .handle_admin_blob_cache_compare_and_set(body);
                    match resp.status {
                        200 => *committed.lock().unwrap() += 1,
                        409 => *conflicted.lock().unwrap() += 1,
                        s => panic!("unexpected status {s}"),
                    }
                })
            })
            .collect();

        for h in handles {
            h.join().expect("thread panicked");
        }
        assert_eq!(
            *committed.lock().unwrap(),
            1,
            "exactly one CAS should commit (version 1 can only be written once)"
        );
    }

    #[test]
    fn admin_blob_cache_routes_reject_unauth_when_admin_token_set() {
        with_admin_token("test-token-148", || {
            let server = test_server();
            assert_eq!(
                post_route(
                    &server,
                    "/admin/blob_cache/sweep",
                    None,
                    br#"{"limit_entries":1}"#.to_vec()
                )
                .status,
                401,
                "sweep without admin token must be 401"
            );
            assert_eq!(
                post_route(
                    &server,
                    "/admin/blob_cache/flush_namespace",
                    None,
                    br#"{"namespace":"x"}"#.to_vec()
                )
                .status,
                401,
                "flush without admin token must be 401"
            );
            assert_eq!(
                post_route(
                    &server,
                    "/admin/blob_cache/flush_namespace",
                    Some("test-token-148"),
                    br#"{"namespace":"ok"}"#.to_vec()
                )
                .status,
                200,
                "flush with admin token must be 200"
            );
        });
    }
}
