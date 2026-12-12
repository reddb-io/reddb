use super::*;

impl RedDBServer {
    /// GET /changes?since_lsn=0&limit=100 — poll CDC events.
    pub(crate) fn handle_cdc_poll(&self, query: &BTreeMap<String, String>) -> HttpResponse {
        let since_lsn = query
            .get("since_lsn")
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(0);
        let limit = query
            .get("limit")
            .and_then(|v| v.parse::<usize>().ok())
            .unwrap_or(100)
            .min(10_000);

        let events = self.runtime.cdc_poll(since_lsn, limit);
        let next_lsn = events.last().map(|e| e.lsn).unwrap_or(since_lsn);
        let events_json: Vec<JsonValue> = events
            .iter()
            .map(|e| {
                crate::json!({
                    "lsn": e.lsn,
                    "timestamp": e.timestamp,
                    "operation": e.operation.as_str(),
                    "collection": e.collection,
                    "rid": e.rid(),
                    "kind": e.kind(),
                })
            })
            .collect();
        let JsonValue::Object(mut object) =
            crate::json!({ "ok": true, "next_lsn": next_lsn })
        else {
            unreachable!()
        };
        object.insert("events".to_string(), JsonValue::Array(events_json));
        json_response(200, JsonValue::Object(object))
    }

    /// GET /backup/status — backup scheduler status.
    pub(crate) fn handle_backup_status(&self) -> HttpResponse {
        let status = self.runtime.backup_status();
        let gate = self.runtime.write_gate();
        let pause_state = if gate.is_auto_paused() {
            "paused_archive_lag"
        } else {
            "active"
        };
        let JsonValue::Object(mut object) = crate::json!({
            "ok": true,
            "running": status.running,
            "pause_state": pause_state,
            "pause_on_lag_secs": gate.archive_pause_threshold_secs(),
            "interval_secs": status.interval_secs,
            "total_backups": status.total_backups,
            "total_failures": status.total_failures,
        }) else {
            unreachable!()
        };
        if let Some(ref last) = status.last_backup {
            object.insert(
                "last_backup".to_string(),
                crate::json!({
                    "snapshot_id": last.snapshot_id,
                    "uploaded": last.uploaded,
                    "duration_ms": last.duration_ms,
                    "timestamp": last.timestamp,
                }),
            );
        }
        json_response(200, JsonValue::Object(object))
    }

    /// POST /backup/trigger — force an immediate backup.
    pub(crate) fn handle_backup_trigger(&self) -> HttpResponse {
        crate::server::transport::run_use_case(
            || self.runtime.trigger_backup(),
            |result| {
                crate::json!({
                    "ok": true,
                    "snapshot_id": result.snapshot_id,
                    "uploaded": result.uploaded,
                    "duration_ms": result.duration_ms,
                })
            },
        )
    }

    /// GET /recovery/restore-points — list available restore points.
    pub(crate) fn handle_restore_points(&self) -> HttpResponse {
        let db = self.runtime.db();
        let options = db.options();

        let Some(backend) = &options.remote_backend else {
            return json_response(
                200,
                crate::json!({ "ok": true, "restore_points": JsonValue::Array(Vec::new()) }),
            );
        };

        let head_key = options.default_backup_head_key();
        let backup_head = match crate::storage::wal::load_backup_head(backend.as_ref(), &head_key) {
            Ok(head) => head,
            Err(err) => return json_error(500, err.to_string()),
        };

        let default_snapshot_prefix = options.default_snapshot_prefix();
        let snapshot_prefix = backup_head
            .as_ref()
            .and_then(|head| {
                std::path::Path::new(&head.snapshot_key)
                    .parent()
                    .map(|parent| parent.to_string_lossy().trim_end_matches('/').to_string())
            })
            .filter(|prefix| !prefix.is_empty())
            .map(|prefix| format!("{prefix}/"))
            .unwrap_or(default_snapshot_prefix);
        let wal_prefix = backup_head
            .as_ref()
            .map(|head| head.wal_prefix.clone())
            .unwrap_or_else(|| options.default_wal_archive_prefix());

        let recovery = crate::storage::wal::PointInTimeRecovery::new(
            backend.clone(),
            snapshot_prefix,
            wal_prefix,
        );
        let restore_points = match recovery.list_restore_points() {
            Ok(points) => points,
            Err(err) => return json_error(500, err.to_string()),
        };

        let points_json: Vec<JsonValue> = restore_points
            .into_iter()
            .map(|p| {
                crate::json!({
                    "snapshot_id": p.snapshot_id,
                    "snapshot_time": p.snapshot_time,
                    "wal_segment_count": p.wal_segment_count,
                    "latest_recoverable_time": p.latest_recoverable_time,
                })
            })
            .collect();
        let JsonValue::Object(mut object) = crate::json!({ "ok": true }) else {
            unreachable!()
        };
        object.insert("restore_points".to_string(), JsonValue::Array(points_json));
        if let Some(head) = backup_head {
            object.insert(
                "head".to_string(),
                crate::json!({
                    "timeline_id": head.timeline_id,
                    "snapshot_key": head.snapshot_key,
                    "snapshot_id": head.snapshot_id,
                    "snapshot_time": head.snapshot_time,
                    "current_lsn": head.current_lsn,
                    "last_archived_lsn": head.last_archived_lsn,
                    "wal_prefix": head.wal_prefix,
                }),
            );
        }
        json_response(200, JsonValue::Object(object))
    }
}
