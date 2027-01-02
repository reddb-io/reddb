use super::*;
use crate::replication::cdc::{ChangeOperation, ChangeRecord};
use crate::replication::lsn_wait::LsnWatermark;

#[cfg(test)]
thread_local! {
    pub(crate) static REPLAY_PARKING: std::cell::Cell<Option<std::sync::mpsc::Sender<()>>> =
        const { std::cell::Cell::new(None) };
}

#[derive(Clone, Copy, serde::Deserialize, serde::Serialize)]
pub(crate) struct ReplicaReplayWatermark {
    pub term: u64,
    pub first_lsn: u64,
    pub last_lsn: u64,
}

impl ReplicaReplayWatermark {
    pub(crate) fn including(previous: Option<Self>, change: &ChangeRecord) -> Self {
        let first_lsn = previous
            .filter(|applied| applied.term == change.term)
            .map_or(change.lsn, |applied| applied.first_lsn);
        Self {
            term: change.term,
            first_lsn,
            last_lsn: change.lsn,
        }
    }
}

pub(crate) fn replica_health_updated_at_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

pub(crate) const REPLICA_LOOP_CRASH_ENV: &str = "REDDB_REPLICA_LOOP_CRASH_AT";
const REPLICA_LOOP_CRASH_LSN_ENV: &str = "REDDB_REPLICA_LOOP_CRASH_LSN";
pub(crate) const REPLICA_LOOP_AFTER_CURSOR_BEFORE_ACK: &str = "after_cursor_before_ack";
pub(crate) const REPLICA_LOOP_AFTER_ACK_BEFORE_RELAY: &str = "after_ack_before_relay";
pub(crate) const REPLICA_LOOP_BEFORE_PROGRESS_COMMIT: &str = "before_progress_commit";

pub(crate) fn replica_loop_crash_matches(point: &str, applied_lsn: u64) -> bool {
    let target_matches = std::env::var(REPLICA_LOOP_CRASH_LSN_ENV)
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .is_none_or(|target| target == applied_lsn);
    target_matches && std::env::var(REPLICA_LOOP_CRASH_ENV).ok().as_deref() == Some(point)
}

pub(crate) fn replica_loop_has_relay_crash_injection() -> bool {
    std::env::var(REPLICA_LOOP_CRASH_ENV).ok().as_deref()
        == Some(REPLICA_LOOP_AFTER_ACK_BEFORE_RELAY)
}

pub(crate) fn maybe_crash_replica_loop(point: &str, applied_lsn: u64) {
    if replica_loop_crash_matches(point, applied_lsn) {
        std::process::exit(177);
    }
}

fn finalize_replicated_queue_meta_delete(
    runtime: &RedDBRuntime,
    collection: &str,
    entity_id: u64,
    entity_kind: &str,
    operation: ChangeOperation,
) {
    if operation != ChangeOperation::Delete {
        return;
    }
    if collection == "red.queue.meta" || entity_kind == "queue_meta" {
        let _ = runtime
            .db()
            .store()
            .delete("red.queue.meta", EntityId::new(entity_id));
        runtime.queue_hot_index().invalidate_all();
    } else if collection == "red.stream.meta" {
        let _ = runtime
            .db()
            .store()
            .delete("red.stream.meta", EntityId::new(entity_id));
    }
}

pub(crate) fn sync_single_change_aux_state(runtime: &RedDBRuntime, c: &ChangeRecord) {
    runtime.sync_replicated_aux_state(&c.collection, c.entity_id, &c.entity_kind, c.operation);
    finalize_replicated_queue_meta_delete(
        runtime,
        &c.collection,
        c.entity_id,
        &c.entity_kind,
        c.operation,
    );
}

pub(crate) fn sync_replicated_change_aux_state(runtime: &RedDBRuntime, change: &ChangeRecord) {
    if change.operation == ChangeOperation::Transaction {
        if let Some(encoded) = change.refresh_records.as_ref() {
            for raw in encoded {
                if let Ok(member) = ChangeRecord::decode(raw) {
                    sync_single_change_aux_state(runtime, &member);
                }
            }
        }
        return;
    }
    sync_single_change_aux_state(runtime, change);
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ReplicaRejoinStartup {
    Continue {
        since_lsn: u64,
        force_reclone: bool,
    },
    Blocked {
        state: &'static str,
        message: String,
    },
}

impl RedDBRuntime {
    pub(crate) fn replica_replay_watermark(&self) -> RedDBResult<Option<ReplicaReplayWatermark>> {
        let store = self.inner.db.snapshot().store();
        let _publication = store.vault_publication_lock.lock();
        let Some(Value::Text(saved)) = store.try_get_config("replication.replayed_wal")? else {
            return Ok(None);
        };
        if saved.is_empty() {
            return Ok(None);
        }
        let applied: ReplicaReplayWatermark = ::serde_json::from_str(&saved).map_err(|err| {
            RedDBError::Internal(format!("invalid replica replay watermark: {err}"))
        })?;
        Ok(
            (applied.last_lsn == self.config_u64("replication.last_applied_lsn", 0))
                .then_some(applied),
        )
    }
    pub(crate) fn replica_cursor_config(
        lsn: u64,
        applied: Option<ReplicaReplayWatermark>,
        primary_lsn: u64,
        oldest_available_lsn: Option<u64>,
    ) -> RedDBResult<JsonValue> {
        let replayed_wal = applied
            .map(|a| ::serde_json::to_string(&a).map_err(|e| RedDBError::Internal(e.to_string())))
            .transpose()?
            .unwrap_or_default();
        let mut cursor = crate::json!({
            "last_applied_lsn": lsn,
            "replayed_wal": replayed_wal,
            "last_seen_primary_lsn": primary_lsn,
            "updated_at_unix_ms": replica_health_updated_at_unix_ms(),
        });
        if let Some(oldest) = oldest_available_lsn {
            cursor["last_seen_oldest_lsn"] = crate::json!(oldest);
        }
        Ok(cursor)
    }
    pub(crate) fn resolve_replica_id(&self) -> String {
        let configured = self.config_string("replication.replica_id", "");
        if !configured.is_empty() {
            return configured;
        }
        let generated = crate::crypto::uuid::Uuid::new_v4().to_string();
        self.inner
            .db
            .snapshot()
            .store()
            .set_config_tree("replication", &crate::json!({ "replica_id": generated }));
        generated
    }
    pub(crate) fn persist_replication_health(
        &self,
        state: &str,
        last_error: &str,
        primary_lsn: Option<u64>,
        oldest_available_lsn: Option<u64>,
    ) {
        self.persist_replication_health_with_catchup_mode(
            state,
            last_error,
            primary_lsn,
            oldest_available_lsn,
            None,
        );
    }
    pub(crate) fn persist_replication_health_with_catchup_mode(
        &self,
        state: &str,
        last_error: &str,
        primary_lsn: Option<u64>,
        oldest_available_lsn: Option<u64>,
        catchup_mode: Option<reddb_file::ReplicaCatchupMode>,
    ) {
        let catchup_mode = catchup_mode.map_or("", reddb_file::ReplicaCatchupMode::as_str);
        self.observe_replica_link_state(state);
        if self.config_string("replication.state", "") == state
            && self.config_string("replication.last_error", "") == last_error
            && self.config_string("replication.catchup_mode", "") == catchup_mode
            && primary_lsn
                .is_none_or(|lsn| self.config_u64("replication.last_seen_primary_lsn", 0) == lsn)
            && oldest_available_lsn
                .is_none_or(|lsn| self.config_u64("replication.last_seen_oldest_lsn", 0) == lsn)
        {
            return;
        }
        let mut health = crate::json!({
            "state": state,
            "last_error": last_error,
            "catchup_mode": catchup_mode,
            "updated_at_unix_ms": replica_health_updated_at_unix_ms(),
        });
        if let Some(lsn) = primary_lsn {
            health["last_seen_primary_lsn"] = crate::json!(lsn);
        }
        if let Some(lsn) = oldest_available_lsn {
            health["last_seen_oldest_lsn"] = crate::json!(lsn);
        }
        let store = self.inner.db.snapshot().store();
        if state == "healthy" {
            if let Err(error) = store.publish_replica_control(None, &health) {
                tracing::warn!(%error, "failed to persist replica health");
            }
        } else {
            store.set_config_tree("replication", &health);
        }
    }
    pub(crate) fn publish_replica_watermark(&self, watermark: Option<ReplicaReplayWatermark>) {
        self.inner
            .replica_watermark_signal
            .publish(watermark.map(|wm| LsnWatermark {
                term: wm.term,
                first_lsn: wm.first_lsn,
                last_lsn: wm.last_lsn,
            }));
    }
    pub(crate) fn mark_replica_rejoin_rewind_confirmed(
        &self,
        target_timeline: u64,
        rewind_to_lsn: u64,
    ) -> RedDBResult<()> {
        self.inner.db.snapshot().store().try_set_config_tree(
            "replication",
            &crate::json!({
                "rejoin_rewind_confirmed_timeline": target_timeline,
                "rejoin_rewind_confirmed_lsn": rewind_to_lsn,
                "last_applied_lsn": rewind_to_lsn,
                "replayed_wal": "",
            }),
        )?;
        self.publish_replica_watermark(None);
        Ok(())
    }
    pub(crate) fn replica_rejoin_startup(&self, since_lsn: u64) -> ReplicaRejoinStartup {
        let enter_rejoining = |lsn: u64| {
            self.inner.db.snapshot().store().set_config_tree(
                "replication",
                &crate::json!({ "state": "rejoining", "last_applied_lsn": lsn }),
            );
            ReplicaRejoinStartup::Continue {
                since_lsn: lsn,
                force_reclone: false,
            }
        };
        match self.config_string("replication.state", "").as_str() {
            "rejoin_follow_wal" => {
                enter_rejoining(self.config_u64("replication.rejoin_start_lsn", since_lsn))
            }
            "rejoin_rewind_required" => {
                let rewind_to_lsn = self.config_u64("replication.rejoin_rewind_to_lsn", 0);
                let target_timeline = self.config_u64("replication.rejoin_target_timeline", 0);
                let confirmed_lsn = self.config_u64("replication.rejoin_rewind_confirmed_lsn", 0);
                let confirmed_timeline =
                    self.config_u64("replication.rejoin_rewind_confirmed_timeline", 0);
                if confirmed_lsn == rewind_to_lsn
                    && confirmed_timeline == target_timeline
                    && rewind_to_lsn > 0
                {
                    return enter_rejoining(rewind_to_lsn);
                }
                ReplicaRejoinStartup::Blocked {
                    state: "rejoin_rewind_required",
                    message: format!(
                        "timeline rejoin requires confirmed physical rewind to timeline {target_timeline} at LSN {rewind_to_lsn} before WAL apply can resume"
                    ),
                }
            }
            "reclone_required" => ReplicaRejoinStartup::Continue {
                since_lsn: 0,
                force_reclone: true,
            },
            _ => ReplicaRejoinStartup::Continue {
                since_lsn,
                force_reclone: false,
            },
        }
    }
}
