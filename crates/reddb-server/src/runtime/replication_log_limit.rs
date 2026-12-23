//! One limit for the replication log of a primary (B-612).
//!
//! The log exists twice: `data.rdb.logical.wal`, which everybody reads, and
//! the segments in `data.primary-replica`. The limit counts both. A replica
//! that needs more than that loses its place and gets a new copy of the data.
//! PostgreSQL slots, forks and backups can't be built again, so they keep the
//! log, and the server only warns.

use super::*;
use crate::replication::primary::{LogReader, LogReaderKind, LogicalWalSpool, PrimaryReplication};

const LIMIT_KEY: &str = "storage.replication_log.max_bytes";
pub(crate) const DEFAULT_MAX_BYTES: u64 = 4 * 1024 * 1024 * 1024;
/// Limit while no reader is known. After a failover the other replicas are new
/// to this primary and continue with records from before it.
const MAX_BYTES_WITHOUT_READERS: u64 = 256 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplicationLogUsage {
    pub bytes: u64,
    /// 0: no limit.
    pub max_bytes: u64,
    /// Part of the log that `held_by` still needs.
    pub needed_bytes: u64,
    /// The reader that is furthest behind.
    pub held_by: Option<LogReader>,
}

impl ReplicationLogUsage {
    pub fn near_limit(&self) -> bool {
        self.max_bytes > 0 && self.needed_bytes >= self.max_bytes / 10 * 8
    }
}

struct MeasuredLog<'a> {
    file: &'a LogicalWalSpool,
    plan: Option<reddb_file::PrimaryReplicaFilePlan>,
    segments_bytes: u64,
}

impl MeasuredLog<'_> {
    fn bytes(&self) -> u64 {
        self.segments_bytes + self.file.file_bytes()
    }

    /// Both copies hold the same records.
    fn bytes_after(&self, lsn: u64) -> u64 {
        let bytes = self.file.bytes_after(lsn);
        bytes + bytes.min(self.segments_bytes)
    }

    fn lsn_before_last_bytes(&self, bytes: u64) -> u64 {
        let copies = if self.segments_bytes > 0 { 2 } else { 1 };
        self.file.lsn_before_last_bytes(bytes / copies)
    }
}

impl RedDBRuntime {
    /// Size of the replication log and who holds it. `None` when this node has
    /// no log on disk.
    pub fn replication_log_usage(&self) -> RedDBResult<Option<ReplicationLogUsage>> {
        let Some(primary) = self.primary_replication() else {
            return Ok(None);
        };
        let Some(log) = self.measure_log(&primary)? else {
            return Ok(None);
        };
        let readers = self.log_readers(&primary)?.unwrap_or_default();
        Ok(Some(self.log_usage(&log, &readers)))
    }

    /// Runs every few seconds on a primary.
    pub fn limit_replication_log(&self) -> RedDBResult<()> {
        let Some(primary) = self.primary_replication() else {
            return Ok(());
        };
        if primary.is_demoted() {
            return Ok(());
        }
        let Some(log) = self.measure_log(&primary)? else {
            return Ok(());
        };
        let Some(mut readers) = self.log_readers(&primary)? else {
            return Ok(());
        };
        let usage = self.log_usage(&log, &readers);
        if primary.log_near_limit_changed(usage.near_limit()) && usage.near_limit() {
            warn_near_limit(&usage);
        }
        let max_bytes = usage.max_bytes;
        let without_readers = max_bytes.min(MAX_BYTES_WITHOUT_READERS);
        let limit = if readers.is_empty() {
            without_readers
        } else {
            max_bytes
        };
        if max_bytes == 0 || usage.bytes <= limit {
            return Ok(());
        }
        let Some(_turn) = primary.try_begin_background_prune() else {
            return Ok(());
        };

        // A cleanup writes the kept part again, so each one must free a good
        // part of the log.
        take_places(&primary, &log, &mut readers, max_bytes / 8 * 7);
        let upto_lsn = match readers.iter().map(|reader| reader.since_lsn).min() {
            Some(floor) => floor,
            None => log.lsn_before_last_bytes(without_readers / 2),
        };
        let removable = log
            .file
            .oldest_lsn()?
            .is_some_and(|oldest| oldest <= upto_lsn);
        if removable && primary.remove_log_through(upto_lsn)? == 0 {
            // A reader has claimed an earlier position.
            return Ok(());
        }
        if let Some(plan) = &log.plan {
            primary.clear_wal_append_cache();
            plan.remove_wal_segments_through(upto_lsn)
                .map_err(|error| RedDBError::Internal(error.to_string()))?;
        }
        Ok(())
    }

    fn measure_log<'a>(
        &self,
        primary: &'a PrimaryReplication,
    ) -> RedDBResult<Option<MeasuredLog<'a>>> {
        let Some(file) = primary.logical_wal_spool.as_deref() else {
            return Ok(None);
        };
        let plan = self.primary_replica_file_plan_result()?;
        let segments_bytes = match &plan {
            Some(plan) => plan
                .wal_segments_bytes()
                .map_err(|error| RedDBError::Internal(error.to_string()))?,
            None => 0,
        };
        Ok(Some(MeasuredLog {
            file,
            plan,
            segments_bytes,
        }))
    }

    fn log_usage(&self, log: &MeasuredLog<'_>, readers: &[LogReader]) -> ReplicationLogUsage {
        let held_by = readers.iter().min_by_key(|reader| reader.since_lsn);
        ReplicationLogUsage {
            bytes: log.bytes(),
            max_bytes: self.config_u64(LIMIT_KEY, DEFAULT_MAX_BYTES),
            needed_bytes: held_by.map_or(0, |reader| log.bytes_after(reader.since_lsn)),
            held_by: held_by.cloned(),
        }
    }

    fn log_readers(&self, primary: &PrimaryReplication) -> RedDBResult<Option<Vec<LogReader>>> {
        let Some(mut readers) = primary.log_readers() else {
            return Ok(None);
        };
        readers.extend(self.log_readers_besides_replicas()?);
        Ok(Some(readers))
    }

    /// Forks and the next online backup. The backup continues where the last
    /// one ended, and fails when records in between are missing.
    pub(super) fn log_readers_besides_replicas(&self) -> RedDBResult<Vec<LogReader>> {
        let db = self.db();
        let mut readers = Vec::new();
        if let Some(data_path) = db.options().data_path.as_ref() {
            let forks = db
                .store()
                .operational_manifest_for_path(data_path)
                .list_forks()?;
            readers.extend(forks.into_iter().map(|fork| LogReader {
                kind: LogReaderKind::Fork,
                name: fork.name,
                since_lsn: fork.fork_lsn,
            }));
        }
        let archived_lsn = self.config_u64("timeline.last_archived_lsn", 0);
        if archived_lsn > 0 && db.remote_backend.is_some() {
            readers.push(LogReader {
                kind: LogReaderKind::Backup,
                name: "next backup".to_string(),
                since_lsn: archived_lsn,
            });
        }
        Ok(readers)
    }
}

/// Replicas that need more than `room` lose their place, the furthest behind
/// first. When another reader needs that much anyway, it would free nothing.
fn take_places(
    primary: &PrimaryReplication,
    log: &MeasuredLog<'_>,
    readers: &mut Vec<LogReader>,
    room: u64,
) {
    let too_far = |reader: &LogReader| log.bytes_after(reader.since_lsn) > room;
    let is_replica = |reader: &LogReader| reader.kind == LogReaderKind::Replica;
    if readers
        .iter()
        .any(|reader| !is_replica(reader) && too_far(reader))
    {
        return;
    }
    readers.retain(|reader| {
        if !too_far(reader) {
            return true;
        }
        if primary.take_log_place(reader) {
            tracing::warn!(
                replica = reader.name.as_str(),
                since_lsn = reader.since_lsn,
                "this replica needs more of the replication log than {LIMIT_KEY} allows. It lost \
                 its place and gets a new copy of the data when it connects"
            );
        }
        false
    });
}

fn warn_near_limit(usage: &ReplicationLogUsage) {
    let Some(reader) = &usage.held_by else {
        return;
    };
    let consequence = match reader.kind {
        LogReaderKind::Replica => "At the limit it loses its place and gets a new copy of the data",
        _ => {
            "The limit does not stop it, so the log can fill the disk. Let it continue or remove it"
        }
    };
    tracing::warn!(
        kind = reader.kind.as_str(),
        reader = reader.name.as_str(),
        since_lsn = reader.since_lsn,
        needed_bytes = usage.needed_bytes,
        max_bytes = usage.max_bytes,
        "the replication log is close to {LIMIT_KEY}, because this reader is far behind. \
         {consequence}"
    );
}
