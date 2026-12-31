use crate::api::DurabilityMode;
use crate::storage::unified::{store::RowPublication, UnifiedStore};
use reddb_types::encoding::hex;
use std::io;

pub(crate) const SOURCE_CODEC: &str = "replication.basebackup.source_codec";

pub(crate) fn read(store: &UnifiedStore, key: &str) -> io::Result<Option<Vec<u8>>> {
    match store
        .try_get_storage_metadata(key)
        .map_err(io::Error::other)?
    {
        None => Ok(None),
        Some(reddb_types::Value::Blob(bytes)) => Ok(Some(bytes)),
        Some(reddb_types::Value::Text(value)) => hex::decode(value.as_ref())
            .map(Some)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error)),
        Some(_) => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("invalid replication control record: {key}"),
        )),
    }
}

pub(crate) fn write(store: &UnifiedStore, key: &str, bytes: &[u8]) -> io::Result<()> {
    write_many(store, &[(key, bytes)])
}

pub(crate) fn write_many(store: &UnifiedStore, entries: &[(&str, &[u8])]) -> io::Result<()> {
    if entries.is_empty() {
        return Ok(());
    }
    crate::bail_if!(
        UnifiedStore::deferred_store_wal_capture_active(),
        io::Error::other("replication control metadata cannot join an uncommitted transaction",)
    );
    let _publication = store.vault_publication_lock.lock();
    for &(key, _) in entries {
        timeline_crash_point(key, "timeline_before_wal");
    }
    for &(key, bytes) in entries {
        let value = reddb_types::Value::Blob(bytes.to_vec());
        if key == SLOTS
            && store.wal_lane_count() > 0
            && store.effective_durability_mode() == DurabilityMode::Strict
        {
            // Replace the slot catalog in one strict WAL commit. The deferred
            // append checks disk space and leaves page writes to the checkpoint.
            let mut rows = RowPublication::default();
            store
                .stage_storage_metadata_value(key, value, &mut rows)
                .map_err(io::Error::other)?;
            store
                .publish_rows_with_outbox(rows, |actions| {
                    store.append_deferred_store_wal_actions(actions)
                })
                .map_err(io::Error::other)?;
        } else {
            store
                .try_set_storage_metadata_value(key, value)
                .map_err(io::Error::other)?;
        }
    }
    for &(key, _) in entries {
        timeline_crash_point(key, "timeline_after_wal");
    }
    store.sync_control_metadata().map_err(io::Error::other)?;
    for &(key, _) in entries {
        timeline_crash_point(key, "timeline_after_sync");
    }
    Ok(())
}

fn timeline_crash_point(key: &str, point: &str) {
    if key == TIMELINE
        && std::env::var("REDDB_PRIMARY_REPLICA_CRASH_AT")
            .ok()
            .as_deref()
            == Some(point)
    {
        std::process::exit(173);
    }
}

pub(crate) const SLOTS: &str = "replication.slots";
pub(crate) const TIMELINE: &str = "replication.timeline";

pub(crate) fn retire_legacy(path: &std::path::Path) -> io::Result<()> {
    match std::fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
    }
}

pub(crate) fn timeline(
    store: &UnifiedStore,
    legacy_path: &std::path::Path,
) -> io::Result<reddb_file::TimelineHistory> {
    if let Some(bytes) = read(store, TIMELINE)? {
        return reddb_file::TimelineHistory::decode(&bytes).map_err(io::Error::other);
    }
    match reddb_file::TimelineHistory::read_from_path(legacy_path) {
        Ok(history) => Ok(history),
        Err(reddb_file::RdbFileError::Io(error)) if error.kind() == io::ErrorKind::NotFound => {
            Ok(reddb_file::TimelineHistory::new(0))
        }
        Err(error) => Err(io::Error::other(error)),
    }
}
