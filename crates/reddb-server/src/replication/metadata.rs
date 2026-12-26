//! Durable replication control records share the database WAL/checkpoint fence.
use crate::storage::unified::UnifiedStore;
use reddb_types::encoding::hex;
use std::io;

// The portable dump has its own version. A replica converted back to pages
// must decode future logical records using the originating pager's version.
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

/// Persist multiple replication control metadata records in ONE `.rdb` WAL
/// commit + ONE `sync_control_metadata()` barrier under `vault_publication_lock`
/// (`B-38` / `M-07` Part 7B).
pub(crate) fn write_many(store: &UnifiedStore, entries: &[(&str, &[u8])]) -> io::Result<()> {
    if entries.is_empty() {
        return Ok(());
    }
    if UnifiedStore::deferred_store_wal_capture_active() {
        return Err(io::Error::other(
            "replication control metadata cannot join an uncommitted transaction",
        ));
    }
    let _publication = store.vault_publication_lock.lock();
    for &(key, _) in entries {
        timeline_crash_point(key, "timeline_before_wal");
    }
    if entries.len() > 1 && entries.iter().any(|(key, _)| *key == TIMELINE) {
        let values: Vec<_> = entries
            .iter()
            .map(|&(key, bytes)| (key, reddb_types::Value::Blob(bytes.to_vec())))
            .collect();
        store
            .publish_replica_control_values_with_wal(&values, &crate::json!({}), Default::default())
            .map_err(io::Error::other)?;
    } else {
        for &(key, bytes) in entries {
            store
                .try_set_storage_metadata_value(key, reddb_types::Value::Blob(bytes.to_vec()))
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

/// Call only after the replacement record's WAL durability barrier succeeds.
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
            // No creation timestamp was recorded for this implicit initial timeline.
            // Its history must be identical on every read, including after restart.
            Ok(reddb_file::TimelineHistory::new(0))
        }
        Err(error) => Err(io::Error::other(error)),
    }
}
