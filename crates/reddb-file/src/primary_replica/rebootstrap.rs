use super::*;
use serde_json::{json, Value as JsonValue};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplicaRebootstrapReadyMarker {
    pub pending_path: PathBuf,
    pub checkpoint_lsn: u64,
    pub timeline: TimelineId,
}

pub fn encode_rebootstrap_ready_marker_json(
    ready: &ReplicaRebootstrapReadyMarker,
) -> RdbFileResult<Vec<u8>> {
    let pending_path = ready.pending_path.display().to_string();
    serde_json::to_vec(&json!({
        "pending_path": pending_path,
        "checkpoint_lsn": ready.checkpoint_lsn,
        "timeline": ready.timeline.0,
    }))
    .map_err(|err| invalid(format!("encode rebootstrap marker: {err}")))
}

pub fn decode_rebootstrap_ready_marker_json(
    bytes: &[u8],
) -> RdbFileResult<ReplicaRebootstrapReadyMarker> {
    let value: JsonValue = serde_json::from_slice(bytes)
        .map_err(|err| invalid(format!("decode rebootstrap marker: {err}")))?;
    Ok(ReplicaRebootstrapReadyMarker {
        pending_path: value
            .get("pending_path")
            .and_then(JsonValue::as_str)
            .map(PathBuf::from)
            .ok_or_else(|| invalid("missing pending_path"))?,
        checkpoint_lsn: value
            .get("checkpoint_lsn")
            .and_then(JsonValue::as_u64)
            .ok_or_else(|| invalid("missing checkpoint_lsn"))?,
        timeline: TimelineId(
            value
                .get("timeline")
                .and_then(JsonValue::as_u64)
                .ok_or_else(|| invalid("missing timeline"))?,
        ),
    })
}

pub fn write_rebootstrap_ready_marker(
    data_path: impl AsRef<Path>,
    ready: &ReplicaRebootstrapReadyMarker,
) -> RdbFileResult<()> {
    let marker_path = crate::layout::rebootstrap_ready_marker_path(data_path.as_ref());
    write_bytes_atomically(&marker_path, &encode_rebootstrap_ready_marker_json(ready)?)
}

pub fn read_rebootstrap_ready_marker(
    data_path: impl AsRef<Path>,
) -> RdbFileResult<ReplicaRebootstrapReadyMarker> {
    let data_path = data_path.as_ref();
    let marker_path = crate::layout::rebootstrap_ready_marker_path(data_path);
    let ready = decode_rebootstrap_ready_marker_json(&fs::read(marker_path)?)?;
    if ready.pending_path != crate::layout::rebootstrap_pending_path(data_path) {
        return Err(invalid("invalid rebootstrap pending_path"));
    }
    Ok(ready)
}

pub fn cleanup_rebootstrap_artifacts(data_path: impl AsRef<Path>) {
    let data_path = data_path.as_ref();
    let previous_path = crate::layout::rebootstrap_previous_path(data_path);
    let _ = fs::remove_dir_all(crate::layout::rebootstrap_staging_root(data_path));
    for path in [
        crate::layout::rebootstrap_pending_path(data_path),
        crate::layout::rebootstrap_ready_marker_path(data_path),
        crate::layout::rebootstrap_intent_log_path(data_path),
        crate::layout::unified_wal_path(&previous_path),
        previous_path,
    ] {
        let _ = fs::remove_file(path);
    }
}

pub fn discard_ready_rebootstrap_marker(data_path: impl AsRef<Path>) -> RdbFileResult<()> {
    let marker_path = crate::layout::rebootstrap_ready_marker_path(data_path.as_ref());
    fs::remove_file(&marker_path)?;
    sync_parent_dir(&marker_path);
    Ok(())
}

pub fn promote_rebootstrap_pending_database(data_path: impl AsRef<Path>) -> RdbFileResult<()> {
    let data_path = data_path.as_ref();
    let pending_path = crate::layout::rebootstrap_pending_path(data_path);
    let previous_path = crate::layout::rebootstrap_previous_path(data_path);
    let active_wal_path = crate::layout::unified_wal_path(data_path);
    let previous_wal_path = crate::layout::unified_wal_path(&previous_path);

    if let Some(parent) = data_path.parent() {
        fs::create_dir_all(parent)?;
    }
    if data_path.exists() {
        let _ = fs::remove_file(&previous_wal_path);
        let _ = fs::remove_file(&previous_path);
        fs::rename(data_path, &previous_path)?;
        sync_parent_dir(data_path);
    }
    if active_wal_path.exists() {
        let _ = fs::remove_file(&previous_wal_path);
        fs::rename(&active_wal_path, &previous_wal_path)?;
        sync_parent_dir(&active_wal_path);
    }
    fs::rename(&pending_path, data_path)?;
    sync_parent_dir(data_path);
    let _ = fs::remove_file(crate::layout::shm_path(data_path));
    discard_ready_rebootstrap_marker(data_path)?;
    let _ = fs::remove_dir_all(crate::layout::rebootstrap_staging_root(data_path));
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::layout;

    #[test]
    fn rebootstrap_ready_marker_json_round_trips() {
        let ready = ReplicaRebootstrapReadyMarker {
            pending_path: PathBuf::from("/tmp/main.rebootstrap.pending.rdb"),
            checkpoint_lsn: 42,
            timeline: TimelineId(3),
        };
        let body = encode_rebootstrap_ready_marker_json(&ready).unwrap();
        let text = String::from_utf8(body.clone()).unwrap();
        assert!(text.contains("\"pending_path\""));
        assert!(text.contains("\"checkpoint_lsn\":42"));
        assert!(text.contains("\"timeline\":3"));
        assert_eq!(decode_rebootstrap_ready_marker_json(&body).unwrap(), ready);
    }

    #[test]
    fn rebootstrap_ready_marker_file_round_trips_and_validates_pending_path() {
        let dir = tempfile::tempdir().unwrap();
        let data_path = dir.path().join("main.rdb");
        let ready = ReplicaRebootstrapReadyMarker {
            pending_path: layout::rebootstrap_pending_path(&data_path),
            checkpoint_lsn: 99,
            timeline: TimelineId(4),
        };
        write_rebootstrap_ready_marker(&data_path, &ready).unwrap();
        assert_eq!(read_rebootstrap_ready_marker(&data_path).unwrap(), ready);

        let bad = ReplicaRebootstrapReadyMarker {
            pending_path: dir.path().join("other.rdb"),
            checkpoint_lsn: 99,
            timeline: TimelineId(4),
        };
        fs::write(
            layout::rebootstrap_ready_marker_path(&data_path),
            encode_rebootstrap_ready_marker_json(&bad).unwrap(),
        )
        .unwrap();
        assert!(read_rebootstrap_ready_marker(&data_path).is_err());
    }

    #[test]
    fn cleanup_rebootstrap_artifacts_removes_all_sidecars() {
        let dir = tempfile::tempdir().unwrap();
        let data_path = dir.path().join("main.rdb");
        let staging_root = layout::rebootstrap_staging_root(&data_path);
        fs::create_dir_all(&staging_root).unwrap();
        let previous = layout::rebootstrap_previous_path(&data_path);
        let sidecars = [
            (
                layout::rebootstrap_pending_path(&data_path),
                b"pending".as_slice(),
            ),
            (
                layout::rebootstrap_ready_marker_path(&data_path),
                b"ready".as_slice(),
            ),
            (
                layout::rebootstrap_intent_log_path(&data_path),
                b"intent".as_slice(),
            ),
            (previous.clone(), b"previous".as_slice()),
            (
                layout::unified_wal_path(&previous),
                b"previous wal".as_slice(),
            ),
        ];
        for (path, bytes) in &sidecars {
            fs::write(path, bytes).unwrap();
        }
        cleanup_rebootstrap_artifacts(&data_path);
        assert!(!staging_root.exists());
        for (path, _) in &sidecars {
            assert!(!path.exists());
        }
    }

    #[test]
    fn promote_rebootstrap_pending_database_swaps_pending_and_cleans_ready_state() {
        let dir = tempfile::tempdir().unwrap();
        let data_path = dir.path().join("main.rdb");
        let staging_root = layout::rebootstrap_staging_root(&data_path);
        fs::create_dir_all(&staging_root).unwrap();
        for (path, bytes) in [
            (data_path.clone(), b"old".as_slice()),
            (layout::unified_wal_path(&data_path), b"old wal".as_slice()),
            (
                layout::rebootstrap_pending_path(&data_path),
                b"new".as_slice(),
            ),
            (
                layout::rebootstrap_ready_marker_path(&data_path),
                b"ready".as_slice(),
            ),
        ] {
            fs::write(path, bytes).unwrap();
        }

        promote_rebootstrap_pending_database(&data_path).unwrap();

        let previous = layout::rebootstrap_previous_path(&data_path);
        assert_eq!(fs::read(&data_path).unwrap(), b"new");
        assert_eq!(fs::read(&previous).unwrap(), b"old");
        assert_eq!(
            fs::read(layout::unified_wal_path(&previous)).unwrap(),
            b"old wal"
        );
        assert!(!layout::unified_wal_path(&data_path).exists());
        assert!(!layout::rebootstrap_pending_path(&data_path).exists());
        assert!(!layout::rebootstrap_ready_marker_path(&data_path).exists());
        assert!(!staging_root.exists());
    }
}
