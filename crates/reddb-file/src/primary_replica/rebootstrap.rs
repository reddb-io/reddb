use super::*;
use serde_json::{Map, Value as JsonValue};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplicaRebootstrapReadyMarker {
    pub pending_path: PathBuf,
    pub checkpoint_lsn: u64,
    pub timeline: TimelineId,
}

pub fn encode_rebootstrap_ready_marker_json(
    ready: &ReplicaRebootstrapReadyMarker,
) -> RdbFileResult<Vec<u8>> {
    let mut object = Map::new();
    object.insert(
        "pending_path".into(),
        JsonValue::String(ready.pending_path.display().to_string()),
    );
    object.insert(
        "checkpoint_lsn".into(),
        JsonValue::Number(ready.checkpoint_lsn.into()),
    );
    object.insert(
        "timeline".into(),
        JsonValue::Number(ready.timeline.0.into()),
    );
    serde_json::to_vec(&JsonValue::Object(object))
        .map_err(|err| RdbFileError::InvalidOperation(format!("encode rebootstrap marker: {err}")))
}

pub fn decode_rebootstrap_ready_marker_json(
    bytes: &[u8],
) -> RdbFileResult<ReplicaRebootstrapReadyMarker> {
    let value: JsonValue = serde_json::from_slice(bytes).map_err(|err| {
        RdbFileError::InvalidOperation(format!("decode rebootstrap marker: {err}"))
    })?;
    Ok(ReplicaRebootstrapReadyMarker {
        pending_path: value
            .get("pending_path")
            .and_then(JsonValue::as_str)
            .map(PathBuf::from)
            .ok_or_else(|| RdbFileError::InvalidOperation("missing pending_path".into()))?,
        checkpoint_lsn: value
            .get("checkpoint_lsn")
            .and_then(JsonValue::as_u64)
            .ok_or_else(|| RdbFileError::InvalidOperation("missing checkpoint_lsn".into()))?,
        timeline: TimelineId(
            value
                .get("timeline")
                .and_then(JsonValue::as_u64)
                .ok_or_else(|| RdbFileError::InvalidOperation("missing timeline".into()))?,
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
    let expected_pending = crate::layout::rebootstrap_pending_path(data_path);
    if ready.pending_path != expected_pending {
        return Err(RdbFileError::InvalidOperation(
            "invalid rebootstrap pending_path".into(),
        ));
    }
    Ok(ready)
}

pub fn cleanup_rebootstrap_artifacts(data_path: impl AsRef<Path>) {
    let data_path = data_path.as_ref();
    let previous_path = crate::layout::rebootstrap_previous_path(data_path);
    let _ = fs::remove_dir_all(crate::layout::rebootstrap_staging_root(data_path));
    let _ = fs::remove_file(crate::layout::rebootstrap_pending_path(data_path));
    let _ = fs::remove_file(crate::layout::rebootstrap_ready_marker_path(data_path));
    let _ = fs::remove_file(crate::layout::rebootstrap_intent_log_path(data_path));
    for log in unified_wal_lanes(&previous_path) {
        let _ = fs::remove_file(log);
    }
    let _ = fs::remove_file(previous_path);
}

/// The version of a copy that only a newer release can read. `first_piece` is the
/// start of the primary's native dump.
pub fn version_of_newer_copy(first_piece: &[u8]) -> Option<u32> {
    use crate::native_store::{
        decode_native_store_header, native_store_magic_matches, STORE_VERSION_CURRENT,
    };
    let version = first_piece.get(4..8)?.try_into().ok()?;
    let version = u32::from_le_bytes(version);
    (native_store_magic_matches(first_piece)
        && version > STORE_VERSION_CURRENT
        && decode_native_store_header(first_piece).is_err())
    .then_some(version)
}

/// Free the space of a copy that the replica cannot use. Its own database stays.
pub fn discard_unusable_rebootstrap_copy(data_path: impl AsRef<Path>) {
    let data_path = data_path.as_ref();
    // The marker first: a start fails when it names a copy that is not there.
    if remove_file_if_exists(&crate::layout::rebootstrap_ready_marker_path(data_path)).is_ok() {
        let _ = fs::remove_file(crate::layout::rebootstrap_pending_path(data_path));
        let _ = fs::remove_dir_all(crate::layout::rebootstrap_staging_root(data_path));
    }
}

pub fn discard_ready_rebootstrap_marker(data_path: impl AsRef<Path>) -> RdbFileResult<()> {
    let marker_path = crate::layout::rebootstrap_ready_marker_path(data_path.as_ref());
    fs::remove_file(&marker_path)?;
    fsync_parent_dir(&marker_path);
    Ok(())
}

/// Put the pending copy in the place of the active database. The replaced
/// database and its logs stay at the previous path. After an error in the move,
/// the active database is back at its own path.
pub fn promote_rebootstrap_pending_database(data_path: impl AsRef<Path>) -> RdbFileResult<()> {
    let data_path = data_path.as_ref();
    let pending_path = crate::layout::rebootstrap_pending_path(data_path);
    let previous_path = crate::layout::rebootstrap_previous_path(data_path);

    if let Some(parent) = data_path.parent() {
        fs::create_dir_all(parent)?;
    }

    let had_database = data_path.exists();
    let promoted = replace_previous_database(data_path, &previous_path)
        .and_then(|()| Ok(fs::rename(&pending_path, data_path)?));
    if let Err(err) = promoted {
        if had_database && !data_path.exists() {
            put_previous_database_back(data_path, &previous_path)?;
        }
        return Err(err);
    }
    fsync_parent_dir(data_path);
    let _ = fs::remove_file(crate::layout::shm_path(data_path));
    discard_ready_rebootstrap_marker(data_path)?;
    let _ = fs::remove_dir_all(crate::layout::rebootstrap_staging_root(data_path));
    Ok(())
}

/// Undo [`promote_rebootstrap_pending_database`] when the new copy cannot be
/// opened: delete the copy and put the previous database back.
pub fn undo_rebootstrap_promotion(data_path: impl AsRef<Path>) -> RdbFileResult<()> {
    let data_path = data_path.as_ref();
    let previous_path = crate::layout::rebootstrap_previous_path(data_path);
    if !previous_path.exists() {
        return Err(RdbFileError::InvalidOperation(
            "there is no previous database to put back".into(),
        ));
    }
    // The logs of the copy must never be replayed into the previous database.
    for log in unified_wal_lanes(data_path) {
        remove_file_if_exists(&log)?;
    }
    let _ = fs::remove_file(crate::layout::shm_path(data_path));
    put_previous_database_back(data_path, &previous_path)
}

/// Every log of a database. A log that stays behind is replayed into the
/// database that takes its path.
fn unified_wal_lanes(data_path: &Path) -> impl Iterator<Item = PathBuf> {
    let primary = crate::layout::unified_wal_path(data_path);
    (0..crate::layout::MAX_WAL_LANES)
        .map(move |lane| crate::layout::unified_wal_lane_path(&primary, lane))
}

fn replace_previous_database(data_path: &Path, previous_path: &Path) -> RdbFileResult<()> {
    if data_path.exists() {
        for log in unified_wal_lanes(previous_path) {
            remove_file_if_exists(&log)?;
        }
        remove_file_if_exists(previous_path)?;
        fs::rename(data_path, previous_path)?;
        fsync_parent_dir(data_path);
    }
    move_logs(data_path, previous_path)
}

fn put_previous_database_back(data_path: &Path, previous_path: &Path) -> RdbFileResult<()> {
    fs::rename(previous_path, data_path)?;
    fsync_parent_dir(data_path);
    move_logs(previous_path, data_path)
}

fn move_logs(from: &Path, to: &Path) -> RdbFileResult<()> {
    for (from, to) in unified_wal_lanes(from).zip(unified_wal_lanes(to)) {
        if from.exists() {
            fs::rename(&from, &to)?;
            fsync_parent_dir(&to);
        }
    }
    Ok(())
}

fn remove_file_if_exists(path: &Path) -> RdbFileResult<()> {
    match fs::remove_file(path) {
        Err(err) if err.kind() != std::io::ErrorKind::NotFound => Err(err.into()),
        _ => Ok(()),
    }
}

pub(crate) fn fsync_parent_dir(_path: &Path) {
    // POSIX-only: see `Vfs::sync_dir`. Already best-effort, but on
    // Windows it can only ever fail, so do not pretend to try.
    #[cfg(not(windows))]
    if let Some(parent) = _path.parent() {
        let _ = fs::File::open(parent).and_then(|dir| dir.sync_all());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
        let root = std::env::temp_dir().join(format!(
            "reddb-file-rebootstrap-ready-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).unwrap();
        let data_path = root.join("main.rdb");
        let ready = ReplicaRebootstrapReadyMarker {
            pending_path: crate::layout::rebootstrap_pending_path(&data_path),
            checkpoint_lsn: 99,
            timeline: TimelineId(4),
        };

        write_rebootstrap_ready_marker(&data_path, &ready).unwrap();
        assert_eq!(read_rebootstrap_ready_marker(&data_path).unwrap(), ready);

        let bad = ReplicaRebootstrapReadyMarker {
            pending_path: root.join("other.rdb"),
            checkpoint_lsn: 99,
            timeline: TimelineId(4),
        };
        fs::write(
            crate::layout::rebootstrap_ready_marker_path(&data_path),
            encode_rebootstrap_ready_marker_json(&bad).unwrap(),
        )
        .unwrap();
        assert!(read_rebootstrap_ready_marker(&data_path).is_err());

        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn cleanup_rebootstrap_artifacts_removes_all_sidecars() {
        let root = std::env::temp_dir().join(format!(
            "reddb-file-rebootstrap-cleanup-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).unwrap();
        let data_path = root.join("main.rdb");
        let staging_root = crate::layout::rebootstrap_staging_root(&data_path);
        fs::create_dir_all(&staging_root).unwrap();
        fs::write(
            crate::layout::rebootstrap_pending_path(&data_path),
            b"pending",
        )
        .unwrap();
        fs::write(
            crate::layout::rebootstrap_ready_marker_path(&data_path),
            b"ready",
        )
        .unwrap();
        fs::write(
            crate::layout::rebootstrap_intent_log_path(&data_path),
            b"intent",
        )
        .unwrap();
        fs::write(
            crate::layout::rebootstrap_previous_path(&data_path),
            b"previous",
        )
        .unwrap();
        let previous_wal =
            crate::layout::unified_wal_path(&crate::layout::rebootstrap_previous_path(&data_path));
        fs::write(&previous_wal, b"previous wal").expect("write previous WAL");

        cleanup_rebootstrap_artifacts(&data_path);

        assert!(!staging_root.exists());
        assert!(!crate::layout::rebootstrap_pending_path(&data_path).exists());
        assert!(!crate::layout::rebootstrap_ready_marker_path(&data_path).exists());
        assert!(!crate::layout::rebootstrap_intent_log_path(&data_path).exists());
        assert!(!crate::layout::rebootstrap_previous_path(&data_path).exists());
        assert!(!previous_wal.exists());

        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn promote_rebootstrap_pending_database_swaps_pending_and_cleans_ready_state() {
        let root = std::env::temp_dir().join(format!(
            "reddb-file-rebootstrap-promote-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).unwrap();
        let data_path = root.join("main.rdb");
        fs::write(&data_path, b"old").unwrap();
        fs::write(crate::layout::unified_wal_path(&data_path), b"old wal")
            .expect("write active WAL");
        fs::write(crate::layout::rebootstrap_pending_path(&data_path), b"new").unwrap();
        fs::write(
            crate::layout::rebootstrap_ready_marker_path(&data_path),
            b"ready",
        )
        .unwrap();
        let staging_root = crate::layout::rebootstrap_staging_root(&data_path);
        fs::create_dir_all(&staging_root).unwrap();

        promote_rebootstrap_pending_database(&data_path).unwrap();

        assert_eq!(fs::read(&data_path).unwrap(), b"new");
        assert_eq!(
            fs::read(crate::layout::rebootstrap_previous_path(&data_path)).unwrap(),
            b"old"
        );
        assert_eq!(
            fs::read(crate::layout::unified_wal_path(
                &crate::layout::rebootstrap_previous_path(&data_path)
            ))
            .expect("read previous WAL"),
            b"old wal"
        );
        assert!(!crate::layout::unified_wal_path(&data_path).exists());
        assert!(!crate::layout::rebootstrap_pending_path(&data_path).exists());
        assert!(!crate::layout::rebootstrap_ready_marker_path(&data_path).exists());
        assert!(!staging_root.exists());

        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn an_unusable_copy_leaves_only_the_database() {
        let (root, data_path) = database_with_two_logs("unusable");
        let before = fs::read_dir(&root).expect("folder").count();
        for marker in [false, true] {
            let staging = crate::layout::rebootstrap_staging_root(&data_path);
            fs::create_dir_all(&staging).expect("create folder of the pieces");
            fs::write(staging.join("piece"), b"piece").expect("write piece");
            fs::write(crate::layout::rebootstrap_pending_path(&data_path), b"new")
                .expect("write copy");
            if marker {
                let path = crate::layout::rebootstrap_ready_marker_path(&data_path);
                fs::write(path, b"ready").expect("write marker");
            }

            discard_unusable_rebootstrap_copy(&data_path);

            assert_old_database(&data_path);
            assert_eq!(fs::read_dir(&root).expect("folder").count(), before);
        }
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn only_a_newer_copy_needs_an_update() {
        use crate::native_store::{encode_native_store_header, FOREIGN_KEY_SNAPSHOT_VERSION};
        let version_of = |version| version_of_newer_copy(&encode_native_store_header(version));

        assert_eq!(version_of(1000), Some(1000));
        for readable in 1..=FOREIGN_KEY_SNAPSHOT_VERSION {
            assert_eq!(version_of(readable), None);
        }
        // Damaged copies are fetched again.
        assert_eq!(version_of_newer_copy(b"RDST"), None);
        assert_eq!(version_of_newer_copy(&[0xff; 64]), None);
    }

    fn database_with_two_logs(name: &str) -> (PathBuf, PathBuf) {
        let root = std::env::temp_dir().join(format!(
            "reddb-file-rebootstrap-{name}-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).expect("create folder");
        let data_path = root.join("main.rdb");
        fs::write(&data_path, b"old").expect("write database");
        for (lane, log) in unified_wal_lanes(&data_path).take(2).enumerate() {
            fs::write(log, format!("old log {lane}")).expect("write log");
        }
        (root, data_path)
    }

    fn assert_old_database(data_path: &Path) {
        assert_eq!(fs::read(data_path).expect("read database"), b"old");
        let logs: Vec<_> = unified_wal_lanes(data_path).map(fs::read).collect();
        assert_eq!(logs[0].as_deref().expect("first log"), b"old log 0");
        assert_eq!(logs[1].as_deref().expect("second log"), b"old log 1");
        assert!(logs[2..].iter().all(|log| log.is_err()));
    }

    #[test]
    fn a_promotion_without_a_pending_copy_leaves_the_database_in_place() {
        let (root, data_path) = database_with_two_logs("no-pending");

        promote_rebootstrap_pending_database(&data_path).expect_err("no pending copy");

        assert_old_database(&data_path);
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn undo_puts_the_previous_database_and_all_its_logs_back() {
        let (root, data_path) = database_with_two_logs("undo");
        fs::write(crate::layout::rebootstrap_pending_path(&data_path), b"new").expect("write copy");
        fs::write(
            crate::layout::rebootstrap_ready_marker_path(&data_path),
            b"ready",
        )
        .expect("write marker");

        promote_rebootstrap_pending_database(&data_path).expect("promote");
        assert_eq!(fs::read(&data_path).expect("read copy"), b"new");
        assert!(unified_wal_lanes(&data_path).all(|log| !log.exists()));

        // The copy wrote more logs than the old database has.
        for log in unified_wal_lanes(&data_path).take(3) {
            fs::write(log, b"log of the copy").expect("write log of the copy");
        }
        undo_rebootstrap_promotion(&data_path).expect("undo");

        assert_old_database(&data_path);
        assert!(!crate::layout::rebootstrap_previous_path(&data_path).exists());
        let _ = fs::remove_dir_all(root);
    }
}
