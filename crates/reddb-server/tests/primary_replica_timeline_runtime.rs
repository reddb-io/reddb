use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, ExitCode};

use reddb_server::serde_json;
use reddb_server::{RedDBOptions, RedDBRuntime, ReplicationConfig, StorageDeployPreset};

#[path = "support/primary_replica_file.rs"]
mod primary_replica_file;

const TIMELINE_CRASH_CHILD_ENV: &str = "REDDB_PRIMARY_REPLICA_TIMELINE_RUNTIME_CRASH_CHILD";
const TIMELINE_CRASH_DATA_PATH_ENV: &str = "REDDB_PRIMARY_REPLICA_TIMELINE_RUNTIME_CRASH_DATA_PATH";
const PRIMARY_REPLICA_CRASH_ENV: &str = "REDDB_PRIMARY_REPLICA_CRASH_AT";

fn pr_options(path: &Path) -> RedDBOptions {
    RedDBOptions::persistent(path)
        .with_storage_profile(StorageDeployPreset::PrimaryReplicaDev.selection())
        .expect("native replication profile")
}

#[test]
fn corrupt_replication_timeline_preserves_standalone_cold_reads() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("database.rdb");
    let corrupt = hex::encode(b"invalid replication timeline");
    {
        let writer = RedDBRuntime::with_options(pr_options(&path)).unwrap();
        writer
            .execute_query("INSERT INTO inspection_items (id, name) VALUES (1, 'preserved')")
            .unwrap();
        writer
            .db()
            .store()
            .try_set_storage_metadata(
                "replication.timeline",
                &serde_json::Value::String(corrupt.clone()),
            )
            .unwrap();
        writer.flush().unwrap();
    }
    assert!(RedDBRuntime::with_options(
        pr_options(&path).with_replication(ReplicationConfig::primary())
    )
    .is_err());
    let reader = RedDBRuntime::with_options(pr_options(&path).with_read_only(true)).unwrap();
    let row = reader
        .execute_query("SELECT name FROM inspection_items WHERE id = 1")
        .unwrap();
    assert_eq!(row.result.len(), 1);
    assert_eq!(
        row.result.records[0].get("name").and_then(|v| v.as_text()),
        Some("preserved")
    );
    assert_eq!(
        reader
            .db()
            .store()
            .try_get_storage_metadata("replication.timeline")
            .unwrap()
            .unwrap()
            .as_text(),
        Some(corrupt.as_str())
    );
}

#[test]
fn cold_primary_rejects_unrelated_slot_history_without_overwriting_it() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("database.rdb");
    let mut foreign = reddb_file::ReplicationSlotCatalog::new(reddb_file::TimelineId(99));
    foreign
        .upsert(reddb_file::ReplicationSlot::new(
            "foreign",
            foreign.timeline,
            0,
        ))
        .unwrap();
    let encoded = hex::encode(foreign.encode().unwrap());
    {
        let rt = RedDBRuntime::with_options(pr_options(&path)).unwrap();
        rt.execute_query("INSERT INTO preserved_items (id, name) VALUES (1, 'preserved')")
            .unwrap();
        rt.db()
            .store()
            .try_set_storage_metadata(
                "replication.slots",
                &serde_json::Value::String(encoded.clone()),
            )
            .unwrap();
        rt.flush().unwrap();
        let before = rt.primary_replica_timeline_history().unwrap();
        assert_eq!(before, Some(reddb_file::TimelineHistory::new(0)));
        let err = rt
            .record_failover_timeline_promotion("candidate", 0)
            .unwrap_err();
        assert!(
            err.to_string().contains("outside the promotion history"),
            "{err}"
        );
        assert_eq!(rt.primary_replica_timeline_history().unwrap(), before);
    }
    let err = RedDBRuntime::with_options(
        pr_options(&path).with_replication(ReplicationConfig::primary()),
    )
    .err()
    .unwrap();
    assert!(
        err.to_string()
            .contains("outside the current timeline history"),
        "{err}"
    );
    let reader = RedDBRuntime::with_options(pr_options(&path).with_read_only(true)).unwrap();
    assert_eq!(
        reader
            .db()
            .store()
            .try_get_storage_metadata("replication.slots")
            .unwrap()
            .unwrap()
            .as_text(),
        Some(encoded.as_str())
    );
    assert_eq!(
        reader
            .execute_query("SELECT name FROM preserved_items WHERE id = 1")
            .unwrap()
            .result
            .len(),
        1
    );
}

#[test]
fn promoted_checkpoint_preserves_shared_slots_and_invalidates_divergent_acks() {
    let dir = tempfile::tempdir().unwrap();
    let source_path = dir.path().join("source.rdb");
    let promoted_path = dir.path().join("promoted.rdb");
    let source = RedDBRuntime::with_options(
        pr_options(&source_path).with_replication(ReplicationConfig::primary()),
    )
    .unwrap();
    source
        .execute_query("INSERT INTO promotion_items (id, name) VALUES (1, 'shared-first')")
        .unwrap();
    let shared_slot_lsn = source.primary_logical_head_lsn();
    source
        .execute_query("INSERT INTO promotion_items (id, name) VALUES (2, 'shared-second')")
        .unwrap();
    let manifest = source
        .create_primary_replica_basebackup(64 * 1024)
        .unwrap()
        .unwrap();
    let source_plan = source.primary_replica_file_plan().unwrap();
    let fork_lsn = source
        .materialize_primary_replica_basebackup_snapshot(
            &manifest,
            source_plan.basebackup_dir(),
            &promoted_path,
        )
        .unwrap();
    let divergent_bookmark = source
        .execute_query("INSERT INTO promotion_items (id, name) VALUES (3, 'old-branch-only')")
        .unwrap()
        .bookmark
        .unwrap();
    let divergent_lsn = source.primary_logical_head_lsn();
    assert!(shared_slot_lsn < fork_lsn && fork_lsn < divergent_lsn);
    source.flush().unwrap();
    drop(source);

    let mut inherited = reddb_file::ReplicationSlotCatalog::new(reddb_file::TimelineId(1));
    for (id, lsn) in [("shared", shared_slot_lsn), ("divergent", divergent_lsn)] {
        inherited
            .upsert(reddb_file::ReplicationSlot::new(
                id,
                inherited.timeline,
                lsn,
            ))
            .unwrap();
    }
    let catalog_path =
        reddb_server::replication::primary::PrimaryReplication::slot_catalog_path_for(
            &promoted_path,
        );
    {
        let candidate = RedDBRuntime::with_options(pr_options(&promoted_path)).unwrap();
        candidate
            .record_failover_timeline_promotion("candidate", fork_lsn)
            .unwrap();
        candidate
            .db()
            .store()
            .try_set_storage_metadata(
                "replication.slots",
                &serde_json::Value::String(hex::encode(inherited.encode().unwrap())),
            )
            .unwrap();
        candidate.flush().unwrap();
    }

    for new_id in [4, 5] {
        let promoted = RedDBRuntime::with_options(
            pr_options(&promoted_path).with_replication(ReplicationConfig::primary().with_term(2)),
        )
        .unwrap();
        let catalog = promoted.primary_replica_slot_catalog().unwrap().unwrap();
        assert_eq!(catalog.timeline, reddb_file::TimelineId(2));
        let shared = catalog
            .slots
            .iter()
            .find(|s| s.replica_id == "shared")
            .unwrap();
        assert!(
            shared.active
                && shared.restart_lsn == shared_slot_lsn
                && shared.confirmed_lsn() == shared_slot_lsn
        );
        let divergent = catalog
            .slots
            .iter()
            .find(|s| s.replica_id == "divergent")
            .unwrap();
        assert!(!divergent.active);
        assert_eq!(
            divergent.invalidation_reason,
            Some(reddb_file::ReplicationSlotInvalidationCause::WalRemoved)
        );
        assert!(catalog.slots.iter().all(|s| s.timeline == catalog.timeline));
        assert_eq!(
            promoted
                .primary_replica_wal_retention_plan()
                .unwrap()
                .unwrap()
                .oldest_required_lsn,
            Some(shared_slot_lsn)
        );
        for id in [1, 2, 3] {
            assert_eq!(
                promoted
                    .execute_query(&format!("SELECT name FROM promotion_items WHERE id = {id}"))
                    .unwrap()
                    .result
                    .len(),
                usize::from(id != 3)
            );
        }
        let committed = promoted
            .execute_query(&format!(
                "INSERT INTO promotion_items (id, name) VALUES ({new_id}, 'promoted')"
            ))
            .unwrap();
        assert!(promoted.primary_logical_head_lsn() >= divergent_lsn);
        let mut session = promoted.causal_session();
        session.inject_bookmark(&divergent_bookmark).unwrap();
        assert!(session
            .execute_query("SELECT name FROM promotion_items WHERE id = 3")
            .unwrap_err()
            .to_string()
            .contains("term"));
        session
            .inject_bookmark(&committed.bookmark.unwrap())
            .unwrap();
        let row = session
            .execute_query(&format!(
                "SELECT name FROM promotion_items WHERE id = {new_id}"
            ))
            .unwrap();
        assert_eq!(
            row.result.records[0].get("name").and_then(|v| v.as_text()),
            Some("promoted")
        );
        promoted.flush().unwrap();
    }
    assert!(!catalog_path.exists());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn causal_cte_waits_for_replica_replay_before_taking_a_snapshot() {
    use reddb_server::grpc::RedDBGrpcServer;
    use reddb_server::replication::CausalBookmark;
    use std::net::TcpListener;
    use std::time::Duration;

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = listener.local_addr().unwrap().to_string();
    let dir = tempfile::tempdir().unwrap();
    let replica_path = dir.path().join("replica.rdb");
    let (primary, replica, token) = tokio::task::spawn_blocking(move || {
        let primary = RedDBRuntime::with_options(
            RedDBOptions::in_memory().with_replication(ReplicationConfig::primary().with_term(7)),
        )
        .unwrap();
        primary
            .execute_query("CREATE TABLE causal_items (id INT PRIMARY KEY, name TEXT)")
            .unwrap();
        let token = primary
            .execute_query("INSERT INTO causal_items (id, name) VALUES (1, 'replayed')")
            .unwrap()
            .bookmark
            .unwrap();
        let options = RedDBOptions::persistent(replica_path);
        RedDBRuntime::with_options(options.clone())
            .unwrap()
            .flush()
            .unwrap();
        let replica = RedDBRuntime::with_options(
            options.with_replication(ReplicationConfig::replica(endpoint).with_term(7)),
        )
        .unwrap();
        (primary, replica, token)
    })
    .await
    .unwrap();
    let bookmark = CausalBookmark::decode(&token).unwrap();
    assert!(replica
        .wait_for_bookmark(&bookmark, Duration::from_millis(20))
        .unwrap_err()
        .to_string()
        .contains("timed out"));

    let (started, start_signal) = tokio::sync::oneshot::channel();
    let (complete, mut result) = tokio::sync::oneshot::channel();
    let mut session = replica.causal_session();
    session.inject_bookmark(&token).unwrap();
    let reader = tokio::task::spawn_blocking(move || {
        started.send(()).unwrap();
        let _ = complete.send(session.execute_query(
            "WITH items AS (SELECT name FROM causal_items WHERE id = 1) SELECT name FROM items",
        ));
    });
    start_signal.await.unwrap();
    assert!(tokio::time::timeout(Duration::from_millis(80), &mut result)
        .await
        .is_err());

    let service = tokio::spawn(async move {
        RedDBGrpcServer::new(primary)
            .serve_on(listener)
            .await
            .unwrap();
    });
    let rows = tokio::time::timeout(Duration::from_secs(8), result)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(rows.result.records.len(), 1);
    assert_eq!(
        rows.result.records[0].get("name").and_then(|v| v.as_text()),
        Some("replayed")
    );
    reader.await.unwrap();

    assert!(replica
        .wait_for_bookmark(&CausalBookmark::new(bookmark.term(), 0), Duration::ZERO)
        .unwrap_err()
        .to_string()
        .contains("precedes verified WAL"));
    assert!(replica
        .wait_for_bookmark(
            &CausalBookmark::new(bookmark.term() - 1, bookmark.commit_lsn()),
            Duration::ZERO
        )
        .unwrap_err()
        .to_string()
        .contains("term"));
    service.abort();
}

#[test]
fn causal_reads_reject_a_pinned_snapshot_and_allow_read_committed() {
    let rt = RedDBRuntime::with_options(RedDBOptions::in_memory()).unwrap();
    let mut session = rt.causal_session();
    session
        .execute_query("INSERT INTO causal_items (id, name) VALUES (1, 'committed')")
        .unwrap();
    assert!(session.bookmark_token().is_some());

    session
        .execute_query("BEGIN ISOLATION LEVEL REPEATABLE READ")
        .unwrap();
    let err = session
        .execute_query("SELECT name FROM causal_items WHERE id = 1")
        .unwrap_err();
    assert!(err.to_string().contains("fresh snapshot"), "{err}");
    session.execute_query("ROLLBACK").unwrap();

    session
        .execute_query("BEGIN ISOLATION LEVEL READ COMMITTED")
        .unwrap();
    assert_eq!(
        session
            .execute_query("SELECT name FROM causal_items WHERE id = 1")
            .unwrap()
            .result
            .len(),
        1
    );
    session.execute_query("COMMIT").unwrap();
}

#[test]
fn runtime_persists_timeline_history_for_failover_promotion() {
    let data_path = primary_replica_file::temp_data_path("primary_replica_timeline_history");
    primary_replica_file::cleanup(&data_path);
    let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&data_path)).unwrap();
    let promoted = rt
        .record_failover_timeline_promotion("replica-a", 42)
        .unwrap();
    assert_eq!(promoted.current(), Some(reddb_file::TimelineId(2)));
    assert_eq!(promoted.ancestor_lsn(reddb_file::TimelineId(2)), Some(42));
    assert!(!rt.primary_replica_timeline_history_path().unwrap().exists());
    let from_disk = rt.primary_replica_timeline_history().unwrap().unwrap();
    assert_eq!(from_disk.current(), Some(reddb_file::TimelineId(2)));
    assert_eq!(from_disk.ancestor_lsn(reddb_file::TimelineId(2)), Some(42));
    assert_eq!(from_disk.entries[1].reason, "promote replica-a");
    primary_replica_file::cleanup(&data_path);
}

#[test]
fn runtime_appends_timeline_history_for_second_failover_promotion() {
    let data_path =
        primary_replica_file::temp_data_path("primary_replica_timeline_second_promotion");
    primary_replica_file::cleanup(&data_path);
    let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&data_path)).unwrap();
    rt.record_failover_timeline_promotion("replica-a", 42)
        .unwrap();
    let promoted = rt
        .record_failover_timeline_promotion("replica-b", 77)
        .unwrap();
    assert_eq!(promoted.current(), Some(reddb_file::TimelineId(3)));
    assert_eq!(promoted.ancestor_lsn(reddb_file::TimelineId(2)), Some(42));
    assert_eq!(promoted.ancestor_lsn(reddb_file::TimelineId(3)), Some(77));
    let chain = promoted
        .descendant_chain_from(reddb_file::TimelineId(1))
        .unwrap();
    assert_eq!(chain.len(), 2);
    assert_eq!(
        (chain[0].timeline, chain[1].timeline),
        (reddb_file::TimelineId(2), reddb_file::TimelineId(3))
    );
    assert!(!rt.primary_replica_timeline_history_path().unwrap().exists());
    let from_disk = rt.primary_replica_timeline_history().unwrap().unwrap();
    assert_eq!(from_disk.current(), Some(reddb_file::TimelineId(3)));
    assert_eq!(from_disk.ancestor_lsn(reddb_file::TimelineId(2)), Some(42));
    assert_eq!(from_disk.ancestor_lsn(reddb_file::TimelineId(3)), Some(77));
    assert_eq!(
        (
            from_disk.entries[1].reason.as_str(),
            from_disk.entries[2].reason.as_str()
        ),
        ("promote replica-a", "promote replica-b")
    );
    primary_replica_file::cleanup(&data_path);
}

#[test]
fn runtime_timeline_promotion_survives_atomic_crash_points() {
    if std::env::var(TIMELINE_CRASH_CHILD_ENV).ok().as_deref() == Some("1") {
        return;
    }
    for point in [
        "timeline_before_wal",
        "timeline_after_wal",
        "timeline_after_sync",
    ] {
        let data_path = primary_replica_file::temp_data_path(&format!(
            "primary_replica_timeline_crash_{point}"
        ));
        primary_replica_file::cleanup(&data_path);
        let initial = {
            let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&data_path)).unwrap();
            rt.record_failover_timeline_promotion("replica-a", 42)
                .unwrap();
            rt.primary_replica_timeline_history().unwrap().unwrap()
        };
        let child = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "runtime_timeline_promotion_crash_child",
                "--nocapture",
            ])
            .env(TIMELINE_CRASH_CHILD_ENV, "1")
            .env(TIMELINE_CRASH_DATA_PATH_ENV, &data_path)
            .env(PRIMARY_REPLICA_CRASH_ENV, point)
            .status()
            .unwrap();
        assert_eq!(child.code(), Some(173), "point={point}");
        let recovered = RedDBRuntime::with_options(RedDBOptions::persistent(&data_path)).unwrap();
        let history = recovered
            .primary_replica_timeline_history()
            .unwrap()
            .unwrap();
        if point == "timeline_after_sync" {
            assert_eq!(history.current(), Some(reddb_file::TimelineId(3)));
        }
        assert!(matches!(
            history.current(),
            Some(reddb_file::TimelineId(2)) | Some(reddb_file::TimelineId(3))
        ));
        if history.current() == Some(reddb_file::TimelineId(2)) {
            assert_eq!(history, initial);
        } else {
            assert_eq!(history.ancestor_lsn(reddb_file::TimelineId(3)), Some(77));
            assert_eq!(history.entries[2].reason, "promote replica-b");
        }
        drop(recovered);
        primary_replica_file::cleanup(&data_path);
    }
}

#[test]
fn runtime_timeline_promotion_crash_child() -> ExitCode {
    if std::env::var(TIMELINE_CRASH_CHILD_ENV).ok().as_deref() != Some("1") {
        return ExitCode::SUCCESS;
    }
    let data_path = PathBuf::from(std::env::var(TIMELINE_CRASH_DATA_PATH_ENV).unwrap());
    let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&data_path)).unwrap();
    let _ = rt.record_failover_timeline_promotion("replica-b", 77);
    ExitCode::from(1)
}

#[test]
fn runtime_persists_rejoin_plan_from_timeline_history_chain() {
    let data_path = primary_replica_file::temp_data_path("primary_replica_rejoin_plan");
    primary_replica_file::cleanup(&data_path);
    let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&data_path)).unwrap();
    rt.record_failover_timeline_promotion("replica-a", 42)
        .unwrap();
    rt.record_failover_timeline_promotion("replica-b", 77)
        .unwrap();
    assert_eq!(
        rt.persist_primary_replica_rejoin_plan(reddb_file::TimelineId(1), 60, 40)
            .unwrap()
            .unwrap(),
        reddb_file::RejoinDecision::Rewind {
            target_timeline: reddb_file::TimelineId(3),
            rewind_to_lsn: 42,
        }
    );
    for (key, needle) in [
        ("replication.state", "rejoin_rewind_required"),
        ("replication.rejoin_node_timeline", "1"),
        ("replication.rejoin_target_timeline", "3"),
        ("replication.rejoin_rewind_to_lsn", "42"),
        ("replication.rejoin_rewind_confirmed_lsn", "0"),
        ("replication.rejoin_rewind_confirmed_timeline", "0"),
    ] {
        assert!(
            primary_replica_file::show_config_value(&rt, key).contains(needle),
            "{key}"
        );
    }
    primary_replica_file::cleanup(&data_path);
}

#[test]
fn runtime_failover_promotion_fails_closed_on_corrupt_timeline_history() {
    let data_path = primary_replica_file::temp_data_path("primary_replica_timeline_corrupt");
    primary_replica_file::cleanup(&data_path);
    let rt = RedDBRuntime::with_options(RedDBOptions::persistent(&data_path)).unwrap();
    let path = rt.primary_replica_timeline_history_path().unwrap();
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).unwrap();
    }
    fs::write(&path, b"corrupt timeline history").unwrap();
    let msg = rt
        .record_failover_timeline_promotion("replica-a", 42)
        .unwrap_err()
        .to_string();
    assert!(
        msg.contains("timeline") || msg.contains("checksum") || msg.contains("invalid"),
        "{msg}"
    );
    assert_eq!(fs::read(&path).unwrap(), b"corrupt timeline history");
    primary_replica_file::cleanup(&data_path);
}
