//! A torn catalog write while a primary is giving up its role. The child
//! isolates the pager fault and exits without a clean shutdown or another cut.
use super::handoff;
use crate::replication::cdc::ChangeRecord;
use crate::replication::logical::{ApplyMode, LogicalChangeApplier};
use crate::replication::ReplicationConfig;
use crate::runtime::{impl_replica_loop, index_store::MutationTestPhase, write_gate::WriteKind};
use crate::storage::{RedDB, StorageDeployPreset};
use crate::{RedDBError, RedDBOptions, RedDBRuntime};
use std::path::Path;
use std::process::Command;
use std::sync::{mpsc, Arc};
use std::time::{Duration, Instant};

const CHILD: &str = "REDDB_TEST_CHECKPOINT_DEMOTION_DIR";
const PEER: &str = "127.0.0.1:1";
const WAIT: Duration = Duration::from_secs(5);

fn open(dir: &Path, file: &str, role: ReplicationConfig, create: bool) -> RedDBRuntime {
    let path = dir.join(file);
    assert!(create || path.is_file(), "missing original {file}");
    let mut options = RedDBOptions::persistent(path)
        .with_storage_profile(StorageDeployPreset::PrimaryReplicaDev.selection())
        .expect("paged profile")
        .with_replication(role)
        .with_background_work(false)
        .with_replica_loop_enabled(false);
    options.create_if_missing = create;
    options.force_create = false;
    RedDB::with_disk_residency_for_qualification(|| RedDBRuntime::with_options(options))
        .unwrap_or_else(|error| panic!("open {file}: {error}"))
}

fn exercise(dir: &Path) {
    let primary = open(dir, "former.rdb", ReplicationConfig::primary(), true);
    let replica = open(dir, "peer.rdb", ReplicationConfig::replica(PEER), true);
    let applier = LogicalChangeApplier::new(0);
    let replay = || {
        let log = primary.primary_replication().expect("primary log");
        let records = log.wal_buffer.read_since(applier.last_applied_lsn(), 33);
        assert!(
            (1..=32).contains(&records.len()),
            "missing or excessive WAL"
        );
        for (_, bytes) in records {
            let record = ChangeRecord::decode(&bytes).expect("record");
            applier
                .apply(&replica.db(), &record, ApplyMode::Replica)
                .expect("apply");
            impl_replica_loop::sync_replicated_change_aux_state(&replica, &record);
        }
        assert_eq!(
            applier.last_applied_lsn(),
            primary.primary_logical_head_lsn()
        );
    };
    primary
        .execute_query("CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER)")
        .unwrap();
    let mut replies = handoff::Replies::default();
    assert!(replies.send(&primary, "INSERT INTO t (id,n) VALUES (1,10),(2,20)", 2));
    replay();
    primary.checkpoint().expect("baseline");
    assert!(replies.send(&primary, "UPDATE t SET n=11 WHERE id=1", 1));
    assert!(replies.send(&primary, "INSERT INTO t (id,n) VALUES (3,30)", 1));
    replay();
    replica
        .checkpoint()
        .expect("persist the acknowledged prefix");
    println!(
        "RESULT checkpoint prefix applied={}",
        applier.last_applied_lsn()
    );
    drop(replica);

    let term = primary.current_replication_term();
    let cursor = primary.config_u64("replication.last_applied_lsn", 0);
    let (held, holding) = mpsc::channel();
    let (fenced, changed) = mpsc::channel();
    let (release, proceed) = mpsc::channel();
    let store = primary.db().store();
    let contended = Arc::clone(&store);
    primary
        .index_store_ref()
        .set_mutation_test_hook(Some(Arc::new(move |_, phase| {
            if phase == MutationTestPhase::DemotionFenced {
                // This is the demotion thread, just before prepare_demotion_undo
                // takes this same lock to persist the pending marker.
                assert!(contended.vault_publication_lock.try_lock().is_none());
                fenced.send(()).unwrap();
            }
        })));
    std::env::set_var("REDDB_TEST_CATALOG_HOME_IO_PREFIX", "17");
    std::thread::scope(|scope| {
        let node = &primary;
        let save = scope.spawn(move || {
            crate::storage::unified::store::set_checkpoint_hook(move || {
                assert!(store.vault_publication_lock.is_owned_by_current_thread());
                held.send(()).unwrap();
                proceed.recv_timeout(WAIT).expect("release checkpoint");
            });
            node.checkpoint()
        });
        holding
            .recv_timeout(WAIT)
            .expect("checkpoint holds publication");
        let demotion = scope.spawn(|| primary.demote_to_replica_in_process(PEER.into(), term + 1));
        changed
            .recv_timeout(WAIT)
            .expect("demotion contends with checkpoint");
        assert!(!save.is_finished() && !demotion.is_finished());
        assert!(matches!(primary.write_gate().check(WriteKind::Dml),
            Err(RedDBError::ReadOnly(reason)) if reason.contains("nothing was stored")));
        println!("RESULT checkpoint held=true demotion_contended=true admission=refused");
        // A statement may wait for checkpoint admission before reaching
        // the write gate. Let the cut finish before waiting for its reply.
        release.send(()).unwrap();
        assert!(!replies.send(&primary, "INSERT INTO t (id,n) VALUES (4,40)", 1));
        let error = save.join().unwrap().expect_err("catalog write must fail");
        assert!(
            error.to_string().contains("injected pager disk full"),
            "{error}"
        );
        let error = demotion.join().unwrap().expect_err("marker must fail");
        assert!(
            matches!(&error, RedDBError::Internal(reason)
            if reason.starts_with("failed to persist primary demotion:") && reason.contains("reopen")),
            "{error}"
        );
        println!("RESULT checkpoint catalog_prefix=17 disk_full=true marker_refused=true");
    });
    primary.index_store_ref().set_mutation_test_hook(None);
    assert!(primary.is_replica() && primary.primary_replication().is_none());
    assert_eq!(primary.current_replication_term(), term);
    assert_eq!(primary.current_durable_logical_lsn(), cursor);
    assert!(primary
        .db()
        .store()
        .try_get_config("replication.demotion_pending")
        .expect("read the failed marker")
        .is_none());
    assert!(!replies.send(&primary, "UPDATE t SET n=99 WHERE id=2", 1));
    assert!(!replies.incomplete());
    assert_eq!(
        (
            replies.attempted_rows,
            replies.acknowledged,
            replies.refused
        ),
        (6, 3, 2)
    );
    println!("RESULT checkpoint term={term} cursor={cursor} client={replies:?}");
    std::process::exit(73);
}

#[test]
fn disk_full_checkpoint_during_demotion() {
    if let Some(dir) = std::env::var_os(CHILD) {
        return exercise(Path::new(&dir));
    }
    let dir = tempfile::tempdir().unwrap();
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "runtime::access_rules::checkpoint_demotion::disk_full_checkpoint_during_demotion",
            "--nocapture",
        ])
        .env(CHILD, dir.path())
        .env_remove("REDDB_TEST_CATALOG_HOME_IO_PREFIX")
        .spawn()
        .expect("run fault child");
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut status = None;
    for _ in 0..301 {
        status = child.try_wait().expect("check child");
        if status.is_some() || Instant::now() >= deadline {
            break;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    let status = status.unwrap_or_else(|| {
        let _ = child.kill();
        let _ = child.wait();
        panic!("checkpoint or demotion did not finish");
    });
    assert_eq!(
        status.code(),
        Some(73),
        "missing fault or incomplete ledger"
    );
    println!("RESULT checkpoint child_exit=73");

    // The pending marker failed before term adoption. Recover the original
    // files in isolation, with no new snapshot, pull loop or file creation.
    let read = |file, role| {
        let node = open(dir.path(), file, role, false);
        let result = node
            .execute_query("SELECT id,n FROM t LIMIT 4")
            .expect("offline scan");
        let mut rows: Vec<_> = result
            .result
            .records
            .iter()
            .map(|row| {
                let cell = |key| {
                    row.get(key)
                        .and_then(handoff::integer)
                        .expect("integer cell")
                };
                (cell("id"), cell("n"))
            })
            .collect();
        rows.sort_unstable();
        println!("RESULT checkpoint offline {file} rows={rows:?}");
        rows
    };
    let former = read("former.rdb", ReplicationConfig::primary());
    let peer = read("peer.rdb", ReplicationConfig::replica(PEER));
    assert_eq!(former, [(1, 11), (2, 20), (3, 30)]);
    assert_eq!(peer, former);
}
