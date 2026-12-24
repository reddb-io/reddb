use std::io::Read;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc, Mutex};

use reddb_server::replication::ReplicationConfig;
use reddb_server::storage::backend::{BackendError, LocalBackend, RemoteBackend};
use reddb_server::storage::wal::PointInTimeRecovery;
use reddb_server::{RedDBOptions, RedDBRuntime};

struct SplitSnapshotBackend {
    started: Mutex<Option<mpsc::Sender<()>>>,
    resume: Mutex<mpsc::Receiver<()>>,
    split_once: AtomicBool,
}

impl RemoteBackend for SplitSnapshotBackend {
    fn name(&self) -> &str {
        "split-snapshot"
    }

    fn download(&self, remote_key: &str, local_path: &Path) -> Result<bool, BackendError> {
        LocalBackend.download(remote_key, local_path)
    }

    fn upload(&self, local_path: &Path, remote_key: &str) -> Result<(), BackendError> {
        if reddb_file::is_archived_snapshot_key(remote_key)
            && !self.split_once.swap(true, Ordering::AcqRel)
        {
            let mut source = std::fs::File::open(local_path)
                .map_err(|error| BackendError::Transport(error.to_string()))?;
            let length = source
                .metadata()
                .map_err(|error| BackendError::Transport(error.to_string()))?
                .len();
            let destination = Path::new(remote_key);
            if let Some(parent) = destination.parent() {
                std::fs::create_dir_all(parent)
                    .map_err(|error| BackendError::Transport(error.to_string()))?;
            }
            let mut output = std::fs::File::create(destination)
                .map_err(|error| BackendError::Transport(error.to_string()))?;
            std::io::copy(&mut Read::by_ref(&mut source).take(length / 2), &mut output)
                .map_err(|error| BackendError::Transport(error.to_string()))?;
            if let Some(started) = self.started.lock().expect("started lock").take() {
                started
                    .send(())
                    .map_err(|error| BackendError::Transport(error.to_string()))?;
            }
            self.resume
                .lock()
                .expect("resume lock")
                .recv()
                .map_err(|error| BackendError::Transport(error.to_string()))?;
            std::io::copy(&mut source, &mut output)
                .map_err(|error| BackendError::Transport(error.to_string()))?;
            output
                .sync_all()
                .map_err(|error| BackendError::Transport(error.to_string()))?;
            return Ok(());
        }
        LocalBackend.upload(local_path, remote_key)
    }

    fn exists(&self, remote_key: &str) -> Result<bool, BackendError> {
        LocalBackend.exists(remote_key)
    }

    fn delete(&self, remote_key: &str) -> Result<(), BackendError> {
        LocalBackend.delete(remote_key)
    }

    fn list(&self, prefix: &str) -> Result<Vec<String>, BackendError> {
        LocalBackend.list(prefix)
    }
}

#[test]
fn populated_single_file_backup_restores_into_an_independent_store() {
    let directory = tempfile::tempdir().expect("private synthetic test directory");
    let source = directory.path().join("source").join("data.rdb");
    std::fs::create_dir_all(source.parent().unwrap()).unwrap();
    let remote = directory.path().join("remote");
    let snapshots = format!("{}/", remote.join("snapshots").display());
    let wal = format!("{}/", remote.join("wal").display());
    let backend = Arc::new(LocalBackend);
    let options = RedDBOptions::persistent(&source)
        .with_remote_backend(backend.clone(), remote.join("head.rdb").to_string_lossy())
        .with_metadata("red.config.backup.snapshot_prefix", &snapshots)
        .with_metadata("red.config.wal.archive.prefix", &wal)
        .with_metadata(
            "red.config.backup.head_key",
            remote.join("HEAD.json").to_string_lossy(),
        );
    let runtime = RedDBRuntime::with_options(options).expect("source runtime");
    for id in 0..25 {
        runtime
            .execute_query(&format!(
                "INSERT INTO backup_rows (id, name) VALUES ({id}, 'row-{id}')"
            ))
            .expect("synthetic row");
    }
    let expected = runtime
        .execute_query("SELECT id, name FROM backup_rows ORDER BY id")
        .expect("source readback")
        .result;
    assert_eq!(expected.len(), 25);
    let backup = runtime.trigger_backup().expect("runtime backup");
    assert!(backup.uploaded, "backup must reach the configured backend");
    let destination = directory.path().join("independent").join("data.rdb");
    std::fs::create_dir_all(destination.parent().unwrap()).unwrap();
    let recovery = PointInTimeRecovery::new(backend, &snapshots, &wal);
    recovery
        .restore_to(0, &destination)
        .expect("independent restore");
    let restored_options = RedDBOptions::persistent(&destination);
    let restored = RedDBRuntime::with_options(restored_options).expect("restored runtime");
    let actual = restored
        .execute_query("SELECT id, name FROM backup_rows ORDER BY id")
        .expect("restored readback")
        .result;
    let rows = |result: &reddb_server::storage::query::unified::UnifiedResult| {
        result
            .records
            .iter()
            .map(|record| (record.get("id").cloned(), record.get("name").cloned()))
            .collect::<Vec<_>>()
    };
    assert_eq!(
        rows(&actual),
        rows(&expected),
        "all populated single-file rows must survive backup/restore"
    );
}

#[test]
fn concurrent_update_ddl_and_vacuum_leave_a_restorable_backup_cut() {
    let directory = tempfile::tempdir().expect("private concurrent backup directory");
    let source = directory.path().join("source").join("data.rdb");
    std::fs::create_dir_all(source.parent().unwrap()).unwrap();
    let remote = directory.path().join("remote");
    let snapshots = format!("{}/", remote.join("snapshots").display());
    let wal = format!("{}/", remote.join("wal").display());
    let (started_tx, started_rx) = mpsc::channel();
    let (resume_tx, resume_rx) = mpsc::channel();
    let backend: Arc<dyn RemoteBackend> = Arc::new(SplitSnapshotBackend {
        started: Mutex::new(Some(started_tx)),
        resume: Mutex::new(resume_rx),
        split_once: AtomicBool::new(false),
    });
    let options = RedDBOptions::persistent(&source)
        .with_remote_backend(backend.clone(), remote.join("head.rdb").to_string_lossy())
        .with_metadata("red.config.backup.snapshot_prefix", &snapshots)
        .with_metadata("red.config.wal.archive.prefix", &wal)
        .with_metadata(
            "red.config.backup.head_key",
            remote.join("HEAD.json").to_string_lossy(),
        );
    let runtime = RedDBRuntime::with_options(options).expect("source runtime");
    runtime
        .execute_query("SET CONFIG runtime.mvcc.autovacuum.enabled = false")
        .expect("deterministic vacuum");
    runtime
        .execute_query("CREATE TABLE backup_cut (id INT, generation INT, payload TEXT)")
        .expect("table");
    runtime
        .execute_query("CREATE UNIQUE INDEX backup_cut_id ON backup_cut (id) USING HASH")
        .expect("hash index");
    runtime
        .execute_query("CREATE INDEX backup_cut_generation ON backup_cut (generation) USING BTREE")
        .expect("btree index");
    for id in 0..128 {
        runtime
            .execute_query(&format!(
                "INSERT INTO backup_cut (id,generation,payload) VALUES ({id},1,'baseline-{id}')"
            ))
            .expect("baseline row");
    }

    std::thread::scope(|scope| {
        let backup = scope.spawn(|| runtime.trigger_backup());
        started_rx
            .recv_timeout(std::time::Duration::from_secs(30))
            .expect("snapshot upload reached its midpoint");
        let update = runtime.execute_query("UPDATE backup_cut SET generation = 2");
        let ddl = runtime.execute_query("ALTER TABLE backup_cut ADD COLUMN during_backup TEXT");
        let vacuum = runtime.execute_query("VACUUM backup_cut");
        let checkpoint = runtime.checkpoint();
        resume_tx.send(()).expect("finish snapshot upload");
        update.expect("concurrent update");
        ddl.expect("concurrent DDL");
        vacuum.expect("concurrent vacuum");
        checkpoint.expect("publish concurrent generation");
        let result = backup
            .join()
            .expect("backup thread")
            .expect("backup result");
        assert!(result.uploaded);
    });

    let destination = directory.path().join("restore").join("data.rdb");
    std::fs::create_dir_all(destination.parent().unwrap()).unwrap();
    PointInTimeRecovery::new(backend, &snapshots, &wal)
        .restore_to(0, &destination)
        .expect("concurrent backup must remain restorable");
    let restored = RedDBRuntime::with_options(RedDBOptions::persistent(&destination))
        .expect("restored runtime");
    let rows = restored
        .execute_query("SELECT id, generation FROM backup_cut ORDER BY id")
        .expect("restored rows");
    assert_eq!(rows.result.records.len(), 128);
    assert!(rows
        .result
        .records
        .iter()
        .all(|row| { row.get("generation") == Some(&reddb_types::Value::Integer(1)) }));
    let hash = restored
        .execute_query("SELECT id FROM backup_cut WHERE id = 64")
        .expect("cold restored HASH lookup");
    assert_eq!(hash.result.records.len(), 1);
    let btree = restored
        .execute_query("SELECT id FROM backup_cut WHERE generation = 1 ORDER BY id")
        .expect("cold restored BTREE lookup");
    assert_eq!(btree.result.records.len(), 128);
    let described = restored
        .execute_query("DESCRIBE backup_cut")
        .expect("restored schema");
    assert!(described
        .result
        .records
        .iter()
        .all(|row| row.get("name") != Some(&reddb_types::Value::text("during_backup"))));
}

#[test]
fn operational_backup_refuses_an_unrestorable_main_file_snapshot() {
    let directory = tempfile::tempdir().expect("private synthetic test directory");
    let source = directory.path().join("source").join("data.rdb");
    std::fs::create_dir_all(source.parent().unwrap()).unwrap();
    let remote = directory.path().join("remote");
    let snapshots = format!("{}/", remote.join("snapshots").display());
    let mut options = RedDBOptions::persistent(&source)
        .with_remote_backend(
            Arc::new(LocalBackend),
            remote.join("head.rdb").to_string_lossy(),
        )
        .with_metadata("red.config.backup.snapshot_prefix", &snapshots);
    options.storage_profile.packaging =
        reddb_server::storage::StoragePackaging::OperationalDirectory;
    let runtime = RedDBRuntime::with_options(options).expect("operational source runtime");
    runtime
        .execute_query("INSERT INTO backup_rows (id, name) VALUES (1, 'preserved')")
        .unwrap();
    assert!(!source
        .with_extension("rdb.ops")
        .join("collections")
        .is_dir());
    let error = runtime
        .trigger_backup()
        .expect_err("incomplete backup must fail");
    assert!(error
        .to_string()
        .contains("checkpoint-consistent physical bundle"));
    assert!(
        !std::path::Path::new(&snapshots).exists(),
        "must not advertise a snapshot"
    );
    let status = runtime.backup_status();
    assert_eq!(status.total_backups, 0);
    assert!(status.last_backup.is_none());
    assert_eq!(
        runtime
            .execute_query("SELECT id, name FROM backup_rows")
            .unwrap()
            .result
            .len(),
        1
    );
}

#[test]
fn embedded_options_do_not_allow_incomplete_backup_of_an_existing_paged_store() {
    let directory = tempfile::tempdir().expect("private synthetic store");
    let source = directory.path().join("legacy.rdb");
    {
        let store = reddb_server::storage::UnifiedStore::open(&source).expect("paged store");
        store.create_collection("seed").expect("seed collection");
        store.persist().expect("paged publication");
    }
    let remote = directory.path().join("remote");
    let snapshots = format!("{}/", remote.join("snapshots").display());
    let options = RedDBOptions::persistent(&source)
        .with_remote_backend(
            Arc::new(LocalBackend),
            remote.join("head.rdb").to_string_lossy(),
        )
        .with_metadata("red.config.backup.snapshot_prefix", &snapshots);
    let runtime = RedDBRuntime::with_options(options).expect("legacy runtime");
    assert!(runtime.db().is_paged(), "actual file format is paged");
    runtime
        .execute_query("CREATE DOCUMENT backup_contract_probe")
        .expect("durable document definition");
    runtime
        .execute_query(
            "INSERT INTO backup_contract_probe DOCUMENT VALUES ({\"name\":\"preserved\"})",
        )
        .expect("source document");

    let error = runtime
        .trigger_backup()
        .expect_err("a main-file-only backup would lose the collection definition");
    assert!(error
        .to_string()
        .contains("checkpoint-consistent physical bundle"));
    assert!(
        !std::path::Path::new(&snapshots).exists(),
        "no incomplete snapshot advertised"
    );
    assert_eq!(runtime.backup_status().total_backups, 0);
    let collection = runtime
        .catalog()
        .collections
        .into_iter()
        .find(|collection| collection.name == "backup_contract_probe")
        .expect("source collection remains available");
    assert_eq!(
        collection.model,
        reddb_server::catalog::CollectionModel::Document
    );
    assert_eq!(
        runtime
            .execute_query("SELECT name FROM backup_contract_probe")
            .expect("source readback")
            .result
            .len(),
        1
    );
}

#[test]
fn a_primary_restores_to_a_time_between_two_backups() {
    let directory = tempfile::tempdir().expect("test directory");
    let folder = |name: &str| {
        let folder = directory.path().join(name);
        std::fs::create_dir_all(&folder).expect("folder");
        folder
    };
    let remote = folder("remote");
    let snapshots = format!("{}/", remote.join("snapshots").display());
    let wal = format!("{}/", remote.join("wal").display());
    let backend = Arc::new(LocalBackend);
    let options = RedDBOptions::persistent(folder("source").join("data.rdb"))
        .with_replication(ReplicationConfig::primary())
        .with_remote_backend(backend.clone(), remote.join("head.rdb").to_string_lossy())
        .with_metadata("red.config.backup.snapshot_prefix", &snapshots)
        .with_metadata("red.config.wal.archive.prefix", &wal)
        .with_metadata(
            "red.config.backup.head_key",
            remote.join("HEAD.json").to_string_lossy(),
        );
    let primary = RedDBRuntime::with_options(options).expect("primary");
    // A database of an older version has this, and its log went to another folder.
    primary.db().store().set_config_tree(
        "wal",
        &reddb_server::json!({ "archive": reddb_server::json!({ "prefix": "wal/" }) }),
    );
    // Changes and backups must not share a millisecond with the chosen times.
    let now = || {
        let wait = || std::thread::sleep(std::time::Duration::from_millis(20));
        wait();
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("time");
        wait();
        now.as_millis() as u64
    };
    let run = |sql: &str| primary.execute_query(sql).expect("write");
    run("CREATE TABLE orders (id INTEGER, note TEXT)");
    let mut times = Vec::new();
    // Three backups with two inserts each, and one time after every insert.
    for id in 1..=6 {
        run(&format!(
            "INSERT INTO orders (id, note) VALUES ({id}, 'order {id}')"
        ));
        times.push((now(), id));
        if id % 2 == 0 {
            assert!(primary.trigger_backup().expect("backup").uploaded);
        }
    }
    // The first backup was made after the second insert.
    for (time, last) in times.into_iter().filter(|(_, id)| *id > 2) {
        let path = folder(&format!("restored-{last}")).join("data.rdb");
        PointInTimeRecovery::new(backend.clone(), &snapshots, &wal)
            .restore_to(time, &path)
            .unwrap_or_else(|error| panic!("restore to order {last}: {error}"));
        let restored =
            RedDBRuntime::with_options(RedDBOptions::persistent(path)).expect("restored");
        let found = restored
            .execute_query("SELECT id, note FROM orders ORDER BY id")
            .expect("read")
            .result
            .records
            .iter()
            .map(|row| (row.get("id").cloned(), row.get("note").cloned()))
            .collect::<Vec<_>>();
        let expected = (1..=last)
            .map(|id| {
                (
                    Some(reddb_types::Value::Integer(id)),
                    Some(reddb_types::Value::text(format!("order {id}"))),
                )
            })
            .collect::<Vec<_>>();
        assert_eq!(found, expected, "restored to order {last}");
    }
}
