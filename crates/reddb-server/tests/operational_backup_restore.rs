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
    run("CREATE TABLE numbers (id SERIAL PRIMARY KEY, note TEXT)");
    let mut times = Vec::new();
    // Three backups with two inserts each, and one time after every insert.
    for id in 1..=6 {
        run(&format!(
            "INSERT INTO orders (id, note) VALUES ({id}, 'order {id}')"
        ));
        run("INSERT INTO numbers (note) VALUES ('before')");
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
        // `SERIAL` goes on after the last number that was restored.
        restored
            .execute_query("INSERT INTO numbers (note) VALUES ('after')")
            .expect("the number is new");
        let found = restored
            .execute_query("SELECT id FROM numbers WHERE note = 'after'")
            .expect("read")
            .result;
        let expected = reddb_types::Value::Integer(last + 1);
        assert_eq!(found.records[0].get("id"), Some(&expected));
    }
}

/// The notes of the restored orders, and the warning.
fn restored_orders(
    recovery: &PointInTimeRecovery,
    time: u64,
    path: &Path,
) -> Result<(usize, Option<String>), BackendError> {
    let report = recovery.restore_to(time, path)?;
    let restored = RedDBRuntime::with_options(RedDBOptions::persistent(path)).expect("restored");
    let rows = restored
        .execute_query("SELECT id FROM orders")
        .expect("read")
        .result
        .len();
    Ok((rows, report.warning))
}

fn backup_options(source: &Path, remote: &Path, replication: ReplicationConfig) -> RedDBOptions {
    RedDBOptions::persistent(source.join("data.rdb"))
        .with_replication(replication)
        .with_remote_backend(
            Arc::new(LocalBackend),
            remote.join("head.rdb").to_string_lossy(),
        )
        .with_metadata(
            "red.config.backup.snapshot_prefix",
            format!("{}/", remote.join("snapshots").display()),
        )
        .with_metadata(
            "red.config.wal.archive.prefix",
            format!("{}/", remote.join("wal").display()),
        )
        .with_metadata(
            "red.config.backup.head_key",
            remote.join("HEAD.json").to_string_lossy(),
        )
}

/// Three backups with one more order each. Returns a time between the last two.
fn three_backups(source: &Path, remote: &Path, replication: ReplicationConfig) -> u64 {
    let options = backup_options(source, remote, replication);
    let server = RedDBRuntime::with_options(options).expect("server");
    let wait = || std::thread::sleep(std::time::Duration::from_millis(20));
    let mut between = 0;
    server
        .execute_query("CREATE TABLE orders (id INTEGER)")
        .expect("table");
    for id in 1..=3 {
        server
            .execute_query(&format!("INSERT INTO orders (id) VALUES ({id})"))
            .expect("order");
        if id == 3 {
            wait();
            between = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("time")
                .as_millis() as u64;
        }
        wait();
        assert!(server.trigger_backup().expect("backup").uploaded);
        wait();
    }
    between
}

/// Removes the newest file of a backup folder and its description.
fn remove_newest(folder: &Path, is_wanted: fn(&str) -> bool, order: fn(&str) -> u64) {
    let newest = std::fs::read_dir(folder)
        .expect("backup folder")
        .map(|entry| entry.expect("entry").path().to_string_lossy().into_owned())
        .filter(|path| is_wanted(path))
        .max_by_key(|path| order(path))
        .expect("newest file");
    let name = Path::new(&newest).file_name().expect("name").to_owned();
    for entry in std::fs::read_dir(folder).expect("backup folder") {
        let path = entry.expect("entry").path();
        let found = path.file_name().expect("name").to_string_lossy();
        if found.starts_with(&*name.to_string_lossy()) {
            std::fs::remove_file(&path).expect("remove");
        }
    }
}

fn remove_newest_snapshot(remote: &Path) {
    remove_newest(
        &remote.join("snapshots"),
        |path| reddb_file::parse_archived_snapshot_key(path).is_some(),
        |path| {
            reddb_file::parse_archived_snapshot_key(path)
                .expect("snapshot")
                .1
        },
    );
}

#[test]
fn a_restore_without_a_part_of_the_backup_is_refused() {
    let directory = tempfile::tempdir().expect("test directory");
    let folder = |name: &str| {
        let folder = directory.path().join(name);
        std::fs::create_dir_all(&folder).expect("folder");
        folder
    };
    let restore = |remote: &Path, time: u64, name: &str, allow: bool| {
        let recovery = PointInTimeRecovery::new(
            Arc::new(LocalBackend),
            format!("{}/", remote.join("snapshots").display()),
            format!("{}/", remote.join("wal").display()),
        )
        .with_head_key(remote.join("HEAD.json").to_string_lossy())
        .allow_incomplete(allow);
        let path = folder(name).join("data.rdb");
        let result = restored_orders(&recovery, time, &path);
        // A refused restore must not touch the database that is there.
        assert_eq!(path.exists(), result.is_ok(), "{name}");
        result
    };
    let refused = |result: Result<(usize, Option<String>), BackendError>, name: &str| {
        let error = result.expect_err(name).to_string();
        assert!(error.contains("would not be complete"), "{name}: {error}");
        assert!(error.contains("--allow-incomplete"), "{name}: {error}");
    };
    let incomplete = |result: Result<(usize, Option<String>), BackendError>, name: &str| {
        let (rows, warning) = result.expect(name);
        assert_eq!(rows, 2, "{name}");
        assert!(warning.expect(name).contains("not complete"), "{name}");
    };

    let remote = folder("primary-backups");
    let between = three_backups(&folder("primary"), &remote, ReplicationConfig::primary());
    assert_eq!(
        restore(&remote, 0, "newest", false).expect("newest"),
        (3, None)
    );
    // The change that made this time complete is the last one, so the log ends there.
    assert_eq!(
        restore(&remote, between, "between", false).expect("between"),
        (3, None)
    );
    remove_newest_snapshot(&remote);
    // The log still has everything.
    assert_eq!(
        restore(&remote, 0, "from-the-log", false).expect("from the log"),
        (3, None)
    );
    remove_newest(
        &remote.join("wal"),
        |path| reddb_file::parse_archived_wal_segment_key(path).is_some(),
        |path| {
            reddb_file::parse_archived_wal_segment_key(path)
                .expect("segment")
                .1
        },
    );
    refused(restore(&remote, 0, "no-log", false), "no log");
    refused(restore(&remote, between, "no-log-2", false), "no log, time");
    incomplete(restore(&remote, 0, "allowed", true), "allowed");
    incomplete(
        restore(&remote, between, "allowed-2", true),
        "allowed, time",
    );
    // An old backup, or one whose description is lost.
    std::fs::remove_file(remote.join("HEAD.json")).expect("remove the description");
    let (rows, warning) = restore(&remote, 0, "unknown", false).expect("no description");
    assert_eq!(rows, 2);
    assert!(warning.expect("warning").contains("nobody can say"));

    let remote = folder("single-backups");
    let between = three_backups(&folder("single"), &remote, ReplicationConfig::standalone());
    assert_eq!(
        restore(&remote, 0, "single", false).expect("single"),
        (3, None)
    );
    let (rows, warning) = restore(&remote, between, "single-2", false).expect("single, time");
    assert_eq!(rows, 2);
    assert!(warning.expect("warning").contains("nobody can say"));
    // A server with an empty folder restores itself.
    let start = |name: &str| {
        let folder = folder(name);
        let options = backup_options(&folder, &remote, ReplicationConfig::standalone());
        let started = RedDBRuntime::with_options(options).map(|server| {
            server
                .execute_query("SELECT id FROM orders")
                .expect("read")
                .result
                .len()
        });
        assert_eq!(folder.join("data.rdb").exists(), started.is_ok(), "{name}");
        started.map_err(|error| error.to_string())
    };
    assert_eq!(start("start"), Ok(3));
    remove_newest_snapshot(&remote);
    refused(
        restore(&remote, 0, "single-3", false),
        "single, no snapshot",
    );
    incomplete(restore(&remote, 0, "single-4", true), "single, allowed");
    let error = start("start-2").expect_err("no newest backup");
    assert!(error.contains("would not be complete"), "{error}");
    assert!(error.contains("RED_RESTORE_INCOMPLETE=true"), "{error}");
    remove_newest_snapshot(&remote);
    remove_newest_snapshot(&remote);
    let error = start("start-3").expect_err("no backup at all");
    assert!(error.contains("is missing"), "{error}");
}

/// A server that starts with an empty folder takes the newest state: the newest
/// backup with its log, or the file of the last checkpoint.
#[test]
fn an_empty_folder_gets_the_newest_state() {
    for (kind, replication) in [
        ("single", ReplicationConfig::standalone()),
        ("primary", ReplicationConfig::primary()),
    ] {
        let directory = tempfile::tempdir().expect("test directory");
        let folder = |name: &str| {
            let folder = directory.path().join(name);
            std::fs::create_dir_all(&folder).expect("folder");
            folder
        };
        let remote = folder("remote");
        let last_copy = remote.join("head.rdb");
        let open = |name: &str| {
            let options = backup_options(&folder(name), &remote, replication.clone());
            RedDBRuntime::with_options(options)
        };
        let orders = |name: &str| {
            open(name)
                .map(|server| {
                    server
                        .execute_query("SELECT id FROM orders")
                        .expect("read")
                        .result
                        .len()
                })
                .map_err(|error| error.to_string())
        };
        let add = |server: &RedDBRuntime, id: u32| {
            server
                .execute_query(&format!("INSERT INTO orders (id) VALUES ({id})"))
                .expect("order");
        };

        let server = open("source").expect("server");
        server
            .execute_query("CREATE TABLE orders (id INTEGER)")
            .expect("table");
        add(&server, 1);
        assert!(server.trigger_backup().expect("first backup").uploaded);
        add(&server, 2);
        server.checkpoint().expect("checkpoint");
        assert_eq!(orders("after-checkpoint"), Ok(2), "{kind}");

        let old_copy = std::fs::read(&last_copy).expect("last copy");
        add(&server, 3);
        assert!(server.trigger_backup().expect("second backup").uploaded);
        assert_eq!(orders("after-backup"), Ok(3), "{kind}");
        let copy_at_backup = std::fs::read(&last_copy).expect("last copy");
        std::fs::write(&last_copy, &old_copy).expect("older copy");
        assert_eq!(orders("older-copy"), Ok(3), "{kind}");
        std::fs::write(&last_copy, &copy_at_backup).expect("copy of the backup");

        add(&server, 4);
        server.checkpoint().expect("checkpoint");
        assert_eq!(orders("after-second-checkpoint"), Ok(4), "{kind}");
        drop(server);
        let newest_copy = std::fs::read(&last_copy).expect("last copy");

        // Another database wrote to the same place.
        let other = folder("other-remote");
        let options = backup_options(&folder("other"), &other, replication.clone());
        let server = RedDBRuntime::with_options(options).expect("other server");
        server.checkpoint().expect("checkpoint");
        drop(server);
        std::fs::copy(other.join("head.rdb"), &last_copy).expect("copy of another database");
        let error = orders("another-database").expect_err("two databases");
        assert!(error.contains("different databases"), "{kind}: {error}");
        assert!(error.contains("head.rdb"), "{kind}: {error}");
        assert!(error.contains("RED_AUTO_RESTORE=false"), "{kind}: {error}");
        assert!(
            error.contains("RED_RESTORE_TO_TIMESTAMP="),
            "{kind}: {error}"
        );
        assert!(!folder("another-database").join("data.rdb").exists());

        if kind == "primary" {
            // The first backup and the log go up to the third order.
            remove_newest_snapshot(&remote);
            std::fs::write(&last_copy, &old_copy).expect("older copy");
            assert_eq!(orders("log-and-older-copy"), Ok(3));
            std::fs::write(&last_copy, &newest_copy).expect("newest copy");
            assert_eq!(orders("log-and-newest-copy"), Ok(4));
        }
    }
}
