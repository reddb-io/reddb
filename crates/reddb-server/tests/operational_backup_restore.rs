#[path = "support/runtime_ext.rs"]
mod runtime_ext;
use runtime_ext::RuntimeTestExt;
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
            if let Some(started) = self.started.lock().expect("").take() {
                started
                    .send(())
                    .map_err(|error| BackendError::Transport(error.to_string()))?;
            }
            self.resume
                .lock()
                .expect("")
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
    let directory = tempfile::tempdir().expect("");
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
    let runtime = RedDBRuntime::with_options(options).expect("");
    for id in 0..25 {
        runtime.exec(&format!(
            "INSERT INTO backup_rows (id, name) VALUES ({id}, 'row-{id}')"
        ));
    }
    let expected = runtime
        .exec("SELECT id, name FROM backup_rows ORDER BY id")
        .result;
    assert_eq!(expected.len(), 25);
    let backup = runtime.trigger_backup().expect("");
    assert!(backup.uploaded);
    let destination = directory.path().join("independent").join("data.rdb");
    std::fs::create_dir_all(destination.parent().unwrap()).unwrap();
    let recovery = PointInTimeRecovery::new(backend, &snapshots, &wal);
    recovery.restore_to(0, &destination).expect("");
    let restored_options = RedDBOptions::persistent(&destination);
    let restored = RedDBRuntime::with_options(restored_options).expect("");
    let actual = restored
        .exec("SELECT id, name FROM backup_rows ORDER BY id")
        .result;
    let rows = |result: &reddb_server::storage::query::unified::UnifiedResult| {
        result
            .records
            .iter()
            .map(|record| (record.get("id").cloned(), record.get("name").cloned()))
            .collect::<Vec<_>>()
    };
    assert_eq!(rows(&actual), rows(&expected));
}

#[test]
fn concurrent_update_ddl_and_vacuum_leave_a_restorable_backup_cut() {
    let directory = tempfile::tempdir().expect("");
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
    let runtime = RedDBRuntime::with_options(options).expect("");
    runtime.exec("SET CONFIG runtime.mvcc.autovacuum.enabled = false");
    runtime.exec("CREATE TABLE backup_cut (id INT, generation INT, payload TEXT)");
    runtime.exec("CREATE UNIQUE INDEX backup_cut_id ON backup_cut (id) USING HASH");
    runtime.exec("CREATE INDEX backup_cut_generation ON backup_cut (generation) USING BTREE");
    for id in 0..128 {
        runtime.exec(&format!(
            "INSERT INTO backup_cut (id,generation,payload) VALUES ({id},1,'baseline-{id}')"
        ));
    }

    std::thread::scope(|scope| {
        let backup = scope.spawn(|| runtime.trigger_backup());
        started_rx
            .recv_timeout(std::time::Duration::from_secs(30))
            .expect("");
        let update = runtime.execute_query("UPDATE backup_cut SET generation = 2");
        let ddl = runtime.execute_query("ALTER TABLE backup_cut ADD COLUMN during_backup TEXT");
        let vacuum = runtime.execute_query("VACUUM backup_cut");
        let checkpoint = runtime.checkpoint();
        resume_tx.send(()).expect("");
        update.expect("");
        ddl.expect("");
        vacuum.expect("");
        checkpoint.expect("");
        let result = backup.join().expect("").expect("");
        assert!(result.uploaded);
    });

    let destination = directory.path().join("restore").join("data.rdb");
    std::fs::create_dir_all(destination.parent().unwrap()).unwrap();
    PointInTimeRecovery::new(backend, &snapshots, &wal)
        .restore_to(0, &destination)
        .expect("");
    let restored = RedDBRuntime::with_options(RedDBOptions::persistent(&destination)).expect("");
    let rows = restored.exec("SELECT id, generation FROM backup_cut ORDER BY id");
    assert_eq!(rows.result.records.len(), 128);
    assert!(rows
        .result
        .records
        .iter()
        .all(|row| { row.get("generation") == Some(&reddb_types::Value::Integer(1)) }));
    let hash = restored.exec("SELECT id FROM backup_cut WHERE id = 64");
    assert_eq!(hash.result.records.len(), 1);
    let btree = restored.exec("SELECT id FROM backup_cut WHERE generation = 1 ORDER BY id");
    assert_eq!(btree.result.records.len(), 128);
    let described = restored.exec("DESCRIBE backup_cut");
    assert!(described
        .result
        .records
        .iter()
        .all(|row| row.get("name") != Some(&reddb_types::Value::text("during_backup"))));
}

#[test]
fn operational_backup_refuses_an_unrestorable_main_file_snapshot() {
    let directory = tempfile::tempdir().expect("");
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
    let runtime = RedDBRuntime::with_options(options).expect("");
    runtime.exec("INSERT INTO backup_rows (id, name) VALUES (1, 'preserved')");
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
    assert!(!std::path::Path::new(&snapshots).exists());
    let status = runtime.backup_status();
    assert_eq!(status.total_backups, 0);
    assert!(status.last_backup.is_none());
    assert_eq!(
        runtime
            .exec("SELECT id, name FROM backup_rows")
            .result
            .len(),
        1
    );
}

#[test]
fn embedded_options_do_not_allow_incomplete_backup_of_an_existing_paged_store() {
    let directory = tempfile::tempdir().expect("");
    let source = directory.path().join("legacy.rdb");
    {
        let store = reddb_server::storage::UnifiedStore::open(&source).expect("");
        store.create_collection("seed").expect("");
        store.persist().expect("");
    }
    let remote = directory.path().join("remote");
    let snapshots = format!("{}/", remote.join("snapshots").display());
    let options = RedDBOptions::persistent(&source)
        .with_remote_backend(
            Arc::new(LocalBackend),
            remote.join("head.rdb").to_string_lossy(),
        )
        .with_metadata("red.config.backup.snapshot_prefix", &snapshots);
    let runtime = RedDBRuntime::with_options(options).expect("");
    assert!(runtime.db().is_paged());
    runtime.exec("CREATE DOCUMENT backup_contract_probe");
    runtime.exec("INSERT INTO backup_contract_probe DOCUMENT VALUES ({\"name\":\"preserved\"})");

    let error = runtime
        .trigger_backup()
        .expect_err("a main-file-only backup would lose the collection definition");
    assert!(error
        .to_string()
        .contains("checkpoint-consistent physical bundle"));
    assert!(!std::path::Path::new(&snapshots).exists());
    assert_eq!(runtime.backup_status().total_backups, 0);
    let collection = runtime
        .catalog()
        .collections
        .into_iter()
        .find(|collection| collection.name == "backup_contract_probe")
        .expect("");
    assert_eq!(
        collection.model,
        reddb_server::catalog::CollectionModel::Document
    );
    assert_eq!(
        runtime
            .exec("SELECT name FROM backup_contract_probe")
            .result
            .len(),
        1
    );
}

#[test]
fn a_primary_restores_to_a_time_between_two_backups() {
    let directory = tempfile::tempdir().expect("");
    let folder = |name: &str| {
        let folder = directory.path().join(name);
        std::fs::create_dir_all(&folder).expect("");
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
    let primary = RedDBRuntime::with_options(options).expect("");
    primary.db().store().set_config_tree(
        "wal",
        &reddb_server::json!({ "archive": reddb_server::json!({ "prefix": "wal/" }) }),
    );
    let now = || {
        let wait = || std::thread::sleep(std::time::Duration::from_millis(20));
        wait();
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("");
        wait();
        now.as_millis() as u64
    };
    let run = |sql: &str| primary.exec(sql);
    run("CREATE TABLE orders (id INTEGER, note TEXT)");
    run("CREATE TABLE numbers (id SERIAL PRIMARY KEY, note TEXT)");
    let mut times = Vec::new();
    for id in 1..=6 {
        run(&format!(
            "INSERT INTO orders (id, note) VALUES ({id}, 'order {id}')"
        ));
        run("INSERT INTO numbers (note) VALUES ('before')");
        times.push((now(), id));
        if id % 2 == 0 {
            assert!(primary.trigger_backup().expect("").uploaded);
        }
    }
    for (time, last) in times.into_iter().filter(|(_, id)| *id > 2) {
        let path = folder(&format!("restored-{last}")).join("data.rdb");
        PointInTimeRecovery::new(backend.clone(), &snapshots, &wal)
            .restore_to(time, &path)
            .unwrap_or_else(|error| panic!("{last} {error}"));
        let restored = RedDBRuntime::with_options(RedDBOptions::persistent(path)).expect("");
        let found = restored
            .exec("SELECT id, note FROM orders ORDER BY id")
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
        assert_eq!(found, expected);
        restored.exec("INSERT INTO numbers (note) VALUES ('after')");
        let found = restored
            .exec("SELECT id FROM numbers WHERE note = 'after'")
            .result;
        let expected = reddb_types::Value::Integer(last + 1);
        assert_eq!(found.records[0].get("id"), Some(&expected));
    }
}

fn restored_orders(
    recovery: &PointInTimeRecovery,
    time: u64,
    path: &Path,
) -> Result<(usize, Option<String>), BackendError> {
    let report = recovery.restore_to(time, path)?;
    let restored = RedDBRuntime::with_options(RedDBOptions::persistent(path)).expect("");
    let rows = restored.exec("SELECT id FROM orders").result.len();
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

fn three_backups(source: &Path, remote: &Path, replication: ReplicationConfig) -> u64 {
    let options = backup_options(source, remote, replication);
    let server = RedDBRuntime::with_options(options).expect("");
    let wait = || std::thread::sleep(std::time::Duration::from_millis(20));
    let mut between = 0;
    server.exec("CREATE TABLE orders (id INTEGER)");
    for id in 1..=3 {
        server.exec(&format!("INSERT INTO orders (id) VALUES ({id})"));
        if id == 3 {
            wait();
            between = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("")
                .as_millis() as u64;
        }
        wait();
        assert!(server.trigger_backup().expect("").uploaded);
        wait();
    }
    between
}

fn remove_newest(folder: &Path, is_wanted: fn(&str) -> bool, order: fn(&str) -> u64) {
    let newest = std::fs::read_dir(folder)
        .expect("")
        .map(|entry| entry.expect("").path().to_string_lossy().into_owned())
        .filter(|path| is_wanted(path))
        .max_by_key(|path| order(path))
        .expect("");
    let name = Path::new(&newest).file_name().expect("").to_owned();
    for entry in std::fs::read_dir(folder).expect("") {
        let path = entry.expect("").path();
        let found = path.file_name().expect("").to_string_lossy();
        if found.starts_with(&*name.to_string_lossy()) {
            std::fs::remove_file(&path).expect("");
        }
    }
}

fn remove_newest_snapshot(remote: &Path) {
    remove_newest(
        &remote.join("snapshots"),
        |path| reddb_file::parse_archived_snapshot_key(path).is_some(),
        |path| reddb_file::parse_archived_snapshot_key(path).expect("").1,
    );
}

#[test]
fn a_restore_without_a_part_of_the_backup_is_refused() {
    let directory = tempfile::tempdir().expect("");
    let folder = |name: &str| {
        let folder = directory.path().join(name);
        std::fs::create_dir_all(&folder).expect("");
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
        assert_eq!(path.exists(), result.is_ok());
        result
    };
    let refused = |result: Result<(usize, Option<String>), BackendError>, name: &str| {
        let error = result.expect_err(name).to_string();
        assert!(error.contains("would not be complete"));
        assert!(error.contains("--allow-incomplete"));
    };
    let incomplete = |result: Result<(usize, Option<String>), BackendError>, name: &str| {
        let (rows, warning) = result.expect(name);
        assert_eq!(rows, 2);
        assert!(warning.expect(name).contains("not complete"));
    };

    let remote = folder("primary-backups");
    let between = three_backups(&folder("primary"), &remote, ReplicationConfig::primary());
    assert_eq!(restore(&remote, 0, "newest", false).expect(""), (3, None));
    assert_eq!(
        restore(&remote, between, "between", false).expect(""),
        (3, None)
    );
    remove_newest_snapshot(&remote);
    assert_eq!(
        restore(&remote, 0, "from-the-log", false).expect(""),
        (3, None)
    );
    remove_newest(
        &remote.join("wal"),
        |path| reddb_file::parse_archived_wal_segment_key(path).is_some(),
        |path| {
            reddb_file::parse_archived_wal_segment_key(path)
                .expect("")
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
    std::fs::remove_file(remote.join("HEAD.json")).expect("");
    let (rows, warning) = restore(&remote, 0, "unknown", false).expect("");
    assert_eq!(rows, 2);
    assert!(warning.expect("").contains("nobody can say"));

    let remote = folder("single-backups");
    let between = three_backups(&folder("single"), &remote, ReplicationConfig::standalone());
    assert_eq!(restore(&remote, 0, "single", false).expect(""), (3, None));
    let (rows, warning) = restore(&remote, between, "single-2", false).expect("");
    assert_eq!(rows, 2);
    assert!(warning.expect("").contains("nobody can say"));
    let start = |name: &str| {
        let folder = folder(name);
        let options = backup_options(&folder, &remote, ReplicationConfig::standalone());
        let started = RedDBRuntime::with_options(options)
            .map(|server| server.exec("SELECT id FROM orders").result.len());
        assert_eq!(folder.join("data.rdb").exists(), started.is_ok());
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
    assert!(error.contains("would not be complete"));
    assert!(error.contains("RED_RESTORE_INCOMPLETE=true"));
    remove_newest_snapshot(&remote);
    remove_newest_snapshot(&remote);
    let error = start("start-3").expect_err("no backup at all");
    assert!(error.contains("is missing"));
}

#[test]
fn an_empty_folder_gets_the_newest_state() {
    for (kind, replication) in [
        ("single", ReplicationConfig::standalone()),
        ("primary", ReplicationConfig::primary()),
    ] {
        let directory = tempfile::tempdir().expect("");
        let folder = |name: &str| {
            let folder = directory.path().join(name);
            std::fs::create_dir_all(&folder).expect("");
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
                .map(|server| server.exec("SELECT id FROM orders").result.len())
                .map_err(|error| error.to_string())
        };
        let add = |server: &RedDBRuntime, id: u32| {
            server.exec(&format!("INSERT INTO orders (id) VALUES ({id})"));
        };

        let server = open("source").expect("");
        server.exec("CREATE TABLE orders (id INTEGER)");
        add(&server, 1);
        assert!(server.trigger_backup().expect("").uploaded);
        add(&server, 2);
        server.checkpoint().expect("");
        assert_eq!(orders("after-checkpoint"), Ok(2));

        let old_copy = std::fs::read(&last_copy).expect("");
        add(&server, 3);
        assert!(server.trigger_backup().expect("").uploaded);
        assert_eq!(orders("after-backup"), Ok(3));
        let copy_at_backup = std::fs::read(&last_copy).expect("");
        std::fs::write(&last_copy, &old_copy).expect("");
        assert_eq!(orders("older-copy"), Ok(3));
        std::fs::write(&last_copy, &copy_at_backup).expect("");

        add(&server, 4);
        server.checkpoint().expect("");
        assert_eq!(orders("after-second-checkpoint"), Ok(4));
        drop(server);
        let newest_copy = std::fs::read(&last_copy).expect("");
        let other = folder("other-remote");
        let options = backup_options(&folder("other"), &other, replication.clone());
        let server = RedDBRuntime::with_options(options).expect("");
        server.checkpoint().expect("");
        drop(server);
        std::fs::copy(other.join("head.rdb"), &last_copy).expect("");
        let error = orders("another-database").expect_err("two databases");
        assert!(error.contains("different databases"));
        assert!(error.contains("head.rdb"));
        assert!(error.contains("RED_AUTO_RESTORE=false"));
        assert!(error.contains("RED_RESTORE_TO_TIMESTAMP="));
        assert!(!folder("another-database").join("data.rdb").exists());

        if kind == "primary" {
            remove_newest_snapshot(&remote);
            std::fs::write(&last_copy, &old_copy).expect("");
            assert_eq!(orders("log-and-older-copy"), Ok(3));
            std::fs::write(&last_copy, &newest_copy).expect("");
            assert_eq!(orders("log-and-newest-copy"), Ok(4));
        }
    }
}
