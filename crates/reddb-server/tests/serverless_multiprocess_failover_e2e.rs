//! Process-level serverless writer and failover drills.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitCode};
use std::sync::Arc;
use std::time::{Duration, Instant};

use reddb_server::replication::lease::LeaseStore;
use reddb_server::runtime::lease_lifecycle::LeaseLifecycle;
use reddb_server::runtime::serverless_snapshot_publication::SnapshotPublicationStore;
use reddb_server::storage::backend::{
    AtomicRemoteBackend, BackendError, BackendObjectVersion, ConditionalDelete, ConditionalPut,
    LocalBackend, RemoteBackend,
};
use reddb_server::{RedDBOptions, RedDBRuntime};

const CHILD_MODE_ENV: &str = "REDDB_SERVERLESS_MULTIPROCESS_CHILD";
const ROOT_ENV: &str = "REDDB_SERVERLESS_MULTIPROCESS_ROOT";
const CONTENDER_ENV: &str = "REDDB_SERVERLESS_MULTIPROCESS_CONTENDER";
const CRASH_PHASE_ENV: &str = "REDDB_SERVERLESS_MULTIPROCESS_CRASH_PHASE";
const DATABASE_KEY: &str = "serverless-multiprocess";
const CONTENDERS: usize = 4;
const CRASHED_WRITER_TTL_MS: u64 = 1_200;
const SUCCESSOR_TTL_MS: u64 = 30_000;

fn is_child() -> bool {
    std::env::var(CHILD_MODE_ENV).ok().as_deref() == Some("1")
}

fn open_runtime(
    local_path: &Path,
    remote_backend: Arc<dyn RemoteBackend>,
    remote_key: &Path,
) -> RedDBRuntime {
    RedDBRuntime::with_options(
        RedDBOptions::persistent(local_path)
            .with_remote_backend(remote_backend, remote_key.to_string_lossy())
            .with_atomic_remote_backend(Arc::new(LocalBackend)),
    )
    .expect("serverless runtime boots")
}

fn open_local(local_path: &Path, remote_key: &Path) -> RedDBRuntime {
    open_runtime(local_path, Arc::new(LocalBackend), remote_key)
}

fn lease_prefix(root: &Path) -> String {
    format!(
        "{}{}",
        root.join("leases").display(),
        std::path::MAIN_SEPARATOR
    )
}

fn attach_lease(
    runtime: &RedDBRuntime,
    root: &Path,
    holder: impl Into<String>,
    ttl_ms: u64,
) -> Arc<LeaseLifecycle> {
    let store = Arc::new(LeaseStore::new(Arc::new(LocalBackend)).with_prefix(lease_prefix(root)));
    let lifecycle = Arc::new(LeaseLifecycle::new(
        store,
        runtime.write_gate_arc(),
        runtime.audit_log_arc(),
        Arc::new(|| {}),
        Arc::new(|| 1),
        holder.into(),
        DATABASE_KEY.to_string(),
        ttl_ms,
    ));
    assert!(runtime.set_lease_lifecycle(lifecycle.clone()).is_ok());
    lifecycle
}

fn open_fenced_runtime(
    local_path: &Path,
    root: &Path,
    holder: &str,
    ttl_ms: u64,
    remote_backend: Arc<dyn RemoteBackend>,
    atomic_backend: Arc<dyn AtomicRemoteBackend>,
) -> (RedDBRuntime, Arc<LeaseLifecycle>) {
    let remote_key_string = root.join("remote/main.rdb").to_string_lossy().to_string();
    let publication = Arc::new(SnapshotPublicationStore::new(
        atomic_backend.clone(),
        remote_key_string.clone(),
    ));
    let mut options = RedDBOptions::persistent(local_path)
        .with_remote_backend(remote_backend, remote_key_string)
        .with_atomic_remote_backend(atomic_backend.clone());
    options.remote_bootstrap_key = publication.observe_for_boot().expect("observe head");
    let runtime = RedDBRuntime::with_options(options).expect("fenced runtime boots");
    let lifecycle = Arc::new(
        LeaseLifecycle::new(
            Arc::new(LeaseStore::new(atomic_backend).with_prefix(lease_prefix(root))),
            runtime.write_gate_arc(),
            runtime.audit_log_arc(),
            Arc::new(|| {}),
            Arc::new(|| 1),
            holder.to_string(),
            DATABASE_KEY.to_string(),
            ttl_ms,
        )
        .with_snapshot_publication(publication, local_path),
    );
    assert!(runtime.set_lease_lifecycle(lifecycle.clone()).is_ok());
    (runtime, lifecycle)
}

fn open_fenced_local(
    local_path: &Path,
    root: &Path,
    holder: &str,
) -> (RedDBRuntime, Arc<LeaseLifecycle>) {
    open_fenced_runtime(
        local_path,
        root,
        holder,
        SUCCESSOR_TTL_MS,
        Arc::new(LocalBackend),
        Arc::new(LocalBackend),
    )
}

fn wait_for(path: &Path, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    while !path.exists() {
        assert!(Instant::now() < deadline, "timed out waiting for {path:?}");
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn wait_acquire(lease: &LeaseLifecycle) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while lease.try_acquire().is_err() {
        assert!(Instant::now() < deadline, "successor did not acquire lease");
        std::thread::sleep(Duration::from_millis(50));
    }
}

fn spawn_child(test: &str, root: &Path) -> Command {
    let mut cmd = Command::new(std::env::current_exe().expect("current test executable"));
    cmd.args(["--exact", test, "--nocapture"])
        .env(CHILD_MODE_ENV, "1")
        .env(ROOT_ENV, root);
    cmd
}

fn wait_for_children(children: Vec<Child>) {
    for mut child in children {
        let status = child.wait().expect("wait for contender child");
        assert!(status.success(), "contender child failed: {status}");
    }
}

fn insert_write(rt: &RedDBRuntime, id: impl std::fmt::Display, holder: &str) {
    rt.execute_query(&format!(
        "INSERT INTO serverless_process_writes (id, holder) VALUES ({id}, '{holder}')"
    ))
    .expect("insert write");
}

fn row_exists(runtime: &RedDBRuntime, id: u64) -> bool {
    runtime
        .execute_query(&format!(
            "SELECT id FROM serverless_process_writes WHERE id = {id}"
        ))
        .expect("query row")
        .result
        .len()
        == 1
}

#[test]
fn independent_processes_elect_one_writer_and_fence_loser_flushes() {
    if is_child() {
        return;
    }
    let root = tempfile::tempdir().unwrap();
    let children: Vec<_> = (0..CONTENDERS)
        .map(|c| {
            spawn_child("serverless_multiprocess_contender_child", root.path())
                .env(CONTENDER_ENV, c.to_string())
                .spawn()
                .expect("spawn contender")
        })
        .collect();

    for c in 0..CONTENDERS {
        wait_for(
            &root.path().join(format!("ready-{c}")),
            Duration::from_secs(20),
        );
    }
    fs::write(root.path().join("start"), b"go").unwrap();
    for c in 0..CONTENDERS {
        wait_for(
            &root.path().join(format!("result-{c}")),
            Duration::from_secs(20),
        );
    }
    let results: Vec<_> = (0..CONTENDERS)
        .map(|c| fs::read_to_string(root.path().join(format!("result-{c}"))).unwrap())
        .collect();
    assert_eq!(
        results.iter().filter(|r| r.as_str() == "winner").count(),
        1,
        "{results:?}"
    );
    assert_eq!(
        results.iter().filter(|r| r.as_str() == "loser").count(),
        CONTENDERS - 1,
        "{results:?}"
    );

    fs::write(root.path().join("release"), b"done").unwrap();
    wait_for_children(children);

    let observer = open_local(
        &root.path().join("observer/data.rdb"),
        &root.path().join("remote/main.rdb"),
    );
    assert_eq!(
        observer
            .execute_query("SELECT * FROM serverless_process_writes")
            .unwrap()
            .result
            .len(),
        1
    );
}

#[test]
fn serverless_multiprocess_contender_child() -> ExitCode {
    if !is_child() {
        return ExitCode::SUCCESS;
    }
    let root = PathBuf::from(std::env::var(ROOT_ENV).unwrap());
    let contender: usize = std::env::var(CONTENDER_ENV).unwrap().parse().unwrap();
    let rt = open_local(
        &root.join(format!("contender-{contender}/data.rdb")),
        &root.join("remote/main.rdb"),
    );
    let lease = attach_lease(&rt, &root, format!("writer-{contender}"), 10_000);
    fs::write(root.join(format!("ready-{contender}")), b"ready").unwrap();
    wait_for(&root.join("start"), Duration::from_secs(20));

    if lease.try_acquire().is_ok() {
        insert_write(&rt, contender, &format!("writer-{contender}"));
        rt.flush().unwrap();
        fs::write(root.join("winner-published"), b"published").unwrap();
        fs::write(root.join(format!("result-{contender}")), b"winner").unwrap();
        wait_for(&root.join("release"), Duration::from_secs(20));
        lease.release().unwrap();
    } else {
        let error = rt
            .execute_query(&format!(
                "INSERT INTO serverless_process_writes (id, holder) VALUES ({contender}, 'writer-{contender}')"
            ))
            .expect_err("lease loser write must be fenced")
            .to_string();
        assert!(error.contains("writer lease not held"), "{error}");
        wait_for(&root.join("winner-published"), Duration::from_secs(20));
        rt.flush().unwrap();
        fs::write(root.join(format!("result-{contender}")), b"loser").unwrap();
    }
    ExitCode::SUCCESS
}

#[derive(Clone, Copy)]
enum BlockPhase {
    BeforeUpload,
    AfterUpload,
}

struct BlockingUploadBackend {
    marker: PathBuf,
    phase: BlockPhase,
}

impl RemoteBackend for BlockingUploadBackend {
    fn name(&self) -> &str {
        "blocking-local"
    }
    fn download(&self, k: &str, p: &Path) -> Result<bool, BackendError> {
        LocalBackend.download(k, p)
    }
    fn upload(&self, p: &Path, k: &str) -> Result<(), BackendError> {
        if matches!(self.phase, BlockPhase::AfterUpload) {
            LocalBackend.upload(p, k)?;
        }
        fs::write(&self.marker, b"upload-boundary")
            .map_err(|e| BackendError::Transport(format!("write marker: {e}")))?;
        loop {
            std::thread::sleep(Duration::from_secs(1));
        }
    }
    fn exists(&self, k: &str) -> Result<bool, BackendError> {
        LocalBackend.exists(k)
    }
    fn delete(&self, k: &str) -> Result<(), BackendError> {
        LocalBackend.delete(k)
    }
    fn list(&self, p: &str) -> Result<Vec<String>, BackendError> {
        LocalBackend.list(p)
    }
}

struct PausedGenerationUploadBackend {
    marker: PathBuf,
    resume: PathBuf,
}

impl RemoteBackend for PausedGenerationUploadBackend {
    fn name(&self) -> &str {
        "paused-generation-local"
    }
    fn download(&self, k: &str, p: &Path) -> Result<bool, BackendError> {
        LocalBackend.download(k, p)
    }
    fn upload(&self, p: &Path, k: &str) -> Result<(), BackendError> {
        LocalBackend.upload(p, k)
    }
    fn exists(&self, k: &str) -> Result<bool, BackendError> {
        LocalBackend.exists(k)
    }
    fn delete(&self, k: &str) -> Result<(), BackendError> {
        LocalBackend.delete(k)
    }
    fn list(&self, p: &str) -> Result<Vec<String>, BackendError> {
        LocalBackend.list(p)
    }
}

impl AtomicRemoteBackend for PausedGenerationUploadBackend {
    fn object_version(&self, k: &str) -> Result<Option<BackendObjectVersion>, BackendError> {
        LocalBackend.object_version(k)
    }
    fn upload_conditional(
        &self,
        local_path: &Path,
        remote_key: &str,
        condition: ConditionalPut,
    ) -> Result<BackendObjectVersion, BackendError> {
        if remote_key.ends_with(".serverless/snapshots/1/2.rdb") {
            fs::write(&self.marker, b"paused")
                .map_err(|e| BackendError::Transport(format!("write pause marker: {e}")))?;
            wait_for(&self.resume, Duration::from_secs(20));
        }
        LocalBackend.upload_conditional(local_path, remote_key, condition)
    }
    fn delete_conditional(&self, k: &str, c: ConditionalDelete) -> Result<(), BackendError> {
        LocalBackend.delete_conditional(k, c)
    }
}

#[test]
fn successor_epoch_fences_an_old_upload_that_resumes_after_takeover() {
    if is_child() {
        return;
    }
    let root = tempfile::tempdir().unwrap();
    let mut stale = spawn_child("serverless_delayed_stale_publication_child", root.path())
        .spawn()
        .unwrap();
    wait_for(
        &root.path().join("stale-upload-paused"),
        Duration::from_secs(20),
    );

    let (successor, successor_lease) = open_fenced_local(
        &root.path().join("successor-fenced/data.rdb"),
        root.path(),
        "writer-successor",
    );
    wait_acquire(&successor_lease);

    fs::write(root.path().join("resume-stale-upload"), b"resume").unwrap();
    wait_for(
        &root.path().join("stale-upload-result"),
        Duration::from_secs(20),
    );
    assert_eq!(
        fs::read_to_string(root.path().join("stale-upload-result")).unwrap(),
        "fenced"
    );
    assert!(stale.wait().unwrap().success());

    insert_write(&successor, 2, "successor");
    successor.checkpoint().unwrap();
    successor_lease.release().unwrap();
    drop(successor);

    let remote_key = root.path().join("remote/main.rdb");
    let publication = SnapshotPublicationStore::new(
        Arc::new(LocalBackend),
        remote_key.to_string_lossy().to_string(),
    );
    let mut opts = RedDBOptions::persistent(root.path().join("fenced-observer/data.rdb"))
        .with_remote_backend(Arc::new(LocalBackend), remote_key.to_string_lossy())
        .with_atomic_remote_backend(Arc::new(LocalBackend));
    opts.remote_bootstrap_key = publication.observe_for_boot().unwrap();
    let observer = RedDBRuntime::with_options(opts).unwrap();
    assert!(row_exists(&observer, 2) && !row_exists(&observer, 1));
}

#[test]
fn lease_only_profiles_preserve_native_files() {
    let root = tempfile::tempdir().unwrap();
    let mut child = spawn_child("lease_only_native_boot_child", root.path())
        .env("RED_LEASE_REQUIRED", "true")
        .env("REDDB_LOCAL_BACKEND_ROOT", root.path())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(60);
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        if Instant::now() >= deadline {
            child.kill().unwrap();
            child.wait().unwrap();
            panic!("lease-only preparation exceeded 60 seconds");
        }
        std::thread::sleep(Duration::from_millis(10));
    };
    assert!(status.success(), "lease-only preparation failed: {status}");
}

#[test]
fn lease_only_native_boot_child() -> ExitCode {
    if !is_child() {
        return ExitCode::SUCCESS;
    }
    use reddb_server::runtime::lease_loop::prepare_lease_loop_if_required;
    use reddb_server::storage::engine::{page::PageType, pager::Pager};
    use reddb_server::StorageDeployPreset;

    let root = PathBuf::from(std::env::var(ROOT_ENV).unwrap());
    for preset in [
        StorageDeployPreset::PrimaryReplicaDev,
        StorageDeployPreset::Cluster,
    ] {
        let local = root.join(format!("{}.rdb", preset.as_str()));
        let pager = Pager::open_default(&local).unwrap();
        let mut page = pager.allocate_page(PageType::BTreeLeaf).unwrap();
        let page_id = page.page_id();
        page.insert_cell(b"owned", b"local-authority").unwrap();
        pager.write_page(page_id, page).unwrap();
        pager.sync().unwrap();
        drop(pager);
        let original = fs::read(&local).unwrap();

        let remote_key = format!("{}/remote.rdb", preset.as_str());
        let head = root.join(reddb_file::serverless_snapshot_head_key(&remote_key));
        fs::create_dir_all(head.parent().unwrap()).unwrap();
        let unrelated = b"lease-only preparation must not decode this serverless head";
        fs::write(&head, unrelated).unwrap();
        let mut opts = RedDBOptions::persistent(&local)
            .with_storage_profile(preset.selection())
            .unwrap()
            .with_remote_backend(Arc::new(LocalBackend), remote_key)
            .with_atomic_remote_backend(Arc::new(LocalBackend));
        assert!(prepare_lease_loop_if_required(&mut opts).unwrap().is_some());
        assert_eq!(opts.data_path.as_ref(), Some(&local));
        assert!(opts.remote_bootstrap_key.is_none());
        assert_eq!(fs::read(&local).unwrap(), original);
        assert_eq!(fs::read(&head).unwrap(), unrelated);
        let page = Pager::open_default(&local)
            .unwrap()
            .read_page(page_id)
            .unwrap();
        assert_eq!(
            page.read_cell(0).unwrap(),
            (b"owned".to_vec(), b"local-authority".to_vec())
        );
    }
    ExitCode::SUCCESS
}

#[test]
fn operational_serverless_boot_recovers_canonical_snapshots() {
    let root = tempfile::tempdir().unwrap();
    let status = spawn_child("operational_serverless_boot_child", root.path())
        .env("RED_LEASE_REQUIRED", "true")
        .env("RED_LEASE_TTL_SECS", "6")
        .env("RED_LEASE_PREFIX", "leases/")
        .env("REDDB_LOCAL_BACKEND_ROOT", root.path())
        .status()
        .unwrap();
    assert!(
        status.success(),
        "production serverless boot failed: {status}"
    );
}

#[test]
fn operational_serverless_boot_child() -> ExitCode {
    if !is_child() {
        return ExitCode::SUCCESS;
    }
    use reddb_server::runtime::lease_loop::{
        prepare_lease_loop_if_required, start_prepared_lease_loop,
    };
    use reddb_server::storage::profile::StorageDeployPreset;
    let _ = tracing_subscriber::fmt()
        .with_env_filter("reddb::lifecycle=debug,reddb::serverless=debug")
        .try_init();
    let root = PathBuf::from(std::env::var(ROOT_ENV).unwrap());
    let base_path = root.join("writer/data.rdb");
    let remote_key = "remote/main.rdb";
    for id in 1..=4 {
        let mut opts = RedDBOptions::persistent(&base_path)
            .with_storage_profile(StorageDeployPreset::Serverless.selection())
            .unwrap()
            .with_remote_backend(Arc::new(LocalBackend), remote_key)
            .with_atomic_remote_backend(Arc::new(LocalBackend));
        let boot = prepare_lease_loop_if_required(&mut opts).unwrap();
        if id > 1 {
            assert_ne!(opts.data_path.as_ref(), Some(&base_path));
        }
        let rt = RedDBRuntime::with_options(opts).unwrap();
        assert!(rt.db().is_paged());
        eprintln!("operational boot {id}, path {:?}", rt.db().path());
        start_prepared_lease_loop(&rt, boot).unwrap();
        for prev in 1..id {
            assert!(row_exists(&rt, prev));
        }
        if id == 4 {
            rt.graceful_shutdown(false).unwrap();
            break;
        }
        insert_write(&rt, id, "operational");
        assert!(row_exists(&rt, id));
        rt.lifecycle().mark_draining();
        std::thread::sleep(Duration::from_secs(3));
        rt.graceful_shutdown(false).unwrap();
        let head = reddb_file::decode_serverless_snapshot_head_json(
            &fs::read(root.join(reddb_file::serverless_snapshot_head_key(remote_key))).unwrap(),
        )
        .unwrap();
        eprintln!("operational shutdown {id}, head {head:?}");
        assert!(head.publication_sequence >= id * 2);
    }
    ExitCode::SUCCESS
}

#[test]
fn clean_restarts_preserve_snapshots_and_shutdown_publication() {
    let root = tempfile::tempdir().unwrap();
    let local = root.path().join("writer/data.rdb");
    let head_key = reddb_file::serverless_snapshot_head_key(
        &root.path().join("remote/main.rdb").to_string_lossy(),
    );
    let mut published = Vec::new();
    for id in 1..=3 {
        let (rt, lease) = open_fenced_local(&local, root.path(), "same-holder");
        lease.try_acquire().unwrap();
        assert_eq!(lease.current_lease().unwrap().generation, 1);
        for prev in 1..id {
            assert!(row_exists(&rt, prev));
        }
        insert_write(&rt, id, "restart");
        match id {
            1 => rt.flush().unwrap(),
            2 => rt.checkpoint().unwrap(),
            _ => {
                rt.graceful_shutdown(false).unwrap();
            }
        }
        let head = reddb_file::decode_serverless_snapshot_head_json(&fs::read(&head_key).unwrap())
            .unwrap();
        published.push((
            head.snapshot_key.clone(),
            fs::read(&head.snapshot_key).unwrap(),
        ));
        lease.release().unwrap();
    }
    let (observer, _) =
        open_fenced_local(&root.path().join("observer.rdb"), root.path(), "observer");
    for id in 1..=3 {
        assert!(row_exists(&observer, id));
    }
    for (key, original) in published {
        assert_eq!(fs::read(key).unwrap(), original);
    }
}

#[test]
fn hydration_cannot_overwrite_a_live_local_writer() {
    let root = tempfile::tempdir().unwrap();
    let local = root.path().join("writer.rdb");
    let (rt, lease) = open_fenced_local(&local, root.path(), "writer");
    lease.try_acquire().unwrap();
    insert_write(&rt, 1, "local");
    let before = fs::read(&local).unwrap();
    let remote_key = root.path().join("remote/main.rdb");
    let publication =
        SnapshotPublicationStore::new(Arc::new(LocalBackend), remote_key.to_string_lossy());
    let mut opts = RedDBOptions::persistent(&local)
        .with_remote_backend(Arc::new(LocalBackend), remote_key.to_string_lossy());
    opts.remote_bootstrap_key = publication.observe_for_boot().unwrap();
    assert!(RedDBRuntime::with_options(opts).is_err());
    assert_eq!(fs::read(&local).unwrap(), before);
    assert!(row_exists(&rt, 1));
    lease.release().unwrap();
}

#[test]
fn serverless_delayed_stale_publication_child() -> ExitCode {
    if !is_child() {
        return ExitCode::SUCCESS;
    }
    let root = PathBuf::from(std::env::var(ROOT_ENV).unwrap());
    let backend = Arc::new(PausedGenerationUploadBackend {
        marker: root.join("stale-upload-paused"),
        resume: root.join("resume-stale-upload"),
    });
    let (rt, lease) = open_fenced_runtime(
        &root.join("stale-writer/data.rdb"),
        &root,
        "writer-stale",
        CRASHED_WRITER_TTL_MS,
        backend.clone(),
        backend,
    );
    lease.try_acquire().unwrap();
    insert_write(&rt, 1, "stale");
    let outcome = match rt.checkpoint() {
        Err(err) if err.to_string().contains("publication") => "fenced",
        Err(err) => panic!("unexpected stale publication error: {err}"),
        Ok(()) => "published",
    };
    fs::write(root.join("stale-upload-result"), outcome).unwrap();
    ExitCode::SUCCESS
}

#[test]
fn killed_checkpoint_recovers_at_atomic_upload_boundaries_after_lease_expiry() {
    if is_child() {
        return;
    }
    for (phase, crashed_row_is_remote) in [("before", false), ("after", true)] {
        let root = tempfile::tempdir().unwrap();
        let remote_key = root.path().join("remote/main.rdb");
        {
            let seed = open_local(&root.path().join("seed/data.rdb"), &remote_key);
            insert_write(&seed, 0, "seed");
            seed.checkpoint().unwrap();
        }
        let mut crashed = spawn_child("serverless_checkpoint_crash_child", root.path())
            .env(CRASH_PHASE_ENV, phase)
            .spawn()
            .unwrap();
        wait_for(
            &root.path().join("upload-boundary"),
            Duration::from_secs(20),
        );
        crashed.kill().unwrap();
        assert!(!crashed.wait().unwrap().success());

        let successor = open_local(&root.path().join("successor/data.rdb"), &remote_key);
        let successor_lease = attach_lease(
            &successor,
            root.path(),
            "writer-successor",
            SUCCESSOR_TTL_MS,
        );
        assert!(successor_lease.try_acquire().is_err());
        wait_acquire(&successor_lease);

        assert!(row_exists(&successor, 0));
        assert_eq!(row_exists(&successor, 1), crashed_row_is_remote);
        insert_write(&successor, 2, "successor");
        successor.checkpoint().unwrap();
        successor_lease.release().unwrap();
        drop(successor);

        let observer = open_local(&root.path().join("observer/data.rdb"), &remote_key);
        assert!(row_exists(&observer, 0));
        assert_eq!(row_exists(&observer, 1), crashed_row_is_remote);
        assert!(row_exists(&observer, 2));
    }
}

#[test]
fn serverless_checkpoint_crash_child() -> ExitCode {
    if !is_child() {
        return ExitCode::SUCCESS;
    }
    let root = PathBuf::from(std::env::var(ROOT_ENV).unwrap());
    let phase = match std::env::var(CRASH_PHASE_ENV).as_deref() {
        Ok("before") => BlockPhase::BeforeUpload,
        Ok("after") => BlockPhase::AfterUpload,
        other => panic!("unexpected crash phase: {other:?}"),
    };
    let rt = open_runtime(
        &root.join("crashed-writer/data.rdb"),
        Arc::new(BlockingUploadBackend {
            marker: root.join("upload-boundary"),
            phase,
        }),
        &root.join("remote/main.rdb"),
    );
    let lease = attach_lease(&rt, &root, "writer-crashed", CRASHED_WRITER_TTL_MS);
    lease.try_acquire().unwrap();
    insert_write(&rt, 1, "crashed");
    rt.checkpoint()
        .expect("parent kills process before checkpoint returns");
    ExitCode::from(1)
}
