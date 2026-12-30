#[path = "support/runtime_ext.rs"]
mod runtime_ext;
use runtime_ext::RuntimeTestExt;
use std::path::Path;
use std::process::Command;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};

use reddb_server::runtime::lease_loop::{
    prepare_lease_loop_if_required, start_prepared_lease_loop, LeaseBootPlan,
};
use reddb_server::storage::backend::LocalBackend;
use reddb_server::storage::profile::StorageDeployPreset;
use reddb_server::{RedDBOptions, RedDBRuntime};

const CHILD: &str = "REDDB_GENERATION_STACK_TEST_CHILD";
const DEFAULT_STACK_BYTES: usize = 512 * 1024;

fn boot(dir: &Path, remote_key: &str) -> (RedDBRuntime, Option<LeaseBootPlan>) {
    let mut options = RedDBOptions::persistent(dir.join("data.rdb"))
        .with_storage_profile(StorageDeployPreset::Serverless.selection())
        .expect("")
        .with_remote_backend(Arc::new(LocalBackend), remote_key)
        .with_atomic_remote_backend(Arc::new(LocalBackend));
    let plan = prepare_lease_loop_if_required(&mut options).expect("");
    let runtime = RedDBRuntime::with_options(options).expect("");
    (runtime, plan)
}

fn publish_and_restore(root: &Path) {
    let remote_key = root.join("remote").join("main.rdb");
    let remote_key = remote_key.to_string_lossy().to_string();
    let (writer, plan) = boot(&root.join("a"), &remote_key);
    start_prepared_lease_loop(&writer, plan).expect("");
    writer.exec("CREATE TABLE generation_rows (id INT, note TEXT)");

    let archive = writer.serverless_wal_archive().expect("").clone();
    let published = || {
        archive
            .metrics
            .generations_published_total
            .load(Ordering::Relaxed)
    };
    let target = published() + 2;
    let note = "n".repeat(1024);
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut written = 0;
    while published() < target {
        assert!(Instant::now() < deadline);
        writer.exec(&format!(
            "INSERT INTO generation_rows (id, note) VALUES ({written}, '{note}')"
        ));
        written += 1;
        std::thread::sleep(Duration::from_millis(5));
    }
    writer.graceful_shutdown(false).expect("");
    drop(archive);
    drop(writer);

    let (restored, plan) = boot(&root.join("b"), &remote_key);
    start_prepared_lease_loop(&restored, plan).expect("");
    let rows = restored.exec("SELECT id FROM generation_rows").result.len();
    assert_eq!(rows, written);
    restored.graceful_shutdown(false).expect("");
}

#[test]
fn a_generation_does_not_depend_on_the_default_thread_stack() {
    if let Some(root) = std::env::var_os(CHILD) {
        std::thread::Builder::new()
            .stack_size(32 * 1024 * 1024)
            .spawn(move || publish_and_restore(Path::new(&root)))
            .expect("")
            .join()
            .expect("");
        return;
    }
    let root = tempfile::tempdir_in(".").expect("");
    let name = Path::new(root.path().file_name().expect(""));
    let output = Command::new(std::env::current_exe().expect(""))
        .args([
            "--exact",
            "a_generation_does_not_depend_on_the_default_thread_stack",
            "--nocapture",
        ])
        .env(CHILD, name)
        .env("RUST_MIN_STACK", DEFAULT_STACK_BYTES.to_string())
        .env("RED_LEASE_REQUIRED", "true")
        .env("RED_LEASE_TTL_SECS", "30")
        .env("RED_LEASE_PREFIX", format!("{}/leases/", name.display()))
        .env("RED_SERVERLESS_WAL_ARCHIVE", "true")
        .env("RED_WAL_ARCHIVE_INTERVAL_MS", "200")
        .env("RED_SERVERLESS_GENERATION_WAL_BYTES", "65536")
        .output()
        .expect("");
    assert!(output.status.success());
}
