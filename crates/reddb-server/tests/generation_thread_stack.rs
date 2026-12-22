//! Publishing a generation runs a checkpoint, so its thread needs a deeper
//! stack than the platform default. An overflow aborts the whole server.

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
/// Default stack of the child's threads: less than one publication needs, more
/// than any other thread without an explicit size needs.
const DEFAULT_STACK_BYTES: usize = 512 * 1024;

fn boot(dir: &Path, remote_key: &str) -> (RedDBRuntime, Option<LeaseBootPlan>) {
    let mut options = RedDBOptions::persistent(dir.join("data.rdb"))
        .with_storage_profile(StorageDeployPreset::Serverless.selection())
        .expect("serverless preset")
        .with_remote_backend(Arc::new(LocalBackend), remote_key)
        .with_atomic_remote_backend(Arc::new(LocalBackend));
    let plan = prepare_lease_loop_if_required(&mut options).expect("prepare the lease");
    let runtime = RedDBRuntime::with_options(options).expect("open the store");
    (runtime, plan)
}

fn publish_and_restore(root: &Path) {
    let remote_key = root.join("remote").join("main.rdb");
    let remote_key = remote_key.to_string_lossy().to_string();
    let (writer, plan) = boot(&root.join("a"), &remote_key);
    start_prepared_lease_loop(&writer, plan).expect("claim the lease");
    writer
        .execute_query("CREATE TABLE generation_rows (id INT, note TEXT)")
        .expect("create");

    let archive = writer
        .serverless_wal_archive()
        .expect("generation mode")
        .clone();
    let published = || {
        archive
            .metrics
            .generations_published_total
            .load(Ordering::Relaxed)
    };
    // The claim publishes the first generation on this thread. The next ones
    // come from the generation thread.
    let target = published() + 2;
    let note = "n".repeat(1024);
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut written = 0;
    while published() < target {
        assert!(Instant::now() < deadline, "no generation was published");
        writer
            .execute_query(&format!(
                "INSERT INTO generation_rows (id, note) VALUES ({written}, '{note}')"
            ))
            .expect("insert");
        written += 1;
        std::thread::sleep(Duration::from_millis(5));
    }
    std::thread::sleep(Duration::from_millis(1500));
    report_stacks();
    writer.graceful_shutdown(false).expect("shut down");
    drop(archive);
    drop(writer);

    let (restored, plan) = boot(&root.join("b"), &remote_key);
    start_prepared_lease_loop(&restored, plan).expect("claim after the restore");
    let rows = restored
        .execute_query("SELECT id FROM generation_rows")
        .expect("read rows")
        .result
        .len();
    assert_eq!(rows, written, "every confirmed row is restored");
    restored.graceful_shutdown(false).expect("shut down");
}

#[test]
fn a_generation_does_not_depend_on_the_default_thread_stack() {
    if let Some(root) = std::env::var_os(CHILD) {
        // The small default applies to the test's own thread too.
        std::thread::Builder::new()
            .stack_size(32 * 1024 * 1024)
            .spawn(move || publish_and_restore(Path::new(&root)))
            .expect("start the test body")
            .join()
            .expect("publish and restore");
        return;
    }
    // LocalBackend uses filesystem paths as object keys, and a key can't
    // contain a Windows drive.
    let root = tempfile::tempdir_in(".").expect("root");
    let name = Path::new(root.path().file_name().expect("temporary directory"));
    let output = Command::new(std::env::current_exe().expect("test binary"))
        .args([
            "--exact",
            "a_generation_does_not_depend_on_the_default_thread_stack",
            "--nocapture",
        ])
        .env(CHILD, name)
        .env("RUST_MIN_STACK", std::env::var("B226_DEFAULT").unwrap_or(DEFAULT_STACK_BYTES.to_string()))
        .env("RED_LEASE_REQUIRED", "true")
        .env("RED_LEASE_TTL_SECS", "30")
        .env("RED_LEASE_PREFIX", format!("{}/leases/", name.display()))
        .env("RED_SERVERLESS_WAL_ARCHIVE", "true")
        .env("RED_WAL_ARCHIVE_INTERVAL_MS", "200")
        .env("RED_SERVERLESS_GENERATION_WAL_BYTES", "65536")
        .output()
        .expect("run the child");
    for line in String::from_utf8_lossy(&output.stderr).lines().chain(String::from_utf8_lossy(&output.stdout).lines()) {
        if line.contains("STACK") || line.contains("overflow") { println!("{line}"); }
    }
    assert!(
        output.status.success(),
        "{}\n{}\n{}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

fn report_stacks() {
    let smaps = std::fs::read_to_string("/proc/self/smaps").unwrap();
    for task in std::fs::read_dir("/proc/self/task").unwrap() {
        let task = task.unwrap().path();
        let name = std::fs::read_to_string(task.join("comm")).unwrap_or_default();
        let call = std::fs::read_to_string(task.join("syscall")).unwrap_or_default();
        let fields: Vec<&str> = call.split_whitespace().collect();
        if fields.len() < 3 { println!("STACK {:16} running", name.trim()); continue; }
        let sp = u64::from_str_radix(fields[fields.len() - 2].trim_start_matches("0x"), 16).unwrap();
        let (mut inside, mut size) = (false, 0u64);
        for line in smaps.lines() {
            if let Some((range, _)) = line.split_once(' ') {
                if let Some((a, b)) = range.split_once('-') {
                    if let (Ok(a), Ok(b)) = (u64::from_str_radix(a, 16), u64::from_str_radix(b, 16)) { inside = a <= sp && sp < b; size = b - a; continue; }
                }
            }
            if inside && (line.starts_with("Rss:") || line.starts_with("AnonHugePages:")) {
                println!("STACK {:16} size {:6} KiB  {}", name.trim(), size / 1024, line);
            }
        }
    }
}
