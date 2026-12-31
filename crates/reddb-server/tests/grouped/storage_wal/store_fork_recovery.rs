use crate::runtime_ext;
use reddb_server::api::DurabilityMode;
use reddb_server::{RedDBOptions, RedDBRuntime, StorageDeployPreset};
use runtime_ext::RuntimeTestExt;
use std::path::Path;
use std::time::{Duration, Instant};

struct CrashChild(std::process::Child);

impl Drop for CrashChild {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn options(path: &Path, mode: &str) -> RedDBOptions {
    RedDBOptions::persistent(path)
        .with_memory_budget(64 * 1024 * 1024)
        .with_storage_profile(StorageDeployPreset::Serverless.selection())
        .expect("")
        .with_durability_mode(match mode {
            "strict" => DurabilityMode::Strict,
            "grouped" => DurabilityMode::WalDurableGrouped,
            "async" => DurabilityMode::Async,
            _ => panic!(),
        })
}

fn rows(runtime: &RedDBRuntime) -> usize {
    runtime.exec("SELECT id FROM items").result.records.len()
}

#[test]
fn fork_crash_child() {
    let Some(path) = std::env::var_os("REDDB_FORK_CHILD") else {
        return;
    };
    let mode = std::env::var("REDDB_FORK_MODE").expect("");
    let operation = std::env::var("REDDB_FORK_OPERATION").expect("");
    let point = std::env::var("REDDB_FORK_POINT").expect("");
    let runtime = RedDBRuntime::with_options(options(Path::new(&path), &mode)).expect("");
    runtime.exec("CREATE TABLE items (id INT)");
    runtime.exec("INSERT INTO items (id) VALUES (1)");
    if operation != "create" {
        runtime.fork_store("candidate").expect("");
    }
    std::env::set_var("REDDB_STORE_FORK_CRASH_AT", point);
    match operation.as_str() {
        "create" => {
            runtime.fork_store("candidate").expect("");
        }
        "drop" => {
            runtime.drop_fork_store("candidate").expect("");
        }
        "detach" => {
            runtime.detach_fork_store("candidate").expect("");
        }
        "promote" => {
            runtime.promote_fork_store("candidate").expect("");
        }
        _ => panic!(),
    }
    std::process::exit(0);
}

fn run_child(path: &Path, operation: &str, mode: &str, point: &str) {
    let mut child = CrashChild(
        std::process::Command::new(std::env::current_exe().expect(""))
            .args([
                "--exact",
                "store_fork_recovery::fork_crash_child",
                "--nocapture",
            ])
            .env("REDDB_FORK_CHILD", &path)
            .env("REDDB_FORK_MODE", mode)
            .env("REDDB_FORK_OPERATION", operation)
            .env("REDDB_FORK_POINT", point)
            .spawn()
            .expect(""),
    );
    let deadline = Instant::now() + Duration::from_secs(60);
    let status = loop {
        if let Some(status) = child.0.try_wait().expect("") {
            break status;
        }
        assert!(Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(20));
    };
    assert_eq!(
        status.code(),
        Some(if point == "acknowledged" { 0 } else { 173 })
    );
}

fn campaign(operation: &str, mode: &str, points: &[&str]) {
    for point in points {
        let directory = tempfile::tempdir().expect("");
        let path = directory.path().join("data.rdb");
        run_child(&path, operation, mode, point);
        for _ in 0..3 {
            let runtime = RedDBRuntime::with_options(options(&path, mode)).expect("");
            assert_eq!(rows(&runtime), 1);
            let ready = operation == "create" && !matches!(*point, "create_intent" | "create_copy");
            assert_eq!(
                runtime.list_store_forks().expect("").len(),
                usize::from(ready)
            );
            if ready || matches!(operation, "detach" | "promote") {
                let child_path = runtime.fork_store_path("candidate").expect("").expect("");
                let child = RedDBRuntime::with_options(options(&child_path, mode)).expect("");
                assert_eq!(rows(&child), 1);
                assert!(child.list_store_forks().expect("").is_empty());
            } else {
                assert!(runtime.fork_store_path("candidate").expect("").is_none());
                let databases = std::fs::read_dir(directory.path())
                    .expect("")
                    .filter_map(Result::ok)
                    .filter(|entry| {
                        entry
                            .path()
                            .extension()
                            .is_some_and(|extension| extension == "rdb")
                    })
                    .count();
                assert_eq!(databases, 1);
            }
            runtime.checkpoint().expect("");
            assert!(!reddb_file::physical_metadata_binary_path(&path).exists());
            assert!(!reddb_file::OperationalManifest::for_db_path(&path)
                .current_manifest_path_for_test()
                .exists());
        }
    }
}

macro_rules! recovery_modes {
    ($name:ident, $operation:literal, $points:expr) => {
        mod $name {
            use super::*;
            #[test]
            fn strict() {
                campaign($operation, "strict", $points);
            }
            #[test]
            fn grouped() {
                campaign($operation, "grouped", $points);
            }
            #[test]
            fn asynchronous() {
                campaign($operation, "async", $points);
            }
        }
    };
}

recovery_modes!(
    create,
    "create",
    &[
        "create_intent",
        "create_copy",
        "create_origin",
        "create_snapshot",
        "create_ready",
        "acknowledged"
    ]
);
recovery_modes!(
    discard,
    "drop",
    &["drop_intent", "drop_wal", "drop_ready", "acknowledged"]
);
recovery_modes!(
    detach,
    "detach",
    &["release_intent", "release_ready", "acknowledged"]
);
recovery_modes!(
    promote,
    "promote",
    &["release_intent", "release_ready", "acknowledged"]
);

#[test]
fn interrupted_drop_refuses_a_replaced_database_and_can_retry() {
    let directory = tempfile::tempdir().expect("");
    let parent_path = directory.path().join("data.rdb");
    run_child(&parent_path, "drop", "strict", "drop_intent");
    let child_path = std::fs::read_dir(directory.path())
        .expect("")
        .map(|entry| entry.expect("").path())
        .find(|path| {
            path != &parent_path && path.extension().is_some_and(|extension| extension == "rdb")
        })
        .expect("");
    let original = std::fs::read(&child_path).expect("");
    let foreign_path = directory.path().join("foreign.rdb");
    {
        let foreign = RedDBRuntime::with_options(options(&foreign_path, "strict")).expect("");
        foreign.exec("CREATE TABLE unrelated (id INT)");
        foreign.checkpoint().expect("");
    }
    std::fs::copy(&foreign_path, &child_path).expect("");
    let foreign_bytes = std::fs::read(&child_path).expect("");
    assert!(RedDBRuntime::with_options(options(&parent_path, "strict")).is_err());
    assert_eq!(std::fs::read(&child_path).expect(""), foreign_bytes);
    std::fs::write(&child_path, original).expect("");
    let parent = RedDBRuntime::with_options(options(&parent_path, "strict")).expect("");
    assert!(parent.list_store_forks().expect("").is_empty());
    assert!(!child_path.exists());
    assert_eq!(rows(&parent), 1);
}
