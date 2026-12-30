use super::*;
use crate::storage::engine::{pager, Page, PAGE_SIZE};
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

const TEST: &str =
    "runtime::recovery_io_faults::interrupted_dwb_recovery_preserves_rows_indexes_and_progress";
const CHILD_PATH: &str = "REDDB_RECOVERY_IO_PATH";
const CHILD_STAGE: &str = "REDDB_RECOVERY_IO_STAGE";
const CHILD_FAULT: &str = "REDDB_RECOVERY_IO_FAULT";

fn open(path: &Path) -> RedDBResult<RedDBRuntime> {
    let runtime = crate::storage::RedDB::with_disk_residency_for_qualification(|| {
        RedDBRuntime::with_options(
            RedDBOptions::persistent(path)
                .with_memory_budget(64 * 1024 * 1024)
                .with_storage_profile(
                    crate::storage::profile::StorageDeployPreset::PrimaryReplicaDev.selection(),
                )
                .expect(""),
        )
    })?;
    runtime.background_tasks.as_ref().expect("").shutdown();
    Ok(runtime)
}

fn assert_rows(runtime: &RedDBRuntime, retry: bool) {
    for (id, expected) in [(1, "committed"), (2, "keep"), (3, "new")] {
        let result = runtime.exec(&format!(
            "SELECT payload FROM recovery_rows WHERE id = {id}"
        ));
        assert_eq!(result.result.records.len(), 1);
        assert_eq!(
            result.result.records[0].get("payload"),
            Some(&Value::text(expected))
        );
    }
    let old = runtime.exec("SELECT id FROM recovery_rows WHERE org_id = 'org-a'");
    assert!(old.result.records.is_empty());
    let indexed = runtime
        .exec("SELECT id, org_id, payload FROM recovery_rows WHERE org_id >= 'org-a' AND org_id < 'org-z' ORDER BY id");
    let scan = runtime.exec("SELECT id, org_id, payload FROM recovery_rows ORDER BY id");
    let expected = if retry { 4 } else { 3 };
    for result in [&indexed, &scan] {
        assert_eq!(result.result.records.len(), expected);
        for (record, (id, org, payload)) in result.result.records.iter().zip([
            (1, "org-x", "committed"),
            (2, "org-b", "keep"),
            (3, "org-c", "new"),
            (4, "org-d", "retry"),
        ]) {
            assert_eq!(record.get("id"), Some(&Value::Integer(id)));
            assert_eq!(record.get("org_id"), Some(&Value::text(org)));
            assert_eq!(record.get("payload"), Some(&Value::text(payload)));
        }
    }
}

fn child(path: &Path, stage: &str, fault: &str) {
    match stage {
        "seed" => {
            let runtime = open(path).expect("");
            for sql in [
                "SET CONFIG runtime.mvcc.autovacuum.enabled = false",
                "CREATE TABLE recovery_rows (id INT, org_id TEXT, payload TEXT)",
                "CREATE UNIQUE INDEX recovery_id ON recovery_rows (id) USING HASH",
                "CREATE INDEX recovery_org ON recovery_rows (org_id) USING BTREE",
                "INSERT INTO recovery_rows (id,org_id,payload) VALUES (1,'org-a','original'),(2,'org-b','keep')",
            ] {
                runtime.execute_query(sql).expect(sql);
            }
            runtime.checkpoint().expect("");
            for sql in [
                "BEGIN",
                "UPDATE recovery_rows SET org_id = 'org-x', payload = 'committed' WHERE id = 1",
                "INSERT INTO recovery_rows (id,org_id,payload) VALUES (3,'org-c','new')",
                "COMMIT",
            ] {
                runtime.execute_query(sql).expect(sql);
            }
            std::env::set_var("REDDB_TEST_CATALOG_HOME_IO_PREFIX", "17");
            let error = runtime
                .checkpoint()
                .expect_err("leave a durable DWB catalog frame");
            assert!(error.to_string().contains("injected pager disk full"));
            std::process::exit(199);
        }
        "recover" => {
            let bytes = std::fs::read(path).expect("");
            let start =
                usize::try_from(reddb_engine::storage::pager_io::dwb_zone_offset()).expect("");
            let entries = reddb_file::decode_paged_dwb_frame(
                &bytes[start..start + reddb_engine::storage::pager_io::DWB_ZONE_BYTES],
            )
            .expect("");
            let home = entries
                .iter()
                .find(|entry| {
                    Page::from_bytes(entry.page).page_type().ok()
                        == Some(crate::storage::engine::PageType::Header)
                })
                .map(|entry| u64::from(entry.page_id) * PAGE_SIZE as u64);
            assert!(home.is_some());
            let clear = Some(reddb_engine::storage::pager_io::dwb_zone_offset());
            let faults = pager::PagerFaults::of_next_open();
            match fault {
                "home-empty" => faults.fail_next_write(home, 0),
                "home-partial" => faults.fail_next_write(home, 17),
                "home-sync" => faults.fail_sync_after(reddb_file::PAGED_SUPERBLOCK_SLOT_COUNT),
                "clear-empty" => faults.fail_next_write(clear, 0),
                "clear-partial" => faults.fail_next_write(clear, 17),
                "clear-sync" => {
                    faults.fail_sync_after(2 * reddb_file::PAGED_SUPERBLOCK_SLOT_COUNT + 1)
                }
                _ => panic!("unknown recovery fault {fault}"),
            }
            let error = match open(path) {
                Ok(_) => panic!("fault must prevent the recovering runtime from serving requests"),
                Err(error) => error,
            };
            assert!(error.to_string().contains("injected pager"));
        }
        "verify" => {
            {
                let runtime = open(path).expect("");
                assert_rows(&runtime, false);
                runtime.exec_err(
                    "INSERT INTO recovery_rows (id,org_id,payload) VALUES (1,'org-e','duplicate')",
                );
                runtime.exec(
                    "INSERT INTO recovery_rows (id,org_id,payload) VALUES (4,'org-d','retry')",
                );
                assert_rows(&runtime, true);
                runtime.checkpoint().expect("");
                assert!(runtime
                    .verify_persisted_indexes("recovery_rows")
                    .expect("")
                    .is_empty());
            }
            let runtime = open(path).expect("");
            assert_rows(&runtime, true);
        }
        _ => panic!("unknown child stage {stage}"),
    }
    std::process::exit(199);
}

fn run_child(path: &Path, stage: &str, fault: &str) {
    let mut child = Command::new(std::env::current_exe().expect(""))
        .args(["--exact", TEST, "--nocapture"])
        .env(CHILD_PATH, path)
        .env(CHILD_STAGE, stage)
        .env(CHILD_FAULT, fault)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("");
    let deadline = Instant::now() + Duration::from_secs(60);
    while child.try_wait().expect("").is_none() {
        if Instant::now() >= deadline {
            child.kill().expect("");
            let output = child.wait_with_output().expect("");
            panic!(
                "recovery made no progress: {stage}/{fault}: {}",
                String::from_utf8_lossy(&output.stderr)
            );
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    let output = child.wait_with_output().expect("");
    assert_eq!(output.status.code(), Some(199));
}

#[test]
fn interrupted_dwb_recovery_preserves_rows_indexes_and_progress() {
    if let Some(path) = std::env::var_os(CHILD_PATH) {
        child(
            Path::new(&path),
            &std::env::var(CHILD_STAGE).expect(""),
            &std::env::var(CHILD_FAULT).expect(""),
        );
    }
    for fault in [
        "home-empty",
        "home-partial",
        "home-sync",
        "clear-empty",
        "clear-partial",
        "clear-sync",
    ] {
        let directory = tempfile::tempdir().expect("");
        let path = directory.path().join("recovery.rdb");
        run_child(&path, "seed", fault);
        let wal_path = reddb_file::layout::unified_wal_path(&path);
        let wal = std::fs::read(&wal_path).expect("");
        let bytes = std::fs::read(&path).expect("");
        let start = usize::try_from(reddb_engine::storage::pager_io::dwb_zone_offset()).expect("");
        let frame = &bytes[start..start + reddb_engine::storage::pager_io::DWB_ZONE_BYTES];
        let entries = reddb_file::decode_paged_dwb_frame(frame).expect("");
        assert!(entries.iter().any(|entry| {
            entry.page_id >= reddb_engine::storage::pager_io::FIRST_ALLOCATABLE_PAGE
                && Page::from_bytes(entry.page).page_type().ok()
                    == Some(crate::storage::engine::PageType::Header)
        }));
        for _ in 0..if fault.starts_with("home-") { 2 } else { 1 } {
            run_child(&path, "recover", fault);
            assert_eq!(std::fs::read(&wal_path).expect(""), wal);
            if fault.starts_with("home-") {
                let after = std::fs::read(&path).expect("");
                assert_eq!(&after[start..start + frame.len()], frame);
            }
        }
        run_child(&path, "verify", fault);
    }
}
