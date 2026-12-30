#[path = "support/runtime_ext.rs"]
mod runtime_ext;
use runtime_ext::RuntimeTestExt;
use std::fs;
use std::path::{Path, PathBuf};

use reddb_file::layout::retired;
use reddb_server::pager_zone_migration::{
    backup_path_for, migrate_to_zoned, revert_to_sidecars, ZoneMigrationError,
};
use reddb_server::storage::engine::page::PageType;
use reddb_server::storage::engine::pager::{Pager, PagerError};
use reddb_server::{RedDBOptions, RedDBRuntime};

const RETIRED_PHASE1_SUFFIXES: [&str; 4] = ["rdb-hdr", "rdb-meta", "-hdr", "-meta"];

fn temp_dir(label: &str) -> tempfile::TempDir {
    tempfile::Builder::new()
        .prefix(&format!("reddb-test-phase1-{label}-"))
        .tempdir()
        .expect("")
}

fn census(dir: &Path) -> Vec<PathBuf> {
    let mut found = Vec::new();
    let mut stack = vec![dir.to_path_buf()];
    while let Some(current) = stack.pop() {
        let Ok(entries) = fs::read_dir(&current) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                stack.push(path);
                continue;
            }
            let name = entry.file_name().to_string_lossy().to_string();
            if RETIRED_PHASE1_SUFFIXES
                .iter()
                .any(|suffix| name.ends_with(suffix))
            {
                found.push(path);
            }
        }
    }
    found.sort();
    found
}

fn assert_no_phase1_sidecars(dir: &Path, after: &str) {
    let found = census(dir);
    assert!(found.is_empty());
}

#[test]
fn a_promoted_embedded_store_never_creates_a_phase_one_sidecar() {
    let dir = temp_dir("lifecycle");
    let path = dir.path().join("data.rdb");

    assert_no_phase1_sidecars(dir.path(), "an empty directory");

    {
        let runtime = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("");
        assert_no_phase1_sidecars(dir.path(), "store creation");

        runtime.exec("CREATE TABLE users (id INT, name TEXT)");
        assert_no_phase1_sidecars(dir.path(), "DDL");

        runtime.exec("INSERT INTO users (id, name) VALUES (1, 'ada'), (2, 'linus')");
        assert_no_phase1_sidecars(dir.path(), "DML");

        runtime.flush().expect("");
        assert_no_phase1_sidecars(dir.path(), "checkpoint");
    }
    assert_no_phase1_sidecars(dir.path(), "close");

    {
        let runtime = RedDBRuntime::with_options(RedDBOptions::persistent(&path)).expect("");
        assert_no_phase1_sidecars(dir.path(), "reopen");

        let rows = runtime.exec("SELECT * FROM users");
        assert_eq!(rows.result.records.len(), 2);

        runtime.exec("INSERT INTO users (id, name) VALUES (3, 'grace')");
        runtime.flush().expect("");
        assert_no_phase1_sidecars(dir.path(), "DML + checkpoint after reopen");
    }
    assert_no_phase1_sidecars(dir.path(), "final close");
}

#[test]
fn the_promoted_embedded_profile_keeps_everything_in_one_file() {
    let dir = temp_dir("single_file");
    let path = dir.path().join("data.rdb");

    {
        let runtime = RedDBRuntime::with_options(
            RedDBOptions::persistent(&path).with_bounded_disk_residency(false),
        )
        .expect("");
        runtime.exec("CREATE TABLE t (id INT)");
        runtime.exec("INSERT INTO t (id) VALUES (1)");
        runtime.flush().expect("");
    }

    let mut names: Vec<String> = fs::read_dir(dir.path())
        .expect("")
        .map(|entry| entry.expect("").file_name().to_string_lossy().into())
        .collect();
    names.sort();
    assert_eq!(names, vec!["data.rdb".to_string()]);
}

fn populate(path: &Path, rows: usize) -> u32 {
    let pager = Pager::open_default(path).expect("");
    let mut page = pager.allocate_page(PageType::BTreeLeaf).expect("");
    let page_id = page.page_id();
    for row in 0..rows {
        page.insert_cell(
            format!("key-{row}").as_bytes(),
            format!("value-{row}").as_bytes(),
        )
        .expect("");
    }
    pager.write_page(page_id, page).expect("");
    pager.sync().expect("");
    drop(pager);
    page_id
}

fn assert_rows_readable(path: &Path, page_id: u32, rows: usize) {
    let pager = Pager::open_default(path).expect("");
    let page = pager.read_page(page_id).expect("");
    assert_eq!(usize::from(page.cell_count()), rows);
    for row in 0..rows {
        let (key, value) = page.read_cell(row).expect("");
        assert_eq!(key, format!("key-{row}").as_bytes());
        assert_eq!(value, format!("value-{row}").as_bytes());
    }
    drop(pager);
}

fn sidecars_present(path: &Path) -> bool {
    retired::first_present_phase1_sidecar(path).is_some()
}

#[test]
fn migration_never_overwrites_an_existing_rollback_file() {
    let dir = temp_dir("existing_backup");
    let path = dir.path().join("data.rdb");
    populate(&path, 2);
    revert_to_sidecars(&path).expect("");
    let backup = backup_path_for(&path);
    fs::write(&backup, b"previous rollback point").expect("");
    let hdr = retired::pager_header_shadow_path_v0(&path);
    let meta = retired::pager_meta_shadow_path_v0(&path);
    let before: Vec<_> = [&path, &hdr, &meta, &backup]
        .iter()
        .map(|p| fs::read(p).expect(""))
        .collect();

    let err = migrate_to_zoned(&path).expect_err("existing backup must block migration");
    assert!(
        matches!(err, ZoneMigrationError::Io(ref e) if e.kind() == std::io::ErrorKind::AlreadyExists)
    );
    let after: Vec<_> = [&path, &hdr, &meta, &backup]
        .iter()
        .map(|p| fs::read(p).expect(""))
        .collect();
    assert_eq!(before, after);
}

#[test]
fn migrate_and_revert_round_trip_preserves_a_populated_store_byte_for_byte() {
    let dir = temp_dir("round_trip");
    let path = dir.path().join("data.rdb");
    let page_id = populate(&path, 8);
    revert_to_sidecars(&path).expect("");
    assert!(sidecars_present(&path));
    let legacy_bytes = fs::read(&path).expect("");
    let legacy_hdr = fs::read(retired::pager_header_shadow_path_v0(&path)).expect("");
    let legacy_meta = fs::read(retired::pager_meta_shadow_path_v0(&path)).expect("");
    match Pager::open_default(&path) {
        Ok(_) => panic!(),
        Err(err) => {
            assert!(matches!(err, PagerError::LegacySidecarStore { .. }));
            assert!(err.to_string().contains("migration tool"));
        }
    }
    let report = migrate_to_zoned(&path).expect("");
    assert!(!report.removed_sidecars.is_empty());
    assert!(!report.header_recovered_from_shadow);
    assert!(!sidecars_present(&path));
    assert!(report.backup_path.exists());
    assert_rows_readable(&path, page_id, 8);
    revert_to_sidecars(&path).expect("");
    assert_eq!(fs::read(&path).expect(""), legacy_bytes);
    assert_eq!(
        fs::read(retired::pager_header_shadow_path_v0(&path)).expect(""),
        legacy_hdr
    );
    assert_eq!(
        fs::read(retired::pager_meta_shadow_path_v0(&path)).expect(""),
        legacy_meta
    );
    assert!(!backup_path_for(&path).exists());
}

#[test]
fn legacy_revert_preserves_guarded_stores_and_their_rollback_files() {
    use reddb_engine::storage::pager::{NoWal, Pager as CorePager, PagerConfig};
    use reddb_file::{OpenMode, StdVfs, Vfs};

    for capability in [
        reddb_file::file_format::FILE_CAPABILITY_CATALOG_ROOT,
        reddb_file::file_format::FILE_CAPABILITY_RECOVERY_READ_ONLY,
        reddb_file::file_format::FILE_CAPABILITY_TREE_PROOFS,
        reddb_file::file_format::FILE_CAPABILITY_DWB_PUBLICATION,
    ] {
        let dir = temp_dir("guarded_revert");
        let path = dir.path().join("data.rdb");
        let page_id = populate(&path, 8);
        let backup = backup_path_for(&path);
        fs::copy(&path, &backup).expect("");
        let backup_bytes = fs::read(&backup).expect("");
        let pager = CorePager::open_owned(
            StdVfs.open(&path, OpenMode::create_keep()).expect(""),
            path.clone(),
            PagerConfig::default(),
            NoWal,
            false,
        )
        .expect("");
        pager.fence_required_capabilities(capability).expect("");
        drop(pager);
        let source_bytes = fs::read(&path).expect("");

        let error = revert_to_sidecars(&path).expect_err("legacy revert must refuse guarded files");
        assert!(
            matches!(error, ZoneMigrationError::Io(ref error) if error.kind() == std::io::ErrorKind::InvalidData)
        );
        assert_eq!(fs::read(&path).expect(""), source_bytes);
        assert_eq!(fs::read(&backup).expect(""), backup_bytes);
        assert_no_phase1_sidecars(dir.path(), "refusing a guarded revert");
        assert_rows_readable(&backup, page_id, 8);
    }
}

#[test]
fn phase1_migration_refuses_unrecovered_dwb_without_modifying_files() {
    for contents in [&[][..], &b"unrecovered DWB bytes"[..]] {
        let dir = temp_dir("legacy_dwb");
        let path = dir.path().join("data.rdb");
        populate(&path, 2);
        revert_to_sidecars(&path).expect("");
        let dwb = retired::pager_dwb_shadow_path_v0(&path);
        fs::write(&dwb, contents).expect("");
        let hdr = retired::pager_header_shadow_path_v0(&path);
        let meta = retired::pager_meta_shadow_path_v0(&path);
        let before: Vec<_> = [&path, &hdr, &meta, &dwb]
            .iter()
            .map(|p| fs::read(p).expect(""))
            .collect();

        let err = migrate_to_zoned(&path).expect_err("DWB recovery is not implemented");
        assert!(matches!(err, ZoneMigrationError::LegacyDwbUnsupported(_)));
        assert!(!backup_path_for(&path).exists());
        let after: Vec<_> = [&path, &hdr, &meta, &dwb]
            .iter()
            .map(|p| fs::read(p).expect(""))
            .collect();
        assert_eq!(before, after);
    }
}

#[test]
fn phase1_migration_refuses_dwb_after_an_earlier_partial_conversion() {
    let dir = temp_dir("partial_with_dwb");
    let path = dir.path().join("data.rdb");
    populate(&path, 2);
    revert_to_sidecars(&path).expect("");
    migrate_to_zoned(&path).expect("");
    let dwb = retired::pager_dwb_shadow_path_v0(&path);
    fs::write(&dwb, b"unrecovered DWB bytes").expect("");
    let before_data = fs::read(&path).expect("");
    let before_backup = fs::read(backup_path_for(&path)).expect("");

    let err = migrate_to_zoned(&path).expect_err("DWB recovery is not implemented");
    assert!(matches!(err, ZoneMigrationError::LegacyDwbUnsupported(_)));
    assert_eq!(fs::read(&path).expect(""), before_data);
    assert_eq!(fs::read(backup_path_for(&path)).expect(""), before_backup);
    assert_eq!(fs::read(&dwb).expect(""), b"unrecovered DWB bytes");
}

#[test]
fn migration_recovers_the_header_from_the_shadow_when_page_zero_is_torn() {
    let dir = temp_dir("torn_page_zero");
    let path = dir.path().join("data.rdb");
    let page_id = populate(&path, 3);
    revert_to_sidecars(&path).expect("");
    let mut torn = fs::read(&path).expect("");
    torn[32..36].copy_from_slice(&[0, 0, 0, 0]);
    fs::write(&path, &torn).expect("");

    let report = migrate_to_zoned(&path).expect("");
    assert!(report.header_recovered_from_shadow);
    assert_rows_readable(&path, page_id, 3);
}

#[test]
fn migrating_a_zoned_store_is_refused_rather_than_discarding_its_superblocks() {
    let dir = temp_dir("already_zoned");
    let path = dir.path().join("data.rdb");
    populate(&path, 2);

    match migrate_to_zoned(&path) {
        Ok(_) => panic!(),
        Err(err) => assert!(matches!(err, ZoneMigrationError::NotALegacyStore(_))),
    }
    fs::write(retired::pager_header_shadow_path_v0(&path), [0u8; 16_384]).expect("");
    match migrate_to_zoned(&path) {
        Ok(_) => panic!(),
        Err(err) => {
            assert!(matches!(err, ZoneMigrationError::AlreadyZoned(_)));
            assert!(err
                .to_string()
                .contains("already has a valid superblock zone"));
        }
    }
}
