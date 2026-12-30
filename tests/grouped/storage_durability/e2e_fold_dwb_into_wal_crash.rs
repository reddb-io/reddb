use crate::runtime_ext::RuntimeTestExt;
#[allow(dead_code)]
#[path = "../../support/mod.rs"]
mod support;

use reddb::storage::engine::{Page, PAGE_SIZE};
use reddb::{
    set_fold_dwb_into_wal_enabled, RedDBError, RedDBOptions, RedDBRuntime, StorageDeployPreset,
};
use reddb_engine::storage::pager_io::dwb_zone_offset;
use reddb_types::Value;
use std::fs::OpenOptions;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::Path;
use std::sync::Mutex;

const ROWS: usize = 25;

static POLICY_GUARD: Mutex<()> = Mutex::new(());

fn operational_options(path: &Path) -> RedDBOptions {
    RedDBOptions::persistent(path)
        .with_storage_profile(StorageDeployPreset::PrimaryReplicaProductionHa.selection())
        .expect("")
}

fn populate(prefix: &str) -> support::TempDbFile {
    let db = support::temp_db_file(prefix);
    let path = db.path();

    let rt = RedDBRuntime::with_options(operational_options(path)).expect("");
    rt.exec("CREATE TABLE crash_rows (n INTEGER, label TEXT)");
    for i in 0..ROWS {
        rt.exec(&format!(
            "INSERT INTO crash_rows (n, label) VALUES ({i}, 'row-{i}')"
        ));
    }
    rt.checkpoint().expect("");
    drop(rt);
    db
}

fn publish_recovery_frame(file: &mut std::fs::File, bytes: &[u8], frame: &[u8]) {
    use reddb_file::{file_format as f, PAGED_SUPERBLOCK_SLOT_SIZE};
    let selected = reddb_file::select_paged_superblock(bytes).expect("");
    let start = selected.copy_index * PAGED_SUPERBLOCK_SLOT_SIZE;
    let mut image = [0; PAGED_SUPERBLOCK_SLOT_SIZE];
    image.copy_from_slice(&bytes[start..start + PAGED_SUPERBLOCK_SLOT_SIZE]);
    let authority = f::DwbPublication {
        phase: f::DwbPhase::Ready,
        frame_bytes: u32::try_from(frame.len()).expect(""),
        digest: f::dwb_frame_digest(frame),
    };
    f::set_database_header_dwb_publication(&mut image, Some(authority)).expect("");
    for step in 1..=reddb_file::PAGED_SUPERBLOCK_SLOT_COUNT {
        let copy = (selected.copy_index + step) % reddb_file::PAGED_SUPERBLOCK_SLOT_COUNT;
        reddb_file::seal_paged_superblock_slot(&mut image, copy, selected.generation + step as u64)
            .expect("");
        file.seek(SeekFrom::Start(reddb_file::paged_superblock_slot_offset(
            copy,
        )))
        .expect("");
        file.write_all(&image).expect("");
        file.sync_all().expect("");
    }
}

fn corrupt_live_page(path: &Path, stage_recovery_image: bool) -> u32 {
    let bytes = std::fs::read(path).expect("");
    let needle = b"row-24";
    let offset = bytes
        .windows(needle.len())
        .position(|part| part == needle)
        .expect("");
    let page_id = u32::try_from(offset / PAGE_SIZE).expect("");
    let page_offset = u64::from(page_id) * PAGE_SIZE as u64;
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .expect("");
    file.seek(SeekFrom::Start(page_offset)).expect("");
    let mut image = [0; PAGE_SIZE];
    file.read_exact(&mut image).expect("");
    let page = Page::from_bytes(image);
    page.verify_checksum().expect("");
    assert_eq!(page.page_id(), page_id);
    if stage_recovery_image {
        let frame = reddb_file::encode_paged_dwb_frame([(page_id, page.as_bytes())]);
        file.seek(SeekFrom::Start(dwb_zone_offset())).expect("");
        file.write_all(&frame).expect("");
        file.sync_all().expect("");
        publish_recovery_frame(&mut file, &bytes, &frame);
    }
    file.seek(SeekFrom::Start(page_offset + 128)).expect("");
    file.write_all(&vec![0xA5; PAGE_SIZE / 2]).expect("");
    file.sync_all().expect("");
    page_id
}

fn reopen_and_verify(path: &Path) {
    for _ in 0..2 {
        let rt = RedDBRuntime::with_options(operational_options(path)).expect("");
        let result = rt.exec("SELECT n, label FROM crash_rows ORDER BY n");
        assert_eq!(result.result.records.len(), ROWS);
        for (index, record) in result.result.records.iter().enumerate() {
            assert_eq!(
                record.get("n"),
                Some(&Value::Integer(i64::try_from(index).expect("")))
            );
            assert_eq!(
                record.get("label"),
                Some(&Value::text(format!("row-{index}")))
            );
        }
    }
}

fn corruption_without_recovery_image_fails_closed(fold: bool) {
    let _guard = POLICY_GUARD
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    set_fold_dwb_into_wal_enabled(fold);
    std::env::remove_var("REDDB_FOLD_DWB_INTO_WAL");
    let db = populate("corruption_without_dwb");
    let page_id = corrupt_live_page(db.path(), false);
    match RedDBRuntime::with_options(operational_options(db.path())) {
        Err(RedDBError::StorageIntegrity(error)) => {
            assert_eq!(error.zone, "page");
            assert_eq!(error.id, page_id.to_string());
            assert_eq!(error.collection.as_deref(), Some("crash_rows"));
        }
        Err(error) => panic!("{error:?}"),
        Ok(_) => panic!(),
    }
    set_fold_dwb_into_wal_enabled(false);
}

#[test]
fn committed_page_corruption_fails_closed_with_fold_off() {
    corruption_without_recovery_image_fails_closed(false);
}

#[test]
fn committed_page_corruption_fails_closed_with_fold_on() {
    corruption_without_recovery_image_fails_closed(true);
}

#[test]
fn crash_during_page_write_recovers_with_fold_off() {
    let _g = POLICY_GUARD.lock().unwrap_or_else(|err| err.into_inner());
    set_fold_dwb_into_wal_enabled(false);
    std::env::remove_var("REDDB_FOLD_DWB_INTO_WAL");

    let db = populate("crash_fold_off");
    let path = db.path();
    corrupt_live_page(path, true);
    reopen_and_verify(path);
}

#[test]
fn crash_during_page_write_recovers_with_fold_on() {
    let _g = POLICY_GUARD.lock().unwrap_or_else(|err| err.into_inner());
    set_fold_dwb_into_wal_enabled(true);
    std::env::remove_var("REDDB_FOLD_DWB_INTO_WAL");

    let db = populate("crash_fold_on");
    let path = db.path();
    corrupt_live_page(path, true);
    reopen_and_verify(path);
    set_fold_dwb_into_wal_enabled(false);
}
