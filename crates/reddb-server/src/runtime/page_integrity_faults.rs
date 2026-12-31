use super::*;
use crate::storage::engine::{Page, PageType, Pager, PagerConfig, PAGE_SIZE};
use crate::storage::profile::StorageDeployPreset;
use std::collections::BTreeMap;
use std::io::{Seek, SeekFrom, Write};
use std::path::Path;

#[path = "catalog_publication_faults.rs"]
mod catalog_publication_faults;

#[path = "resident_generation_faults.rs"]
mod resident_generation_faults;

#[path = "legacy_generation_faults.rs"]
mod legacy_generation_faults;

fn persistent_options(path: &Path, read_only: bool) -> RedDBOptions {
    let options = RedDBOptions::persistent(path)
        .with_memory_budget(64 * 1024 * 1024)
        .with_storage_profile(StorageDeployPreset::PrimaryReplicaDev.selection())
        .expect("invariant: valid PrimaryReplicaDev preset");
    if read_only {
        options.with_read_only(true)
    } else {
        options
    }
}

fn open_with_access(path: &Path, read_only: bool) -> RedDBResult<RedDBRuntime> {
    let runtime = crate::storage::RedDB::with_disk_residency_for_qualification(|| {
        RedDBRuntime::with_options(persistent_options(path, read_only))
    })?;
    runtime
        .background_tasks
        .as_ref()
        .expect("invariant: runtime owns background tasks")
        .shutdown();
    Ok(runtime)
}

fn open(path: &Path) -> RedDBResult<RedDBRuntime> {
    open_with_access(path, false)
}

fn seed(path: &Path) {
    let runtime = open(path).expect("");
    for sql in [
        "SET CONFIG runtime.mvcc.autovacuum.enabled = false",
        "CREATE TABLE records (id INT, payload TEXT)",
        "CREATE TABLE unrelated (id INT, payload TEXT)",
        "CREATE UNIQUE INDEX records_id ON records (id) USING HASH",
        "CREATE INDEX records_payload ON records (payload) USING BTREE",
        "INSERT INTO records (id,payload) VALUES (1,'original'),(2,'keep')",
        "INSERT INTO unrelated (id,payload) VALUES (1,'foreign-a'),(2,'foreign-b')",
    ] {
        runtime.execute_query(sql).expect(sql);
    }
    runtime.graceful_shutdown(false).expect("");
}

fn collection_root(path: &Path, collection: &str) -> (u32, Page) {
    let pager = Pager::open(
        path,
        PagerConfig {
            read_only: true,
            create: false,
            disk_residency: true,
            ..PagerConfig::default()
        },
    )
    .expect("");
    let catalog = pager.read_manifest_page().expect("");
    let header = reddb_file::decode_native_paged_metadata_header(catalog.content())
        .expect("")
        .expect("");
    let mut position = reddb_file::METADATA_HEADER_BYTES;
    let root = (0..header.collection_count)
        .map(|_| {
            reddb_file::decode_native_paged_collection_root(catalog.content(), &mut position)
                .expect("")
        })
        .find(|root| root.collection == collection)
        .expect("")
        .root_page;
    let page = pager.read_page(root).expect("");
    assert_eq!(page.page_type().expect(""), PageType::BTreeLeaf);
    page.verify_checksum().expect("");
    (root, page)
}

fn replace_page(path: &Path, destination: u32, image: &Page) {
    image.verify_checksum().expect("");
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .open(path)
        .expect("");
    file.seek(SeekFrom::Start(u64::from(destination) * PAGE_SIZE as u64))
        .expect("");
    file.write_all(image.as_bytes()).expect("");
    file.sync_all().expect("");
}

fn authorize_current_dwb(path: &Path, frame: &[u8]) {
    use reddb_file::{file_format as f, PAGED_SUPERBLOCK_SLOT_SIZE};
    let bytes = std::fs::read(path).expect("");
    let selected = reddb_file::select_paged_superblock(&bytes).expect("");
    let start = selected.copy_index * PAGED_SUPERBLOCK_SLOT_SIZE;
    let mut image = [0; PAGED_SUPERBLOCK_SLOT_SIZE];
    image.copy_from_slice(&bytes[start..start + PAGED_SUPERBLOCK_SLOT_SIZE]);
    let authority = f::DwbPublication {
        phase: f::DwbPhase::Ready,
        frame_bytes: u32::try_from(frame.len()).expect(""),
        digest: f::dwb_frame_digest(frame),
    };
    f::set_database_header_dwb_publication(&mut image, Some(authority)).expect("");
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .open(path)
        .expect("");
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

fn assert_authoritative_read_rejected(path: &Path, reason: &str) {
    let before = std::fs::read(path).expect("invariant: preserve source evidence");
    let wal_path = reddb_file::layout::unified_wal_path(path);
    let wal_before = std::fs::read(&wal_path).expect("invariant: preserve WAL evidence");
    let store_error = match crate::storage::RedDB::with_disk_residency_for_qualification(|| {
        crate::storage::RedDB::open_with_options(&persistent_options(path, false))
    }) {
        Err(error) => error.to_string(),
        Ok(db) => {
            let manager = db
                .store()
                .get_collection("records")
                .expect("invariant: records collection present");
            match manager.try_for_each_entity(usize::MAX, |_| true) {
                Err(error) => error.to_string(),
                Ok(()) => panic!("storage layer accepted {reason} page"),
            }
        }
    };
    assert!(
        store_error.contains(reason),
        "expected {reason:?} on storage rejection, got: {store_error}"
    );
    assert!(
        std::fs::read(path).expect("invariant: unchanged corrupt source") == before,
        "storage rejection of {reason} page changed source evidence"
    );
    assert_eq!(
        std::fs::read(&wal_path).expect("invariant: unchanged WAL after storage rejection"),
        wal_before
    );
    let ro_error = match open_with_access(path, true) {
        Err(error) => error,
        Ok(runtime) => match runtime.execute_query("SELECT id, payload FROM records ORDER BY id") {
            Err(error) => error,
            Ok(result) => panic!(
                "read-only runtime accepted {reason} page as authoritative rows: {:?}",
                result.result.records
            ),
        },
    };
    assert!(
        ro_error.to_string().contains(reason),
        "expected {reason:?} on read-only rejection, got: {ro_error}"
    );
    assert!(
        std::fs::read(path).expect("invariant: unchanged corrupt source") == before,
        "read-only rejection of {reason} page changed source evidence"
    );
    assert_eq!(
        std::fs::read(&wal_path).expect("invariant: unchanged WAL after read-only rejection"),
        wal_before
    );
    let (opened, error) = match open(path) {
        Err(error) => (false, error),
        Ok(runtime) => match runtime.execute_query("SELECT id, payload FROM records ORDER BY id") {
            Err(error) => (true, error),
            Ok(result) => panic!(
                "accepted {reason} page as authoritative rows: {:?}",
                result.result.records
            ),
        },
    };
    assert!(
        error.to_string().contains(reason),
        "expected {reason:?}, got: {error}"
    );
    assert!(
        std::fs::read(path).expect("invariant: unchanged corrupt source") == before,
        "rejected {reason} recovery changed source evidence"
    );
    if !opened {
        assert_eq!(
            std::fs::read(&wal_path).expect("invariant: unchanged WAL on rejected open"),
            wal_before
        );
    }
}

fn assert_healthy_rows(runtime: &RedDBRuntime) {
    let by_id = runtime.exec("SELECT payload FROM records WHERE id = 1");
    assert_eq!(by_id.result.records.len(), 1);
    assert_eq!(
        by_id.result.records[0].get("payload"),
        Some(&Value::text("original"))
    );
    let by_payload = runtime
        .exec("SELECT id, payload FROM records WHERE payload >= 'a' AND payload < 'z' ORDER BY id");
    let scan = runtime.exec("SELECT id, payload FROM records ORDER BY id");
    for result in [&by_payload, &scan] {
        assert_eq!(result.result.records.len(), 2);
        for (record, (id, payload)) in result
            .result
            .records
            .iter()
            .zip([(1, "original"), (2, "keep")])
        {
            assert_eq!(record.get("id"), Some(&Value::Integer(id)));
            assert_eq!(record.get("payload"), Some(&Value::text(payload)));
        }
    }
    assert!(runtime
        .verify_persisted_indexes("records")
        .expect("")
        .is_empty());
}

#[test]
fn complete_dwb_repairs_misdirected_and_future_lsn_home_pages() {
    for fault in ["identity", "LSN"] {
        let directory = tempfile::tempdir().expect("");
        let path = directory.path().join("protected.rdb");
        seed(&path);
        let (root, original) = collection_root(&path, "records");
        let frame = reddb_file::encode_paged_dwb_frame([(root, original.as_bytes())]);
        {
            let mut file = std::fs::OpenOptions::new()
                .write(true)
                .open(&path)
                .expect("");
            file.seek(SeekFrom::Start(
                reddb_engine::storage::pager_io::dwb_zone_offset(),
            ))
            .expect("");
            file.write_all(&frame).expect("");
            file.sync_all().expect("");
        }
        authorize_current_dwb(&path, &frame);
        let bad = if fault == "identity" {
            collection_root(&path, "unrelated").1
        } else {
            let mut bad = original.clone();
            bad.set_lsn(u64::MAX);
            bad.update_checksum();
            bad
        };
        replace_page(&path, root, &bad);
        for _ in 0..2 {
            let runtime = open(&path).expect("");
            assert_healthy_rows(&runtime);
            runtime.graceful_shutdown(false).expect("");
        }
    }
}

#[test]
fn checksum_valid_misdirected_collection_page_is_rejected() {
    let directory = tempfile::tempdir().expect("");
    let path = directory.path().join("misdirected.rdb");
    seed(&path);
    let (root, _) = collection_root(&path, "records");
    let (other, image) = collection_root(&path, "unrelated");
    assert_ne!(root, other);
    replace_page(&path, root, &image);
    assert_authoritative_read_rejected(&path, "identity");
}

#[test]
fn checksum_valid_future_page_lsn_is_rejected() {
    let directory = tempfile::tempdir().expect("");
    let path = directory.path().join("future-lsn.rdb");
    seed(&path);
    let (root, mut image) = collection_root(&path, "records");
    image.set_lsn(u64::MAX);
    image.update_checksum();
    replace_page(&path, root, &image);
    assert_authoritative_read_rejected(&path, "LSN");
}

#[test]
fn checksum_valid_old_catalog_contents_are_rejected_by_the_superblock() {
    let directory = tempfile::tempdir().expect("");
    let path = directory.path().join("stale-catalog.rdb");
    seed(&path);
    let old = {
        let pager = Pager::open(
            &path,
            PagerConfig {
                read_only: true,
                create: false,
                disk_residency: true,
                ..PagerConfig::default()
            },
        )
        .expect("");
        pager.read_manifest_page().expect("")
    };
    {
        let runtime = open(&path).expect("");
        runtime.exec("INSERT INTO records (id,payload) VALUES (3,'confirmed')");
        runtime.graceful_shutdown(false).expect("");
    }
    let root = {
        let pager = Pager::open(
            &path,
            PagerConfig {
                read_only: true,
                create: false,
                disk_residency: true,
                ..PagerConfig::default()
            },
        )
        .expect("");
        let page = pager.read_manifest_page().expect("");
        let mut old_at_current_address = Page::new(PageType::Header, page.page_id());
        old_at_current_address
            .content_mut()
            .copy_from_slice(old.content());
        old_at_current_address.update_checksum();
        assert_ne!(page.as_bytes(), old_at_current_address.as_bytes());
        old_at_current_address
    };
    replace_page(&path, root.page_id(), &root);
    assert_authoritative_read_rejected(&path, "generation");
}

#[test]
fn checksum_valid_catalog_continuation_change_is_rejected() {
    let directory = tempfile::tempdir().expect("");
    let path = directory.path().join("catalog-overflow.rdb");
    seed(&path);
    {
        let runtime = open(&path).expect("");
        for table in 0..48 {
            runtime.exec(&format!(
                "CREATE TABLE table_{table}_{} (id INT)",
                "x".repeat(224)
            ));
        }
        runtime.graceful_shutdown(false).expect("");
    }
    let mut continuation = {
        let pager = Pager::open(
            &path,
            PagerConfig {
                read_only: true,
                create: false,
                disk_residency: true,
                ..PagerConfig::default()
            },
        )
        .expect("");
        let root = pager.read_manifest_page().expect("");
        let header = reddb_file::decode_native_metadata_overflow_header(root.content())
            .expect("")
            .expect("");
        pager.read_page(header.next_overflow_page_id).expect("")
    };
    continuation.content_mut()[8 + 31] ^= 1;
    continuation.update_checksum();
    replace_page(&path, continuation.page_id(), &continuation);
    assert_authoritative_read_rejected(&path, "generation");
}

#[test]
fn checksum_valid_old_image_of_reused_collection_page_is_rejected() {
    let directory = tempfile::tempdir().expect("");
    let path = directory.path().join("stale.rdb");
    let (root, old_image) = reused_collection_page(&path);
    replace_page(&path, root, &old_image);
    assert_authoritative_read_rejected(&path, "generation");
}

#[test]
fn complete_old_dwb_frame_is_rejected_before_changing_the_source() {
    let directory = tempfile::tempdir().expect("");
    let path = directory.path().join("stale-dwb.rdb");
    let (root, old_image) = reused_collection_page(&path);
    let frame = reddb_file::encode_paged_dwb_frame([(root, old_image.as_bytes())]);
    {
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .open(&path)
            .expect("");
        file.seek(SeekFrom::Start(
            reddb_engine::storage::pager_io::dwb_zone_offset(),
        ))
        .expect("");
        file.write_all(&frame).expect("");
        file.sync_all().expect("");
    }
    let evidence = std::fs::read(&path).expect("");
    let error = match Pager::open(
        &path,
        PagerConfig {
            read_only: true,
            create: false,
            disk_residency: true,
            ..PagerConfig::default()
        },
    ) {
        Err(error) => error,
        Ok(_) => panic!(),
    };
    assert!(error.to_string().contains("DWB generation authority"));
    assert!(std::fs::read(&path).expect("") == evidence);
    assert_authoritative_read_rejected(&path, "generation");
}

fn reused_collection_page(path: &Path) -> (u32, Page) {
    seed(path);
    let (old_root, old_image) = collection_root(path, "records");
    let mut previous = BTreeMap::from([(old_root, old_image)]);
    for generation in 1..=64 {
        let runtime = open(path).expect("");
        let payload = format!("committed-{generation}");
        runtime.exec(&format!(
            "UPDATE records SET payload = '{payload}' WHERE id = 1"
        ));
        let updated = runtime.exec("SELECT payload FROM records WHERE id = 1");
        assert_eq!(updated.result.records.len(), 1);
        assert_eq!(
            updated.result.records[0].get("payload"),
            Some(&Value::text(payload.as_str()))
        );
        runtime.graceful_shutdown(false).expect("");
        drop(runtime);
        let (root, current) = collection_root(path, "records");
        if let Some(old_image) = previous.insert(root, current.clone()) {
            assert_eq!(old_image.page_id(), root);
            assert_ne!(current.as_bytes(), old_image.as_bytes());
            return (root, old_image);
        }
    }
    panic!("fixture must reuse a collection page within sixty-four checkpoints");
}
