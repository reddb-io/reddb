use super::pager::{MemoryFile, Operation};
use reddb_engine::storage::{
    page::{Page, PageType, PAGE_SIZE},
    pager::{NoWal, Pager, PagerConfig},
    pager_io,
};
use reddb_file::file_format as f;

fn vault(value: &[u8]) -> Page {
    let mut page = Page::new(PageType::Vault, 2);
    page.insert_cell(b"key", value).expect("");
    page.update_checksum();
    page
}

fn ready_snapshot() -> Vec<u8> {
    let pager = Pager::open_owned(
        MemoryFile::default(),
        "truncated-dwb.rdb".into(),
        PagerConfig::default(),
        NoWal,
        true,
    )
    .expect("");
    pager
        .fence_required_capabilities(f::FILE_CAPABILITY_DWB_PUBLICATION)
        .expect("");
    pager.write_page(2, vault(b"before")).expect("");
    pager.sync().expect("");
    let baseline = pager
        .with_file(|file| file.durable.borrow().clone())
        .expect("");
    let updated = [(2, vault(b"committed"))];
    let mut complete = MemoryFile::from_bytes(baseline.clone());
    pager_io::write_pages(&mut complete, &updated, true).expect("");
    let home_write = complete
        .operations
        .borrow()
        .iter()
        .position(|operation| {
            matches!(operation, Operation::Write(offset, _) if *offset == 2 * PAGE_SIZE as u64)
        })
        .expect("")
        + 1;
    let mut interrupted = MemoryFile::from_bytes(baseline);
    interrupted.fail_at = Some(home_write);
    interrupted.fail_prefix = Some(0);
    assert!(pager_io::write_pages(&mut interrupted, &updated, true).is_err());
    let bytes = interrupted.durable.into_inner();
    let selected = reddb_file::select_paged_superblock(&bytes).expect("");
    let start = selected.copy_index * reddb_file::PAGED_SUPERBLOCK_SLOT_SIZE;
    assert_eq!(
        f::database_header_dwb_publication(
            &bytes[start..start + reddb_file::PAGED_SUPERBLOCK_SLOT_SIZE]
        )
        .expect("")
        .expect("")
        .phase,
        f::DwbPhase::Ready
    );
    let mut recovered = MemoryFile::from_bytes(bytes.clone());
    pager_io::recover_from_dwb(&mut recovered).expect("");
    let page = pager_io::read_page(&mut recovered, 2, true).expect("");
    assert_eq!(page.read_cell(0).expect("").1, b"committed");
    bytes
}

fn cutoffs() -> [usize; 4] {
    let start = usize::try_from(pager_io::dwb_zone_offset()).expect("");
    [
        start,
        start + 4,
        start + reddb_file::PAGED_DWB_HEADER_SIZE + reddb_file::PAGED_DWB_ENTRY_SIZE - 1,
        start + pager_io::DWB_ZONE_BYTES - 1,
    ]
}

#[test]
fn guarded_recovery_rejects_a_truncated_reserved_extent_without_writes() {
    let ready = ready_snapshot();
    for cutoff in cutoffs() {
        let evidence = &ready[..cutoff];
        for read_only in [true, false] {
            let mut file = MemoryFile::from_bytes(evidence.to_vec());
            let result = if read_only {
                pager_io::read_dwb_pages(&mut file).map(|_| ())
            } else {
                pager_io::recover_from_dwb(&mut file)
            };
            assert!(result.is_err());
            assert!(file.bytes.borrow().as_slice() == evidence);
            assert!(file.operations.borrow().is_empty());
        }
    }
}

#[test]
fn guarded_cold_open_rejects_truncation_before_serving_a_surviving_old_home() {
    let ready = ready_snapshot();
    for cutoff in cutoffs() {
        for read_only in [true, false] {
            let file = MemoryFile::from_bytes(ready[..cutoff].to_vec());
            let operations = file.operations.clone();
            let opened = Pager::open_owned(
                file,
                "truncated-dwb.rdb".into(),
                PagerConfig {
                    read_only,
                    ..PagerConfig::default()
                },
                NoWal,
                false,
            );
            if let Ok(pager) = opened {
                let home = pager.read_page(2).expect("");
                assert_eq!(home.read_cell(0).expect("").1, b"before");
                panic!("{cutoff} {read_only}");
            }
            assert!(operations.borrow().is_empty());
        }
    }
}

#[test]
fn malformed_publication_extensions_are_rejected_before_ready_recovery_writes() {
    let ready = ready_snapshot();
    for (manifest, message) in [
        (true, "invalid catalog generation reference"),
        (false, "invalid DWB generation publication"),
    ] {
        let mut evidence = ready.clone();
        for copy in 0..reddb_file::PAGED_SUPERBLOCK_SLOT_COUNT {
            let start = copy * reddb_file::PAGED_SUPERBLOCK_SLOT_SIZE;
            let slot = &mut evidence[start..start + reddb_file::PAGED_SUPERBLOCK_SLOT_SIZE];
            if manifest {
                let mut header = f::decode_published_database_header(slot).expect("");
                header.required_capabilities |= f::FILE_CAPABILITY_CATALOG_ROOT;
                f::encode_database_header(slot, &header).expect("");
                slot[256..292].fill(0);
                slot[256] = 70;
            } else {
                slot[296..300].copy_from_slice(&99u32.to_le_bytes());
            }
            f::seal_paged_superblock_slot(slot, copy, 100 + copy as u64).expect("");
        }
        for read_only in [true, false] {
            let mut raw = MemoryFile::from_bytes(evidence.clone());
            let result = if read_only {
                pager_io::read_dwb_pages(&mut raw).map(|_| ())
            } else {
                pager_io::recover_from_dwb(&mut raw)
            };
            assert!(result.is_err());
            assert!(raw.operations.borrow().is_empty());
            assert_eq!(raw.bytes.borrow().as_slice(), evidence);
            let file = MemoryFile::from_bytes(evidence.clone());
            let operations = file.operations.clone();
            let bytes = file.bytes.clone();
            let opened = Pager::open_owned(
                file,
                "malformed-publication.rdb".into(),
                PagerConfig {
                    read_only,
                    ..PagerConfig::default()
                },
                NoWal,
                false,
            );
            let error = opened.err().expect("");
            assert!(error.to_string().contains(message));
            assert!(operations.borrow().is_empty());
            assert_eq!(bytes.borrow().as_slice(), evidence);
        }
    }
}

#[test]
fn guarded_read_only_open_uses_the_ready_frame_without_consuming_the_source() {
    let evidence = ready_snapshot();
    let reader = Pager::open_owned(
        MemoryFile::from_bytes(evidence.clone()),
        "ready-reader.rdb".into(),
        PagerConfig {
            read_only: true,
            ..PagerConfig::default()
        },
        NoWal,
        false,
    )
    .expect("");
    let home = reader.read_page(2).expect("");
    assert_eq!(home.read_cell(0).expect("").1, b"committed");
    assert!(reader.write_page(2, vault(b"forbidden")).is_err());
    assert!(reader
        .with_file(|file| file.bytes.borrow().as_slice() == evidence
            && file.operations.borrow().is_empty())
        .expect(""));
    let mut source = reader.into_inner();
    let old = pager_io::read_page(&mut source, 2, true).expect("");
    assert_eq!(old.read_cell(0).expect("").1, b"before");

    let writer = Pager::open_owned(
        source,
        "ready-reader.rdb".into(),
        PagerConfig::default(),
        NoWal,
        false,
    )
    .expect("");
    let home = writer.read_page(2).expect("");
    assert_eq!(home.read_cell(0).expect("").1, b"committed");
    writer.write_page(2, vault(b"progress")).expect("");
    writer.sync().expect("");
    let mut cold = MemoryFile::from_bytes(writer.into_inner().durable.into_inner());
    pager_io::recover_from_dwb(&mut cold).expect("");
    let home = pager_io::read_page(&mut cold, 2, true).expect("");
    assert_eq!(home.read_cell(0).expect("").1, b"progress");
}

#[test]
fn unguarded_short_bootstrap_preserves_legacy_recovery_behavior() {
    let pager = Pager::open_owned(
        MemoryFile::default(),
        "legacy-bootstrap.rdb".into(),
        PagerConfig::default(),
        NoWal,
        true,
    )
    .expect("");
    let bytes = pager
        .with_file(|file| file.durable.borrow().clone())
        .expect("");
    for cutoff in cutoffs() {
        let evidence = &bytes[..cutoff];
        let mut file = MemoryFile::from_bytes(evidence.to_vec());
        assert!(pager_io::read_dwb_pages(&mut file).expect("").is_empty());
        pager_io::recover_from_dwb(&mut file).expect("");
        assert!(file.bytes.borrow().as_slice() == evidence);
        assert!(file.operations.borrow().is_empty());
    }
}
