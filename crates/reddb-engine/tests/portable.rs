#[path = "support/codec_corpus.rs"]
mod codec_corpus;

#[path = "support/portable.rs"]
mod portable;

#[path = "support/catalog.rs"]
mod catalog;

#[path = "support/enforcement.rs"]
mod enforcement;

#[path = "support/enforcement_restart.rs"]
mod enforcement_restart;

#[path = "support/record_filters.rs"]
mod record_filters;

#[path = "support/record_filters_restart.rs"]
mod record_filters_restart;

#[path = "support/record_ordering.rs"]
mod record_ordering;

#[path = "support/record_projection.rs"]
mod record_projection;

#[path = "support/numeric_scalars.rs"]
mod numeric_scalars;

#[test]
fn portable_numeric_scalar_conformance() {
    for (name, run) in numeric_scalars::CASES {
        eprintln!("{name}");
        run();
    }
}

#[test]
fn portable_record_projection_conformance() {
    for (name, run) in record_projection::CASES {
        eprintln!("{name}");
        run();
    }
}

#[test]
fn portable_record_ordering_conformance() {
    for (name, run) in record_ordering::CASES {
        eprintln!("{name}");
        run();
    }
}

#[test]
fn portable_record_filter_conformance() {
    for (name, run) in record_filters::CASES {
        eprintln!("{name}");
        run();
    }
}

#[test]
fn portable_contract_enforcement_conformance() {
    for (name, run) in enforcement::CASES {
        eprintln!("{name}");
        run();
    }
}

#[test]
fn portable_catalog_conformance() {
    for (name, run) in catalog::CASES {
        eprintln!("{name}");
        run();
    }
}

#[path = "support/storage.rs"]
mod storage;

#[path = "support/pager.rs"]
mod pager;

#[path = "support/page_proofs.rs"]
mod page_proofs;

#[path = "support/dwb_publication.rs"]
mod dwb_publication;

#[path = "support/dwb_extent.rs"]
mod dwb_extent;

#[test]
fn paged_layout_version_is_independent_of_current_writer_version() {
    use reddb_engine::storage::pager::{NoWal, Pager, PagerConfig, PagerError};
    use reddb_file::{PAGED_SUPERBLOCK_SLOT_COUNT, PAGED_SUPERBLOCK_SLOT_SIZE};

    let open = |file, create| {
        Pager::open_owned(
            file,
            "version-test.rdb".into(),
            PagerConfig::default(),
            NoWal,
            create,
        )
    };
    let initial = open(pager::MemoryFile::default(), true).expect("");
    let bytes = initial
        .with_file(|file| file.durable.borrow().clone())
        .expect("");
    drop(initial);

    let with_version = |version| {
        let mut image = bytes.clone();
        for copy in 0..PAGED_SUPERBLOCK_SLOT_COUNT {
            let offset = copy * PAGED_SUPERBLOCK_SLOT_SIZE;
            let slot = &mut image[offset..offset + PAGED_SUPERBLOCK_SLOT_SIZE];
            let generation = reddb_file::paged_superblock_slot_generation(slot, copy).expect("");
            reddb_file::set_database_header_version(slot, version).expect("");
            reddb_file::seal_paged_superblock_slot(slot, copy, generation).expect("");
        }
        pager::MemoryFile::from_bytes(image)
    };
    let supported = open(with_version(0x0001_0001), false).expect("");
    assert_eq!(supported.header().expect("").version, 0x0001_0001);
    assert!(matches!(
        open(with_version(0x0001_0000), false),
        Err(PagerError::LegacyPagedStore { .. })
    ));
    assert!(matches!(
        open(with_version(reddb_file::PAGE_FILE_VERSION + 1), false),
        Err(PagerError::InvalidDatabase(_))
    ));
}

#[test]
fn cold_page_lsn_is_authorized_by_a_completed_checkpoint_without_a_live_wal() {
    use reddb_engine::storage::{
        page::PageType,
        pager::{NoWal, Pager, PagerConfig, WalBarrier},
    };
    struct DurableWal;
    impl WalBarrier for DurableWal {
        fn flush_until(&self, _: u64) -> std::io::Result<()> {
            Ok(())
        }
    }
    let writer = Pager::open_owned(
        pager::MemoryFile::default(),
        "checkpoint-lsn.rdb".into(),
        PagerConfig::default(),
        DurableWal,
        true,
    )
    .expect("");
    let mut page = writer.allocate_page(PageType::BTreeLeaf).expect("");
    let id = page.page_id();
    page.insert_cell(b"key", b"committed").expect("");
    page.set_lsn(42);
    writer.write_page(id, page).expect("");
    writer.sync().expect("");
    writer.complete_checkpoint(42).expect("");
    let bytes = writer
        .with_file(|file| file.durable.borrow().clone())
        .expect("");
    let reader = Pager::open_owned(
        pager::MemoryFile::from_bytes(bytes.clone()),
        "checkpoint-lsn.rdb".into(),
        PagerConfig::default(),
        NoWal,
        false,
    )
    .expect("");
    assert_eq!(reader.read_page(id).expect("").lsn(), 42);

    let mut future = reader.read_page(id).expect("");
    future.set_lsn(43);
    future.update_checksum();
    let mut corrupted = bytes;
    let start = usize::try_from(id).expect("") * reddb_file::PAGED_PAGE_SIZE;
    corrupted[start..start + reddb_file::PAGED_PAGE_SIZE].copy_from_slice(future.as_bytes());
    let reader = Pager::open_owned(
        pager::MemoryFile::from_bytes(corrupted),
        "checkpoint-lsn.rdb".into(),
        PagerConfig::default(),
        NoWal,
        false,
    )
    .expect("");
    let error = reader
        .read_page(id)
        .expect_err("LSN beyond checkpoint needs WAL proof");
    assert!(error.to_string().contains("LSN"));
}

#[test]
fn unjournaled_trunk_allocation_preserves_unconsumed_free_pages_after_crash() {
    use reddb_engine::storage::{
        page::PageType,
        pager::{NoWal, Pager, PagerConfig},
    };
    let open = |file, create| {
        Pager::open_owned(
            file,
            "free-reuse.rdb".into(),
            PagerConfig::default(),
            NoWal,
            create,
        )
        .expect("")
    };
    let initial = open(pager::MemoryFile::default(), true);
    let mut ids = std::collections::HashSet::new();
    for _ in 0..32 {
        ids.insert(
            initial
                .allocate_page(PageType::BTreeLeaf)
                .expect("")
                .page_id(),
        );
    }
    initial.sync().expect("");
    initial
        .free_retired_pages(&ids.iter().copied().collect::<Vec<_>>())
        .expect("");
    initial.sync().expect("");
    let baseline_count = initial.page_count().expect("");
    let image = initial
        .with_file(|file| file.durable.borrow().clone())
        .expect("");
    let allocation = open(pager::MemoryFile::from_bytes(image), false);
    let reserved = allocation
        .allocate_page(PageType::BTreeLeaf)
        .expect("")
        .page_id();
    assert!(ids.remove(&reserved));
    let crash = allocation
        .with_file(|file| file.durable.borrow().clone())
        .expect("");
    let recovered = open(pager::MemoryFile::from_bytes(crash), false);
    for _ in 0..ids.len() {
        let id = recovered
            .allocate_page(PageType::BTreeLeaf)
            .expect("")
            .page_id();
        assert_ne!(id, reserved);
        assert!(ids.remove(&id));
    }
    assert!(ids.is_empty());
    assert_eq!(recovered.page_count().expect(""), baseline_count);
}

#[test]
fn unjournaled_trunk_rewrite_io_failures_preserve_remaining_ownership() {
    use reddb_engine::storage::{
        page::PageType,
        pager::{NoWal, Pager, PagerConfig},
    };
    let open = |file, create| {
        Pager::open_owned(
            file,
            "trunk-fault.rdb".into(),
            PagerConfig::default(),
            NoWal,
            create,
        )
        .expect("")
    };
    let seed = open(pager::MemoryFile::default(), true);
    let ids: Vec<_> = (0..8)
        .map(|_| seed.allocate_page(PageType::BTreeLeaf).expect("").page_id())
        .collect();
    seed.sync().expect("");
    seed.free_retired_pages(&ids).expect("");
    seed.sync().expect("");
    let baseline = seed.page_count().expect("");
    let image = seed
        .with_file(|file| file.durable.borrow().clone())
        .expect("");
    for fail_at in 1..=12 {
        let attempt = open(pager::MemoryFile::from_bytes(image.clone()), false);
        attempt
            .with_file(|file| {
                file.operations.borrow_mut().clear();
                file.fail_at = Some(fail_at);
            })
            .expect("");
        let allocated = attempt
            .allocate_page(PageType::BTreeLeaf)
            .ok()
            .map(|page| page.page_id());
        let crash = attempt
            .with_file(|file| file.durable.borrow().clone())
            .expect("");
        let recovered = open(pager::MemoryFile::from_bytes(crash), false);
        let mut reused = std::collections::HashSet::new();
        loop {
            let id = recovered
                .allocate_page(PageType::BTreeLeaf)
                .expect("")
                .page_id();
            if id >= baseline {
                break;
            }
            assert!(ids.contains(&id));
            assert_ne!(Some(id), allocated);
            assert!(reused.insert(id));
        }
        assert!(reused.len() >= ids.len() - 1);
    }
}

#[test]
fn held_pages_are_listed_until_their_owner_is_known() {
    use reddb_engine::storage::{
        page::PageType,
        pager::{NoWal, Pager, PagerConfig},
    };
    let config = PagerConfig::default();
    let pager = Pager::open_owned(
        pager::MemoryFile::default(),
        "held.rdb".into(),
        config,
        NoWal,
        true,
    )
    .expect("");
    let new: Vec<u32> = (0..6)
        .map(|_| {
            pager
                .allocate_page(PageType::ColumnBlock)
                .unwrap()
                .page_id()
        })
        .collect();
    pager.hold_pages(&new).expect_err("not enabled");
    pager.enable_deferred_reclamation().unwrap();
    pager.hold_pages(&new[..5]).unwrap();
    pager.hold_pages(&new[4..]).expect_err("held twice");
    pager
        .hold_pages(&[new[5], new[5]])
        .expect_err("named twice");
    pager.hold_pages(&[u32::MAX]).expect_err("outside the file");
    let deferred = || pager.deferred_reclamation_pages().unwrap();
    assert_eq!(deferred(), (new[..5].to_vec(), Vec::new()));
    pager.complete_deferred_publication(&new[..5], &[]).unwrap();
    assert_eq!(pager.held_pages().unwrap(), new[..5]);
    pager.name_pages(&new[..2]).unwrap();
    pager.release_pages(&new[2..5]).unwrap();
    assert_eq!(pager.held_pages().unwrap(), Vec::<u32>::new());
    assert_eq!(deferred(), (new[2..5].to_vec(), new[2..5].to_vec()));
    pager.name_pages(&new[2..5]).unwrap();
    assert_eq!(deferred().0, new[2..5]);
    pager
        .complete_deferred_publication(&[], &new[2..5])
        .unwrap();
    assert_eq!(deferred(), (Vec::new(), Vec::new()));

    let mut free = pager.reserve_free_pages(9).unwrap();
    free.sort_unstable();
    assert_eq!(free, new[2..5]);
    pager.restore_deferred_reclamation(&free).unwrap();
    assert_eq!(pager.held_pages().unwrap(), free);
}

#[test]
fn incremental_test_file_matches_full_image_durability() {
    use reddb_file::VfsFile;
    use std::io::SeekFrom;
    let mut full = pager::MemoryFile::from_bytes(vec![19; 8192]);
    let mut incremental = pager::MemoryFile::from_bytes(vec![19; 8192]);
    incremental.incremental_sync = true;
    for cycle in 0..32_u64 {
        for file in [&mut full, &mut incremental] {
            file.seek(SeekFrom::Start(cycle * 173)).expect("");
            file.write_all(&[u8::try_from(cycle).expect(""); 97])
                .expect("");
            if cycle % 4 == 0 {
                file.set_len(1024).expect("");
                file.set_len(8192).expect("");
            }
            let before = file.durable.borrow().clone();
            file.fail_at = Some(file.operations.borrow().len() + 1);
            assert!(file.sync_all().is_err());
            assert_eq!(*file.durable.borrow(), before);
            file.fail_at = None;
            file.sync_all().expect("");
        }
        assert_eq!(*incremental.bytes.borrow(), *full.bytes.borrow());
        assert_eq!(*incremental.durable.borrow(), *full.durable.borrow());
    }
}

#[test]
fn format_upgrade_fences_both_superblocks_and_stops_after_io_failure() {
    use reddb_engine::storage::{
        page::PageType,
        pager::{NoWal, Pager, PagerConfig},
    };
    use reddb_file::{
        file_format::PAGE_SECONDARY_INDEX_FILE_VERSION as WRITE_VERSION,
        PAGED_SUPERBLOCK_SLOT_COUNT, PAGED_SUPERBLOCK_SLOT_SIZE,
    };

    let create = || {
        let pager = Pager::open_owned(
            pager::MemoryFile::default(),
            "format-fence.rdb".into(),
            PagerConfig {
                disk_residency: true,
                ..PagerConfig::default()
            },
            NoWal,
            true,
        )
        .expect("");
        pager
            .commit_superblock(|slot| {
                reddb_file::set_database_header_version(slot, WRITE_VERSION - 1).map_err(|error| {
                    reddb_engine::storage::pager::PagerError::InvalidDatabase(error.to_string())
                })
            })
            .expect("");
        pager
    };
    let pager = create();
    let persisted_page_count = pager.header().expect("").page_count;
    pager.allocate_page(PageType::BTreeLeaf).expect("");
    pager.fence_file_format_version(WRITE_VERSION).expect("");
    let bytes = pager
        .with_file(|file| file.durable.borrow().clone())
        .expect("");
    for copy in 0..PAGED_SUPERBLOCK_SLOT_COUNT {
        let start = copy * PAGED_SUPERBLOCK_SLOT_SIZE;
        let slot = &bytes[start..start + PAGED_SUPERBLOCK_SLOT_SIZE];
        assert!(reddb_file::paged_superblock_slot_generation(slot, copy).is_some());
        let header = reddb_file::decode_database_header(slot).expect("");
        assert_eq!(header.version, WRITE_VERSION);
        assert_eq!(header.page_count, persisted_page_count);
        let mut damaged = bytes.clone();
        damaged[start + 64] ^= 1;
        let reopened = Pager::open_owned(
            pager::MemoryFile::from_bytes(damaged),
            "format-fallback.rdb".into(),
            PagerConfig {
                disk_residency: true,
                ..PagerConfig::default()
            },
            NoWal,
            false,
        )
        .expect("");
        assert_eq!(reopened.header().expect("").version, WRITE_VERSION);
    }

    for fail_at in 1..=4 {
        let pager = create();
        pager
            .with_file(|file| {
                file.operations.borrow_mut().clear();
                file.fail_at = Some(fail_at);
            })
            .expect("");
        assert!(pager.fence_file_format_version(WRITE_VERSION).is_err());
        pager.with_file(|file| file.fail_at = None).expect("");
        assert!(pager.allocate_page(PageType::BTreeLeaf).is_err());
    }
}

#[test]
fn capability_fence_precedes_dependent_pages_and_survives_either_superblock() {
    use reddb_engine::storage::{
        page::PageType,
        pager::{NoWal, Pager, PagerConfig},
    };
    use reddb_file::{
        FILE_CAPABILITY_TEMPERATURE, PAGED_SUPERBLOCK_SLOT_COUNT, PAGED_SUPERBLOCK_SLOT_SIZE,
        PAGE_REQUIRED_CAPABILITIES_FILE_VERSION,
    };

    let pager = Pager::open_owned(
        pager::MemoryFile::default(),
        "capability-fence.rdb".into(),
        PagerConfig::default(),
        NoWal,
        true,
    )
    .expect("");
    let persisted_page_count = pager.header().expect("").page_count;
    pager.allocate_page(PageType::BTreeLeaf).expect("");
    pager
        .fence_required_capabilities(FILE_CAPABILITY_TEMPERATURE)
        .expect("");

    let bytes = pager
        .with_file(|file| file.durable.borrow().clone())
        .expect("");
    for copy in 0..PAGED_SUPERBLOCK_SLOT_COUNT {
        let start = copy * PAGED_SUPERBLOCK_SLOT_SIZE;
        let slot = &bytes[start..start + PAGED_SUPERBLOCK_SLOT_SIZE];
        let header = reddb_file::decode_database_header(slot).expect("");
        assert_eq!(header.version, PAGE_REQUIRED_CAPABILITIES_FILE_VERSION);
        assert_eq!(header.required_capabilities, FILE_CAPABILITY_TEMPERATURE);
        assert_eq!(header.page_count, persisted_page_count);

        let mut damaged = bytes.clone();
        damaged[start + 64] ^= 1;
        let reopened = Pager::open_owned(
            pager::MemoryFile::from_bytes(damaged),
            "capability-fallback.rdb".into(),
            PagerConfig::default(),
            NoWal,
            false,
        )
        .expect("");
        assert_eq!(
            reopened.header().expect("").required_capabilities,
            FILE_CAPABILITY_TEMPERATURE
        );
    }
}

#[test]
fn result_cache_format_fences_both_paged_storage_profiles() {
    use reddb_engine::storage::pager::{NoWal, Pager, PagerConfig};
    use reddb_file::{file_format, PAGED_SUPERBLOCK_SLOT_COUNT, PAGED_SUPERBLOCK_SLOT_SIZE};

    for (version, disk_residency) in [
        (file_format::PAGE_RESULT_CACHE_FILE_VERSION, false),
        (file_format::PAGE_RESULT_CACHE_DISK_FILE_VERSION, true),
    ] {
        let pager = Pager::open_owned(
            pager::MemoryFile::default(),
            "result-cache-format.rdb".into(),
            PagerConfig {
                disk_residency,
                ..PagerConfig::default()
            },
            NoWal,
            true,
        )
        .expect("");
        pager.fence_file_format_version(version).expect("");
        let bytes = pager
            .with_file(|file| file.durable.borrow().clone())
            .expect("");
        for copy in 0..PAGED_SUPERBLOCK_SLOT_COUNT {
            let start = copy * PAGED_SUPERBLOCK_SLOT_SIZE;
            let slot = &bytes[start..start + PAGED_SUPERBLOCK_SLOT_SIZE];
            assert!(reddb_file::paged_superblock_slot_generation(slot, copy).is_some());
            assert_eq!(
                reddb_file::decode_database_header(slot).expect("").version,
                version
            );
        }
        assert_eq!(
            file_format::page_format_is_disk_resident(version),
            disk_residency
        );
        assert!(version > file_format::PAGE_RECOVERY_READ_ONLY_FILE_VERSION);
    }
}

#[test]
fn capability_fence_preserves_result_cache_storage_profile() {
    use reddb_engine::storage::pager::{NoWal, Pager, PagerConfig};
    use reddb_file::{
        file_format, FILE_CAPABILITY_DISK_RESIDENCY, FILE_CAPABILITY_TEMPERATURE,
        PAGE_REQUIRED_CAPABILITIES_FILE_VERSION,
    };

    for (version, disk_residency) in [
        (file_format::PAGE_RESULT_CACHE_FILE_VERSION, false),
        (file_format::PAGE_RESULT_CACHE_DISK_FILE_VERSION, true),
    ] {
        let pager = Pager::open_owned(
            pager::MemoryFile::default(),
            "result-cache-capability-upgrade.rdb".into(),
            PagerConfig {
                disk_residency,
                ..PagerConfig::default()
            },
            NoWal,
            true,
        )
        .expect("");
        pager.fence_file_format_version(version).expect("");
        pager
            .fence_required_capabilities(FILE_CAPABILITY_TEMPERATURE)
            .expect("");

        let header = pager.header().expect("");
        assert_eq!(header.version, PAGE_REQUIRED_CAPABILITIES_FILE_VERSION);
        assert_ne!(
            header.required_capabilities & FILE_CAPABILITY_TEMPERATURE,
            0
        );
        assert_eq!(
            header.required_capabilities & FILE_CAPABILITY_DISK_RESIDENCY != 0,
            disk_residency
        );
        assert_eq!(header.requires_disk_residency(), disk_residency);
    }
}

#[test]
fn partial_writeback_persists_only_the_budget_and_fences_failures() {
    use reddb_engine::storage::{
        page::{PageType, PAGE_SIZE},
        pager::{Pager, PagerConfig, WalBarrier},
    };
    use std::cell::Cell;

    struct Barrier(Cell<u64>);
    impl WalBarrier for Barrier {
        fn flush_until(&self, lsn: u64) -> std::io::Result<()> {
            self.0.set(lsn);
            Ok(())
        }
        fn unpublished_reservation(&self, _: u32) -> bool {
            true
        }
    }
    let open = || {
        let pager = Pager::open_owned(
            pager::MemoryFile::default(),
            "partial.rdb".into(),
            PagerConfig::default(),
            Barrier(Cell::new(0)),
            true,
        )
        .unwrap();
        for _ in 0..3 {
            let mut page = pager.allocate_page(PageType::BTreeLeaf).unwrap();
            page.set_lsn(42);
            pager.write_page(page.page_id(), page).unwrap();
        }
        pager
            .with_file(|f| f.operations.borrow_mut().clear())
            .unwrap();
        pager
    };
    let pager = open();
    assert_eq!(pager.flush_some_dirty(0).unwrap(), 0);
    assert_eq!(pager.flush_some_dirty(2).unwrap(), 2);
    assert_eq!(pager.wal_barrier().0.get(), 42);
    assert_eq!(pager.dirty_page_count(), 1);
    pager
        .with_file(|f| {
            let ops = f.operations.borrow();
            assert_eq!(ops.last(), Some(&pager::Operation::Sync));
            for op in &*ops {
                if let pager::Operation::Write(offset, _) = op {
                    assert!(
                        *offset
                            >= u64::from(reddb_engine::storage::pager_io::FIRST_ALLOCATABLE_PAGE)
                                * PAGE_SIZE as u64
                    );
                }
            }
        })
        .unwrap();
    assert_eq!(pager.flush_some_dirty(2).unwrap(), 1);
    assert_eq!(pager.flush_some_dirty(2).unwrap(), 0);
    pager.sync().unwrap();

    for fault in [1, 2] {
        let pager = open();
        pager.with_file(|f| f.fail_at = Some(fault)).unwrap();
        assert!(pager.flush_some_dirty(1).is_err());
        assert!(pager.sync().is_err());
    }
}

#[test]
fn pager_records_ownership_before_allocator_changes_and_fences_errors() {
    use reddb_engine::storage::{
        page::PageType,
        pager::{Pager, PagerConfig, WalBarrier},
    };
    use std::{
        cell::{Cell, RefCell},
        rc::Rc,
    };

    #[derive(Clone, Debug, PartialEq, Eq)]
    enum Event {
        Reserve(u32, u32),
        Detach(Vec<u32>),
        Retire(Vec<u32>),
    }
    struct Barrier {
        events: Rc<RefCell<Vec<Event>>>,
        fail: Rc<Cell<bool>>,
    }
    impl WalBarrier for Barrier {
        fn has_page_ownership_journal(&self) -> std::io::Result<bool> {
            Ok(true)
        }

        fn flush_until(&self, _: u64) -> std::io::Result<()> {
            Ok(())
        }
        fn reserve_pages(&self, start: u32, count: u32) -> std::io::Result<()> {
            if self.fail.get() {
                return Err(std::io::Error::other("injected ownership failure"));
            }
            self.events.borrow_mut().push(Event::Reserve(start, count));
            Ok(())
        }
        fn detach_free_pages(&self, pages: &[u32]) -> std::io::Result<()> {
            if self.fail.get() {
                return Err(std::io::Error::other("injected ownership failure"));
            }
            self.events.borrow_mut().push(Event::Detach(pages.to_vec()));
            Ok(())
        }
        fn retire_pages(&self, pages: &[u32]) -> std::io::Result<()> {
            if self.fail.get() {
                return Err(std::io::Error::other("injected ownership failure"));
            }
            self.events.borrow_mut().push(Event::Retire(pages.to_vec()));
            Ok(())
        }
    }
    let events = Rc::new(RefCell::new(Vec::new()));
    let fail = Rc::new(Cell::new(false));
    let barrier = || Barrier {
        events: Rc::clone(&events),
        fail: Rc::clone(&fail),
    };
    let open = |file, create| {
        Pager::open_owned(
            file,
            "ownership-hooks.rdb".into(),
            PagerConfig::default(),
            barrier(),
            create,
        )
        .expect("")
    };

    let pager = open(pager::MemoryFile::default(), true);
    let a = pager
        .allocate_page(PageType::BTreeLeaf)
        .expect("")
        .page_id();
    let b = pager
        .allocate_page(PageType::BTreeLeaf)
        .expect("")
        .page_id();
    assert_eq!(
        &*events.borrow(),
        &[Event::Reserve(a, 1), Event::Reserve(b, 1)]
    );
    pager.record_retirement_intent(&[a, b]).expect("");
    pager.free_retired_pages(&[a, b]).expect("");
    assert_eq!(
        &events.borrow()[2..],
        &[Event::Retire(vec![a, b]), Event::Retire(vec![a, b])]
    );
    pager.sync().expect("");
    let bytes = pager
        .with_file(|file| file.durable.borrow().clone())
        .expect("");
    drop(pager);

    events.borrow_mut().clear();
    let detached_failure = open(pager::MemoryFile::from_bytes(bytes.clone()), false);
    fail.set(true);
    assert!(detached_failure.allocate_page(PageType::BTreeLeaf).is_err());
    fail.set(false);
    assert!(detached_failure.allocate_page(PageType::BTreeLeaf).is_err());
    assert_eq!(
        detached_failure
            .with_file(|file| file.durable.borrow().clone())
            .expect(""),
        bytes
    );
    drop(detached_failure);
    let reopened = open(pager::MemoryFile::from_bytes(bytes), false);
    let reused = reopened
        .allocate_page(PageType::BTreeLeaf)
        .expect("")
        .page_id();
    let observed = events.borrow();
    assert!(
        matches!(&observed[..], [Event::Detach(pages), Event::Reserve(id, 1)] if pages.len() == 2 && pages.contains(&a) && pages.contains(&b) && *id == reused)
    );
    drop(observed);

    let other_events = Rc::new(RefCell::new(Vec::new()));
    let other_fail = Rc::new(Cell::new(true));
    let failing = Pager::open_owned(
        pager::MemoryFile::default(),
        "ownership-fail.rdb".into(),
        PagerConfig::default(),
        Barrier {
            events: other_events,
            fail: Rc::clone(&other_fail),
        },
        true,
    )
    .expect("");
    let count = failing.page_count().expect("");
    assert!(failing.allocate_page(PageType::BTreeLeaf).is_err());
    assert_eq!(failing.page_count().expect(""), count);
    other_fail.set(false);
    assert!(failing.allocate_page(PageType::BTreeLeaf).is_err());
}

#[test]
fn checkpoint_before_image_failure_prevents_cache_and_disk_overwrite() {
    use reddb_engine::storage::{
        page::{Page, PageType},
        pager::{Pager, PagerConfig, WalBarrier},
    };
    use std::{cell::Cell, rc::Rc};

    struct Barrier(Rc<Cell<bool>>);
    impl WalBarrier for Barrier {
        fn flush_until(&self, _: u64) -> std::io::Result<()> {
            Ok(())
        }
        fn needs_page_image(&self, _: u32) -> std::io::Result<bool> {
            Ok(self.0.get())
        }
        fn capture_page_image(&self, page: &Page) -> std::io::Result<()> {
            assert_eq!(page.content()[0], 17);
            page.verify_checksum().expect("");
            Err(std::io::Error::other(
                "injected before-image append failure",
            ))
        }
    }
    for unchecked in [false, true] {
        let capture = Rc::new(Cell::new(false));
        let pager = Pager::open_owned(
            pager::MemoryFile::default(),
            "before-image-failure.rdb".into(),
            PagerConfig::default(),
            Barrier(Rc::clone(&capture)),
            true,
        )
        .expect("");
        let mut original = pager.allocate_page(PageType::BTreeLeaf).expect("");
        let id = original.page_id();
        original.content_mut()[0] = 17;
        pager.write_page(id, original).expect("");
        pager.sync().expect("");
        let durable = pager
            .with_file(|file| file.durable.borrow().clone())
            .expect("");
        let mut replacement = pager.read_page(id).expect("");
        replacement.content_mut()[0] = 29;
        capture.set(true);
        let result = if unchecked {
            pager.write_page_no_checksum(id, replacement)
        } else {
            pager.write_page(id, replacement)
        };
        assert!(result.is_err());
        assert_eq!(pager.read_page(id).expect("").content()[0], 17);
        capture.set(false);
        assert!(pager.sync().is_err());
        assert!(pager.allocate_page(PageType::BTreeLeaf).is_err());
        assert_eq!(
            pager
                .with_file(|file| file.durable.borrow().clone())
                .expect(""),
            durable
        );
    }
}

#[test]
fn recovery_reclaims_pages_idempotently_across_superblock_fallbacks() {
    use reddb_engine::storage::{
        page::PageType,
        pager::{NoWal, Pager, PagerConfig},
    };
    use reddb_file::{PAGED_SUPERBLOCK_SLOT_COUNT, PAGED_SUPERBLOCK_SLOT_SIZE};

    let open = |file, create| {
        Pager::open_owned(
            file,
            "recovery-free.rdb".into(),
            PagerConfig::default(),
            NoWal,
            create,
        )
        .expect("")
    };
    let pager = open(pager::MemoryFile::default(), true);
    let a = pager
        .allocate_page(PageType::BTreeLeaf)
        .expect("")
        .page_id();
    let b = pager
        .allocate_page(PageType::BTreeLeaf)
        .expect("")
        .page_id();
    pager.sync().expect("");
    pager.validate_owned_pages(&[a, b]).expect("");
    pager.recover_unowned_pages(&[a, b]).expect("");
    assert!(pager.validate_owned_pages(&[a]).is_err());
    pager.recover_unowned_pages(&[a, b]).expect("");
    pager.sync_recovered_allocator().expect("");
    let bytes = pager
        .with_file(|file| file.durable.borrow().clone())
        .expect("");
    drop(pager);

    for copy in 0..PAGED_SUPERBLOCK_SLOT_COUNT {
        let mut damaged = bytes.clone();
        damaged[copy * PAGED_SUPERBLOCK_SLOT_SIZE + 64] ^= 1;
        let reopened = open(pager::MemoryFile::from_bytes(damaged), false);
        reopened.recover_unowned_pages(&[a, b]).expect("");
        reopened.sync_recovered_allocator().expect("");
        let first = reopened
            .allocate_page(PageType::BTreeLeaf)
            .expect("")
            .page_id();
        let second = reopened
            .allocate_page(PageType::BTreeLeaf)
            .expect("")
            .page_id();
        assert_ne!(first, second);
        assert!([a, b].contains(&first) && [a, b].contains(&second));
    }
}

#[test]
fn recovery_rejects_a_requested_page_duplicated_in_a_freelist_trunk() {
    use reddb_engine::storage::{
        page::{Page, PageType, HEADER_SIZE, PAGE_SIZE},
        pager::{NoWal, Pager, PagerConfig},
    };
    let open = |file, create| {
        Pager::open_owned(
            file,
            "recovery-duplicate.rdb".into(),
            PagerConfig::default(),
            NoWal,
            create,
        )
        .expect("")
    };
    let pager = open(pager::MemoryFile::default(), true);
    let a = pager
        .allocate_page(PageType::BTreeLeaf)
        .expect("")
        .page_id();
    let b = pager
        .allocate_page(PageType::BTreeLeaf)
        .expect("")
        .page_id();
    pager.free_retired_pages(&[a, b]).expect("");
    pager.sync().expect("");
    let head = pager.header().expect("").freelist_head;
    let mut bytes = pager
        .with_file(|file| file.durable.borrow().clone())
        .expect("");
    drop(pager);
    let offset = head as usize * PAGE_SIZE;
    let mut trunk = Page::from_bytes(bytes[offset..offset + PAGE_SIZE].try_into().expect(""));
    trunk.as_bytes_mut()[HEADER_SIZE + 4..HEADER_SIZE + 8].copy_from_slice(&2u32.to_le_bytes());
    trunk.as_bytes_mut()[HEADER_SIZE + 8..HEADER_SIZE + 12].copy_from_slice(&a.to_le_bytes());
    trunk.as_bytes_mut()[HEADER_SIZE + 12..HEADER_SIZE + 16].copy_from_slice(&a.to_le_bytes());
    trunk.update_checksum();
    bytes[offset..offset + PAGE_SIZE].copy_from_slice(trunk.as_bytes());
    let reopened = open(pager::MemoryFile::from_bytes(bytes), false);
    assert!(reopened.recover_unowned_pages(&[a]).is_err());
}

#[test]
fn interrupted_allocator_recovery_can_be_retried_after_another_interruption() {
    use reddb_engine::storage::{
        page::PageType,
        pager::{NoWal, Pager, PagerConfig},
    };

    let open = |bytes: Option<Vec<u8>>| {
        let create = bytes.is_none();
        let file = bytes.map_or_else(pager::MemoryFile::default, pager::MemoryFile::from_bytes);
        Pager::open_owned(
            file,
            "recovery-interruption.rdb".into(),
            PagerConfig::default(),
            NoWal,
            create,
        )
        .expect("")
    };
    let initial = open(None);
    let ids = [
        initial
            .allocate_page(PageType::BTreeLeaf)
            .expect("")
            .page_id(),
        initial
            .allocate_page(PageType::BTreeLeaf)
            .expect("")
            .page_id(),
    ];
    initial.sync().expect("");
    let baseline = initial
        .with_file(|file| file.durable.borrow().clone())
        .expect("");
    drop(initial);

    let probe = open(Some(baseline.clone()));
    probe.recover_unowned_pages(&ids).expect("");
    probe
        .with_file(|file| file.operations.borrow_mut().clear())
        .expect("");
    probe.sync_recovered_allocator().expect("");
    let boundaries = probe
        .with_file(|file| file.operations.borrow().len())
        .expect("");
    drop(probe);
    assert!(boundaries > 4);

    for fail_at in 1..=boundaries {
        for retain_pending in [false, true] {
            let first = open(Some(baseline.clone()));
            first.recover_unowned_pages(&ids).expect("");
            first
                .with_file(|file| {
                    file.operations.borrow_mut().clear();
                    file.fail_at = Some(fail_at);
                })
                .expect("");
            assert!(first.sync_recovered_allocator().is_err());
            let image = first
                .with_file(|file| {
                    if retain_pending {
                        file.bytes.borrow().clone()
                    } else {
                        file.durable.borrow().clone()
                    }
                })
                .expect("");
            drop(first);

            let second = open(Some(image));
            second.recover_unowned_pages(&ids).expect("");
            second
                .with_file(|file| {
                    file.operations.borrow_mut().clear();
                    file.fail_at = Some(1);
                })
                .expect("");
            assert!(second.sync_recovered_allocator().is_err());
            let image = second
                .with_file(|file| file.durable.borrow().clone())
                .expect("");
            drop(second);

            let recovered = open(Some(image));
            recovered.recover_unowned_pages(&ids).expect("");
            recovered.sync_recovered_allocator().expect("");
            let first = recovered
                .allocate_page(PageType::BTreeLeaf)
                .expect("")
                .page_id();
            let second = recovered
                .allocate_page(PageType::BTreeLeaf)
                .expect("")
                .page_id();
            assert_ne!(first, second);
            assert!(ids.contains(&first) && ids.contains(&second));
        }
    }
}

#[test]
fn retired_batch_rejects_duplicate_pages_without_modifying_allocator() {
    use reddb_engine::storage::{
        page::PageType,
        pager::{NoWal, Pager, PagerConfig},
    };

    let pager = Pager::open_owned(
        pager::MemoryFile::default(),
        "duplicate-retirement.rdb".into(),
        PagerConfig::default(),
        NoWal,
        true,
    )
    .expect("");
    let retired = pager
        .allocate_page(PageType::BTreeLeaf)
        .expect("")
        .page_id();
    let before = pager.free_page_count().expect("");
    assert!(pager.free_retired_pages(&[retired, retired]).is_err());
    assert_eq!(pager.free_page_count().expect(""), before);
    assert_ne!(
        pager
            .allocate_page(PageType::BTreeLeaf)
            .expect("")
            .page_id(),
        retired
    );
    pager.free_retired_pages(&[retired]).expect("");
    assert_eq!(
        pager
            .allocate_page(PageType::BTreeLeaf)
            .expect("")
            .page_id(),
        retired
    );
}

#[test]
fn retired_batch_rejects_pages_already_free_before_and_after_reopen() {
    use reddb_engine::storage::{
        page::PageType,
        pager::{NoWal, Pager, PagerConfig},
    };

    let open = |file, create| {
        Pager::open_owned(
            file,
            "repeat-retirement.rdb".into(),
            PagerConfig::default(),
            NoWal,
            create,
        )
        .expect("")
    };
    let pager = open(pager::MemoryFile::default(), true);
    let ids: Vec<_> = (0..3)
        .map(|_| {
            pager
                .allocate_page(PageType::BTreeLeaf)
                .expect("")
                .page_id()
        })
        .collect();
    pager.free_retired_pages(&ids[..2]).expect("");
    let before = pager.free_page_count().expect("");
    assert!(pager.free_retired_pages(&[ids[2], ids[0]]).is_err());
    assert_eq!(pager.free_page_count().expect(""), before);
    pager.sync().expect("");
    let bytes = pager
        .with_file(|file| file.durable.borrow().clone())
        .expect("");
    drop(pager);

    let reopened = open(pager::MemoryFile::from_bytes(bytes), false);
    for &already_free in &ids[..2] {
        let before = reopened.free_page_count().expect("");
        assert!(reopened
            .free_retired_pages(&[ids[2], already_free])
            .is_err());
        assert_eq!(reopened.free_page_count().expect(""), before);
    }
    let a = reopened
        .allocate_page(PageType::BTreeLeaf)
        .expect("")
        .page_id();
    let b = reopened
        .allocate_page(PageType::BTreeLeaf)
        .expect("")
        .page_id();
    assert_ne!(a, b);
    assert!(ids[..2].contains(&a) && ids[..2].contains(&b));
    assert_ne!(
        reopened
            .allocate_page(PageType::BTreeLeaf)
            .expect("")
            .page_id(),
        ids[2]
    );
}

#[test]
fn retired_batch_rejects_corrupt_freelist_without_modifying_allocator() {
    use reddb_engine::storage::{
        page::{Page, PageType, HEADER_SIZE, PAGE_SIZE},
        pager::{NoWal, Pager, PagerConfig},
    };

    let open = |file, create| {
        Pager::open_owned(
            file,
            "cyclic-freelist.rdb".into(),
            PagerConfig::default(),
            NoWal,
            create,
        )
        .expect("")
    };
    let pager = open(pager::MemoryFile::default(), true);
    let free = pager
        .allocate_page(PageType::BTreeLeaf)
        .expect("")
        .page_id();
    let live = pager
        .allocate_page(PageType::BTreeLeaf)
        .expect("")
        .page_id();
    pager.free_retired_pages(&[free]).expect("");
    pager.sync().expect("");
    let head = pager.header().expect("").freelist_head;
    let bytes = pager
        .with_file(|file| file.durable.borrow().clone())
        .expect("");
    drop(pager);

    let offset = head as usize * PAGE_SIZE;
    for cyclic in [true, false] {
        let mut bytes = bytes.clone();
        let mut trunk = Page::from_bytes(bytes[offset..offset + PAGE_SIZE].try_into().expect(""));
        let retired = if cyclic {
            trunk.as_bytes_mut()[HEADER_SIZE..HEADER_SIZE + 4].copy_from_slice(&head.to_le_bytes());
            live
        } else {
            let mut header = trunk.header().expect("");
            header.page_id = live;
            trunk.set_header(&header);
            head
        };
        trunk.update_checksum();
        bytes[offset..offset + PAGE_SIZE].copy_from_slice(trunk.as_bytes());
        let reopened = open(pager::MemoryFile::from_bytes(bytes), false);
        let before = reopened.free_page_count().expect("");
        assert!(reopened.free_retired_pages(&[retired]).is_err());
        assert_eq!(reopened.free_page_count().expect(""), before);
        assert!(reopened.allocate_page(PageType::BTreeLeaf).is_err());
    }
}

#[test]
fn portable_execution_conformance() {
    for (name, run) in portable::CASES {
        eprintln!("{name}");
        run();
    }
}

#[test]
fn portable_storage_conformance() {
    for (name, run) in storage::CASES {
        eprintln!("{name}");
        run();
    }
}

#[test]
fn checkpoint_combines_only_adjacent_unpublished_pages() {
    use reddb_engine::storage::{
        page::{PageType, PAGE_SIZE},
        pager::{Pager, PagerConfig, WalBarrier},
    };
    struct Reserved;
    impl WalBarrier for Reserved {
        fn flush_until(&self, _: u64) -> std::io::Result<()> {
            Ok(())
        }
        fn unpublished_reservation(&self, _: u32) -> bool {
            true
        }
    }
    let pager = Pager::open_owned(
        pager::MemoryFile::default(),
        "runs.rdb".into(),
        PagerConfig::default(),
        Reserved,
        true,
    )
    .unwrap();
    let mut ids = Vec::new();
    for _ in 0..5 {
        let page = pager.allocate_page(PageType::BTreeLeaf).unwrap();
        ids.push(page.page_id());
        pager.write_page(page.page_id(), page).unwrap();
    }
    pager.sync().unwrap();
    let gap = ids[2] as usize * PAGE_SIZE;
    let original = pager
        .with_file(|f| {
            f.operations.borrow_mut().clear();
            f.bytes.borrow()[gap..gap + PAGE_SIZE].to_vec()
        })
        .unwrap();
    for i in [4, 0, 3, 1] {
        let mut page = pager.read_page(ids[i]).unwrap();
        page.set_lsn(10 + i as u64);
        pager.write_page(ids[i], page).unwrap();
    }
    pager.sync().unwrap();
    pager
        .with_file(|f| {
            let ops = f.operations.borrow();
            for i in [0, 3] {
                let offset = u64::from(ids[i]) * PAGE_SIZE as u64;
                assert!(ops.contains(&pager::Operation::Write(offset, 2 * PAGE_SIZE)));
            }
            assert_eq!(ops.last(), Some(&pager::Operation::Sync));
            assert_eq!(f.bytes.borrow()[gap..gap + PAGE_SIZE], original);
            let start = u64::from(ids[0]) * PAGE_SIZE as u64;
            f.fail_write_range = Some(start..start + 1);
        })
        .unwrap();
    for &id in &ids[..3] {
        let mut page = pager.read_page(id).unwrap();
        page.set_lsn(20);
        pager.write_page(id, page).unwrap();
    }
    assert!(pager.sync().is_err());
    assert!(pager.check_writeback_available().is_err());
    assert!(pager.allocate_page(PageType::BTreeLeaf).is_err());
}

#[test]
fn portable_pager_io_conformance() {
    for (name, run) in pager::CASES {
        eprintln!("{name}");
        run();
    }
}

#[path = "support/transaction.rs"]
mod transaction;

#[test]
fn portable_transaction_conformance() {
    for (name, run) in transaction::CASES {
        eprintln!("{name}");
        run();
    }
}

#[path = "support/entity.rs"]
mod entity;

#[test]
fn portable_entity_read_conformance() {
    for (name, run) in entity::CASES {
        eprintln!("{name}");
        run();
    }
}

#[path = "support/entity_codec.rs"]
mod entity_codec;

#[test]
fn portable_entity_codec_conformance() {
    for (name, run) in entity_codec::CASES {
        eprintln!("{name}");
        run();
    }
}

#[path = "support/record_corpus.rs"]
mod record_corpus;
#[path = "support/records.rs"]
mod records;

#[test]
fn portable_record_materialization_conformance() {
    for (name, run) in records::CASES {
        eprintln!("{name}");
        run();
    }
}

#[path = "support/segments.rs"]
mod segments;

#[test]
fn portable_resident_segment_conformance() {
    for (name, run) in segments::CASES {
        eprintln!("{name}");
        run();
    }
}

#[path = "support/metadata_codec.rs"]
mod metadata_codec;
#[path = "support/metadata_corpus.rs"]
mod metadata_corpus;

#[test]
fn portable_metadata_codec_conformance() {
    for (name, run) in metadata_codec::CASES {
        eprintln!("{name}");
        run();
    }
}

#[path = "support/snapshot.rs"]
mod snapshot;

#[test]
fn portable_snapshot_conformance() {
    for (name, run) in snapshot::CASES {
        eprintln!("{name}");
        run();
    }
}

#[path = "support/manager.rs"]
mod manager;

#[test]
fn portable_collection_lifecycle_conformance() {
    for (name, run) in manager::CASES {
        eprintln!("{name}");
        run();
    }
}

#[path = "support/read_indexes.rs"]
mod read_indexes;

#[test]
fn portable_resident_read_index_conformance() {
    for (name, run) in read_indexes::CASES {
        eprintln!("{name}");
        run();
    }
}

#[path = "support/resident_store.rs"]
mod resident_store;

#[test]
fn portable_resident_store_conformance() {
    for (name, run) in resident_store::CASES {
        eprintln!("{name}");
        run();
    }
}

#[path = "support/store_wal.rs"]
mod store_wal;

#[test]
fn portable_store_wal_replay_conformance() {
    for (name, run) in store_wal::CASES {
        eprintln!("{name}");
        run();
    }
}

#[path = "support/resident_file.rs"]
mod resident_file;
#[path = "support/resident_file_restart.rs"]
mod resident_file_restart;

#[test]
fn portable_resident_file_conformance() {
    for (name, run) in resident_file::CASES {
        eprintln!("{name}");
        run();
    }
}

#[path = "support/text_scalars.rs"]
mod text_scalars;

#[test]
fn portable_text_scalar_conformance() {
    for (name, run) in text_scalars::CASES {
        eprintln!("{name}");
        run();
    }
}

#[path = "support/temporal_scalars.rs"]
mod temporal_scalars;

#[test]
fn portable_temporal_scalar_conformance() {
    for (name, run) in temporal_scalars::CASES {
        eprintln!("{name}");
        run();
    }
}

#[path = "support/geographic.rs"]
mod geographic;

#[test]
fn portable_geographic_conformance() {
    for (name, run) in geographic::CASES {
        eprintln!("{name}");
        run();
    }
}

#[path = "support/table_plan.rs"]
mod table_plan;

#[test]
fn portable_table_plan_conformance() {
    for (name, run) in table_plan::CASES {
        eprintln!("{name}");
        run();
    }
}

#[path = "support/table_planning.rs"]
mod table_planning;

#[test]
fn portable_table_planning_conformance() {
    for (name, run) in table_planning::CASES {
        eprintln!("{name}");
        run();
    }
}

#[path = "support/runtime_expressions.rs"]
mod runtime_expressions;

#[test]
fn portable_runtime_expression_conformance() {
    for (name, run) in runtime_expressions::CASES {
        eprintln!("{name}");
        run();
    }
}

#[path = "support/value_functions.rs"]
mod value_functions;

#[test]
fn portable_value_function_conformance() {
    for (name, run) in value_functions::CASES {
        eprintln!("{name}");
        run();
    }
}

#[path = "support/window_phase.rs"]
mod window_phase;

#[test]
fn portable_window_phase_conformance() {
    for (name, run) in window_phase::CASES {
        eprintln!("{name}");
        run();
    }
}

#[path = "support/aggregation.rs"]
mod aggregation;
#[test]
fn portable_aggregation_conformance() {
    for (name, run) in aggregation::CASES {
        eprintln!("{name}");
        run();
    }
}

#[test]
fn multi_trunk_recovery_reuses_every_page_without_growing() {
    use reddb_engine::storage::{
        freelist::FREE_IDS_PER_TRUNK,
        page::PageType,
        pager::{NoWal, Pager, PagerConfig},
    };
    use reddb_file::{PAGED_SUPERBLOCK_SLOT_COUNT, PAGED_SUPERBLOCK_SLOT_SIZE};
    use std::collections::BTreeSet;

    let open = |bytes: Option<Vec<u8>>| {
        let create = bytes.is_none();
        let mut file = bytes.map_or_else(pager::MemoryFile::default, pager::MemoryFile::from_bytes);
        file.incremental_sync = true;
        Pager::open_owned(
            file,
            "multi-trunk-reuse.rdb".into(),
            PagerConfig {
                cache_size: 2 * FREE_IDS_PER_TRUNK + 16,
                ..Default::default()
            },
            NoWal,
            create,
        )
        .expect("")
    };
    let initial = open(None);
    let mut sentinel = initial.allocate_page(PageType::BTreeLeaf).expect("");
    let live = sentinel.page_id();
    sentinel
        .insert_cell(b"sentinel", b"must survive all reuse")
        .expect("");
    initial.write_page(live, sentinel).expect("");
    let types = [
        PageType::BTreeLeaf,
        PageType::BTreeInterior,
        PageType::Overflow,
    ];
    let ids: BTreeSet<_> = (0..2 * FREE_IDS_PER_TRUNK + 7)
        .map(|index| {
            initial
                .allocate_page(types[index % types.len()])
                .expect("")
                .page_id()
        })
        .collect();
    initial.sync().expect("");
    let page_count = initial.page_count().expect("");
    let baseline = initial.with_file(|file| file.durable.take()).expect("");
    drop(initial);
    let original_len = baseline.len();
    let recover = |damaged_copy: usize, mut image: Vec<u8>| {
        for cycle in 0..3 {
            let store = open(Some(image));
            let recovered: Vec<_> = ids.iter().copied().collect();
            store.recover_unowned_pages(&recovered).expect("");
            store.recover_unowned_pages(&recovered).expect("");
            store.sync_recovered_allocator().expect("");
            image = store.with_file(|file| file.durable.take()).expect("");
            drop(store);
            image[damaged_copy * PAGED_SUPERBLOCK_SLOT_SIZE + 64] ^= 1;
            let store = open(Some(image));
            store.recover_unowned_pages(&recovered).expect("");
            store.sync_recovered_allocator().expect("");
            let mut allocated = BTreeSet::new();
            let mut written = BTreeSet::new();
            for index in 0..ids.len() {
                let mut page = store.allocate_page(types[index % types.len()]).expect("");
                let id = page.page_id();
                assert_ne!(id, live);
                assert!(ids.contains(&id));
                assert!(allocated.insert(id));
                if index % FREE_IDS_PER_TRUNK <= 1 {
                    page.insert_cell(b"generation", &(cycle as u64).to_le_bytes())
                        .expect("");
                    store.write_page(id, page).expect("");
                    written.insert(id);
                }
            }
            assert_eq!(allocated, ids);
            assert_eq!(store.page_count().expect(""), page_count);
            assert_eq!(store.free_page_count().expect(""), 0);
            store.sync().expect("");
            image = store.with_file(|file| file.durable.take()).expect("");
            assert_eq!(image.len(), original_len);
            drop(store);
            let store = open(Some(image));
            assert_eq!(
                store.read_page(live).expect("").read_cell(0).expect(""),
                (b"sentinel".to_vec(), b"must survive all reuse".to_vec())
            );
            for id in &written {
                assert_eq!(
                    store.read_page(*id).expect("").read_cell(0).expect(""),
                    (
                        b"generation".to_vec(),
                        (cycle as u64).to_le_bytes().to_vec()
                    )
                );
            }
            image = store.with_file(|file| file.durable.take()).expect("");
        }
    };
    if std::thread::available_parallelism().is_ok_and(|n| n.get() > 1) {
        std::thread::scope(|scope| {
            for damaged_copy in 0..PAGED_SUPERBLOCK_SLOT_COUNT {
                let image = baseline.clone();
                scope.spawn(move || recover(damaged_copy, image));
            }
            drop(baseline);
        });
    } else {
        for damaged_copy in 0..PAGED_SUPERBLOCK_SLOT_COUNT {
            recover(damaged_copy, baseline.clone());
        }
    }
}
