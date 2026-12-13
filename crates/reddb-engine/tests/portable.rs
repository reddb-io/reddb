use reddb_engine::storage::{
    freelist::FREE_IDS_PER_TRUNK,
    page::{Page, PageType, HEADER_SIZE, PAGE_SIZE},
    pager::{NoWal, Pager, PagerConfig, PagerError, WalBarrier},
};
use reddb_file::{
    file_format, FILE_CAPABILITY_DISK_RESIDENCY, FILE_CAPABILITY_TEMPERATURE,
    PAGED_SUPERBLOCK_SLOT_COUNT, PAGED_SUPERBLOCK_SLOT_SIZE,
    PAGE_REQUIRED_CAPABILITIES_FILE_VERSION,
};
use std::collections::{BTreeSet, HashSet};

#[path = "support/codec_corpus.rs"]
mod codec_corpus;
#[path = "support/dwb_extent.rs"]
mod dwb_extent;
#[path = "support/dwb_publication.rs"]
mod dwb_publication;
#[path = "support/enforcement_restart.rs"]
mod enforcement_restart;
#[path = "support/metadata_corpus.rs"]
mod metadata_corpus;
#[path = "support/page_proofs.rs"]
mod page_proofs;
#[path = "support/record_corpus.rs"]
mod record_corpus;
#[path = "support/record_filters_restart.rs"]
mod record_filters_restart;
#[path = "support/resident_file_restart.rs"]
mod resident_file_restart;

macro_rules! conformance_modules {
    ($(($path:literal, $module:ident, $test_name:ident)),* $(,)?) => {
        $(
            #[path = $path]
            mod $module;

            #[test]
            fn $test_name() {
                for (name, run) in $module::CASES {
                    eprintln!("{name}");
                    run();
                }
            }
        )*
    };
}

conformance_modules!(
    (
        "support/numeric_scalars.rs",
        numeric_scalars,
        portable_numeric_scalar_conformance
    ),
    (
        "support/record_projection.rs",
        record_projection,
        portable_record_projection_conformance
    ),
    (
        "support/record_ordering.rs",
        record_ordering,
        portable_record_ordering_conformance
    ),
    (
        "support/record_filters.rs",
        record_filters,
        portable_record_filter_conformance
    ),
    (
        "support/enforcement.rs",
        enforcement,
        portable_contract_enforcement_conformance
    ),
    ("support/catalog.rs", catalog, portable_catalog_conformance),
    (
        "support/portable.rs",
        portable,
        portable_execution_conformance
    ),
    ("support/storage.rs", storage, portable_storage_conformance),
    ("support/pager.rs", pager, portable_pager_io_conformance),
    (
        "support/transaction.rs",
        transaction,
        portable_transaction_conformance
    ),
    (
        "support/entity.rs",
        entity,
        portable_entity_read_conformance
    ),
    (
        "support/entity_codec.rs",
        entity_codec,
        portable_entity_codec_conformance
    ),
    (
        "support/records.rs",
        records,
        portable_record_materialization_conformance
    ),
    (
        "support/segments.rs",
        segments,
        portable_resident_segment_conformance
    ),
    (
        "support/metadata_codec.rs",
        metadata_codec,
        portable_metadata_codec_conformance
    ),
    (
        "support/snapshot.rs",
        snapshot,
        portable_snapshot_conformance
    ),
    (
        "support/manager.rs",
        manager,
        portable_collection_lifecycle_conformance
    ),
    (
        "support/read_indexes.rs",
        read_indexes,
        portable_resident_read_index_conformance
    ),
    (
        "support/resident_store.rs",
        resident_store,
        portable_resident_store_conformance
    ),
    (
        "support/store_wal.rs",
        store_wal,
        portable_store_wal_replay_conformance
    ),
    (
        "support/resident_file.rs",
        resident_file,
        portable_resident_file_conformance
    ),
    (
        "support/text_scalars.rs",
        text_scalars,
        portable_text_scalar_conformance
    ),
    (
        "support/temporal_scalars.rs",
        temporal_scalars,
        portable_temporal_scalar_conformance
    ),
    (
        "support/geographic.rs",
        geographic,
        portable_geographic_conformance
    ),
    (
        "support/table_plan.rs",
        table_plan,
        portable_table_plan_conformance
    ),
    (
        "support/table_planning.rs",
        table_planning,
        portable_table_planning_conformance
    ),
    (
        "support/runtime_expressions.rs",
        runtime_expressions,
        portable_runtime_expression_conformance
    ),
    (
        "support/value_functions.rs",
        value_functions,
        portable_value_function_conformance
    ),
    (
        "support/window_phase.rs",
        window_phase,
        portable_window_phase_conformance
    ),
    (
        "support/aggregation.rs",
        aggregation,
        portable_aggregation_conformance
    ),
);

fn try_open_pager<W: WalBarrier>(
    file: pager::MemoryFile,
    name: &str,
    config: PagerConfig,
    wal: W,
    create: bool,
) -> Result<Pager<pager::MemoryFile, W>, PagerError> {
    Pager::open_owned(file, name.into(), config, wal, create)
}

fn open_pager(bytes: Option<Vec<u8>>, name: &str) -> Pager<pager::MemoryFile, NoWal> {
    let create = bytes.is_none();
    let file = bytes.map_or_else(pager::MemoryFile::default, pager::MemoryFile::from_bytes);
    try_open_pager(file, name, PagerConfig::default(), NoWal, create).expect("open pager")
}

fn durable_bytes<W: WalBarrier>(pager: &Pager<pager::MemoryFile, W>) -> Vec<u8> {
    pager
        .with_file(|file| file.durable.borrow().clone())
        .expect("durable file")
}

fn alloc_leaf<W: WalBarrier>(pager: &Pager<pager::MemoryFile, W>) -> u32 {
    pager
        .allocate_page(PageType::BTreeLeaf)
        .expect("allocate leaf")
        .page_id()
}

fn superblock_slot(bytes: &[u8], copy: usize) -> &[u8] {
    let start = copy * PAGED_SUPERBLOCK_SLOT_SIZE;
    &bytes[start..start + PAGED_SUPERBLOCK_SLOT_SIZE]
}

fn damage_superblock(bytes: &[u8], copy: usize) -> Vec<u8> {
    let mut damaged = bytes.to_vec();
    damaged[copy * PAGED_SUPERBLOCK_SLOT_SIZE + 64] ^= 1;
    damaged
}

fn inject_fail_at<W: WalBarrier>(pager: &Pager<pager::MemoryFile, W>, fail_at: usize) {
    pager
        .with_file(|file| {
            file.operations.borrow_mut().clear();
            file.fail_at = Some(fail_at);
        })
        .expect("inject I/O failure");
}

#[test]
fn paged_layout_version_is_independent_of_current_writer_version() {
    let open = |file, create| {
        try_open_pager(
            file,
            "version-test.rdb",
            PagerConfig::default(),
            NoWal,
            create,
        )
    };
    let initial = open(pager::MemoryFile::default(), true).expect("create fixture");
    let bytes = durable_bytes(&initial);
    drop(initial);

    let with_version = |version| {
        let mut image = bytes.clone();
        for copy in 0..PAGED_SUPERBLOCK_SLOT_COUNT {
            let offset = copy * PAGED_SUPERBLOCK_SLOT_SIZE;
            let slot = &mut image[offset..offset + PAGED_SUPERBLOCK_SLOT_SIZE];
            let generation = reddb_file::paged_superblock_slot_generation(slot, copy)
                .expect("fixture slot is valid");
            reddb_file::set_database_header_version(slot, version).expect("set fixture version");
            reddb_file::seal_paged_superblock_slot(slot, copy, generation)
                .expect("seal fixture slot");
        }
        pager::MemoryFile::from_bytes(image)
    };
    let supported = open(with_version(0x0001_0001), false)
        .expect("the original phase-3 DWB layout must stay readable");
    assert_eq!(
        supported.header().expect("read header").version,
        0x0001_0001
    );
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
    struct DurableWal;
    impl WalBarrier for DurableWal {
        fn flush_until(&self, _: u64) -> std::io::Result<()> {
            Ok(())
        }
    }
    let writer = try_open_pager(
        pager::MemoryFile::default(),
        "checkpoint-lsn.rdb",
        PagerConfig::default(),
        DurableWal,
        true,
    )
    .expect("create checkpoint fixture");
    let mut page = writer
        .allocate_page(PageType::BTreeLeaf)
        .expect("allocate leaf");
    let id = page.page_id();
    page.insert_cell(b"key", b"committed").expect("leaf value");
    page.set_lsn(42);
    writer.write_page(id, page).expect("stage committed page");
    writer.sync().expect("durable WAL and page");
    writer
        .complete_checkpoint(42)
        .expect("publish completed checkpoint");
    let bytes = durable_bytes(&writer);

    let reader = open_pager(Some(bytes.clone()), "checkpoint-lsn.rdb");
    assert_eq!(
        reader
            .read_page(id)
            .expect("checkpoint authorizes the page")
            .lsn(),
        42
    );

    let mut future = reader.read_page(id).expect("copy page");
    future.set_lsn(43);
    future.update_checksum();
    let mut corrupted = bytes;
    let start = usize::try_from(id).expect("fixture page ID") * reddb_file::PAGED_PAGE_SIZE;
    corrupted[start..start + reddb_file::PAGED_PAGE_SIZE].copy_from_slice(future.as_bytes());
    let reader = open_pager(Some(corrupted), "checkpoint-lsn.rdb");
    let error = reader
        .read_page(id)
        .expect_err("LSN beyond checkpoint needs WAL proof");
    assert!(error.to_string().contains("LSN"), "{error}");
}

#[test]
fn unjournaled_trunk_allocation_preserves_unconsumed_free_pages_after_crash() {
    let initial = open_pager(None, "free-reuse.rdb");
    let mut ids: HashSet<_> = (0..32).map(|_| alloc_leaf(&initial)).collect();
    initial.sync().expect("publish allocations");
    initial
        .free_retired_pages(&ids.iter().copied().collect::<Vec<_>>())
        .expect("free seed pages");
    initial.sync().expect("publish free trunk");
    let baseline_count = initial.page_count().expect("page count");
    let allocation = open_pager(Some(durable_bytes(&initial)), "free-reuse.rdb");
    let reserved = alloc_leaf(&allocation);
    assert!(ids.remove(&reserved));
    // Capture only the durable bytes, before Drop or a checkpoint can flush the
    // remaining in-memory free IDs. This models the native non-epoch WAL barrier.
    let recovered = open_pager(Some(durable_bytes(&allocation)), "free-reuse.rdb");
    for _ in 0..ids.len() {
        let id = alloc_leaf(&recovered);
        assert_ne!(id, reserved, "an already reserved page became free again");
        assert!(
            ids.remove(&id),
            "allocator lost the detached trunk remainder: {id}"
        );
    }
    assert!(
        ids.is_empty(),
        "all untouched free pages must be reused exactly once"
    );
    assert_eq!(recovered.page_count().expect("page count"), baseline_count);
}

#[test]
fn unjournaled_trunk_rewrite_io_failures_preserve_remaining_ownership() {
    let seed = open_pager(None, "trunk-fault.rdb");
    let ids: Vec<_> = (0..8).map(|_| alloc_leaf(&seed)).collect();
    seed.sync().expect("seed allocations");
    seed.free_retired_pages(&ids).expect("retire pages");
    seed.sync().expect("seed trunk");
    let baseline = seed.page_count().expect("seed count");
    let image = durable_bytes(&seed);

    for fail_at in 1..=12 {
        let attempt = open_pager(Some(image.clone()), "trunk-fault.rdb");
        inject_fail_at(&attempt, fail_at);
        let allocated = attempt
            .allocate_page(PageType::BTreeLeaf)
            .ok()
            .map(|p| p.page_id());
        let recovered = open_pager(Some(durable_bytes(&attempt)), "trunk-fault.rdb");
        let mut reused = HashSet::new();
        loop {
            let id = alloc_leaf(&recovered);
            if id >= baseline {
                break;
            }
            assert!(
                ids.contains(&id),
                "unexpected free page at boundary {fail_at}"
            );
            assert_ne!(
                Some(id),
                allocated,
                "published reservation aliased at boundary {fail_at}"
            );
            assert!(reused.insert(id), "duplicate reuse at boundary {fail_at}");
        }
        // An uncertain allocation may have reserved its one ID. Every other
        // free ID must survive either side of the protected trunk rewrite.
        assert!(
            reused.len() >= ids.len() - 1,
            "lost remainder at boundary {fail_at}"
        );
    }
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
            file.seek(SeekFrom::Start(cycle * 173)).expect("seek");
            file.write_all(&[u8::try_from(cycle).expect("test cycle fits in a byte"); 97])
                .expect("overlapping write");
            if cycle % 4 == 0 {
                file.set_len(1024).expect("truncate");
                file.set_len(8192).expect("extend with zeros");
            }
            let before = file.durable.borrow().clone();
            file.fail_at = Some(file.operations.borrow().len() + 1);
            assert!(file.sync_all().is_err());
            assert_eq!(
                *file.durable.borrow(),
                before,
                "failed sync must not publish"
            );
            file.fail_at = None;
            file.sync_all().expect("successful sync");
        }
        assert_eq!(*incremental.bytes.borrow(), *full.bytes.borrow());
        assert_eq!(*incremental.durable.borrow(), *full.durable.borrow());
    }
}

#[test]
fn format_upgrade_fences_both_superblocks_and_stops_after_io_failure() {
    use reddb_file::file_format::PAGE_SECONDARY_INDEX_FILE_VERSION as WRITE_VERSION;

    let disk_cfg = || PagerConfig {
        disk_residency: true,
        ..PagerConfig::default()
    };
    let create = || {
        let pager = try_open_pager(
            pager::MemoryFile::default(),
            "format-fence.rdb",
            disk_cfg(),
            NoWal,
            true,
        )
        .expect("create pager");
        pager
            .commit_superblock(|slot| {
                reddb_file::set_database_header_version(slot, WRITE_VERSION - 1)
                    .map_err(|error| PagerError::InvalidDatabase(error.to_string()))
            })
            .expect("create one older-version slot");
        pager
    };
    let pager = create();
    let persisted_page_count = pager.header().expect("header").page_count;
    alloc_leaf(&pager);
    pager
        .fence_file_format_version(WRITE_VERSION)
        .expect("fence format");
    let bytes = durable_bytes(&pager);
    for copy in 0..PAGED_SUPERBLOCK_SLOT_COUNT {
        let slot = superblock_slot(&bytes, copy);
        assert!(reddb_file::paged_superblock_slot_generation(slot, copy).is_some());
        let header = reddb_file::decode_database_header(slot).expect("header");
        assert_eq!(header.version, WRITE_VERSION);
        assert_eq!(
            header.page_count, persisted_page_count,
            "format fence must not publish dirty allocator state"
        );
        let reopened = try_open_pager(
            pager::MemoryFile::from_bytes(damage_superblock(&bytes, copy)),
            "format-fallback.rdb",
            disk_cfg(),
            NoWal,
            false,
        )
        .expect("either fenced copy can recover");
        assert_eq!(
            reopened.header().expect("fallback header").version,
            WRITE_VERSION
        );
    }

    for fail_at in 1..=4 {
        let pager = create();
        inject_fail_at(&pager, fail_at);
        assert!(
            pager.fence_file_format_version(WRITE_VERSION).is_err(),
            "boundary {fail_at}"
        );
        pager
            .with_file(|file| file.fail_at = None)
            .expect("restore I/O");
        assert!(
            pager.allocate_page(PageType::BTreeLeaf).is_err(),
            "failure must fence writes"
        );
    }
}

#[test]
fn capability_fence_precedes_dependent_pages_and_survives_either_superblock() {
    let pager = open_pager(None, "capability-fence.rdb");
    let persisted_page_count = pager.header().expect("header").page_count;
    alloc_leaf(&pager);
    pager
        .fence_required_capabilities(FILE_CAPABILITY_TEMPERATURE)
        .expect("fence temperature");

    let bytes = durable_bytes(&pager);
    for copy in 0..PAGED_SUPERBLOCK_SLOT_COUNT {
        let header =
            reddb_file::decode_database_header(superblock_slot(&bytes, copy)).expect("header");
        assert_eq!(header.version, PAGE_REQUIRED_CAPABILITIES_FILE_VERSION);
        assert_eq!(header.required_capabilities, FILE_CAPABILITY_TEMPERATURE);
        assert_eq!(
            header.page_count, persisted_page_count,
            "capability fence must not publish dirty allocator state"
        );
        let reopened = open_pager(
            Some(damage_superblock(&bytes, copy)),
            "capability-fallback.rdb",
        );
        assert_eq!(
            reopened
                .header()
                .expect("fallback header")
                .required_capabilities,
            FILE_CAPABILITY_TEMPERATURE
        );
    }
}

#[test]
fn result_cache_format_fences_both_paged_storage_profiles() {
    for (version, disk_residency) in [
        (file_format::PAGE_RESULT_CACHE_FILE_VERSION, false),
        (file_format::PAGE_RESULT_CACHE_DISK_FILE_VERSION, true),
    ] {
        let pager = try_open_pager(
            pager::MemoryFile::default(),
            "result-cache-format.rdb",
            PagerConfig {
                disk_residency,
                ..PagerConfig::default()
            },
            NoWal,
            true,
        )
        .expect("create pager");
        pager
            .fence_file_format_version(version)
            .expect("fence both copies");
        let bytes = durable_bytes(&pager);
        for copy in 0..PAGED_SUPERBLOCK_SLOT_COUNT {
            let slot = superblock_slot(&bytes, copy);
            assert!(reddb_file::paged_superblock_slot_generation(slot, copy).is_some());
            assert_eq!(
                reddb_file::decode_database_header(slot)
                    .expect("decode fenced header")
                    .version,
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
    for (version, disk_residency) in [
        (file_format::PAGE_RESULT_CACHE_FILE_VERSION, false),
        (file_format::PAGE_RESULT_CACHE_DISK_FILE_VERSION, true),
    ] {
        let pager = try_open_pager(
            pager::MemoryFile::default(),
            "result-cache-capability-upgrade.rdb",
            PagerConfig {
                disk_residency,
                ..PagerConfig::default()
            },
            NoWal,
            true,
        )
        .expect("create pager");
        pager
            .fence_file_format_version(version)
            .expect("fence result-cache format");
        pager
            .fence_required_capabilities(FILE_CAPABILITY_TEMPERATURE)
            .expect("fence temperature capability");

        let header = pager.header().expect("header after capability fence");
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
        .expect("open the in-memory pager");
        for _ in 0..3 {
            let mut page = pager
                .allocate_page(PageType::BTreeLeaf)
                .expect("allocate a dirty leaf");
            page.set_lsn(42);
            pager
                .write_page(page.page_id(), page)
                .expect("stage the leaf");
        }
        pager
            .with_file(|f| f.operations.borrow_mut().clear())
            .expect("reset the I/O trace");
        pager
    };
    let pager = open();
    assert_eq!(pager.flush_some_dirty(0).expect("zero-page drain"), 0);
    assert_eq!(pager.flush_some_dirty(2).expect("drain two pages"), 2);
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
        .expect("inspect the write trace");
    assert_eq!(
        pager
            .flush_some_dirty(2)
            .expect("drain the last dirty page"),
        1
    );
    assert_eq!(
        pager
            .flush_some_dirty(2)
            .expect("confirm the cache is clean"),
        0
    );
    pager.sync().expect("sync the drained cache");

    for fault in [1, 2] {
        let pager = open();
        pager
            .with_file(|f| f.fail_at = Some(fault))
            .expect("inject the writeback failure");
        assert!(pager.flush_some_dirty(1).is_err());
        assert!(
            pager.sync().is_err(),
            "failed write or sync must fence publication"
        );
    }
}

#[test]
fn pager_records_ownership_before_allocator_changes_and_fences_errors() {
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
    impl Barrier {
        fn record(&self, event: Event) -> std::io::Result<()> {
            if self.fail.get() {
                return Err(std::io::Error::other("injected ownership failure"));
            }
            self.events.borrow_mut().push(event);
            Ok(())
        }
    }
    impl WalBarrier for Barrier {
        fn has_page_ownership_journal(&self) -> std::io::Result<bool> {
            Ok(true)
        }
        fn flush_until(&self, _: u64) -> std::io::Result<()> {
            Ok(())
        }
        fn reserve_pages(&self, start: u32, count: u32) -> std::io::Result<()> {
            self.record(Event::Reserve(start, count))
        }
        fn detach_free_pages(&self, pages: &[u32]) -> std::io::Result<()> {
            self.record(Event::Detach(pages.to_vec()))
        }
        fn retire_pages(&self, pages: &[u32]) -> std::io::Result<()> {
            self.record(Event::Retire(pages.to_vec()))
        }
    }
    let events = Rc::new(RefCell::new(Vec::new()));
    let fail = Rc::new(Cell::new(false));
    let open = |file, create| {
        try_open_pager(
            file,
            "ownership-hooks.rdb",
            PagerConfig::default(),
            Barrier {
                events: Rc::clone(&events),
                fail: Rc::clone(&fail),
            },
            create,
        )
        .expect("open pager")
    };

    let pager = open(pager::MemoryFile::default(), true);
    let (a, b) = (alloc_leaf(&pager), alloc_leaf(&pager));
    assert_eq!(
        &*events.borrow(),
        &[Event::Reserve(a, 1), Event::Reserve(b, 1)]
    );
    pager
        .record_retirement_intent(&[a, b])
        .expect("record retirement");
    pager.free_retired_pages(&[a, b]).expect("retire pages");
    assert_eq!(
        &events.borrow()[2..],
        &[Event::Retire(vec![a, b]), Event::Retire(vec![a, b])]
    );
    pager.sync().expect("persist freelist");
    let bytes = durable_bytes(&pager);
    drop(pager);

    events.borrow_mut().clear();
    let detached_failure = open(pager::MemoryFile::from_bytes(bytes.clone()), false);
    fail.set(true);
    assert!(detached_failure.allocate_page(PageType::BTreeLeaf).is_err());
    fail.set(false);
    assert!(detached_failure.allocate_page(PageType::BTreeLeaf).is_err());
    assert_eq!(durable_bytes(&detached_failure), bytes);
    drop(detached_failure);

    let reopened = open(pager::MemoryFile::from_bytes(bytes), false);
    let reused = alloc_leaf(&reopened);
    let observed = events.borrow();
    assert!(
        matches!(&observed[..], [Event::Detach(pages), Event::Reserve(id, 1)] if pages.len() == 2 && pages.contains(&a) && pages.contains(&b) && *id == reused)
    );
    drop(observed);

    let other_fail = Rc::new(Cell::new(true));
    let failing = try_open_pager(
        pager::MemoryFile::default(),
        "ownership-fail.rdb",
        PagerConfig::default(),
        Barrier {
            events: Rc::new(RefCell::new(Vec::new())),
            fail: Rc::clone(&other_fail),
        },
        true,
    )
    .expect("open pager");
    let count = failing.page_count().expect("page count");
    assert!(failing.allocate_page(PageType::BTreeLeaf).is_err());
    assert_eq!(failing.page_count().expect("page count"), count);
    other_fail.set(false);
    assert!(
        failing.allocate_page(PageType::BTreeLeaf).is_err(),
        "failed journal must fence writes"
    );
}

#[test]
fn checkpoint_before_image_failure_prevents_cache_and_disk_overwrite() {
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
            assert_eq!(page.content()[0], 17, "capture the pre-overwrite image");
            page.verify_checksum().expect("valid original page");
            Err(std::io::Error::other(
                "injected before-image append failure",
            ))
        }
    }
    for unchecked in [false, true] {
        let capture = Rc::new(Cell::new(false));
        let pager = try_open_pager(
            pager::MemoryFile::default(),
            "before-image-failure.rdb",
            PagerConfig::default(),
            Barrier(Rc::clone(&capture)),
            true,
        )
        .expect("create pager");
        let mut original = pager
            .allocate_page(PageType::BTreeLeaf)
            .expect("allocate page");
        let id = original.page_id();
        original.content_mut()[0] = 17;
        pager.write_page(id, original).expect("write baseline");
        pager.sync().expect("durable baseline");
        let durable = durable_bytes(&pager);
        let mut replacement = pager.read_page(id).expect("original");
        replacement.content_mut()[0] = 29;
        capture.set(true);
        let result = if unchecked {
            pager.write_page_no_checksum(id, replacement)
        } else {
            pager.write_page(id, replacement)
        };
        assert!(result.is_err());
        assert_eq!(
            pager.read_page(id).expect("cached original").content()[0],
            17
        );
        capture.set(false);
        assert!(
            pager.sync().is_err(),
            "uncertain WAL append fences writeback"
        );
        assert!(pager.allocate_page(PageType::BTreeLeaf).is_err());
        assert_eq!(durable_bytes(&pager), durable);
    }
}

#[test]
fn recovery_reclaims_pages_idempotently_across_superblock_fallbacks() {
    let pager = open_pager(None, "recovery-free.rdb");
    let (a, b) = (alloc_leaf(&pager), alloc_leaf(&pager));
    pager.sync().expect("persist allocations");
    pager
        .validate_owned_pages(&[a, b])
        .expect("allocated pages are not free");
    pager.recover_unowned_pages(&[a, b]).expect("recover pages");
    assert!(
        pager.validate_owned_pages(&[a]).is_err(),
        "a free page cannot be preserved as owned"
    );
    pager
        .recover_unowned_pages(&[a, b])
        .expect("repeat recovery");
    pager.sync_recovered_allocator().expect("fence allocator");
    let bytes = durable_bytes(&pager);
    drop(pager);

    for copy in 0..PAGED_SUPERBLOCK_SLOT_COUNT {
        let reopened = open_pager(Some(damage_superblock(&bytes, copy)), "recovery-free.rdb");
        reopened
            .recover_unowned_pages(&[a, b])
            .expect("repeat after restart");
        reopened
            .sync_recovered_allocator()
            .expect("fence recovered allocator");
        let (first, second) = (alloc_leaf(&reopened), alloc_leaf(&reopened));
        assert_ne!(first, second, "a page cannot be handed out twice");
        assert!([a, b].contains(&first) && [a, b].contains(&second));
    }
}

#[test]
fn recovery_rejects_a_requested_page_duplicated_in_a_freelist_trunk() {
    let pager = open_pager(None, "recovery-duplicate.rdb");
    let (a, b) = (alloc_leaf(&pager), alloc_leaf(&pager));
    pager.free_retired_pages(&[a, b]).expect("free");
    pager.sync().expect("sync");
    let head = pager.header().expect("header").freelist_head;
    let mut bytes = durable_bytes(&pager);
    drop(pager);
    let offset = head as usize * PAGE_SIZE;
    let mut trunk = Page::from_bytes(bytes[offset..offset + PAGE_SIZE].try_into().expect("page"));
    trunk.as_bytes_mut()[HEADER_SIZE + 4..HEADER_SIZE + 8].copy_from_slice(&2u32.to_le_bytes());
    trunk.as_bytes_mut()[HEADER_SIZE + 8..HEADER_SIZE + 12].copy_from_slice(&a.to_le_bytes());
    trunk.as_bytes_mut()[HEADER_SIZE + 12..HEADER_SIZE + 16].copy_from_slice(&a.to_le_bytes());
    trunk.update_checksum();
    bytes[offset..offset + PAGE_SIZE].copy_from_slice(trunk.as_bytes());
    let reopened = open_pager(Some(bytes), "recovery-duplicate.rdb");
    assert!(reopened.recover_unowned_pages(&[a]).is_err());
}

#[test]
fn interrupted_allocator_recovery_can_be_retried_after_another_interruption() {
    let initial = open_pager(None, "recovery-interruption.rdb");
    let ids = [alloc_leaf(&initial), alloc_leaf(&initial)];
    initial.sync().expect("persist allocations");
    let baseline = durable_bytes(&initial);
    drop(initial);

    let probe = open_pager(Some(baseline.clone()), "recovery-interruption.rdb");
    probe.recover_unowned_pages(&ids).expect("recover pages");
    probe
        .with_file(|file| file.operations.borrow_mut().clear())
        .expect("reset operations");
    probe
        .sync_recovered_allocator()
        .expect("count recovery boundaries");
    let boundaries = probe
        .with_file(|file| file.operations.borrow().len())
        .expect("operations");
    drop(probe);
    assert!(boundaries > 4);

    for fail_at in 1..=boundaries {
        for retain_pending in [false, true] {
            let first = open_pager(Some(baseline.clone()), "recovery-interruption.rdb");
            first.recover_unowned_pages(&ids).expect("recover pages");
            inject_fail_at(&first, fail_at);
            assert!(
                first.sync_recovered_allocator().is_err(),
                "boundary {fail_at}"
            );
            let image = first
                .with_file(|file| {
                    if retain_pending {
                        file.bytes.borrow().clone()
                    } else {
                        file.durable.borrow().clone()
                    }
                })
                .expect("interrupted image");
            drop(first);

            let second = open_pager(Some(image), "recovery-interruption.rdb");
            second.recover_unowned_pages(&ids).expect("retry recovery");
            inject_fail_at(&second, 1);
            assert!(
                second.sync_recovered_allocator().is_err(),
                "retry boundary {fail_at}"
            );
            let image = durable_bytes(&second);
            drop(second);

            let recovered = open_pager(Some(image), "recovery-interruption.rdb");
            recovered
                .recover_unowned_pages(&ids)
                .expect("recover after repeated interruption");
            recovered
                .sync_recovered_allocator()
                .expect("persist recovered allocator");
            let (first, second) = (alloc_leaf(&recovered), alloc_leaf(&recovered));
            assert_ne!(first, second, "boundary {fail_at} allocated a page twice");
            assert!(
                ids.contains(&first) && ids.contains(&second),
                "boundary {fail_at} lost free pages"
            );
        }
    }
}

#[test]
fn retired_batch_rejects_duplicate_pages_without_modifying_allocator() {
    let pager = open_pager(None, "duplicate-retirement.rdb");
    let retired = alloc_leaf(&pager);
    let before = pager.free_page_count().expect("read free count");
    assert!(pager.free_retired_pages(&[retired, retired]).is_err());
    assert_eq!(pager.free_page_count().expect("read free count"), before);
    assert_ne!(alloc_leaf(&pager), retired);
    pager
        .free_retired_pages(&[retired])
        .expect("release one page");
    assert_eq!(alloc_leaf(&pager), retired);
}

#[test]
fn retired_batch_rejects_pages_already_free_before_and_after_reopen() {
    let pager = open_pager(None, "repeat-retirement.rdb");
    let ids: Vec<_> = (0..3).map(|_| alloc_leaf(&pager)).collect();
    pager
        .free_retired_pages(&ids[..2])
        .expect("first retirement");
    let before = pager.free_page_count().expect("pager operation");
    assert!(pager.free_retired_pages(&[ids[2], ids[0]]).is_err());
    assert_eq!(pager.free_page_count().expect("pager operation"), before);
    pager.sync().expect("persist free pages");
    let bytes = durable_bytes(&pager);
    drop(pager);

    let reopened = open_pager(Some(bytes), "repeat-retirement.rdb");
    for &already_free in &ids[..2] {
        let before = reopened.free_page_count().expect("pager operation");
        assert!(reopened
            .free_retired_pages(&[ids[2], already_free])
            .is_err());
        assert_eq!(reopened.free_page_count().expect("pager operation"), before);
    }
    let (a, b) = (alloc_leaf(&reopened), alloc_leaf(&reopened));
    assert_ne!(a, b, "a page may not be handed to two owners");
    assert!(ids[..2].contains(&a) && ids[..2].contains(&b));
    assert_ne!(alloc_leaf(&reopened), ids[2]);
}

#[test]
fn retired_batch_rejects_corrupt_freelist_without_modifying_allocator() {
    let pager = open_pager(None, "cyclic-freelist.rdb");
    let (free, live) = (alloc_leaf(&pager), alloc_leaf(&pager));
    pager.free_retired_pages(&[free]).expect("retire page");
    pager.sync().expect("persist freelist");
    let head = pager.header().expect("header").freelist_head;
    let bytes = durable_bytes(&pager);
    drop(pager);

    let offset = head as usize * PAGE_SIZE;
    for cyclic in [true, false] {
        let mut bytes = bytes.clone();
        let mut trunk =
            Page::from_bytes(bytes[offset..offset + PAGE_SIZE].try_into().expect("page"));
        let retired = if cyclic {
            trunk.as_bytes_mut()[HEADER_SIZE..HEADER_SIZE + 4].copy_from_slice(&head.to_le_bytes());
            live
        } else {
            let mut header = trunk.header().expect("trunk header");
            header.page_id = live;
            trunk.set_header(&header);
            head
        };
        trunk.update_checksum();
        bytes[offset..offset + PAGE_SIZE].copy_from_slice(trunk.as_bytes());
        let reopened = open_pager(Some(bytes), "cyclic-freelist.rdb");
        let before = reopened.free_page_count().expect("free count");
        assert!(reopened.free_retired_pages(&[retired]).is_err());
        assert_eq!(reopened.free_page_count().expect("free count"), before);
        assert!(
            reopened.allocate_page(PageType::BTreeLeaf).is_err(),
            "allocation must reject a self-linked or misdirected trunk"
        );
    }
}

/// Recovery must not lose free-list trunks or hand a live page out as free.
/// Exercise more than two trunks, two superblock fallback choices and repeated reuse.
#[test]
fn multi_trunk_recovery_reuses_every_page_without_growing() {
    let open = |bytes: Option<Vec<u8>>| {
        let create = bytes.is_none();
        let mut file = bytes.map_or_else(pager::MemoryFile::default, pager::MemoryFile::from_bytes);
        file.incremental_sync = true;
        try_open_pager(
            file,
            "multi-trunk-reuse.rdb",
            PagerConfig {
                // This fixture targets allocator trunks. Tiny-cache eviction is
                // covered by the native crash matrix and portable pager tests.
                cache_size: 2 * FREE_IDS_PER_TRUNK + 16,
                ..Default::default()
            },
            NoWal,
            create,
        )
        .expect("valid multi-trunk recovery fixture")
    };
    let initial = open(None);
    let mut sentinel = initial
        .allocate_page(PageType::BTreeLeaf)
        .expect("sentinel");
    let live = sentinel.page_id();
    sentinel
        .insert_cell(b"sentinel", b"must survive all reuse")
        .expect("sentinel cell");
    initial.write_page(live, sentinel).expect("write sentinel");
    let types = [
        PageType::BTreeLeaf,
        PageType::BTreeInterior,
        PageType::Overflow,
    ];
    let ids: BTreeSet<_> = (0..2 * FREE_IDS_PER_TRUNK + 7)
        .map(|index| {
            initial
                .allocate_page(types[index % types.len()])
                .expect("alloc")
                .page_id()
        })
        .collect();
    initial.sync().expect("sync initial");
    let page_count = initial.page_count().expect("page count");
    let baseline = durable_bytes(&initial);
    drop(initial);

    for damaged_copy in 0..PAGED_SUPERBLOCK_SLOT_COUNT {
        let mut image = baseline.clone();
        for cycle in 0..3 {
            let store = open(Some(image));
            let recovered: Vec<_> = ids.iter().copied().collect();
            store.recover_unowned_pages(&recovered).expect("recover 1");
            store.recover_unowned_pages(&recovered).expect("recover 2");
            store.sync_recovered_allocator().expect("sync recovered");
            // The free-page counter excludes the trunk pages themselves.
            // The allocation-ID oracle below must recover those pages too.
            image = damage_superblock(&durable_bytes(&store), damaged_copy);
            drop(store);

            let store = open(Some(image));
            // Journal replay after losing either superblock must be idempotent.
            store
                .recover_unowned_pages(&recovered)
                .expect("recover post-damage");
            store.sync_recovered_allocator().expect("sync post-damage");
            let mut allocated = BTreeSet::new();
            let mut written = BTreeSet::new();
            for index in 0..ids.len() {
                let mut page = store
                    .allocate_page(types[index % types.len()])
                    .expect("realloc");
                let id = page.page_id();
                assert_ne!(id, live, "live sentinel was recycled");
                assert!(ids.contains(&id), "lost reusable page, appended {id}");
                assert!(allocated.insert(id), "page allocated twice: {id}");
                // Touch both sides of trunk boundaries without fsyncing thousands
                // of full in-memory file images in this portable fixture.
                if index % FREE_IDS_PER_TRUNK <= 1 {
                    page.insert_cell(b"generation", &(cycle as u64).to_le_bytes())
                        .expect("gen cell");
                    store.write_page(id, page).expect("write gen");
                    written.insert(id);
                }
            }
            assert_eq!(allocated, ids);
            assert_eq!(store.page_count().expect("page count"), page_count);
            assert_eq!(store.free_page_count().expect("free count"), 0);
            store.sync().expect("sync cycle");
            image = durable_bytes(&store);
            assert_eq!(
                image.len(),
                baseline.len(),
                "file grew in reuse cycle {cycle}"
            );
            drop(store);

            let store = open(Some(image));
            assert_eq!(
                store
                    .read_page(live)
                    .expect("read sentinel")
                    .read_cell(0)
                    .expect("cell"),
                (b"sentinel".to_vec(), b"must survive all reuse".to_vec())
            );
            for id in &written {
                assert_eq!(
                    store
                        .read_page(*id)
                        .expect("read written")
                        .read_cell(0)
                        .expect("cell"),
                    (
                        b"generation".to_vec(),
                        (cycle as u64).to_le_bytes().to_vec()
                    )
                );
            }
            image = durable_bytes(&store);
        }
    }
}
