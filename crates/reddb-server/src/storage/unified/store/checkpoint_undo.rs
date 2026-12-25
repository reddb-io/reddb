//! Restore a checkpoint's first page images before loading its published trees.
use super::*;
use crate::storage::engine::{Page, PAGE_SIZE};
use reddb_file::page_ownership_journal::{encode, pending_epoch, PageOwnershipRecord};

fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

fn page_image(page_id: u32, bytes: &[u8]) -> io::Result<Page> {
    let image: [u8; PAGE_SIZE] = bytes
        .try_into()
        .map_err(|_| invalid("checkpoint before-image has the wrong page size"))?;
    let page = Page::from_bytes(image);
    if page.page_id() != page_id {
        return Err(invalid(
            "checkpoint before-image has the wrong page identity",
        ));
    }
    page.verify_checksum()
        .map_err(|error| invalid(&error.to_string()))?;
    page.page_type()
        .map_err(|error| invalid(&error.to_string()))?;
    Ok(page)
}

/// Points right after an epoch has begun, chosen by a test in a process of its
/// own: `begin` ends the process there, `first page` tears the first page the
/// epoch writes to the file.
#[cfg(test)]
pub(super) fn stop_at_epoch_begin() {
    match std::env::var("REDDB_TEST_STOP_AT_EPOCH_BEGIN").as_deref() {
        Ok("begin") => std::process::exit(199),
        Ok("first page") => crate::storage::engine::pager::test_fail_next_pager_write(None, 17),
        Ok(other) => panic!("unknown point {other}"),
        Err(_) => {}
    }
}

impl StoreCommitCoordinator {
    pub(crate) fn restore_checkpoint_page_images(&self, store: &UnifiedStore) -> io::Result<()> {
        Self::restore_checkpoint_page_images_from_path(store, &self.wal_path)
    }

    pub(crate) fn restore_checkpoint_page_images_from_path(
        store: &UnifiedStore,
        wal_path: &Path,
    ) -> io::Result<()> {
        if !wal_path.exists() {
            return Ok(());
        }
        let Some(pager) = &store.pager else {
            return Ok(());
        };
        let header = pager
            .header()
            .map_err(|error| invalid(&error.to_string()))?;
        if header.version < reddb_file::file_format::PAGE_CHECKPOINT_UNDO_FILE_VERSION {
            return Ok(());
        }

        // Validate the entire journal and every image before changing a page.
        // Keep page identities only; a second streaming pass restores images
        // one at a time instead of retaining their payloads in recovery RAM.
        let mut journal = Vec::new();
        let mut active_epoch = None;
        let mut images = roaring::RoaringBitmap::new();
        let mut records = WalReader::open(wal_path)?.iter();
        while let Some(item) = records.next() {
            let (_, record) = match item {
                Ok(record) => record,
                Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => {
                    // The epoch may still be pending: restore its images below.
                    validate_incomplete_wal_tail(&mut records, &journal)?;
                    break;
                }
                Err(error) => {
                    return Err(invalid(&format!("incomplete checkpoint undo WAL: {error}")))
                }
            };
            match record {
                WalRecord::PageOwnership { record } => {
                    journal.extend_from_slice(&encode(record)?);
                    match record {
                        PageOwnershipRecord::Begin { epoch } => {
                            active_epoch = Some(epoch);
                            images.clear();
                        }
                        PageOwnershipRecord::Finish { .. } => {
                            active_epoch = None;
                            images.clear();
                        }
                        _ => {}
                    }
                }
                WalRecord::FullPageImage {
                    tx_id,
                    page_id,
                    ckpt_epoch,
                    data,
                } => {
                    if tx_id != 0
                        || active_epoch != Some(ckpt_epoch)
                        || page_id < reddb_engine::storage::pager_io::FIRST_ALLOCATABLE_PAGE
                        || !images.insert(page_id)
                    {
                        return Err(invalid("invalid checkpoint before-image ownership"));
                    }
                    page_image(page_id, &data)?;
                }
                _ => {}
            }
        }
        let Some(pending) = pending_epoch(&journal).map_err(|error| {
            invalid(&format!(
                "page ownership journal requires recovery: {error}"
            ))
        })?
        else {
            return Ok(());
        };
        if images.is_empty() {
            return Ok(());
        }
        if images
            .iter()
            .any(|page| pending.reserved_pages.contains(&page))
        {
            return Err(invalid("checkpoint before-image aliases a new reservation"));
        }
        let published_epoch = store
            .published_ownership_epoch()
            .map_err(|error| invalid(&error.to_string()))?;
        if published_epoch > pending.epoch {
            return Err(invalid("checkpoint undo precedes the published epoch"));
        }
        if published_epoch == pending.epoch {
            // The count was published with the epoch and covers its pages.
            if images.max() >= Some(header.page_count) {
                return Err(invalid(
                    "a published checkpoint changed a page the file does not have",
                ));
            }
            return Ok(());
        }
        // A page taken before the epoch and after the page count was last
        // written has an image, but no place in the file to return to.
        images.remove_range(header.page_count..);

        #[cfg(test)]
        if let Ok(fault) = std::env::var("REDDB_TEST_PAGE_UNDO_IO") {
            use crate::storage::engine::pager;
            match fault.as_str() {
                "empty" => pager::test_fail_next_pager_write(None, 0),
                "partial" => pager::test_fail_next_pager_write(None, 17),
                "sync" => pager::test_fail_pager_sync_after(0),
                _ => panic!("unknown undo recovery I/O fault {fault}"),
            }
        }

        for item in WalReader::open(wal_path)?.iter() {
            let (_, record) = match item {
                // The torn frame the validation above accepted.
                Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => break,
                item => item?,
            };
            if let WalRecord::FullPageImage {
                page_id,
                ckpt_epoch,
                data,
                ..
            } = record
            {
                if ckpt_epoch == pending.epoch && images.contains(page_id) {
                    let image = page_image(page_id, &data)?;
                    if pager.is_read_only() {
                        pager.restore_read_only_page(page_id, image)
                    } else {
                        pager.write_page(page_id, image)
                    }
                    .map_err(|error| invalid(&error.to_string()))?;
                    #[cfg(test)]
                    if !pager.is_read_only()
                        && std::env::var_os("REDDB_TEST_EXIT_DURING_PAGE_UNDO").is_some()
                    {
                        pager.sync().map_err(|error| invalid(&error.to_string()))?;
                        std::process::exit(194);
                    }
                }
            }
        }
        // Restoration must survive another crash before allocator recovery can
        // release newly allocated children/overflow pages from the failed epoch.
        if pager.is_read_only() {
            return Ok(());
        }
        pager.sync().map_err(|error| invalid(&error.to_string()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    const CHILD: &str = "REDDB_CHECKPOINT_PAGE_UNDO_CHILD";
    const TEST: &str = "storage::unified::store::commit::checkpoint_undo::tests::overflow_checkpoint_undo_survives_interrupted_recovery_and_publication";

    fn run_child(command: &mut std::process::Command) -> std::process::Output {
        let mut child = command
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .expect("recovery child");
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
        while child.try_wait().expect("child status").is_none() {
            if std::time::Instant::now() >= deadline {
                child.kill().expect("stop stuck recovery");
                let output = child.wait_with_output().expect("stuck recovery output");
                panic!(
                    "recovery child exceeded 60s\nstdout: {}\nstderr: {}",
                    String::from_utf8_lossy(&output.stdout),
                    String::from_utf8_lossy(&output.stderr)
                );
            }
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        child.wait_with_output().expect("recovery child output")
    }

    fn row(id: u64, generation: u64) -> UnifiedEntity {
        let mut random = id + generation * 137;
        let payload: String = (0..24 * 1024)
            .map(|_| {
                random ^= random << 13;
                random ^= random >> 7;
                random ^= random << 17;
                char::from(b'!' + (random % 90) as u8)
            })
            .collect();
        UnifiedEntity::table_row(EntityId::new(id), "rows", id, vec![Value::text(payload)])
    }

    /// Records of an epoch about pages past the page count of the file: the
    /// image of one written before the epoch began, and one that was taken and
    /// given back inside it.
    fn pages_past_the_count(pages: &[u8], epoch: u64) -> [(&'static str, Vec<u8>); 2] {
        let counted = reddb_file::decode_published_database_header(&pages[..PAGE_SIZE])
            .expect("header")
            .page_count;
        let next = counted.max((pages.len() / PAGE_SIZE) as u32);
        let mut page = Page::new(crate::storage::engine::PageType::Vector, next);
        page.update_checksum();
        let written_before = WalRecord::FullPageImage {
            tx_id: 0,
            page_id: next,
            ckpt_epoch: epoch,
            data: page.as_bytes().to_vec(),
        }
        .encode();
        let page_id = next + 1;
        let given_back = [
            PageOwnershipRecord::Reserve { epoch, page_id },
            PageOwnershipRecord::Retire { epoch, page_id },
        ]
        .into_iter()
        .flat_map(|record| WalRecord::PageOwnership { record }.encode())
        .collect();
        [("image", written_before), ("retired", given_back)]
    }

    fn database_with_records(
        pages: &[u8],
        wal: &[u8],
        records: &[u8],
    ) -> (tempfile::TempDir, std::path::PathBuf) {
        let directory = tempfile::tempdir().expect("copy of a database");
        let path = directory.path().join("past.rdb");
        let wal_path = reddb_file::layout::unified_wal_path(&path);
        std::fs::create_dir_all(wal_path.parent().expect("WAL parent")).expect("support directory");
        std::fs::write(&path, pages).expect("copy pages");
        std::fs::write(&wal_path, [wal, records].concat()).expect("copy WAL");
        (directory, path)
    }

    const QUEUED_CHILD: &str = "REDDB_QUEUED_OWNERSHIP_CHILD";
    const QUEUED_TEST: &str = "storage::unified::store::commit::checkpoint_undo::tests::a_stop_between_the_queued_records_of_an_epoch_and_its_pages_loses_nothing";
    const QUEUED_ROWS: u64 = 32;

    fn queued_config(mode: DurabilityMode) -> UnifiedStoreConfig {
        UnifiedStoreConfig::default()
            .with_page_cache_slots(64)
            .with_durability_mode(mode)
    }

    /// Give every row the content of `generation`, in the log and in memory.
    fn write_generation(store: &UnifiedStore, generation: u64) {
        let manager = store.get_collection("rows").expect("rows");
        let actions: Vec<_> = (1..=QUEUED_ROWS)
            .map(|id| {
                manager.update(row(id, generation)).expect("changed row");
                let entity = manager.get(EntityId::new(id)).expect("post-image");
                StoreWalAction::upsert_entity("rows", &entity, None, store.format_version())
            })
            .collect();
        let references = store
            .commit
            .as_ref()
            .expect("WAL")
            .append_checkpoint_actions(&actions)
            .expect("durable rows");
        store.remember_checkpoint_rows(actions, references);
    }

    fn assert_generation(store: &UnifiedStore, generation: u64, when: &str) {
        let count = store.get_collection("rows").expect("rows").count();
        assert_eq!(count as u64, QUEUED_ROWS, "{when}");
        for id in 1..=QUEUED_ROWS {
            assert!(
                store
                    .get("rows", EntityId::new(id))
                    .expect("row")
                    .data
                    .as_row()
                    .expect("row")
                    .columns
                    == row(id, generation)
                        .data
                        .as_row()
                        .expect("expected row")
                        .columns,
                "{when}: row {id} is not of generation {generation}"
            );
        }
    }

    /// The ownership records of the last epoch the log names.
    fn last_epoch(path: &std::path::Path) -> (u64, Vec<PageOwnershipRecord>) {
        let mut last = (0, Vec::new());
        for item in WalReader::open(reddb_file::layout::unified_wal_path(path))
            .expect("WAL")
            .iter()
        {
            let record = match item {
                Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => break,
                item => item.expect("record").1,
            };
            if let WalRecord::PageOwnership { record } = record {
                if record.epoch() != last.0 {
                    last = (record.epoch(), Vec::new());
                }
                last.1.push(record);
            }
        }
        last
    }

    /// `Begin` and the retirements are only queued. A process that ends before
    /// they are written takes them with it: nothing of the epoch may be in the
    /// file then. The last round ends a save at its begin, starts again, and
    /// ends the next one, which may bear the same number, at a later point.
    #[test]
    fn a_stop_between_the_queued_records_of_an_epoch_and_its_pages_loses_nothing() {
        const BEGIN: (&str, &str, i32) = ("REDDB_TEST_STOP_AT_EPOCH_BEGIN", "begin", 199);
        const FIRST_PAGE: (&str, &str, i32) = ("REDDB_TEST_STOP_AT_EPOCH_BEGIN", "first page", 200);
        const UNPUBLISHED: (&str, &str, i32) =
            ("REDDB_TEST_EXIT_BEFORE_CATALOG_ROOT_PUBLICATION", "1", 197);
        const PUBLISHED: (&str, &str, i32) =
            ("REDDB_TEST_EXIT_AFTER_CATALOG_ROOT_PUBLICATION", "1", 198);
        let mode_of = |name: &str| match name {
            "strict" => DurabilityMode::Strict,
            "grouped" => DurabilityMode::WalDurableGrouped,
            _ => DurabilityMode::Async,
        };
        if let Some(path) = std::env::var_os(QUEUED_CHILD) {
            let variable = |name: &str| std::env::var(name).expect("variable of the child");
            let mode = mode_of(&variable("REDDB_QUEUED_MODE"));
            let generation: u64 = variable("REDDB_QUEUED_GENERATION").parse().expect("number");
            let store =
                UnifiedStore::open_with_config(path, queued_config(mode)).expect("child open");
            if generation == 2 {
                for id in 1..=QUEUED_ROWS {
                    store.insert_auto("rows", row(id, 1)).expect("seed");
                }
            }
            store.persist().expect("baseline");
            write_generation(&store, generation);
            store
                .commit
                .as_ref()
                .expect("WAL")
                .force_sync()
                .expect("the rows are confirmed");
            std::env::set_var(
                variable("REDDB_QUEUED_HOOK"),
                variable("REDDB_QUEUED_POINT"),
            );
            let error = store.persist().expect_err("the page write is torn");
            assert!(error.to_string().contains("injected pager"), "{error}");
            std::process::exit(200);
        }
        let rounds: [&[(&str, &str, i32)]; 6] = [
            &[BEGIN],
            &[FIRST_PAGE],
            &[UNPUBLISHED],
            &[PUBLISHED],
            &[BEGIN, FIRST_PAGE],
            &[BEGIN, PUBLISHED],
        ];
        for mode in ["strict", "grouped", "async"] {
            for points in rounds {
                let directory = tempfile::tempdir().expect("temporary database");
                let path = directory.path().join("queued.rdb");
                let mut generation = 1;
                for &(hook, point, code) in points {
                    generation += 1;
                    let when = format!("{mode}, generation {generation}, {hook} {point}");
                    let output = run_child(
                        std::process::Command::new(std::env::current_exe().expect("test binary"))
                            .args(["--exact", QUEUED_TEST, "--nocapture"])
                            .env(QUEUED_CHILD, &path)
                            .env("REDDB_QUEUED_MODE", mode)
                            .env("REDDB_QUEUED_GENERATION", generation.to_string())
                            .env("REDDB_QUEUED_HOOK", hook)
                            .env("REDDB_QUEUED_POINT", point),
                    );
                    assert_eq!(
                        output.status.code(),
                        Some(code),
                        "{when}: {}",
                        String::from_utf8_lossy(&output.stderr)
                    );
                    let (epoch, records) = last_epoch(&path);
                    if code != 199 {
                        assert_eq!(
                            records.first(),
                            Some(&PageOwnershipRecord::Begin { epoch }),
                            "{when}: a page went ahead of the begin of its epoch"
                        );
                        assert!(
                            !matches!(records.last(), Some(PageOwnershipRecord::Finish { .. })),
                            "{when}: the save did not end"
                        );
                    }
                    if code == 197 || code == 198 {
                        assert!(
                            records
                                .iter()
                                .any(|record| matches!(record, PageOwnershipRecord::Retire { .. })),
                            "{when}: the catalog went ahead of the retirements"
                        );
                    }
                    for start in ["first", "second"] {
                        let store =
                            UnifiedStore::open_with_config(&path, queued_config(mode_of(mode)))
                                .unwrap_or_else(|error| panic!("{when}, {start} start: {error}"));
                        assert_generation(&store, generation, &format!("{when}, {start} start"));
                    }
                }
                let store = UnifiedStore::open_with_config(&path, queued_config(mode_of(mode)))
                    .expect("last start");
                store.persist().expect("a save after the start");
                drop(store);
                let report = crate::storage::compact::scrub_paged(&path).expect("scrub");
                assert!(
                    report.trees.findings.is_empty() && report.unclassified_pages == 0,
                    "{mode} {points:?}: {:?}, {} pages belong to nobody",
                    report.trees.findings,
                    report.unclassified_pages
                );
            }
        }
    }

    /// The error of a queued `Begin` comes with the first page, after the epoch
    /// is active. That save ends there, and no later one gets past it.
    #[test]
    fn a_log_that_takes_nothing_stops_the_epoch_that_was_only_queued() {
        for mode in [
            DurabilityMode::Strict,
            DurabilityMode::WalDurableGrouped,
            DurabilityMode::Async,
        ] {
            let directory = tempfile::tempdir().expect("temporary database");
            let path = directory.path().join("queued.rdb");
            let store =
                UnifiedStore::open_with_config(&path, queued_config(mode)).expect("open store");
            for id in 1..=QUEUED_ROWS {
                store.insert_auto("rows", row(id, 1)).expect("seed");
            }
            store.persist().expect("baseline");
            write_generation(&store, 2);
            let coordinator = store.commit.as_ref().expect("WAL");
            // Nothing is queued any more: the save itself meets the failure, not
            // the thread that writes the log in `Async`.
            coordinator.sync_pending().expect("the rows are confirmed");
            let pages = std::fs::read(&path).expect("the file");
            let log = std::fs::metadata(&coordinator.wal_path).expect("log").len();
            let published = store.ownership_catalog_epoch.load(Ordering::Acquire);
            assert_eq!(store.ownership_active_epoch.load(Ordering::Acquire), 0);

            store.test_fail_wal_flush_after(0);
            store.persist().expect_err("the log takes nothing");
            let epoch = store.ownership_active_epoch.load(Ordering::Acquire);
            assert_ne!(epoch, 0, "{mode:?}: the epoch was awaited, not queued");
            for attempt in ["the save", "the next save"] {
                assert!(
                    std::fs::read(&path).expect("the file") == pages,
                    "{mode:?}, {attempt}: a page went ahead of the begin of its epoch"
                );
                assert_eq!(
                    store.ownership_catalog_epoch.load(Ordering::Acquire),
                    published,
                    "{mode:?}, {attempt}: the catalog was published"
                );
                assert_eq!(
                    store.ownership_active_epoch.load(Ordering::Acquire),
                    epoch,
                    "{mode:?}, {attempt}: another epoch began"
                );
                coordinator
                    .finish_page_ownership_epoch(&store, epoch)
                    .expect_err("an epoch without its begin");
                coordinator
                    .truncate()
                    .expect_err("a cut over a lost record");
                assert!(
                    std::fs::metadata(&coordinator.wal_path).expect("log").len() >= log,
                    "{mode:?}, {attempt}: the log was cut"
                );
                store.persist().expect_err("a save behind a lost record");
            }
            drop(store);
            let store = UnifiedStore::open_with_config(&path, queued_config(mode)).expect("start");
            assert_generation(&store, 2, &format!("{mode:?}, after the start"));
            store.persist().expect("a save after the start");
        }
    }

    #[test]
    fn overflow_checkpoint_undo_survives_interrupted_recovery_and_publication() {
        let config = || UnifiedStoreConfig::default().with_page_cache_slots(4);
        if let Some(path) = std::env::var_os(CHILD) {
            eprintln!("checkpoint undo: opening store");
            if std::env::var_os("REDDB_TEST_PAGE_UNDO_IO").is_some()
                || std::env::var_os("REDDB_TEST_PAGE_REPLAY_IO").is_some()
            {
                let error = match UnifiedStore::open_with_config(path, config()) {
                    Ok(_) => panic!("undo recovery must propagate its I/O failure"),
                    Err(error) => error,
                };
                assert!(error.to_string().contains("injected pager"), "{error}");
                std::process::exit(196);
            }
            let store = UnifiedStore::open_with_config(path, config()).expect("child open");
            if std::env::var_os("REDDB_TEST_EXIT_DURING_PAGE_UNDO").is_some() {
                panic!("recovery interruption was not reached");
            }
            eprintln!("checkpoint undo: seeding overflow rows");
            for id in 1..=32 {
                store
                    .insert_auto("rows", row(id, 1))
                    .expect("seed overflow row");
            }
            eprintln!("checkpoint undo: persisting baseline");
            store.persist().expect("baseline");
            eprintln!("checkpoint undo: updating overflow rows");
            let manager = store.get_collection("rows").expect("rows");
            let mut actions = Vec::new();
            for id in 1..=32 {
                manager.update(row(id, 2)).expect("changed row");
                let entity = manager.get(EntityId::new(id)).expect("post-image");
                actions.push(StoreWalAction::upsert_entity(
                    "rows",
                    &entity,
                    None,
                    store.format_version(),
                ));
            }
            eprintln!("checkpoint undo: appending durable redo");
            let references = store
                .commit
                .as_ref()
                .expect("WAL")
                .append_checkpoint_actions(&actions)
                .expect("durable rows");
            store.remember_checkpoint_rows(actions, references);
            let fault = std::env::var("REDDB_PAGE_UNDO_FAULT").expect("fault");
            eprintln!("checkpoint undo: interrupting publication at {fault}");
            std::env::set_var(&fault, "1");
            store.persist().expect("injected checkpoint exit");
            panic!("checkpoint interruption was not reached");
        }
        for (fault, exit_code) in [
            ("REDDB_TEST_EXIT_AFTER_SPARSE_BATCH", 193),
            ("REDDB_TEST_EXIT_AFTER_UNDO_CATALOG_PUBLICATION", 195),
        ] {
            let directory = tempfile::tempdir().expect("temporary database");
            let path = directory.path().join("undo.rdb");
            let run = |recovery: bool| {
                let mut command =
                    std::process::Command::new(std::env::current_exe().expect("test binary"));
                command
                    .args(["--exact", TEST, "--nocapture"])
                    .env(CHILD, &path)
                    .env("REDDB_PAGE_UNDO_FAULT", fault);
                if recovery {
                    command.env("REDDB_TEST_EXIT_DURING_PAGE_UNDO", "1");
                }
                run_child(&mut command)
            };
            let result = run(false);
            assert_eq!(
                result.status.code(),
                Some(exit_code),
                "{}",
                String::from_utf8_lossy(&result.stderr)
            );
            let images = WalReader::open(reddb_file::layout::unified_wal_path(&path))
                .expect("WAL")
                .iter()
                .filter(|item| matches!(item, Ok((_, WalRecord::FullPageImage { .. }))))
                .count();
            assert!(images > 0, "the fixture must overwrite published pages");
            let original_wal =
                std::fs::read(reddb_file::layout::unified_wal_path(&path)).expect("preserved WAL");
            let original_pages = std::fs::read(&path).expect("preserved pages");
            for _ in 0..2 {
                let reader = UnifiedStore::open_read_only_with_config(
                    &path,
                    UnifiedStoreConfig::default().with_page_cache_slots(512),
                )
                .expect("read-only checkpoint undo and cold boot");
                assert_eq!(reader.get_collection("rows").expect("rows").count(), 32);
                for id in 1..=32 {
                    assert_eq!(
                        reader
                            .get("rows", EntityId::new(id))
                            .expect("row")
                            .data
                            .as_row()
                            .expect("row")
                            .columns,
                        row(id, 2).data.as_row().expect("expected row").columns
                    );
                }
                drop(reader);
                assert_eq!(
                    std::fs::read(&path).expect("unchanged pages"),
                    original_pages
                );
                assert_eq!(
                    std::fs::read(reddb_file::layout::unified_wal_path(&path))
                        .expect("unchanged WAL"),
                    original_wal
                );
            }
            let isolated = directory.path().join("isolated-recovery");
            crate::storage::compact::recover_paged_wal(&path, &isolated)
                .expect("recover interrupted checkpoint on a copy");
            assert_eq!(
                std::fs::read(&path).expect("unchanged pages"),
                original_pages
            );
            assert_eq!(
                std::fs::read(reddb_file::layout::unified_wal_path(&path)).expect("unchanged WAL"),
                original_wal
            );
            let recovered = UnifiedStore::open_with_config(isolated.join("undo.rdb"), config())
                .expect("open isolated recovery");
            assert_eq!(recovered.get_collection("rows").expect("rows").count(), 32);
            for id in 1..=32 {
                assert_eq!(
                    recovered
                        .get("rows", EntityId::new(id))
                        .expect("row")
                        .data
                        .as_row()
                        .expect("row")
                        .columns,
                    row(id, 2).data.as_row().expect("expected row").columns
                );
            }
            drop(recovered);
            if exit_code == 195 {
                // The count is published with its epoch: a page past it that
                // the epoch names is damage.
                let wal_path = reddb_file::layout::unified_wal_path(&path);
                let end = WalReader::open(&wal_path)
                    .unwrap()
                    .append_offset_for_test()
                    .unwrap() as usize;
                let epoch = WalReader::open(&wal_path)
                    .expect("WAL")
                    .iter()
                    .filter_map(|item| match item.expect("valid record").1 {
                        WalRecord::FullPageImage { ckpt_epoch, .. } => Some(ckpt_epoch),
                        _ => None,
                    })
                    .last()
                    .expect("before-image");
                for (what, records) in pages_past_the_count(&original_pages, epoch) {
                    let expected = match what {
                        "image" => "a published checkpoint changed a page",
                        _ => "invalid ownership recovery state",
                    };
                    let (_directory, past_path) =
                        database_with_records(&original_pages, &original_wal[..end], &records);
                    for read_only in [true, false] {
                        let opened = if read_only {
                            UnifiedStore::open_read_only_with_config(&past_path, config())
                        } else {
                            UnifiedStore::open_with_config(&past_path, config())
                        };
                        let Err(error) = opened else {
                            panic!("{what}, read-only {read_only}: damage was accepted");
                        };
                        assert!(error.to_string().contains(expected), "{what}: {error}");
                    }
                }
            }
            if exit_code == 193 {
                let wal_path = reddb_file::layout::unified_wal_path(&path);
                let baseline_wal = std::fs::read(&wal_path).expect("baseline WAL");
                let end = WalReader::open(&wal_path)
                    .unwrap()
                    .append_offset_for_test()
                    .unwrap() as usize;
                let baseline_pages = std::fs::read(&path).expect("baseline pages");
                let (image_offset, original_image) = WalReader::open(&wal_path)
                    .expect("WAL")
                    .iter()
                    .filter_map(|item| match item.expect("valid record") {
                        (offset, image @ WalRecord::FullPageImage { .. }) => Some((offset, image)),
                        _ => None,
                    })
                    .last()
                    .expect("before-image");
                for corruption in 0..6 {
                    let mut image = original_image.clone();
                    if let WalRecord::FullPageImage {
                        tx_id,
                        page_id,
                        ckpt_epoch,
                        data,
                    } = &mut image
                    {
                        match corruption {
                            0 => *tx_id = 9,
                            1 => *page_id = 1,
                            2 => *ckpt_epoch += 1,
                            3 => {
                                data.pop();
                            }
                            4 => data[64] ^= 1,
                            5 => {} // Duplicate a valid first image.
                            _ => unreachable!(),
                        }
                    }
                    let mut invalid_wal = baseline_wal.clone();
                    if corruption == 5 {
                        invalid_wal.truncate(end);
                        invalid_wal.extend(image.encode());
                    } else {
                        let offset = usize::try_from(image_offset).expect("fixture offset");
                        invalid_wal.splice(
                            offset..offset + original_image.encode().len(),
                            image.encode(),
                        );
                    }
                    std::fs::write(&wal_path, invalid_wal).expect("inject invalid image");
                    let invalid_wal_before = std::fs::read(&wal_path).expect("invalid WAL");
                    assert!(
                        UnifiedStore::open_read_only_with_config(&path, config()).is_err(),
                        "read-only corruption {corruption}"
                    );
                    assert_eq!(
                        std::fs::read(&wal_path).expect("unchanged invalid WAL"),
                        invalid_wal_before
                    );
                    assert!(
                        UnifiedStore::open_with_config(&path, config()).is_err(),
                        "corruption {corruption}"
                    );
                    assert_eq!(
                        std::fs::read(&path).expect("unchanged pages"),
                        baseline_pages,
                        "validate all images before restoring any page"
                    );
                }
                // Pages past the page count of the file are no reason to
                // refuse.
                let WalRecord::FullPageImage { ckpt_epoch, .. } = original_image else {
                    unreachable!()
                };
                for (what, records) in pages_past_the_count(&baseline_pages, ckpt_epoch) {
                    let (_directory, past_path) =
                        database_with_records(&baseline_pages, &baseline_wal[..end], &records);
                    for _ in 0..2 {
                        let recovered = UnifiedStore::open_with_config(&past_path, config())
                            .unwrap_or_else(|error| panic!("{what}: {error}"));
                        assert_eq!(recovered.get_collection("rows").expect("rows").count(), 32);
                        for id in 1..=32 {
                            assert_eq!(
                                recovered
                                    .get("rows", EntityId::new(id))
                                    .expect("row")
                                    .data
                                    .as_row()
                                    .expect("row")
                                    .columns,
                                row(id, 2).data.as_row().expect("expected row").columns,
                                "{what}"
                            );
                        }
                        recovered.persist().expect("a checkpoint after it");
                    }
                }
                // A WAL that ends inside a frame written beside the pending
                // epoch (a page image, or a commit batch) describes no write the
                // file holds: the store recovers as from the WAL before it.
                let frame = original_image.encode();
                let sql_frame = WalRecord::TxCommitBatch {
                    tx_id: 8,
                    actions: vec![],
                }
                .encode();
                for tail in [&frame[..frame.len() / 2], &sql_frame[..17]] {
                    let torn_directory = tempfile::tempdir().expect("torn tail fixture");
                    let torn_path = torn_directory.path().join("torn.rdb");
                    let torn_wal_path = reddb_file::layout::unified_wal_path(&torn_path);
                    std::fs::create_dir_all(torn_wal_path.parent().expect("WAL parent"))
                        .expect("torn support directory");
                    std::fs::write(&torn_path, &baseline_pages).expect("copy pages");
                    let mut torn = baseline_wal[..end].to_vec();
                    torn.extend_from_slice(tail);
                    std::fs::write(&torn_wal_path, &torn).expect("torn WAL");
                    let recovered = UnifiedStore::open_with_config(&torn_path, config())
                        .expect("a torn WAL tail recovers");
                    assert_eq!(recovered.get_collection("rows").expect("rows").count(), 32);
                    for id in 1..=32 {
                        assert_eq!(
                            recovered
                                .get("rows", EntityId::new(id))
                                .expect("row after a torn tail")
                                .data
                                .as_row()
                                .expect("row")
                                .columns,
                            row(id, 2).data.as_row().expect("expected row").columns
                        );
                    }
                }
                assert_eq!(
                    std::fs::read(&path).expect("unchanged pages"),
                    baseline_pages
                );
                std::fs::write(&wal_path, baseline_wal).expect("restore valid WAL");
                for fault in ["empty", "partial", "sync"] {
                    let wal = std::fs::read(&wal_path).expect("undo WAL before I/O failure");
                    let output = run_child(
                        std::process::Command::new(std::env::current_exe().expect("test binary"))
                            .args(["--exact", TEST, "--nocapture"])
                            .env(CHILD, &path)
                            .env("REDDB_TEST_PAGE_UNDO_IO", fault),
                    );
                    assert_eq!(
                        output.status.code(),
                        Some(196),
                        "{fault}: {}",
                        String::from_utf8_lossy(&output.stderr)
                    );
                    use crate::storage::wal::reader::log_up_to_its_last_record;
                    let retained = std::fs::read(&wal_path).expect("retained undo WAL");
                    assert!(
                        log_up_to_its_last_record(&retained) == log_up_to_its_last_record(&wal),
                        "failed undo must not consume its before-images"
                    );
                }
                let replay_pages = std::fs::read(&path).expect("replay fixture pages");
                let replay_wal = std::fs::read(&wal_path).expect("replay fixture WAL");
                for fault in ["empty", "partial", "sync"] {
                    let replay_directory = tempfile::tempdir().expect("isolated replay fixture");
                    let replay_path = replay_directory.path().join("replay.rdb");
                    let replay_wal_path = reddb_file::layout::unified_wal_path(&replay_path);
                    std::fs::create_dir_all(replay_wal_path.parent().expect("WAL parent"))
                        .expect("replay support directory");
                    std::fs::write(&replay_path, &replay_pages).expect("copy replay pages");
                    std::fs::write(&replay_wal_path, &replay_wal).expect("copy replay WAL");
                    for _ in 0..2 {
                        let output = run_child(
                            std::process::Command::new(
                                std::env::current_exe().expect("test binary"),
                            )
                            .args(["--exact", TEST, "--nocapture"])
                            .env(CHILD, &replay_path)
                            .env("REDDB_TEST_PAGE_REPLAY_IO", fault),
                        );
                        assert_eq!(
                            output.status.code(),
                            Some(196),
                            "replay/{fault}: {}",
                            String::from_utf8_lossy(&output.stderr)
                        );
                        assert!(
                            std::fs::read(&replay_wal_path)
                                .expect("retained replay WAL")
                                .starts_with(&replay_wal[..end]),
                            "replay may append ownership evidence but must retain committed WAL"
                        );
                        WalReader::open(&replay_wal_path)
                            .unwrap()
                            .append_offset_for_test()
                            .expect("appended evidence and the remaining zero tail must be valid");
                    }
                    for _ in 0..2 {
                        let recovered = UnifiedStore::open_with_config(&replay_path, config())
                            .expect("recover interrupted replay publication");
                        assert_eq!(recovered.get_collection("rows").expect("rows").count(), 32);
                        for id in 1..=32 {
                            assert_eq!(
                                recovered
                                    .get("rows", EntityId::new(id))
                                    .expect("replayed row")
                                    .data
                                    .as_row()
                                    .expect("row")
                                    .columns,
                                row(id, 2).data.as_row().expect("expected row").columns
                            );
                        }
                        recovered.persist().expect("publish recovered replay");
                    }
                }
                for _ in 0..2 {
                    let result = run(true);
                    assert_eq!(
                        result.status.code(),
                        Some(194),
                        "{}",
                        String::from_utf8_lossy(&result.stderr)
                    );
                }
            }
            for _ in 0..3 {
                let store =
                    UnifiedStore::open_with_config(&path, config()).expect("recover checkpoint");
                assert_eq!(store.get_collection("rows").expect("rows").count(), 32);
                for id in 1..=32 {
                    assert_eq!(
                        store
                            .get("rows", EntityId::new(id))
                            .expect("recovered row")
                            .data
                            .as_row()
                            .expect("row")
                            .columns,
                        row(id, 2).data.as_row().expect("expected row").columns
                    );
                }
                store.persist().expect("retirement after recovery");
            }
        }
    }
}
