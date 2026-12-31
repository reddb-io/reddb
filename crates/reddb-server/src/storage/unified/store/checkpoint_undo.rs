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
    crate::bail_if!(
        page.page_id() != page_id,
        invalid("checkpoint before-image has the wrong page identity",)
    );
    page.verify_checksum()
        .map_err(|error| invalid(&error.to_string()))?;
    page.page_type()
        .map_err(|error| invalid(&error.to_string()))?;
    Ok(page)
}

impl StoreCommitCoordinator {
    pub(crate) fn restore_checkpoint_page_images(&self, store: &UnifiedStore) -> io::Result<()> {
        if self.primary_wal_clean_empty() {
            return Ok(());
        }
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
        let mut journal = Vec::new();
        let mut active_epoch = None;
        let mut images = roaring::RoaringBitmap::new();
        let mut records = WalReader::open(wal_path)?.iter();
        while let Some(item) = records.next() {
            let (_, record) = match item {
                Ok(record) => record,
                Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => {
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
                    crate::bail_if!(
                        tx_id != 0
                            || active_epoch != Some(ckpt_epoch)
                            || page_id < reddb_engine::storage::pager_io::FIRST_ALLOCATABLE_PAGE
                            || !images.insert(page_id),
                        invalid("invalid checkpoint before-image ownership")
                    );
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
        crate::bail_if!(
            images
                .iter()
                .any(|page| pending.reserved_pages.contains(&page)),
            invalid("checkpoint before-image aliases a new reservation")
        );
        let published_epoch = store
            .published_ownership_epoch()
            .map_err(|error| invalid(&error.to_string()))?;
        crate::bail_if!(
            published_epoch > pending.epoch,
            invalid("checkpoint undo precedes the published epoch")
        );
        if published_epoch == pending.epoch {
            crate::bail_if!(
                images.max() >= Some(header.page_count),
                invalid("a published checkpoint changed a page the file does not have",)
            );
            return Ok(());
        }
        images.remove_range(header.page_count..);
        #[cfg(test)]
        if let Ok(fault) = std::env::var("REDDB_TEST_PAGE_UNDO_IO") {
            match fault.as_str() {
                "empty" => pager.faults.fail_next_write(None, 0),
                "partial" => pager.faults.fail_next_write(None, 17),
                "sync" => pager.faults.fail_sync_after(0),
                _ => panic!("unknown undo recovery I/O fault {fault}"),
            }
        }
        for item in WalReader::open(wal_path)?.iter() {
            let (_, record) = match item {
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
            .expect("");
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
        while child.try_wait().expect("").is_none() {
            if std::time::Instant::now() >= deadline {
                child.kill().expect("");
                let output = child.wait_with_output().expect("");
                panic!(
                    "{} {}",
                    String::from_utf8_lossy(&output.stdout),
                    String::from_utf8_lossy(&output.stderr)
                );
            }
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        child.wait_with_output().expect("")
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
    fn pages_past_the_count(pages: &[u8], epoch: u64) -> [(&'static str, Vec<u8>); 2] {
        let counted = reddb_file::decode_published_database_header(&pages[..PAGE_SIZE])
            .expect("")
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
        let directory = tempfile::tempdir().expect("");
        let path = directory.path().join("past.rdb");
        let wal_path = reddb_file::layout::unified_wal_path(&path);
        std::fs::create_dir_all(wal_path.parent().expect("")).expect("");
        std::fs::write(&path, pages).expect("");
        std::fs::write(&wal_path, [wal, records].concat()).expect("");
        (directory, path)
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
                    Ok(_) => panic!(),
                    Err(error) => error,
                };
                assert!(error.to_string().contains("injected pager"));
                std::process::exit(196);
            }
            let store = UnifiedStore::open_with_config(path, config()).expect("");
            if std::env::var_os("REDDB_TEST_EXIT_DURING_PAGE_UNDO").is_some() {
                panic!();
            }
            eprintln!("checkpoint undo: seeding overflow rows");
            for id in 1..=32 {
                store.insert_auto("rows", row(id, 1)).expect("");
            }
            eprintln!("checkpoint undo: persisting baseline");
            store.persist().expect("");
            eprintln!("checkpoint undo: updating overflow rows");
            let manager = store.get_collection("rows").expect("");
            let mut actions = Vec::new();
            for id in 1..=32 {
                manager.update(row(id, 2)).expect("");
                let entity = manager.get(EntityId::new(id)).expect("");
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
                .expect("")
                .append_checkpoint_actions(&actions)
                .expect("");
            store.remember_checkpoint_rows(actions, references);
            let fault = std::env::var("REDDB_PAGE_UNDO_FAULT").expect("");
            eprintln!("checkpoint undo: interrupting publication at {fault}");
            std::env::set_var(&fault, "1");
            store.persist().expect("");
            panic!();
        }
        for (fault, exit_code) in [
            ("REDDB_TEST_EXIT_AFTER_SPARSE_BATCH", 193),
            ("REDDB_TEST_EXIT_AFTER_UNDO_CATALOG_PUBLICATION", 195),
        ] {
            let directory = tempfile::tempdir().expect("");
            let path = directory.path().join("undo.rdb");
            let run = |recovery: bool| {
                let mut command = std::process::Command::new(std::env::current_exe().expect(""));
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
            assert_eq!(result.status.code(), Some(exit_code));
            let images = WalReader::open(reddb_file::layout::unified_wal_path(&path))
                .expect("")
                .iter()
                .filter(|item| matches!(item, Ok((_, WalRecord::FullPageImage { .. }))))
                .count();
            assert!(images > 0);
            let original_wal =
                std::fs::read(reddb_file::layout::unified_wal_path(&path)).expect("");
            let original_pages = std::fs::read(&path).expect("");
            for _ in 0..2 {
                let reader = UnifiedStore::open_read_only_with_config(
                    &path,
                    UnifiedStoreConfig::default().with_page_cache_slots(512),
                )
                .expect("");
                assert_eq!(reader.get_collection("rows").expect("").count(), 32);
                for id in 1..=32 {
                    assert_eq!(
                        reader
                            .get("rows", EntityId::new(id))
                            .expect("")
                            .data
                            .as_row()
                            .expect("")
                            .columns,
                        row(id, 2).data.as_row().expect("").columns
                    );
                }
                drop(reader);
                assert_eq!(std::fs::read(&path).expect(""), original_pages);
                assert_eq!(
                    std::fs::read(reddb_file::layout::unified_wal_path(&path)).expect(""),
                    original_wal
                );
            }
            let isolated = directory.path().join("isolated-recovery");
            crate::storage::compact::recover_paged_wal(&path, &isolated).expect("");
            assert_eq!(std::fs::read(&path).expect(""), original_pages);
            assert_eq!(
                std::fs::read(reddb_file::layout::unified_wal_path(&path)).expect(""),
                original_wal
            );
            let recovered =
                UnifiedStore::open_with_config(isolated.join("undo.rdb"), config()).expect("");
            assert_eq!(recovered.get_collection("rows").expect("").count(), 32);
            for id in 1..=32 {
                assert_eq!(
                    recovered
                        .get("rows", EntityId::new(id))
                        .expect("")
                        .data
                        .as_row()
                        .expect("")
                        .columns,
                    row(id, 2).data.as_row().expect("").columns
                );
            }
            drop(recovered);
            if exit_code == 195 {
                let wal_path = reddb_file::layout::unified_wal_path(&path);
                let end = WalReader::open(&wal_path)
                    .unwrap()
                    .append_offset_for_test()
                    .unwrap() as usize;
                let epoch = WalReader::open(&wal_path)
                    .expect("")
                    .iter()
                    .filter_map(|item| match item.expect("").1 {
                        WalRecord::FullPageImage { ckpt_epoch, .. } => Some(ckpt_epoch),
                        _ => None,
                    })
                    .last()
                    .expect("");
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
                            panic!("{what} {read_only}");
                        };
                        assert!(error.to_string().contains(expected));
                    }
                }
            }
            if exit_code == 193 {
                let wal_path = reddb_file::layout::unified_wal_path(&path);
                let baseline_wal = std::fs::read(&wal_path).expect("");
                let end = WalReader::open(&wal_path)
                    .unwrap()
                    .append_offset_for_test()
                    .unwrap() as usize;
                let baseline_pages = std::fs::read(&path).expect("");
                let (image_offset, original_image) = WalReader::open(&wal_path)
                    .expect("")
                    .iter()
                    .filter_map(|item| match item.expect("") {
                        (offset, image @ WalRecord::FullPageImage { .. }) => Some((offset, image)),
                        _ => None,
                    })
                    .last()
                    .expect("");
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
                            5 => {}
                            _ => unreachable!(),
                        }
                    }
                    let mut invalid_wal = baseline_wal.clone();
                    if corruption == 5 {
                        invalid_wal.truncate(end);
                        invalid_wal.extend(image.encode());
                    } else {
                        let offset = usize::try_from(image_offset).expect("");
                        invalid_wal.splice(
                            offset..offset + original_image.encode().len(),
                            image.encode(),
                        );
                    }
                    std::fs::write(&wal_path, invalid_wal).expect("");
                    let invalid_wal_before = std::fs::read(&wal_path).expect("");
                    assert!(UnifiedStore::open_read_only_with_config(&path, config()).is_err());
                    assert_eq!(std::fs::read(&wal_path).expect(""), invalid_wal_before);
                    assert!(UnifiedStore::open_with_config(&path, config()).is_err());
                    assert_eq!(std::fs::read(&path).expect(""), baseline_pages);
                }
                let WalRecord::FullPageImage { ckpt_epoch, .. } = original_image else {
                    unreachable!()
                };
                for (what, records) in pages_past_the_count(&baseline_pages, ckpt_epoch) {
                    let (_directory, past_path) =
                        database_with_records(&baseline_pages, &baseline_wal[..end], &records);
                    for _ in 0..2 {
                        let recovered = UnifiedStore::open_with_config(&past_path, config())
                            .unwrap_or_else(|error| panic!("{what}: {error}"));
                        assert_eq!(recovered.get_collection("rows").expect("").count(), 32);
                        for id in 1..=32 {
                            assert_eq!(
                                recovered
                                    .get("rows", EntityId::new(id))
                                    .expect("")
                                    .data
                                    .as_row()
                                    .expect("")
                                    .columns,
                                row(id, 2).data.as_row().expect("").columns
                            );
                        }
                        recovered.persist().expect("");
                    }
                }
                let frame = original_image.encode();
                let sql_frame = WalRecord::TxCommitBatch {
                    tx_id: 8,
                    actions: vec![],
                }
                .encode();
                for tail in [&frame[..frame.len() / 2], &sql_frame[..17]] {
                    let torn_directory = tempfile::tempdir().expect("");
                    let torn_path = torn_directory.path().join("torn.rdb");
                    let torn_wal_path = reddb_file::layout::unified_wal_path(&torn_path);
                    std::fs::create_dir_all(torn_wal_path.parent().expect("")).expect("");
                    std::fs::write(&torn_path, &baseline_pages).expect("");
                    let mut torn = baseline_wal[..end].to_vec();
                    torn.extend_from_slice(tail);
                    std::fs::write(&torn_wal_path, &torn).expect("");
                    let recovered = UnifiedStore::open_with_config(&torn_path, config()).expect("");
                    assert_eq!(recovered.get_collection("rows").expect("").count(), 32);
                    for id in 1..=32 {
                        assert_eq!(
                            recovered
                                .get("rows", EntityId::new(id))
                                .expect("")
                                .data
                                .as_row()
                                .expect("")
                                .columns,
                            row(id, 2).data.as_row().expect("").columns
                        );
                    }
                }
                assert_eq!(std::fs::read(&path).expect(""), baseline_pages);
                std::fs::write(&wal_path, baseline_wal).expect("");
                for fault in ["empty", "partial", "sync"] {
                    let wal = std::fs::read(&wal_path).expect("");
                    let output = run_child(
                        std::process::Command::new(std::env::current_exe().expect(""))
                            .args(["--exact", TEST, "--nocapture"])
                            .env(CHILD, &path)
                            .env("REDDB_TEST_PAGE_UNDO_IO", fault),
                    );
                    assert_eq!(output.status.code(), Some(196));
                    use crate::storage::wal::reader::log_up_to_its_last_record;
                    let retained = std::fs::read(&wal_path).expect("");
                    assert!(
                        log_up_to_its_last_record(&retained) == log_up_to_its_last_record(&wal)
                    );
                }
                let replay_pages = std::fs::read(&path).expect("");
                let replay_wal = std::fs::read(&wal_path).expect("");
                for fault in ["empty", "partial", "sync"] {
                    let replay_directory = tempfile::tempdir().expect("");
                    let replay_path = replay_directory.path().join("replay.rdb");
                    let replay_wal_path = reddb_file::layout::unified_wal_path(&replay_path);
                    std::fs::create_dir_all(replay_wal_path.parent().expect("")).expect("");
                    std::fs::write(&replay_path, &replay_pages).expect("");
                    std::fs::write(&replay_wal_path, &replay_wal).expect("");
                    for _ in 0..2 {
                        let output = run_child(
                            std::process::Command::new(std::env::current_exe().expect(""))
                                .args(["--exact", TEST, "--nocapture"])
                                .env(CHILD, &replay_path)
                                .env("REDDB_TEST_PAGE_REPLAY_IO", fault),
                        );
                        assert_eq!(output.status.code(), Some(196));
                        assert!(std::fs::read(&replay_wal_path)
                            .expect("")
                            .starts_with(&replay_wal[..end]));
                        WalReader::open(&replay_wal_path)
                            .unwrap()
                            .append_offset_for_test()
                            .expect("");
                    }
                    for _ in 0..2 {
                        let recovered =
                            UnifiedStore::open_with_config(&replay_path, config()).expect("");
                        assert_eq!(recovered.get_collection("rows").expect("").count(), 32);
                        for id in 1..=32 {
                            assert_eq!(
                                recovered
                                    .get("rows", EntityId::new(id))
                                    .expect("")
                                    .data
                                    .as_row()
                                    .expect("")
                                    .columns,
                                row(id, 2).data.as_row().expect("").columns
                            );
                        }
                        recovered.persist().expect("");
                    }
                }
                for _ in 0..2 {
                    let result = run(true);
                    assert_eq!(result.status.code(), Some(194));
                }
            }
            for _ in 0..3 {
                let store = UnifiedStore::open_with_config(&path, config()).expect("");
                assert_eq!(store.get_collection("rows").expect("").count(), 32);
                for id in 1..=32 {
                    assert_eq!(
                        store
                            .get("rows", EntityId::new(id))
                            .expect("")
                            .data
                            .as_row()
                            .expect("")
                            .columns,
                        row(id, 2).data.as_row().expect("").columns
                    );
                }
                store.persist().expect("");
            }
        }
    }
}
