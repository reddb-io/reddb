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
                        || page_id >= header.page_count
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
            return Ok(());
        }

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
                if ckpt_epoch == pending.epoch {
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

    fn run_child(path: &Path, envs: &[(&str, &str)]) -> std::process::Output {
        let mut cmd = std::process::Command::new(std::env::current_exe().expect("test binary"));
        cmd.args(["--exact", TEST, "--nocapture"]).env(CHILD, path);
        for (k, v) in envs {
            cmd.env(k, v);
        }
        let mut child = cmd
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .expect("recovery child");
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
        while child.try_wait().expect("child status").is_none() {
            if std::time::Instant::now() >= deadline {
                child.kill().expect("stop stuck recovery");
                let out = child.wait_with_output().unwrap();
                panic!(
                    "recovery child exceeded 60s\nstdout: {}\nstderr: {}",
                    String::from_utf8_lossy(&out.stdout),
                    String::from_utf8_lossy(&out.stderr)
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

    fn assert_gen2_rows(store: &UnifiedStore) {
        assert_eq!(store.get_collection("rows").expect("rows").count(), 32);
        for id in 1..=32 {
            assert_eq!(
                store
                    .get("rows", EntityId::new(id))
                    .expect("row")
                    .data
                    .as_row()
                    .unwrap()
                    .columns,
                row(id, 2).data.as_row().unwrap().columns
            );
        }
    }

    #[test]
    fn overflow_checkpoint_undo_survives_interrupted_recovery_and_publication() {
        let config = || UnifiedStoreConfig::default().with_page_cache_slots(4);
        if let Some(path) = std::env::var_os(CHILD) {
            if std::env::var_os("REDDB_TEST_PAGE_UNDO_IO").is_some()
                || std::env::var_os("REDDB_TEST_PAGE_REPLAY_IO").is_some()
            {
                let err = UnifiedStore::open_with_config(path, config())
                    .err()
                    .expect("undo recovery must propagate I/O failure");
                assert!(err.to_string().contains("injected pager"), "{err}");
                std::process::exit(196);
            }
            let store = UnifiedStore::open_with_config(path, config()).expect("child open");
            if std::env::var_os("REDDB_TEST_EXIT_DURING_PAGE_UNDO").is_some() {
                panic!("recovery interruption was not reached");
            }
            for id in 1..=32 {
                store.insert_auto("rows", row(id, 1)).unwrap();
            }
            store.persist().unwrap();
            let manager = store.get_collection("rows").unwrap();
            let mut actions = Vec::new();
            for id in 1..=32 {
                manager.update(row(id, 2)).unwrap();
                let entity = manager.get(EntityId::new(id)).unwrap();
                actions.push(StoreWalAction::upsert_entity(
                    "rows",
                    &entity,
                    None,
                    store.format_version(),
                ));
            }
            let refs = store
                .commit
                .as_ref()
                .unwrap()
                .append_checkpoint_actions(&actions)
                .unwrap();
            store.remember_checkpoint_rows(actions, refs);
            std::env::set_var(std::env::var("REDDB_PAGE_UNDO_FAULT").unwrap(), "1");
            store.persist().unwrap();
            panic!("checkpoint interruption was not reached");
        }
        for (fault, exit_code) in [
            ("REDDB_TEST_EXIT_AFTER_SPARSE_BATCH", 193),
            ("REDDB_TEST_EXIT_AFTER_UNDO_CATALOG_PUBLICATION", 195),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("undo.rdb");
            let wal_path = reddb_file::layout::unified_wal_path(&path);
            let res = run_child(&path, &[("REDDB_PAGE_UNDO_FAULT", fault)]);
            assert_eq!(
                res.status.code(),
                Some(exit_code),
                "{}",
                String::from_utf8_lossy(&res.stderr)
            );
            let images = WalReader::open(&wal_path)
                .unwrap()
                .iter()
                .filter(|i| matches!(i, Ok((_, WalRecord::FullPageImage { .. }))))
                .count();
            assert!(images > 0, "fixture must overwrite published pages");
            let (original_wal, original_pages) = (
                std::fs::read(&wal_path).unwrap(),
                std::fs::read(&path).unwrap(),
            );

            for _ in 0..2 {
                let reader = UnifiedStore::open_read_only_with_config(
                    &path,
                    UnifiedStoreConfig::default().with_page_cache_slots(512),
                )
                .unwrap();
                assert_gen2_rows(&reader);
                drop(reader);
                assert_eq!(
                    (
                        std::fs::read(&path).unwrap(),
                        std::fs::read(&wal_path).unwrap()
                    ),
                    (original_pages.clone(), original_wal.clone())
                );
            }
            let isolated = dir.path().join("isolated-recovery");
            crate::storage::compact::recover_paged_wal(&path, &isolated).unwrap();
            assert_eq!(
                (
                    std::fs::read(&path).unwrap(),
                    std::fs::read(&wal_path).unwrap()
                ),
                (original_pages.clone(), original_wal.clone())
            );
            assert_gen2_rows(
                &UnifiedStore::open_with_config(isolated.join("undo.rdb"), config()).unwrap(),
            );

            if exit_code == 193 {
                let (baseline_wal, baseline_pages) = (
                    std::fs::read(&wal_path).unwrap(),
                    std::fs::read(&path).unwrap(),
                );
                let mut records = WalReader::open(&wal_path).unwrap().iter();
                let (image_offset, original_image) = records
                    .by_ref()
                    .filter_map(|i| match i.unwrap() {
                        (off, img @ WalRecord::FullPageImage { .. }) => Some((off, img)),
                        _ => None,
                    })
                    .last()
                    .unwrap();
                // V4 reserves a zero tail after the last complete frame.
                let logical_end = usize::try_from(records.next_record_lsn()).unwrap();
                drop(records);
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
                        invalid_wal.truncate(logical_end);
                        invalid_wal.extend(image.encode());
                    } else {
                        let off = usize::try_from(image_offset).unwrap();
                        invalid_wal
                            .splice(off..off + original_image.encode().len(), image.encode());
                    }
                    std::fs::write(&wal_path, &invalid_wal).unwrap();
                    assert!(
                        UnifiedStore::open_read_only_with_config(&path, config()).is_err(),
                        "ro corruption {corruption}"
                    );
                    assert_eq!(std::fs::read(&wal_path).unwrap(), invalid_wal);
                    assert!(
                        UnifiedStore::open_with_config(&path, config()).is_err(),
                        "corruption {corruption}"
                    );
                    assert_eq!(std::fs::read(&path).unwrap(), baseline_pages);
                }
                let frame = original_image.encode();
                let sql_frame = WalRecord::TxCommitBatch {
                    tx_id: 8,
                    actions: vec![],
                }
                .encode();
                for tail in [&frame[..frame.len() / 2], &sql_frame[..17]] {
                    let tdir = tempfile::tempdir().unwrap();
                    let tpath = tdir.path().join("torn.rdb");
                    let twal = reddb_file::layout::unified_wal_path(&tpath);
                    std::fs::create_dir_all(twal.parent().unwrap()).unwrap();
                    std::fs::write(&tpath, &baseline_pages).unwrap();
                    let mut torn = baseline_wal[..logical_end].to_vec();
                    torn.extend_from_slice(tail);
                    std::fs::write(&twal, &torn).unwrap();
                    assert_gen2_rows(&UnifiedStore::open_with_config(&tpath, config()).unwrap());
                }
                assert_eq!(std::fs::read(&path).unwrap(), baseline_pages);
                std::fs::write(&wal_path, &baseline_wal).unwrap();

                for io_fault in ["empty", "partial", "sync"] {
                    let wal = std::fs::read(&wal_path).unwrap();
                    let out = run_child(&path, &[("REDDB_TEST_PAGE_UNDO_IO", io_fault)]);
                    assert_eq!(
                        out.status.code(),
                        Some(196),
                        "{io_fault}: {}",
                        String::from_utf8_lossy(&out.stderr)
                    );
                    assert_eq!(std::fs::read(&wal_path).unwrap(), wal);
                }
                let (replay_pages, replay_wal) = (
                    std::fs::read(&path).unwrap(),
                    std::fs::read(&wal_path).unwrap(),
                );
                for io_fault in ["empty", "partial", "sync"] {
                    let rdir = tempfile::tempdir().unwrap();
                    let rpath = rdir.path().join("replay.rdb");
                    let rwal = reddb_file::layout::unified_wal_path(&rpath);
                    std::fs::create_dir_all(rwal.parent().unwrap()).unwrap();
                    std::fs::write(&rpath, &replay_pages).unwrap();
                    std::fs::write(&rwal, &replay_wal).unwrap();
                    for _ in 0..2 {
                        let out = run_child(&rpath, &[("REDDB_TEST_PAGE_REPLAY_IO", io_fault)]);
                        assert_eq!(
                            out.status.code(),
                            Some(196),
                            "replay/{io_fault}: {}",
                            String::from_utf8_lossy(&out.stderr)
                        );
                        // Replay may append frames in the preallocated zero tail.
                        let replayed = std::fs::read(&rwal).unwrap();
                        assert!(replayed.starts_with(&replay_wal[..logical_end]));
                        for record in WalReader::open(&rwal).unwrap().iter() {
                            record.expect("replay must leave a decodable WAL");
                        }
                    }
                    for _ in 0..2 {
                        let rec = UnifiedStore::open_with_config(&rpath, config()).unwrap();
                        assert_gen2_rows(&rec);
                        rec.persist().unwrap();
                    }
                }
                for _ in 0..2 {
                    let out = run_child(
                        &path,
                        &[
                            ("REDDB_PAGE_UNDO_FAULT", fault),
                            ("REDDB_TEST_EXIT_DURING_PAGE_UNDO", "1"),
                        ],
                    );
                    assert_eq!(
                        out.status.code(),
                        Some(194),
                        "{}",
                        String::from_utf8_lossy(&out.stderr)
                    );
                }
            }
            for _ in 0..3 {
                let store = UnifiedStore::open_with_config(&path, config()).unwrap();
                assert_gen2_rows(&store);
                store.persist().unwrap();
            }
        }
    }
}
