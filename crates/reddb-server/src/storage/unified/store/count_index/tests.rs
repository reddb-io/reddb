use super::*;
use reddb_engine::transaction::snapshot::SnapshotManager;

fn config() -> UnifiedStoreConfig {
    UnifiedStoreConfig {
        page_cache_slots: Some(32),
        resident_memory_bytes_max: Some(2 * 1024 * 1024),
        ..UnifiedStoreConfig::default()
    }
}

fn fixture() -> (tempfile::TempDir, UnifiedStore) {
    let directory = tempfile::tempdir().expect("");
    let store =
        UnifiedStore::open_with_config(directory.path().join("count.rdb"), config()).expect("");
    store.create_collection("rows").expect("");
    (directory, store)
}

#[test]
fn legacy_identity_scan_seeds_count_projection_for_its_resume_checkpoint() {
    let directory = tempfile::tempdir().expect("");
    let path = directory.path().join("legacy-count.rdb");
    {
        let store = UnifiedStore::open(&path).expect("");
        store.create_collection("rows").expect("");
        let schema = Arc::new(vec!["__moderation_status".to_owned()]);
        for (id, marker, xmax) in [(1, "", 0), (2, "", 7), (3, "pending", 0)] {
            let mut entity =
                UnifiedEntity::table_row(EntityId::new(id), "rows", id, vec![Value::text(marker)]);
            entity.xmin = 3;
            entity.xmax = xmax;
            if let EntityData::Row(row) = &mut entity.data {
                row.schema = Some(Arc::clone(&schema));
            }
            store.insert("rows", entity).expect("");
        }
        store.persist().expect("");
    }
    let store = UnifiedStore::open_with_config(&path, config()).expect("");
    store.register_count_index_deferred("rows").expect("");
    assert_eq!(store.try_count_from_index("rows", None).unwrap(), Some(1));
    assert!(store.start_count_build("rows").unwrap().is_none());
    assert!(store.count_projection_seeds.lock().is_empty());
    drop(store);
    let reopened = UnifiedStore::open_with_config(&path, config()).expect("");
    reopened.register_count_index_deferred("rows").expect("");
    assert_eq!(
        reopened.try_count_from_index("rows", None).unwrap(),
        Some(1)
    );
}

#[test]
fn legacy_count_seed_over_budget_falls_back_without_partial_publication() {
    let directory = tempfile::tempdir().expect("");
    let path = directory.path().join("bounded-legacy-count.rdb");
    {
        let store = UnifiedStore::open(&path).expect("");
        store.create_collection("rows").expect("");
        store
            .get_collection("rows")
            .unwrap()
            .bulk_insert(
                (1..=100)
                    .map(|id| UnifiedEntity::table_row(EntityId::new(id), "rows", id, vec![]))
                    .collect(),
            )
            .expect("");
        store.persist().expect("");
    }
    let tiny = UnifiedStoreConfig {
        page_cache_slots: Some(8),
        resident_memory_bytes_max: Some(4096),
        ..UnifiedStoreConfig::default()
    };
    let store = UnifiedStore::open_with_config(&path, tiny).expect("");
    assert!(!store.has_pending_deferred_count_builds());
    store.register_count_index_deferred("rows").expect("");
    assert!(store.has_pending_deferred_count_builds());
    assert_eq!(store.try_count_from_index("rows", None).unwrap(), None);
    let mut build = store.start_count_build("rows").unwrap().expect("");
    while !build.step(&store).unwrap() {}
    assert!(!store.has_pending_deferred_count_builds());
    assert_eq!(store.try_count_from_index("rows", None).unwrap(), Some(100));
}

#[test]
fn first_count_publication_is_available_and_reused_after_cold_boot() {
    for empty_checkpoint in [false, true] {
        let (directory, store) = fixture();
        if empty_checkpoint {
            store.persist().expect("");
        }
        store.register_count_index_deferred("rows").expect("");
        for id in 1..=32 {
            store
                .insert(
                    "rows",
                    UnifiedEntity::table_row(EntityId::new(id), "rows", id, vec![]),
                )
                .expect("");
        }
        store.persist().expect("");
        compare(&store, None, 32);
        assert!(store.start_count_build("rows").expect("").is_none());
        drop(store);
        for boot in 0..3 {
            let store =
                UnifiedStore::open_with_config(directory.path().join("count.rdb"), config())
                    .expect("");
            store.register_count_index_deferred("rows").expect("");
            let root = store
                .secondary_index("rows", NAME, &identity(None))
                .expect("")
                .root_page_id();
            store.persist().expect("");
            assert_eq!(
                store
                    .secondary_index("rows", NAME, &identity(None))
                    .expect("")
                    .root_page_id(),
                root
            );
            let id = 33 + boot;
            store
                .insert(
                    "rows",
                    UnifiedEntity::table_row(EntityId::new(id), "rows", id, vec![]),
                )
                .expect("");
            store.persist().expect("");
            compare(&store, None, id);
            assert!(store.start_count_build("rows").expect("").is_none());
        }
    }
}

#[test]
fn count_batch_limits_mixed_keys_and_groups_uniform_keys() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    struct CountVisits(Arc<AtomicUsize>);
    impl SecondaryIndexProjector for CountVisits {
        fn project(
            &self,
            entity: &UnifiedEntity,
            key: &mut [u8; SECONDARY_KEY_BYTES_MAX],
        ) -> Result<Option<usize>, StoreError> {
            self.0.fetch_add(1, Ordering::Relaxed);
            VisibilityProjection { schema: None }.project(entity, key)
        }
    }
    for (mode, expected_visits) in [
        ("uniform", UNIFORM_BATCH_ROWS),
        ("mixed", MIXED_BATCH_ROWS),
        ("boundary", MIXED_BATCH_ROWS + 1),
    ] {
        let (_directory, store) = fixture();
        let rows = UNIFORM_BATCH_ROWS as u64 + 1;
        store
            .get_collection("rows")
            .unwrap()
            .bulk_insert(
                (1..=rows)
                    .map(|id| {
                        let mut entity =
                            UnifiedEntity::table_row(EntityId::new(id), "rows", id, vec![]);
                        entity.xmin = match mode {
                            "mixed" => id % 2,
                            "boundary" if id > MIXED_BATCH_ROWS as u64 => 1,
                            _ => 0,
                        };
                        entity
                    })
                    .collect(),
            )
            .unwrap();
        store.persist().unwrap();
        store.register_count_index_deferred("rows").unwrap();
        let mut build = store.start_count_build("rows").unwrap().unwrap();
        let visits = Arc::new(AtomicUsize::new(0));
        build.projector = Arc::new(CountVisits(Arc::clone(&visits)));
        assert!(!build.step(&store).unwrap());
        assert!(visits.load(Ordering::Relaxed) >= expected_visits);
        let mut cursor = build.tree.cursor_first().unwrap();
        let mut published = 0;
        while cursor.next().unwrap().is_some() {
            published += 1;
        }
        assert_eq!(published, expected_visits);
        while !build.step(&store).unwrap() {}
        compare(&store, None, rows);
    }
}

#[test]
fn count_parallel_decode_falls_back_for_large_records() {
    let (_directory, store) = fixture();
    let large = "x".repeat(512 * 1024);
    store
        .get_collection("rows")
        .unwrap()
        .bulk_insert(
            (1..=70)
                .map(|id| {
                    UnifiedEntity::table_row(
                        EntityId::new(id),
                        "rows",
                        id,
                        vec![Value::text(if id == 32 { large.as_str() } else { "small" })],
                    )
                })
                .collect(),
        )
        .unwrap();
    store.persist().unwrap();
    store.register_count_index_deferred("rows").unwrap();
    let mut build = store.start_count_build("rows").unwrap().unwrap();
    let mut probe = build.cursor.fork();
    for _ in 1..32 {
        assert!(probe.skip_record().unwrap());
    }
    let record = probe.next_record(2 * 1024 * 1024).unwrap().unwrap();
    assert!(matches!(
        record.decode_with_budget(
            store.format_version(),
            2 * 1024 * 1024 / (DECODE_WORKERS * 2)
        ),
        Err(StoreError::ReadLimitExceeded { .. })
    ));
    record
        .decode_with_budget(store.format_version(), 2 * 1024 * 1024)
        .unwrap();
    while !build.step(&store).unwrap() {}
    compare(&store, None, 70);
}

#[test]
fn count_parallel_decode_does_not_publish_failed_records() {
    struct FailingProjection;
    impl SecondaryIndexProjector for FailingProjection {
        fn project(
            &self,
            entity: &UnifiedEntity,
            key: &mut [u8; SECONDARY_KEY_BYTES_MAX],
        ) -> Result<Option<usize>, StoreError> {
            crate::bail_if!(
                entity.id.raw() == 32,
                StoreError::Serialization("injected projection failure".into(),)
            );
            VisibilityProjection { schema: None }.project(entity, key)
        }
    }
    let (_directory, store) = fixture();
    store
        .get_collection("rows")
        .unwrap()
        .bulk_insert(
            (1..=70)
                .map(|id| UnifiedEntity::table_row(EntityId::new(id), "rows", id, vec![]))
                .collect(),
        )
        .unwrap();
    store.persist().unwrap();
    store.register_count_index_deferred("rows").unwrap();
    let mut build = store.start_count_build("rows").unwrap().unwrap();
    build.projector = Arc::new(FailingProjection);
    assert!(build.step(&store).is_err());
    assert_eq!(store.try_count_from_index("rows", None).unwrap(), None);
    drop(build);
    let mut retry = store.start_count_build("rows").unwrap().unwrap();
    while !retry.step(&store).unwrap() {}
    compare(&store, None, 70);
}

#[test]
fn count_batch_does_not_hold_publication_lock_while_decoding() {
    use std::sync::{
        atomic::{AtomicBool, Ordering},
        mpsc, Mutex,
    };
    use std::time::Duration;
    struct PausedProjection {
        entered: mpsc::Sender<()>,
        release: Mutex<mpsc::Receiver<()>>,
        first: AtomicBool,
    }
    impl SecondaryIndexProjector for PausedProjection {
        fn project(
            &self,
            entity: &UnifiedEntity,
            key: &mut [u8; SECONDARY_KEY_BYTES_MAX],
        ) -> Result<Option<usize>, StoreError> {
            if self.first.swap(false, Ordering::SeqCst) {
                self.entered.send(()).unwrap();
                self.release.lock().unwrap().recv().unwrap();
            }
            VisibilityProjection { schema: None }.project(entity, key)
        }
    }
    let (_directory, store) = fixture();
    let store = Arc::new(store);
    let rows = UNIFORM_BATCH_ROWS as u64 + 1;
    store
        .get_collection("rows")
        .unwrap()
        .bulk_insert(
            (1..=rows)
                .map(|id| UnifiedEntity::table_row(EntityId::new(id), "rows", id, vec![]))
                .collect(),
        )
        .unwrap();
    store.persist().unwrap();
    store.register_count_index_deferred("rows").unwrap();
    let mut build = store.start_count_build("rows").unwrap().unwrap();
    let (entered, entered_rx) = mpsc::channel();
    let (release, release_rx) = mpsc::channel();
    build.projector = Arc::new(PausedProjection {
        entered,
        release: Mutex::new(release_rx),
        first: AtomicBool::new(true),
    });
    let builder_store = Arc::clone(&store);
    let builder = std::thread::spawn(move || {
        let result = build.step(&builder_store);
        (build, result)
    });
    entered_rx.recv_timeout(Duration::from_secs(5)).expect("");
    let writer_store = Arc::clone(&store);
    let (written, written_rx) = mpsc::channel();
    let writer = std::thread::spawn(move || {
        let read = writer_store
            .try_get("rows", EntityId::new(1), 1024 * 1024)
            .unwrap()
            .is_some();
        let write = writer_store.insert(
            "rows",
            UnifiedEntity::table_row(EntityId::new(rows + 1), "rows", rows + 1, vec![]),
        );
        written.send((read, write.is_ok())).unwrap();
    });
    let progress = written_rx.recv_timeout(Duration::from_secs(5));
    release.send(()).unwrap();
    writer.join().unwrap();
    let (mut build, result) = builder.join().unwrap();
    assert_eq!(progress.expect(""), (true, true));
    assert!(!result.unwrap());
    while !build.step(&store).unwrap() {}
    compare(&store, None, rows + 1);
}

#[test]
fn incremental_count_build_allows_writes_and_survives_a_restart() {
    let (directory, store) = fixture();
    let rows = UNIFORM_BATCH_ROWS as u64 * 3;
    store
        .get_collection("rows")
        .unwrap()
        .bulk_insert(
            (1..=rows)
                .map(|id| {
                    UnifiedEntity::table_row(
                        EntityId::new(id),
                        "rows",
                        id,
                        vec![Value::text("data")],
                    )
                })
                .collect(),
        )
        .unwrap();
    store.persist().unwrap();
    store.register_count_index_deferred("rows").unwrap();
    let mut build = store.start_count_build("rows").unwrap().unwrap();
    assert!(!build.step(&store).unwrap());
    assert_eq!(store.try_count_from_index("rows", None).unwrap(), None);
    store
        .insert(
            "rows",
            UnifiedEntity::table_row(EntityId::new(rows + 1), "rows", rows + 1, vec![]),
        )
        .unwrap();
    assert!(store
        .try_get("rows", EntityId::new(rows + 1), 1024 * 1024)
        .unwrap()
        .is_some());
    while !build.step(&store).unwrap() {}
    compare(&store, None, rows + 1);
    drop(build);
    store
        .insert(
            "rows",
            UnifiedEntity::table_row(EntityId::new(rows + 2), "rows", rows + 2, vec![]),
        )
        .unwrap();
    compare(&store, None, rows + 2);
    drop(store);
    let reopened =
        UnifiedStore::open_with_config(directory.path().join("count.rdb"), config()).unwrap();
    compare(&reopened, None, rows + 2);
    reopened.register_count_index_deferred("rows").unwrap();
    reopened
        .insert(
            "rows",
            UnifiedEntity::table_row(EntityId::new(rows + 3), "rows", rows + 3, vec![]),
        )
        .unwrap();
    reopened.persist().unwrap();
    if reopened
        .try_count_from_index("rows", None)
        .unwrap()
        .is_none()
    {
        let mut retry = reopened.start_count_build("rows").unwrap().unwrap();
        while !retry.step(&reopened).unwrap() {}
    }
    compare(&reopened, None, rows + 3);
}

#[test]
fn a_checkpoint_during_a_count_build_cancels_it_and_publishes_the_projection() {
    let (_directory, store) = fixture();
    let rows = UNIFORM_BATCH_ROWS as u64 * 3;
    store
        .get_collection("rows")
        .unwrap()
        .bulk_insert(
            (1..=rows)
                .map(|id| {
                    UnifiedEntity::table_row(
                        EntityId::new(id),
                        "rows",
                        id,
                        vec![Value::text("data")],
                    )
                })
                .collect(),
        )
        .unwrap();
    store.persist().unwrap();
    store.register_count_index_deferred("rows").unwrap();
    let mut build = store.start_count_build("rows").unwrap().unwrap();
    assert!(!build.step(&store).unwrap());
    assert_eq!(store.try_count_from_index("rows", None).unwrap(), None);
    store
        .insert(
            "rows",
            UnifiedEntity::table_row(EntityId::new(rows + 1), "rows", rows + 1, vec![]),
        )
        .unwrap();
    store.persist().unwrap();
    assert!(build.step(&store).unwrap());
    drop(build);
    assert!(store.start_count_build("rows").unwrap().is_none());
    compare(&store, None, rows + 1);
}

#[test]
fn incremental_count_replacement_retires_the_old_definition() {
    let (_directory, store) = fixture();
    store
        .insert(
            "rows",
            UnifiedEntity::table_row(EntityId::new(1), "rows", 1, vec![]),
        )
        .unwrap();
    store.register_count_index("rows").unwrap();
    store.persist().unwrap();
    let old = Arc::clone(
        &store
            .key_indices
            .read()
            .get("rows")
            .unwrap()
            .secondary
            .get(NAME)
            .unwrap()
            .tree,
    );
    store
        .get_collection("rows")
        .unwrap()
        .set_column_schema_if_empty(vec!["value".into()]);
    store.register_count_index_deferred("rows").unwrap();
    let mut build = store.start_count_build("rows").unwrap().unwrap();
    while !build.step(&store).unwrap() {}
    assert!(store
        .retired_btrees
        .lock()
        .iter()
        .any(|entry| Arc::ptr_eq(&entry.tree, &old)));
    compare(&store, None, 1);
}

#[test]
fn incremental_count_handles_out_of_order_visibility_keys_across_leaves() {
    let (directory, store) = fixture();
    let manager = store.get_collection("rows").unwrap();
    let schema = Arc::new(vec!["__moderation_status".to_owned()]);
    manager.set_column_schema_if_empty(schema.as_ref().clone());
    let mut expected = 0u64;
    let entities = (1..=1301)
        .map(|id| {
            let hidden = id % 7 == 0;
            let deleted = id % 5 == 0;
            expected += u64::from(!hidden && !deleted);
            let mut row = UnifiedEntity::table_row(
                EntityId::new(id),
                "rows",
                id,
                vec![Value::text(if hidden { "pending" } else { "" })],
            );
            row.xmin = (id % 13) * 3;
            row.xmax = if deleted { id % 11 + 1 } else { 0 };
            if let EntityData::Row(data) = &mut row.data {
                data.schema = Some(Arc::clone(&schema));
            }
            row
        })
        .collect();
    manager.bulk_insert(entities).unwrap();
    store.persist().unwrap();
    store.register_count_index_deferred("rows").unwrap();
    let mut build = store.start_count_build("rows").unwrap().unwrap();
    while !build.step(&store).unwrap() {}
    compare(&store, None, expected);
    drop(build);
    drop(manager);
    drop(store);
    let reopened =
        UnifiedStore::open_with_config(directory.path().join("count.rdb"), config()).unwrap();
    reopened
        .get_collection("rows")
        .unwrap()
        .set_column_schema_if_empty(schema.as_ref().clone());
    compare(&reopened, None, expected);
}

#[test]
fn count_build_does_not_create_another_database_file() {
    fn names(path: &std::path::Path) -> std::collections::BTreeSet<std::ffi::OsString> {
        std::fs::read_dir(path)
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect()
    }
    let (directory, store) = fixture();
    store
        .get_collection("rows")
        .unwrap()
        .bulk_insert(
            (1..=UNIFORM_BATCH_ROWS as u64 + 1)
                .map(|id| UnifiedEntity::table_row(EntityId::new(id), "rows", id, vec![]))
                .collect(),
        )
        .unwrap();
    store.persist().unwrap();
    let before = names(directory.path());
    store.register_count_index_deferred("rows").unwrap();
    let mut build = store.start_count_build("rows").unwrap().unwrap();
    while !build.step(&store).unwrap() {}
    assert_eq!(names(directory.path()), before);
    compare(&store, None, UNIFORM_BATCH_ROWS as u64 + 1);
}

#[test]
fn count_probe_does_not_wait_for_its_build_publication() {
    use std::sync::mpsc;
    use std::time::Duration;
    let (_directory, store) = fixture();
    store
        .insert(
            "rows",
            UnifiedEntity::table_row(EntityId::new(1), "rows", 1, vec![]),
        )
        .unwrap();
    store.persist().unwrap();
    store.register_count_index_deferred("rows").unwrap();
    let build = store.start_count_build("rows").unwrap().unwrap();
    let store = Arc::new(store);
    let (locked, locked_rx) = mpsc::channel();
    let (release, release_rx) = mpsc::channel();
    let holder_store = Arc::clone(&store);
    let holder = std::thread::spawn(move || {
        let _publication = holder_store.vault_publication_lock.lock();
        locked.send(()).unwrap();
        release_rx.recv().unwrap();
    });
    locked_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    let (observed, observed_rx) = mpsc::channel();
    let probe_store = Arc::clone(&store);
    let probe = std::thread::spawn(move || {
        observed
            .send(probe_store.try_count_from_index("rows", None))
            .unwrap();
    });
    assert_eq!(
        observed_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("")
            .unwrap(),
        None
    );
    release.send(()).unwrap();
    probe.join().unwrap();
    holder.join().unwrap();
    drop(build);
}

#[test]
fn interrupted_count_batch_preserves_rows_and_can_rebuild() {
    const CHILD: &str = "REDDB_TEST_COUNT_BATCH_PATH";
    if let Some(path) = std::env::var_os(CHILD) {
        let store = UnifiedStore::open_with_config(path, config()).unwrap();
        store.register_count_index_deferred("rows").unwrap();
        let mut build = store.start_count_build("rows").unwrap().unwrap();
        assert!(!build.step(&store).unwrap());
        let stage = std::env::var("REDDB_TEST_COUNT_BATCH_STAGE").unwrap();
        let rows: u64 = std::env::var("REDDB_TEST_COUNT_BATCH_ROWS")
            .unwrap()
            .parse()
            .unwrap();
        if stage == "finished" {
            while !build.step(&store).unwrap() {}
            store
                .insert(
                    "rows",
                    UnifiedEntity::table_row(EntityId::new(rows + 1), "rows", rows + 1, vec![]),
                )
                .unwrap();
            std::process::exit(185);
        }
        if stage == "final" {
            assert!(!build.step(&store).unwrap());
        }
        let failpoint = if stage == "before" || stage == "multipage" {
            "REDDB_TEST_EXIT_DURING_COUNT_BATCH"
        } else {
            "REDDB_TEST_EXIT_AFTER_COUNT_BATCH_PUBLICATION"
        };
        std::env::set_var(failpoint, "1");
        let _ = build.step(&store);
        panic!();
    }
    for (stage, exit_code) in [
        ("before", 183),
        ("after", 184),
        ("final", 184),
        ("finished", 185),
        ("multipage", 183),
    ] {
        let (directory, store) = fixture();
        let rows = UNIFORM_BATCH_ROWS as u64 * 2 + u64::from(stage == "multipage");
        store
            .get_collection("rows")
            .unwrap()
            .bulk_insert(
                (1..=rows)
                    .map(|id| UnifiedEntity::table_row(EntityId::new(id), "rows", id, vec![]))
                    .collect(),
            )
            .unwrap();
        store.persist().unwrap();
        drop(store);
        let path = directory.path().join("count.rdb");
        let result = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "storage::unified::store::count_index::tests::interrupted_count_batch_preserves_rows_and_can_rebuild", "--nocapture"])
        .env(CHILD, &path).env("REDDB_TEST_COUNT_BATCH_ROWS", rows.to_string()).env("REDDB_TEST_COUNT_BATCH_STAGE", stage).output().unwrap();
        assert_eq!(result.status.code(), Some(exit_code));
        let store = UnifiedStore::open_with_config(&path, config()).unwrap();
        let expected = (rows + u64::from(stage == "finished")) as usize;
        assert_eq!(store.get_collection("rows").unwrap().count(), expected);
        let projected = store.try_count_from_index("rows", None).unwrap();
        if stage == "final" || stage == "finished" {
            assert_eq!(projected, Some(expected as u64));
        } else {
            assert_eq!(projected, None);
            store.register_count_index_deferred("rows").unwrap();
            let mut build = store.start_count_build("rows").unwrap().unwrap();
            while !build.step(&store).unwrap() {}
        }
        compare(&store, None, expected as u64);
    }
}

fn context(manager: &Arc<SnapshotManager>) -> SnapshotContext {
    SnapshotContext {
        branch: None,
        snapshot: manager.fresh_read_snapshot(),
        manager: Arc::clone(manager),
        own_xids: Default::default(),
        requires_index_fallback: true,
        hidden_writers_only: false,
        is_as_of: false,
        serializable_reader: None,
        hlc_read: None,
    }
}

fn compare(store: &UnifiedStore, context: Option<&SnapshotContext>, expected: u64) {
    let mut scanned = 0;
    store
        .get_collection("rows")
        .expect("")
        .try_scan_for_each(context, usize::MAX, |_| {
            scanned += 1;
            true
        })
        .expect("");
    assert_eq!(scanned, expected);
    assert_eq!(
        store.try_count_from_index("rows", context).expect(""),
        Some(expected)
    );
}

#[test]
fn paged_count_snapshot_active_aborted_and_own_versions_match_scan() {
    let (_directory, store) = fixture();
    let transactions = Arc::new(SnapshotManager::new());
    let before = context(&transactions);
    let committed = transactions.begin();
    transactions.commit(committed);
    let aborted = transactions.begin();
    transactions.rollback(aborted);
    let active = transactions.begin();
    let states = [
        (0, 0),
        (committed, 0),
        (committed, 0),
        (aborted, 0),
        (active, 0),
        (0, committed),
        (0, aborted),
        (0, active),
        (0, active),
    ];
    for (offset, (xmin, xmax)) in states.into_iter().enumerate() {
        let mut entity =
            UnifiedEntity::table_row(EntityId::new(offset as u64 + 1), "rows", 0, vec![]);
        entity.xmin = xmin;
        entity.xmax = xmax;
        store.insert("rows", entity).expect("");
    }
    store.register_count_index("rows").expect("");
    store.persist().expect("");
    let reader = context(&transactions);
    compare(&store, Some(&before), 5);
    compare(&store, Some(&reader), 6);
    let mut own = reader.clone();
    own.own_xids.insert(active);
    compare(&store, Some(&own), 5);
    let contender = transactions.begin();
    let mut contested = reader.clone();
    contested.own_xids.insert(contender);
    transactions.record_contested_predecessor(EntityId::new(8), None, contender);
    compare(&store, Some(&contested), 5);
    let manager = store.get_collection("rows").expect("");
    let ninth = manager
        .try_get(EntityId::new(9), usize::MAX)
        .expect("")
        .expect("");
    manager.update(ninth).expect("");
    transactions.record_contested_predecessor(EntityId::new(9), None, contender);
    compare(&store, Some(&contested), 4);
    transactions.rollback(contender);
    transactions.rollback(active);
    compare(&store, Some(&own), 6);
    compare(&store, Some(&reader), 6);
    compare(&store, None, 5);
    let mut serializable = reader;
    serializable.serializable_reader = Some(transactions.begin());
    assert_eq!(
        store
            .try_count_from_index("rows", Some(&serializable))
            .expect(""),
        None
    );
}

#[test]
fn paged_count_moderation_positional_schema_overlay_delete_and_reopen() {
    let (directory, store) = fixture();
    let manager = store.get_collection("rows").expect("");
    let schema = vec!["payload".into(), "__moderation_status".into()];
    manager.set_column_schema_if_empty(schema.clone());
    for (offset, marker) in ["", "pending", "rejected"].into_iter().enumerate() {
        let mut entity = UnifiedEntity::table_row(
            EntityId::new(offset as u64 + 1),
            "rows",
            0,
            vec![Value::text("big".repeat(8192)), Value::text(marker)],
        );
        if let EntityData::Row(row) = &mut entity.data {
            row.schema = Some(Arc::new(schema.clone()));
        }
        store.insert("rows", entity).expect("");
    }
    store.register_count_index("rows").expect("");
    store.persist().expect("");
    compare(&store, None, 1);
    let mut cleared = manager
        .try_get(EntityId::new(2), usize::MAX)
        .expect("")
        .expect("");
    if let EntityData::Row(row) = &mut cleared.data {
        if let Some(named) = &mut row.named {
            named.insert("__moderation_status".into(), Value::text(""));
        } else {
            row.columns[1] = Value::text("");
        }
    }
    manager.update(cleared).expect("");
    compare(&store, None, 2);
    store.delete("rows", EntityId::new(1)).expect("");
    compare(&store, None, 1);
    store.persist().expect("");
    compare(&store, None, 1);
    drop(manager);
    drop(store);
    let store =
        UnifiedStore::open_with_config(directory.path().join("count.rdb"), config()).expect("");
    store
        .get_collection("rows")
        .expect("")
        .set_column_schema_if_empty(schema);
    store.register_count_index("rows").expect("");
    compare(&store, None, 1);
}

#[test]
fn paged_count_multiple_leaves_faults_and_missing_generation() {
    use crate::storage::engine::{Page, PageType};
    let (directory, store) = fixture();
    for id in 1..=1301 {
        store
            .insert(
                "rows",
                UnifiedEntity::table_row(EntityId::new(id), "rows", id, vec![]),
            )
            .expect("");
    }
    assert_eq!(store.try_count_from_index("rows", None).expect(""), None);
    store.register_count_index("rows").expect("");
    store.persist().expect("");
    compare(&store, None, 1301);
    let native = store
        .secondary_index("rows", NAME, &identity(None))
        .expect("");
    let pager = store.pager().expect("");
    let root = native.root_page_id();
    let original = pager.read_page(root).expect("");
    pager
        .write_page(root, Page::new(PageType::Overflow, root))
        .expect("");
    assert!(store.try_count_from_index("rows", None).is_err());
    pager.write_page(root, original).expect("");
    let fenced = store
        .try_count_from_index("rows", None)
        .expect_err("restoring bytes alone must not clear a failed proof");
    assert!(fenced.to_string().contains("proof mutation failed"));
    drop(native);
    drop(store);
    let store =
        UnifiedStore::open_with_config(directory.path().join("count.rdb"), config()).expect("");
    compare(&store, None, 1301);
    store.unregister_secondary_index("rows", NAME);
    assert_eq!(store.try_count_from_index("rows", None).expect(""), None);
}

#[test]
fn paged_count_commit_changes_new_snapshots_without_rebuilding_index() {
    let (_directory, store) = fixture();
    store.register_count_index("rows").expect("");
    store.persist().expect("");
    assert_eq!(store.try_count_from_index("rows", None).expect(""), None);
    let transactions = Arc::new(SnapshotManager::new());
    let writer = transactions.begin();
    let mut entity = UnifiedEntity::table_row(EntityId::new(1), "rows", 1, vec![]);
    entity.xmin = writer;
    store.insert("rows", entity).expect("");
    store.persist().expect("");
    let before = context(&transactions);
    compare(&store, Some(&before), 0);
    transactions.commit(writer);
    compare(&store, Some(&before), 0);
    compare(&store, Some(&context(&transactions)), 1);
}

#[test]
fn paged_count_legacy_positional_moderation_uses_bound_schema() {
    let projection = VisibilityProjection {
        schema: Some(Arc::new(vec![
            "payload".into(),
            "__moderation_status".into(),
        ])),
    };
    for (marker, hidden) in [("pending", 1), ("rejected", 1), ("", 0)] {
        let entity = UnifiedEntity::table_row(
            EntityId::new(1),
            "rows",
            1,
            vec![Value::text("payload"), Value::text(marker)],
        );
        let mut key = [0; SECONDARY_KEY_BYTES_MAX];
        assert_eq!(projection.project(&entity, &mut key).expect(""), Some(17));
        assert_eq!(key[16], hidden);
    }
    assert_ne!(
        identity(projection.schema.as_deref().map(Vec::as_slice)),
        identity(None)
    );
}
