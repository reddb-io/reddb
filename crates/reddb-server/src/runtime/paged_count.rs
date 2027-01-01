impl super::RedDBRuntime {
    pub(super) fn prepare_paged_counts(&self) -> crate::RedDBResult<()> {
        let store = self.db().store();
        if store.config().resident_memory_bytes_max.is_none() {
            return Ok(());
        }
        let collections = store.list_collections();
        store.register_count_indices_deferred(&collections)?;
        #[cfg(not(test))]
        self.ensure_count_projection_worker();
        Ok(())
    }
    #[cfg(not(test))]
    pub(super) fn ensure_count_projection_worker(&self) {
        use std::sync::atomic::Ordering;
        if self
            .inner
            .count_projection_worker_started
            .load(Ordering::Acquire)
        {
            return;
        }
        let db = self.db();
        let store = db.store();
        if store.config().resident_memory_bytes_max.is_none()
            || db.options().read_only
            || !store.has_pending_deferred_count_builds()
        {
            return;
        }
        let Some(tasks) = self.background_tasks.as_ref().cloned().or_else(|| {
            self.inner
                .background_tasks_ref
                .get()
                .and_then(std::sync::Weak::upgrade)
        }) else {
            return;
        };
        if self
            .inner
            .count_projection_worker_started
            .swap(true, Ordering::AcqRel)
        {
            return;
        }
        let weak = std::sync::Arc::downgrade(&self.inner);
        tasks.spawn(
            std::thread::Builder::new().name("reddb-count-projection".into()),
            move |stopped| {
                let mut build = None;
                let mut delay = std::time::Duration::from_millis(250);
                loop {
                    std::thread::park_timeout(delay);
                    if stopped.load(Ordering::Acquire) { break; }
                    let Some(inner) = weak.upgrade() else { break };
                    let store = inner.db.snapshot().store();
                    delay = std::time::Duration::from_millis(1);
                    if build.is_none() {
                        for collection in store.list_collections() {
                            match store.start_count_build(&collection) {
                                Ok(Some(next)) => { build = Some(next); break; }
                                Ok(None) => {}
                                Err(error) => tracing::warn!(%error, %collection, "count projection preparation failed"),
                            }
                        }
                        if build.is_none() { delay = std::time::Duration::from_secs(1); }
                    }
                    if let Some(current) = build.as_mut() {
                        match current.step(&store) {
                            Ok(true) => build = None,
                            Ok(false) => {}
                            Err(error) => { tracing::warn!(%error, "count projection batch failed"); build = None; delay = std::time::Duration::from_secs(1); }
                        }
                    }
                }
            },
        );
    }
}

#[cfg(test)]
mod tests {
    use crate::storage::{EntityId, StoreError};
    use crate::{RedDBOptions, RedDBRuntime};
    use reddb_engine::storage::collection_read::{CollectionCursor, CollectionRead, EncodedRecord};
    use reddb_types::Value;
    use std::sync::Arc;
    struct NoPayloadReads;
    impl CollectionRead for NoPayloadReads {
        fn get_record(&self, _: EntityId, _: usize) -> Result<Option<EncodedRecord>, StoreError> {
            Err(StoreError::Serialization(
                "unexpected COUNT payload read".into(),
            ))
        }
        fn cursor(&self) -> Result<Box<dyn CollectionCursor + '_>, StoreError> {
            Err(StoreError::Serialization(
                "unexpected COUNT payload scan".into(),
            ))
        }
        fn owned_cursor(&self) -> Result<Box<dyn CollectionCursor>, StoreError> {
            Err(StoreError::Serialization(
                "unexpected COUNT payload scan".into(),
            ))
        }
    }
    fn fixture() -> (tempfile::TempDir, RedDBRuntime, RedDBOptions) {
        let directory = tempfile::tempdir().expect("");
        let options = RedDBOptions::persistent(directory.path().join("count.rdb"))
            .with_memory_budget(64 * 1024 * 1024)
            .with_storage_profile(
                crate::storage::profile::StorageDeployPreset::PrimaryReplicaDev.selection(),
            )
            .expect("");
        let seed = RedDBRuntime::with_options(options.clone()).expect("");
        seed.exec("CREATE TABLE count_rows (id INTEGER, payload TEXT)");
        for id in 0..12 {
            seed.exec_params(
                "INSERT INTO count_rows (id, payload) VALUES ($1, $2)",
                &[
                    Value::Integer(id),
                    Value::text("large payload".repeat(2048)),
                ],
            );
        }
        seed.flush().expect("");
        drop(seed);
        let runtime = open(&options);
        runtime
            .db()
            .store()
            .register_count_index("count_rows")
            .expect("");
        runtime.flush().expect("");
        (directory, runtime, options)
    }
    fn open(options: &RedDBOptions) -> RedDBRuntime {
        crate::storage::RedDB::with_disk_residency_for_qualification(|| {
            RedDBRuntime::with_options(options.clone())
        })
        .expect("")
    }
    fn deny_payload_reads(runtime: &RedDBRuntime) {
        let store = runtime.db().store();
        let manager = store.get_collection("count_rows").expect("");
        let root = manager.backing_root_page().expect("");
        let count = manager.backing_count_at_root(root).expect("");
        manager.install_backing(
            Arc::new(NoPayloadReads),
            root,
            store.format_version(),
            1024,
            count,
        );
    }
    fn count(runtime: &RedDBRuntime) -> u64 {
        let result = runtime.exec("SELECT COUNT(*) AS n FROM count_rows");
        match result.result.records[0].get("n").expect("") {
            Value::UnsignedInteger(n) => *n,
            Value::Integer(n) => *n as u64,
            value => panic!("{value:?}"),
        }
    }
    #[test]
    fn paged_count_matches_rows_after_contested_delete_and_savepoint_rollback() {
        use crate::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
        let (_directory, runtime, _options) = fixture();
        let store = runtime.db().store();
        assert_eq!(
            store.try_count_from_index("count_rows", None).unwrap(),
            Some(12)
        );
        set_current_connection_id(875_200);
        runtime.exec("BEGIN");
        set_current_connection_id(875_201);
        runtime.exec("UPDATE count_rows SET payload = 'committed' WHERE id = 1");
        set_current_connection_id(875_200);
        for sql in [
            "SAVEPOINT outer_delete",
            "SAVEPOINT inner_delete",
            "DELETE FROM count_rows WHERE id = 1",
            "RELEASE SAVEPOINT inner_delete",
        ] {
            runtime.exec(sql);
        }
        for (session, expected) in [(875_200, 11), (875_201, 12)] {
            set_current_connection_id(session);
            assert_eq!(count(&runtime), expected);
            let scan = runtime.exec("SELECT id FROM count_rows");
            assert_eq!(scan.result.records.len() as u64, expected);
        }
        set_current_connection_id(875_200);
        runtime.exec("ROLLBACK TO SAVEPOINT outer_delete");
        assert_eq!(count(&runtime), 12);
        runtime.exec("COMMIT");
        clear_current_connection_id();
        assert_eq!(count(&runtime), 12);
    }
    #[test]
    fn paged_count_reopen_reads_no_row_payloads() {
        let (_directory, runtime, options) = fixture();
        assert_eq!(count(&runtime), 12);
        drop(runtime);
        let runtime = open(&options);
        deny_payload_reads(&runtime);
        assert_eq!(count(&runtime), 12);
    }
    #[test]
    fn paged_count_excludes_expired_rows_before_the_sweeper_deletes_them() {
        let (_directory, mut runtime, _options) = fixture();
        drop(runtime.background_tasks.take());
        runtime
            .exec("INSERT INTO count_rows (id, payload) VALUES (99, 'expired') WITH EXPIRES AT 1");
        runtime
            .db()
            .store()
            .get_collection("count_rows")
            .expect("")
            .restore_metadata_expiry_projection(&[], false);
        assert_eq!(count(&runtime), 12);
    }
    #[test]
    fn missing_count_projection_falls_back_until_the_next_checkpoint() {
        let (_directory, runtime, options) = fixture();
        let store = runtime.db().store();
        store.unregister_secondary_index("count_rows", "\0reddb/visibility-count-v1");
        store.drop_collection("red.topology.cluster").unwrap();
        store.persist().expect("");
        drop(store);
        drop(runtime);
        let runtime = open(&options);
        let store = runtime.db().store();
        assert_eq!(
            store.try_count_from_index("count_rows", None).unwrap(),
            None
        );
        assert_eq!(count(&runtime), 12);
        let mut build = store.start_count_build("count_rows").unwrap().expect("");
        while !build.step(&store).unwrap() {}
        assert_eq!(
            store.try_count_from_index("count_rows", None).unwrap(),
            Some(12)
        );
        deny_payload_reads(&runtime);
        assert_eq!(count(&runtime), 12);
    }
    #[test]
    fn paged_count_overlay_checkpoint_and_rollback_preserve_exact_count() {
        let (_directory, runtime, options) = fixture();
        for sql in [
            "INSERT INTO count_rows (id, payload) VALUES (12, 'new')",
            "UPDATE count_rows SET payload = 'changed' WHERE id = 0",
            "DELETE FROM count_rows WHERE id = 1",
        ] {
            runtime.execute_query(sql).expect(sql);
        }
        assert_eq!(count(&runtime), 12);
        runtime.exec("BEGIN");
        runtime.exec("DELETE FROM count_rows WHERE id = 2");
        assert_eq!(count(&runtime), 11);
        runtime.exec("SAVEPOINT nested");
        runtime.exec("INSERT INTO count_rows (id, payload) VALUES (13, 'nested')");
        assert_eq!(count(&runtime), 12);
        runtime.exec("ROLLBACK TO SAVEPOINT nested");
        assert_eq!(count(&runtime), 11);
        runtime.exec("ROLLBACK");
        assert_eq!(count(&runtime), 12);
        runtime.flush().expect("");
        drop(runtime);
        let runtime = open(&options);
        deny_payload_reads(&runtime);
        assert_eq!(count(&runtime), 12);
    }
    #[test]
    fn paged_count_filtered_and_column_counts_keep_payload_scan() {
        let (_directory, runtime, _options) = fixture();
        deny_payload_reads(&runtime);
        for sql in [
            "SELECT COUNT(*) FROM count_rows WHERE id = 0",
            "SELECT COUNT(payload) FROM count_rows",
            "SELECT id, COUNT(*) FROM count_rows GROUP BY id",
        ] {
            let error = runtime.exec_err(sql);
            assert!(error.to_string().contains("unexpected COUNT payload"));
        }
        for sql in [
            "SELECT COUNT(*) AS n FROM count_rows LIMIT 0",
            "SELECT COUNT(*) AS n FROM count_rows OFFSET 1",
        ] {
            assert!(runtime
                .execute_query(sql)
                .expect(sql)
                .result
                .records
                .is_empty());
        }
    }
    #[test]
    fn paged_count_concurrent_readers_writes_and_checkpoints_finish() {
        let (_directory, runtime, _options) = fixture();
        runtime.exec("SET CONFIG runtime.result_cache.enabled = false");
        let (send, receive) = std::sync::mpsc::channel();
        let start = Arc::new(std::sync::Barrier::new(5));
        let mut workers = Vec::new();
        for worker in 0..5 {
            let runtime = runtime.clone();
            let send = send.clone();
            let start = Arc::clone(&start);
            workers.push(std::thread::spawn(move || {
                start.wait();
                for round in 0..16 {
                    if worker == 0 {
                        runtime.exec(&format!(
                            "INSERT INTO count_rows (id, payload) VALUES ({}, 'concurrent')",
                            100 + round
                        ));
                        runtime.flush().expect("");
                        runtime.exec(&format!(
                            "DELETE FROM count_rows WHERE id = {}",
                            100 + round
                        ));
                    } else {
                        let observed = count(&runtime);
                        assert!((12..=13).contains(&observed));
                    }
                }
                send.send(()).expect("");
            }));
        }
        for _ in 0..5 {
            receive
                .recv_timeout(std::time::Duration::from_secs(60))
                .expect("");
        }
        for worker in workers {
            worker.join().expect("");
        }
        assert_eq!(count(&runtime), 12);
    }
}
