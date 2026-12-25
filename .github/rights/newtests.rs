    fn table_with_rows(rt: &RedDBRuntime, table: &str, rows: i64) {
        rt.execute_query(&format!(
            "CREATE TABLE {table} (id INTEGER PRIMARY KEY, grp INTEGER, val TEXT)"
        ))
        .expect("create table");
        insert_rows(rt, table, 0..rows);
    }

    fn assert_rows(rt: &RedDBRuntime, table: &str, rows: i64) {
        let answer = rt
            .execute_query(&format!("SELECT COUNT(*) AS c FROM {table}"))
            .expect("count");
        assert_eq!(
            answer.result.records[0].get("c").cloned(),
            Some(Value::Integer(rows)),
            "{table}"
        );
    }

    /// The tables this thread copied since the last call with the writers
    /// waiting.
    fn copied_in_hold() -> Vec<String> {
        super::super::take_republished_collections()
            .into_iter()
            .filter(|copied| !copied.starts_with("red."))
            .filter(|copied| !copied.ends_with(": copied in staged batches"))
            .collect()
    }

    fn forget_log_records(store: &UnifiedStore) {
        *store.checkpoint_durable_rows.write() = Default::default();
    }

    /// The log records of many tables together passed their limit, and the
    /// statement that found this took the checkpoint itself. It copied all of
    /// them in one hold: 16 tables of 32,700 rows in 2.4 seconds.
    #[test]
    fn a_statement_does_not_copy_many_tables_with_the_writers_waiting() {
        run_with_server_stack(|| {
            const LARGE: i64 = 33_000;
            const SMALL: i64 = 1_000;
            const GROWN: i64 = 7_000;
            let dir = tempfile::tempdir().expect("tempdir");
            let path = dir.path().join("many.rdb");
            let small: Vec<String> = (0..8).map(|n| format!("small_{n}")).collect();
            let mut rows = LARGE;
            {
                let rt = RedDBRuntime::with_options(
                    RedDBOptions::persistent(path.clone())
                        .with_bounded_disk_residency(true)
                        .with_memory_budget(1024 * 1024 * 1024)
                        .with_auto_checkpoint(0),
                )
                .expect("open");
                table_with_rows(&rt, "large", LARGE);
                for table in &small {
                    table_with_rows(&rt, table, SMALL);
                }
                rt.checkpoint().expect("first copies");
                for from in (SMALL..GROWN).step_by(500) {
                    for table in &small {
                        insert_rows(&rt, table, from..from + 500);
                    }
                }
                let store = rt.db().store();
                let before = store.paced_primary_telemetry();
                copied_in_hold();
                let started = Instant::now();
                while store.paced_primary_telemetry().cut_accepted < before.cut_accepted + 3 {
                    store.reset_delta_sample_clock_for_test();
                    insert_rows(&rt, "large", rows..rows + 20);
                    rows += 20;
                    let copied = copied_in_hold();
                    assert!(copied.is_empty(), "with the writers waiting: {copied:?}");
                    assert!(
                        started.elapsed() < Duration::from_secs(60),
                        "no checkpoint: {:?}",
                        store.paced_primary_telemetry()
                    );
                    if rows > LARGE + 1_000 {
                        std::thread::sleep(Duration::from_millis(5));
                    }
                }
                rt.graceful_shutdown(true).expect("shutdown");
            }
            let rt = open_disk_runtime(&path);
            assert_rows(&rt, "large", rows);
            for table in &small {
                assert_rows(&rt, table, GROWN);
            }
            drop(rt);
            assert_scrub_clean(&path, "many tables copied beside a writer");
        });
    }

    /// Two tables that changed little, and have no log records of that any
    /// more: the checkpoint copied both with the writers waiting. The second
    /// one loses its records only while the first is copied.
    #[test]
    fn a_few_changed_rows_do_not_copy_a_table_with_the_writers_waiting() {
        run_with_server_stack(|| {
            const ROWS: i64 = 17_000;
            let dir = tempfile::tempdir().expect("tempdir");
            let path = dir.path().join("few.rdb");
            {
                let rt = open_disk_runtime(&path);
                table_with_rows(&rt, "first", ROWS);
                table_with_rows(&rt, "second", ROWS);
                table_with_rows(&rt, "short", 600);
                rt.checkpoint().expect("first copies");
                let store = rt.db().store();
                insert_rows(&rt, "first", ROWS..ROWS + 10);
                forget_log_records(&store);
                insert_rows(&rt, "second", ROWS..ROWS + 10);
                insert_rows(&rt, "short", 600..610);
                copied_in_hold();
                let staged = store.paced_primary_telemetry().staged_collections;
                let hook = {
                    let store = Arc::clone(&store);
                    set_catchup_pass_hook(move |_, _| forget_log_records(&store))
                };
                rt.checkpoint().expect("checkpoint");
                drop(hook);
                let copied = copied_in_hold();
                assert!(
                    copied.iter().all(|copied| copied.starts_with("short:")),
                    "with the writers waiting: {copied:?}"
                );
                assert_eq!(copied.len(), 1, "a short table is not copied ahead");
                assert_eq!(
                    store.paced_primary_telemetry().staged_collections,
                    staged + 2
                );
                rt.graceful_shutdown(false).expect("shutdown");
            }
            let rt = open_disk_runtime(&path);
            for (table, rows) in [("first", ROWS + 10), ("second", ROWS + 10), ("short", 610)] {
                assert_rows(&rt, table, rows);
            }
            drop(rt);
            assert_scrub_clean(&path, "tables with few changed rows");
        });
    }

    /// While the second table is copied, more rows of the first change than
    /// the checkpoint takes into a finished copy. It copied the first again,
    /// with the writers waiting.
    #[test]
    fn a_copy_catches_up_again_after_the_tables_copied_behind_it() {
        run_with_server_stack(|| {
            const FIRST: i64 = 2_000;
            const MEANWHILE: i64 =
                crate::storage::unified::segment::CHECKPOINT_MUTATIONS_MAX as i64 + 1_000;
            let dir = tempfile::tempdir().expect("tempdir");
            let path = dir.path().join("again.rdb");
            {
                let rt = open_disk_runtime(&path);
                table_with_rows(&rt, "a", FIRST);
                table_with_rows(&rt, "b", FIRST);
                let hook = {
                    let rt = rt.clone();
                    let mut written = false;
                    set_catchup_pass_hook(move |collection, _| {
                        if collection != "b" || std::mem::replace(&mut written, true) {
                            return;
                        }
                        std::thread::scope(|scope| {
                            std::thread::Builder::new()
                                .stack_size(8 * 1024 * 1024)
                                .spawn_scoped(scope, || {
                                    insert_rows(&rt, "a", FIRST..FIRST + MEANWHILE)
                                })
                                .expect("writer")
                                .join()
                                .expect("writer");
                        });
                    })
                };
                rt.checkpoint().expect("checkpoint");
                drop(hook);
                let paced = rt.db().store().paced_primary_telemetry();
                assert_eq!(
                    (paced.staged_collections, paced.cut_accepted),
                    (2, 2),
                    "{paced:?}"
                );
                rt.graceful_shutdown(false).expect("shutdown");
            }
            let rt = open_disk_runtime(&path);
            assert_rows(&rt, "a", FIRST + MEANWHILE);
            assert_rows(&rt, "b", FIRST);
            drop(rt);
            assert_scrub_clean(&path, "a copy that caught up again");
        });
    }

