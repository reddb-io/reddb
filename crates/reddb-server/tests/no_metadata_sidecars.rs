//! Database metadata belongs to the database's own recovery boundary.
use reddb_server::api::DurabilityMode;
use reddb_server::catalog::CollectionModel;
use reddb_server::storage::{UnifiedStore, UnifiedStoreConfig};
use reddb_server::{RedDBOptions, RedDBRuntime, RuntimeQueryResult, StorageDeployPreset};
use reddb_types::Value;
use std::path::Path;

fn options(path: &Path, bounded: bool) -> RedDBOptions {
    let opts = RedDBOptions::persistent(path);
    let opts = if bounded {
        opts
    } else {
        opts.with_storage_profile(StorageDeployPreset::Serverless.selection())
            .expect("native profile")
    };
    opts.with_memory_budget(64 * 1024 * 1024)
        .with_bounded_disk_residency(bounded)
        .with_durability_mode(DurabilityMode::WalDurableGrouped)
}

fn options_mode(path: &Path, bounded: bool, grouped: bool) -> RedDBOptions {
    options(path, bounded).with_durability_mode(if grouped {
        DurabilityMode::WalDurableGrouped
    } else {
        DurabilityMode::Strict
    })
}

fn exec(rt: &RedDBRuntime, sql: &str) -> RuntimeQueryResult {
    rt.execute_query(sql).expect(sql)
}

fn spawn_self(test_name: &str, envs: &[(&str, &std::ffi::OsStr)]) -> std::process::ExitStatus {
    let mut cmd = std::process::Command::new(std::env::current_exe().expect("test binary"));
    cmd.args(["--exact", test_name]);
    for (k, v) in envs {
        cmd.env(k, v);
    }
    cmd.status().expect("child process")
}

fn assert_database_state_files_only(root: &Path) {
    for entry in std::fs::read_dir(root).expect("database directory") {
        let entry = entry.expect("entry");
        let path = entry.path();
        if path.is_dir() {
            assert_database_state_files_only(&path);
        } else {
            let name = entry.file_name();
            let name_str = name.to_str().expect("file name");
            assert!(
                name_str == "data.rdb"
                    || Some(name.as_os_str())
                        == reddb_file::unified_wal_path(&root.join("data.rdb")).file_name()
                    || name_str == ".audit.log",
                "unexpected database sidecar: {}",
                path.display()
            );
        }
    }
}

#[test]
fn concurrent_kv_batches_recover_values_and_metadata_after_process_exit() {
    const CHILD: &str = "REDDB_KV_BATCH_CRASH_CHILD";
    if let Some(path) = std::env::var_os(CHILD) {
        let rt = RedDBRuntime::with_options(options_mode(
            Path::new(&path),
            std::env::var("REDDB_KV_BATCH_BOUNDED").unwrap() == "true",
            std::env::var("REDDB_KV_BATCH_GROUPED").unwrap() == "true",
        ))
        .expect("child runtime");
        std::thread::scope(|scope| {
            for worker in 0..4 {
                let rt = &rt;
                scope.spawn(move || {
                    for generation in 1..=3 {
                        for key in 0..8 {
                            exec(
                                rt,
                                &format!("KV PUT batch_keys.k{} = {generation} EXPIRE 10m TAGS ['daily']", worker * 8 + key),
                            );
                        }
                    }
                });
            }
        });
        std::process::exit(0);
    }
    for bounded in [false, true] {
        for grouped in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("data.rdb");
            {
                let rt = RedDBRuntime::with_options(options_mode(&path, bounded, grouped)).unwrap();
                for key in 0..32 {
                    exec(&rt, &format!("KV PUT batch_keys.k{key} = 0"));
                }
                rt.checkpoint().unwrap();
            }
            let (b, g) = (bounded.to_string(), grouped.to_string());
            assert!(spawn_self(
                "concurrent_kv_batches_recover_values_and_metadata_after_process_exit",
                &[
                    (CHILD, path.as_os_str()),
                    ("REDDB_KV_BATCH_BOUNDED", b.as_ref()),
                    ("REDDB_KV_BATCH_GROUPED", g.as_ref()),
                ],
            )
            .success());
            for _ in 0..3 {
                let rt = RedDBRuntime::with_options(options_mode(&path, bounded, grouped)).unwrap();
                for key in 0..32 {
                    let read = exec(&rt, &format!("KV GET batch_keys.k{key}"));
                    assert_eq!(read.result.records.len(), 1);
                    assert_eq!(
                        read.result.records[0].get("value"),
                        Some(&Value::Integer(3))
                    );
                    assert_eq!(
                        read.result.records[0].get("tags"),
                        Some(&Value::Json(br#"["daily"]"#.to_vec()))
                    );
                }
                rt.checkpoint().unwrap();
                assert_database_state_files_only(dir.path());
            }
            let rt = RedDBRuntime::with_options(options_mode(&path, bounded, grouped)).unwrap();
            exec(&rt, "KV INCR batch_keys.k0 BY 1");
            exec(&rt, "KV CAS batch_keys.k0 EXPECT 4 SET 5");
            let read = exec(&rt, "KV GET batch_keys.k0");
            assert_eq!(
                read.result.records[0].get("value"),
                Some(&Value::Integer(5))
            );
            assert_eq!(
                read.result.records[0].get("tags"),
                Some(&Value::Json(br#"["daily"]"#.to_vec()))
            );
            assert_eq!(
                exec(&rt, "INVALIDATE TAGS [daily] FROM batch_keys").affected_rows,
                32
            );
            rt.checkpoint().unwrap();
            drop(rt);
            let rt = RedDBRuntime::with_options(options_mode(&path, bounded, grouped)).unwrap();
            assert!(exec(&rt, "KV LIST batch_keys").result.records.is_empty());
        }
    }
}

#[test]
fn queue_delivery_batches_and_ack_recover_after_process_exit() {
    const CHILD: &str = "REDDB_QUEUE_PUBLICATION_CHILD";
    if let Some(path) = std::env::var_os(CHILD) {
        let bounded = std::env::var("REDDB_PUBLICATION_BOUNDED").unwrap() == "true";
        let grouped = std::env::var("REDDB_PUBLICATION_GROUPED").unwrap() == "true";
        let rt =
            RedDBRuntime::with_options(options_mode(Path::new(&path), bounded, grouped)).unwrap();
        let requests = if bounded && grouped { 4 } else { 1 };
        let execute = |queries: Vec<String>| {
            let start = std::sync::Barrier::new(queries.len());
            std::thread::scope(|scope| {
                let workers: Vec<_> = queries
                    .into_iter()
                    .enumerate()
                    .map(|(w, q)| {
                        let (rt, start) = (&rt, &start);
                        scope.spawn(move || {
                            reddb_server::runtime::mvcc::set_current_connection_id(
                                82_000 + w as u64,
                            );
                            start.wait();
                            exec(rt, &q)
                        })
                    })
                    .collect();
                workers
                    .into_iter()
                    .map(|w| w.join().unwrap())
                    .collect::<Vec<_>>()
            })
        };
        if std::env::var("REDDB_PUBLICATION_STAGE").unwrap() == "deliver" {
            let results = execute(
                (0..requests)
                    .map(|w| {
                        format!(
                            "QUEUE READ batches GROUP workers CONSUMER c{w} COUNT {}",
                            16 / requests
                        )
                    })
                    .collect(),
            );
            let mut delivered = std::collections::HashSet::new();
            for res in results {
                assert_eq!(res.result.records.len(), 16 / requests);
                for row in res.result.records {
                    let Some(Value::Text(id)) = row.get("message_id") else {
                        panic!("message id");
                    };
                    assert!(delivered.insert(id.to_string()), "exclusive reservation");
                }
            }
            assert_eq!(delivered.len(), 16);
        } else {
            let res = exec(&rt, "QUEUE PENDING batches GROUP workers");
            assert_eq!(res.result.records.len(), 16);
            let ids: Vec<_> = res
                .result
                .records
                .iter()
                .map(|r| match r.get("message_id") {
                    Some(Value::Text(id)) => format!("'{id}'"),
                    _ => panic!("message id"),
                })
                .collect();
            execute(
                ids.chunks(16 / requests)
                    .map(|c| format!("QUEUE ACK batches BATCH GROUP workers ({})", c.join(",")))
                    .collect(),
            );
        }
        std::process::exit(0);
    }
    for bounded in [false, true] {
        for grouped in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("data.rdb");
            {
                let rt = RedDBRuntime::with_options(options_mode(&path, bounded, grouped)).unwrap();
                exec(&rt, "CREATE QUEUE batches");
                exec(&rt, "QUEUE GROUP CREATE batches workers");
                for i in 0..16 {
                    exec(&rt, &format!("QUEUE PUSH batches 'value{i}'"));
                }
                rt.checkpoint().unwrap();
            }
            let (b, g) = (bounded.to_string(), grouped.to_string());
            for stage in ["deliver", "ack"] {
                assert!(spawn_self(
                    "queue_delivery_batches_and_ack_recover_after_process_exit",
                    &[
                        (CHILD, path.as_os_str()),
                        ("REDDB_PUBLICATION_BOUNDED", b.as_ref()),
                        ("REDDB_PUBLICATION_GROUPED", g.as_ref()),
                        ("REDDB_PUBLICATION_STAGE", stage.as_ref()),
                    ],
                )
                .success());
                let expected = if stage == "deliver" { 16 } else { 0 };
                for _ in 0..3 {
                    let rt =
                        RedDBRuntime::with_options(options_mode(&path, bounded, grouped)).unwrap();
                    let pending = exec(&rt, "QUEUE PENDING batches GROUP workers");
                    assert_eq!(pending.result.records.len(), expected);
                    for r in &pending.result.records {
                        assert_eq!(r.get("delivery_count"), Some(&Value::UnsignedInteger(1)));
                    }
                    assert_eq!(
                        exec(&rt, "SELECT payload FROM QUEUE batches LIMIT 32")
                            .result
                            .records
                            .len(),
                        expected
                    );
                    rt.checkpoint().unwrap();
                    assert_database_state_files_only(dir.path());
                }
            }
        }
    }
}

#[test]
fn queue_dedup_and_capacity_recover_after_acknowledged_process_exit() {
    const CHILD: &str = "REDDB_QUEUE_INDEX_CRASH_CHILD";
    if let Some(path) = std::env::var_os(CHILD) {
        let rt = RedDBRuntime::with_options(options_mode(
            Path::new(&path),
            std::env::var("REDDB_QUEUE_INDEX_BOUNDED").unwrap() == "true",
            std::env::var("REDDB_QUEUE_INDEX_GROUPED").unwrap() == "true",
        ))
        .unwrap();
        let delivery = exec(&rt, "QUEUE READ jobs GROUP workers CONSUMER worker COUNT 1");
        let mid = match delivery.result.records[0].get("message_id") {
            Some(Value::Text(v)) => v.to_string(),
            other => panic!("delivery id: {other:?}"),
        };
        exec(&rt, &format!("QUEUE ACK jobs GROUP workers '{mid}'"));
        exec(&rt, "QUEUE PUSH jobs 'kept' DEDUP 'surviving-key'");
        std::process::exit(0);
    }
    for bounded in [false, true] {
        for grouped in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("data.rdb");
            {
                let rt = RedDBRuntime::with_options(options_mode(&path, bounded, grouped)).unwrap();
                exec(&rt, "CREATE QUEUE jobs MAX_SIZE 1 DEDUP_WINDOW 3600 s");
                exec(&rt, "QUEUE GROUP CREATE jobs workers");
                exec(&rt, "QUEUE PUSH jobs 'old' DEDUP 'old-key'");
                rt.checkpoint().unwrap();
            }
            let (b, g) = (bounded.to_string(), grouped.to_string());
            assert!(spawn_self(
                "queue_dedup_and_capacity_recover_after_acknowledged_process_exit",
                &[
                    (CHILD, path.as_os_str()),
                    ("REDDB_QUEUE_INDEX_BOUNDED", b.as_ref()),
                    ("REDDB_QUEUE_INDEX_GROUPED", g.as_ref()),
                ],
            )
            .success());
            for _ in 0..3 {
                let rt = RedDBRuntime::with_options(options_mode(&path, bounded, grouped)).unwrap();
                let peek = exec(&rt, "QUEUE PEEK jobs 10");
                assert_eq!(peek.result.records.len(), 1);
                assert_eq!(
                    peek.result.records[0].get("payload"),
                    Some(&Value::Text("kept".into()))
                );
                let retry = exec(&rt, "QUEUE PUSH jobs 'duplicate' DEDUP 'surviving-key'");
                assert_eq!(
                    retry.result.records[0].get("message_id"),
                    peek.result.records[0].get("message_id")
                );
                assert!(rt.execute_query("QUEUE PUSH jobs 'overflow'").is_err());
                assert!(exec(&rt, "QUEUE PENDING jobs GROUP workers")
                    .result
                    .records
                    .is_empty());
                rt.checkpoint().unwrap();
                assert_database_state_files_only(dir.path());
            }
        }
    }
}

#[test]
fn metadata_stays_inside_database_across_checkpoints_and_cold_boot() {
    for bounded in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("data.rdb");
        {
            let rt = RedDBRuntime::with_options(options(&path, bounded)).unwrap();
            exec(&rt, "CREATE DOCUMENT documents");
            exec(
                &rt,
                "INSERT INTO documents DOCUMENT VALUES ({\"name\":\"kept\"})",
            );
            exec(&rt, "CREATE INDEX names ON documents (name) USING HASH");
            rt.checkpoint().unwrap();
            assert!(rt
                .db()
                .native_vector_artifact_pages()
                .unwrap_or_default()
                .iter()
                .all(|a| a.collection != "red.storage.metadata"));
            assert_database_state_files_only(dir.path());
        }
        for read_only in [false, true, false] {
            let rt = RedDBRuntime::with_options(options(&path, bounded).with_read_only(read_only))
                .unwrap();
            assert_eq!(
                rt.db()
                    .collection_contract("documents")
                    .unwrap()
                    .declared_model,
                CollectionModel::Document
            );
            assert_eq!(
                exec(&rt, "SELECT name FROM documents WHERE name = 'kept'")
                    .result
                    .records
                    .len(),
                1
            );
            rt.checkpoint().unwrap();
            assert_database_state_files_only(dir.path());
        }
    }
}

#[test]
fn acknowledged_metadata_survives_process_exit_without_checkpoint() {
    const CHILD: &str = "REDDB_NO_SIDECAR_CRASH_CHILD";
    if let Some(path) = std::env::var_os(CHILD) {
        let rt = RedDBRuntime::with_options(options(Path::new(&path), true)).unwrap();
        exec(&rt, "CREATE DOCUMENT durable_docs");
        exec(&rt, "INSERT INTO durable_docs DOCUMENT VALUES ({\"id\":7})");
        std::process::exit(0);
    }
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("data.rdb");
    assert!(spawn_self(
        "acknowledged_metadata_survives_process_exit_without_checkpoint",
        &[(CHILD, path.as_os_str())],
    )
    .success());
    assert_database_state_files_only(dir.path());
    for read_only in [true, false, true] {
        let rt =
            RedDBRuntime::with_options(options(&path, true).with_read_only(read_only)).unwrap();
        assert_eq!(
            rt.db()
                .collection_contract("durable_docs")
                .unwrap()
                .declared_model,
            CollectionModel::Document
        );
        assert_eq!(
            exec(&rt, "SELECT id FROM durable_docs")
                .result
                .records
                .len(),
            1
        );
        rt.checkpoint().unwrap();
    }
    assert_database_state_files_only(dir.path());
}

#[test]
fn legacy_metadata_is_imported_before_its_sidecars_are_removed() {
    use reddb_server::physical::PhysicalMetadataFile;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("data.rdb");
    let legacy = {
        let rt = RedDBRuntime::with_options(options(&path, true)).unwrap();
        exec(&rt, "CREATE DOCUMENT legacy_docs");
        exec(&rt, "INSERT INTO legacy_docs DOCUMENT VALUES ({\"id\":8})");
        rt.checkpoint().unwrap();
        rt.db().physical_metadata().unwrap()
    };
    {
        let store = UnifiedStore::open_with_config(
            &path,
            UnifiedStoreConfig {
                resident_memory_bytes_max: Some(64 * 1024 * 1024),
                ..Default::default()
            },
        )
        .unwrap();
        let manager = store.get_collection("red.storage.metadata").unwrap();
        for entity in manager.query_all(|e| {
            e.data.as_row().and_then(|r| r.get_field("key")) == Some(&Value::text("physical"))
        }) {
            store.delete("red.storage.metadata", entity.id).unwrap();
        }
        store.persist().unwrap();
    }
    let binary = legacy.save_for_data_path(&path).unwrap();
    let json = PhysicalMetadataFile::metadata_path_for(&path);
    legacy.save_to_path(&json).unwrap();
    let original_binary = std::fs::read(&binary).unwrap();
    {
        let reader = RedDBRuntime::with_options(options(&path, true).with_read_only(true)).unwrap();
        assert!(reader.db().collection_contract("legacy_docs").is_some());
        assert_eq!(std::fs::read(&binary).unwrap(), original_binary);
        assert!(json.exists());
    }
    {
        let rt = RedDBRuntime::with_options(options(&path, true)).unwrap();
        assert_eq!(
            rt.db()
                .collection_contract("legacy_docs")
                .unwrap()
                .declared_model,
            CollectionModel::Document
        );
        rt.checkpoint().unwrap();
        assert_database_state_files_only(dir.path());
    }
    let reader = RedDBRuntime::with_options(options(&path, true).with_read_only(true)).unwrap();
    assert_eq!(
        exec(&reader, "SELECT id FROM legacy_docs")
            .result
            .records
            .len(),
        1
    );
    assert_eq!(
        reader
            .db()
            .collection_contract("legacy_docs")
            .unwrap()
            .declared_model,
        CollectionModel::Document
    );
}

#[test]
fn corrupt_internal_metadata_cannot_fall_back_to_a_stale_sidecar() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("data.rdb");
    let metadata = {
        let rt = RedDBRuntime::with_options(options(&path, true)).unwrap();
        rt.checkpoint().unwrap();
        rt.db().physical_metadata().unwrap()
    };
    metadata.save_for_data_path(&path).unwrap();
    {
        let store = UnifiedStore::open_with_config(
            &path,
            UnifiedStoreConfig {
                resident_memory_bytes_max: Some(64 * 1024 * 1024),
                ..Default::default()
            },
        )
        .unwrap();
        store
            .try_set_storage_metadata(
                "physical",
                &reddb_server::serde_json::Value::String("corrupt".into()),
            )
            .unwrap();
        store.persist().unwrap();
    }
    let error = RedDBRuntime::with_options(options(&path, true).with_read_only(true))
        .err()
        .expect("fail closed");
    assert!(
        error
            .to_string()
            .contains("invalid internal physical metadata record"),
        "{error}"
    );
}

#[test]
fn embedded_options_reopening_native_store_do_not_create_an_auxiliary_lock() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("data.rdb");
    {
        let rt = RedDBRuntime::with_options(options(&path, false)).unwrap();
        exec(&rt, "CREATE TABLE native_rows (id INT)");
        exec(&rt, "INSERT INTO native_rows (id) VALUES (7)");
        rt.checkpoint().unwrap();
    }
    for read_only in [false, true, false] {
        let rt = RedDBRuntime::with_options(
            RedDBOptions::persistent(&path)
                .with_memory_budget(64 * 1024 * 1024)
                .with_bounded_disk_residency(false)
                .with_read_only(read_only),
        )
        .unwrap();
        assert_eq!(
            exec(&rt, "SELECT id FROM native_rows").result.records.len(),
            1
        );
        rt.checkpoint().unwrap();
        assert_database_state_files_only(dir.path());
    }
}

#[test]
fn queue_table_relevance_join_survives_cold_boot() {
    for bounded in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("data.rdb");
        {
            let rt = RedDBRuntime::with_options(options(&path, bounded)).unwrap();
            for sql in [
                "CREATE QUEUE email_jobs",
                "CREATE TABLE recipients (email TEXT, opened BOOLEAN)",
                "INSERT INTO recipients (email, opened) VALUES ('a@example.com', false), ('b@example.com', true)",
                "QUEUE PUSH email_jobs 'a@example.com'",
                "QUEUE PUSH email_jobs 'b@example.com'",
            ] {
                exec(&rt, sql);
            }
            rt.checkpoint().unwrap();
        }
        for reopen in 0..3 {
            let rt = RedDBRuntime::with_options(options(&path, bounded)).unwrap();
            let sql = "SELECT q.payload FROM email_jobs q JOIN recipients r ON q.payload = r.email WHERE r.opened = false";
            let relevant = exec(&rt, sql);
            assert_eq!(
                relevant.result.records.len(),
                if reopen == 0 { 1 } else { 0 }
            );
            if reopen == 0 {
                assert_eq!(
                    relevant.result.records[0].get("q.payload"),
                    Some(&Value::text("a@example.com"))
                );
                exec(
                    &rt,
                    "UPDATE recipients SET opened = true WHERE email = 'a@example.com'",
                );
                assert!(exec(&rt, sql).result.records.is_empty());
            }
            assert_eq!(
                exec(&rt, "SELECT payload FROM QUEUE email_jobs")
                    .result
                    .records
                    .len(),
                2
            );
            rt.checkpoint().unwrap();
            assert_database_state_files_only(dir.path());
        }
    }
}
