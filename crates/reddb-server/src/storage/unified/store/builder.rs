use super::*;

impl Default for UnifiedStore {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use reddb_types::Value;
    use std::collections::HashMap;
    use std::path::PathBuf;

    struct FileGuard(PathBuf);
    impl Drop for FileGuard {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.0);
        }
    }

    fn temp_path(name: &str) -> (FileGuard, PathBuf) {
        let path = std::env::temp_dir().join(format!("rb_store_{name}_{}.rdb", std::process::id()));
        let _ = std::fs::remove_file(&path);
        (FileGuard(path.clone()), path)
    }

    fn insert_row(store: &UnifiedStore, coll: &str, row_id: u64, cols: Vec<Value>) -> EntityId {
        store
            .insert_auto(
                coll,
                UnifiedEntity::table_row(store.next_entity_id(), coll, row_id, cols),
            )
            .unwrap()
    }

    fn config_rows(store: &UnifiedStore) -> Vec<UnifiedEntity> {
        store
            .get_collection("red.config")
            .map(|m| m.query_all(|_| true))
            .unwrap_or_default()
    }

    fn add_duplicate_system_value(store: &UnifiedStore) {
        let mut row = UnifiedEntity::table_row(EntityId::new(0), "red.config", 0, vec![]);
        row.data = EntityData::Row(RowData::with_names(
            vec![Value::text("system.value"), Value::text("duplicate")],
            vec!["key".into(), "value".into()],
        ));
        store.insert_auto("red.config", row).unwrap();
    }

    #[test]
    fn test_store_basic_auto_create_query_all_stats_and_global_ids() {
        let store = UnifiedStore::new();
        store.create_collection("hosts").unwrap();
        let host_id = store
            .insert(
                "hosts",
                UnifiedEntity::table_row(
                    store.next_entity_id(),
                    "hosts",
                    1,
                    vec![Value::text("192.168.1.1")],
                ),
            )
            .unwrap();
        assert!(store.get("hosts", host_id).is_some());

        let vec_id = store
            .insert_auto(
                "new_collection",
                UnifiedEntity::vector(store.next_entity_id(), "embeddings", vec![0.1, 0.2, 0.3]),
            )
            .unwrap();
        assert!(store.get("new_collection", vec_id).is_some());

        let s2 = UnifiedStore::new();
        let a = s2
            .insert_auto(
                "alpha",
                UnifiedEntity::table_row(EntityId::new(0), "alpha", 1, vec![]),
            )
            .unwrap();
        let b = s2
            .insert_auto(
                "beta",
                UnifiedEntity::table_row(EntityId::new(0), "beta", 1, vec![]),
            )
            .unwrap();
        assert_ne!(a, b);
        assert_eq!(s2.query_all(|_| true).len(), 2);
        s2.add_cross_ref("alpha", a, "beta", b, RefType::RelatedTo, 1.0)
            .unwrap();
        assert!(s2.expand_refs(a, 1, None).iter().any(|(e, _, _)| e.id == b));

        let s3 = UnifiedStore::new();
        let _ = s3.get_or_create_collection("test");
        for i in 0..5 {
            s3.insert_auto(
                "test",
                UnifiedEntity::vector(s3.next_entity_id(), "v", vec![i as f32]),
            )
            .unwrap();
        }
        let stats = s3.stats();
        assert_eq!((stats.collection_count, stats.total_entities), (1, 5));
    }

    #[test]
    fn test_cross_references_expand_and_unindex_fast_vs_slow_path() {
        let store = UnifiedStore::new();
        let host_id = insert_row(&store, "hosts", 1, vec![Value::text("192.168.1.1")]);
        let vuln_id = insert_row(&store, "vulns", 1, vec![Value::text("CVE-2024-1234")]);
        store
            .add_cross_ref("hosts", host_id, "vulns", vuln_id, RefType::RelatedTo, 1.0)
            .unwrap();
        assert_eq!(store.get_refs_from(host_id)[0].0, vuln_id);
        assert_eq!(store.get_refs_to(vuln_id)[0].0, host_id);

        let before = store.unindex_cross_refs_fast_path_hits();
        store.delete_batch("vulns", &[vuln_id]).unwrap();
        assert_eq!(
            store.unindex_cross_refs_fast_path_hits(),
            before,
            "inbound refs must take slow path"
        );
        assert!(store.get_refs_to(vuln_id).is_empty());

        let ids: Vec<_> = (0..16)
            .map(|i| insert_row(&store, "rows", i + 1, vec![Value::text(format!("v{i}"))]))
            .collect();
        let before = store.unindex_cross_refs_fast_path_hits();
        store.delete_batch("rows", &ids).unwrap();
        assert_eq!(
            store.unindex_cross_refs_fast_path_hits() - before,
            1,
            "no inbound refs must take fast path"
        );
        assert!(ids.iter().all(|&id| store.get("rows", id).is_none()));

        let s = UnifiedStore::new();
        let _ = s.get_or_create_collection("test");
        let a = s
            .insert_auto(
                "test",
                UnifiedEntity::vector(s.next_entity_id(), "v", vec![0.1]),
            )
            .unwrap();
        let b = s
            .insert_auto(
                "test",
                UnifiedEntity::vector(s.next_entity_id(), "v", vec![0.2]),
            )
            .unwrap();
        let c = s
            .insert_auto(
                "test",
                UnifiedEntity::vector(s.next_entity_id(), "v", vec![0.3]),
            )
            .unwrap();
        s.add_cross_ref("test", a, "test", b, RefType::SimilarTo, 0.9)
            .unwrap();
        s.add_cross_ref("test", b, "test", c, RefType::SimilarTo, 0.8)
            .unwrap();
        assert_eq!(s.expand_refs(a, 2, None).len(), 2);
    }

    #[test]
    fn test_cross_refs_persist_file_and_paged_modes() {
        let (_g1, p1) = temp_path("file");
        let store = UnifiedStore::new();
        let row_id = insert_row(&store, "hosts", 1, vec![Value::text("10.0.0.1")]);
        let node_id = store
            .insert_auto(
                "graph",
                UnifiedEntity::graph_node(store.next_entity_id(), "host", "asset", HashMap::new()),
            )
            .unwrap();
        let vec_id = store
            .insert_auto(
                "embeddings",
                UnifiedEntity::vector(store.next_entity_id(), "embeddings", vec![0.1, 0.2, 0.3]),
            )
            .unwrap();
        store
            .add_cross_ref("hosts", row_id, "graph", node_id, RefType::RowToNode, 1.0)
            .unwrap();
        store
            .add_cross_ref(
                "graph",
                node_id,
                "embeddings",
                vec_id,
                RefType::NodeToVector,
                1.0,
            )
            .unwrap();
        store.save_to_file(&p1).unwrap();

        let loaded = UnifiedStore::load_from_file(&p1).unwrap();
        assert!(loaded
            .get_refs_from(row_id)
            .iter()
            .any(|(id, k, c)| *id == node_id && *k == RefType::RowToNode && c == "graph"));
        assert!(loaded
            .get_refs_from(node_id)
            .iter()
            .any(|(id, k, c)| *id == vec_id && *k == RefType::NodeToVector && c == "embeddings"));
        let expanded = loaded.expand_refs(row_id, 2, None);
        assert!(expanded.iter().any(|(e, d, _)| e.id == node_id && *d == 1));
        assert!(expanded.iter().any(|(e, d, _)| e.id == vec_id && *d == 2));

        let (_g2, p2) = temp_path("paged");
        let store = UnifiedStore::open(&p2).unwrap();
        let row_id = insert_row(&store, "hosts", 1, vec![]);
        let node_id = store
            .insert_auto(
                "graph",
                UnifiedEntity::graph_node(store.next_entity_id(), "host", "asset", HashMap::new()),
            )
            .unwrap();
        store
            .add_cross_ref("hosts", row_id, "graph", node_id, RefType::RowToNode, 1.0)
            .unwrap();
        store.persist().unwrap();
        drop(store);
        let loaded = UnifiedStore::open(&p2).unwrap();
        assert!(loaded
            .get_refs_from(row_id)
            .iter()
            .any(|(id, k, c)| *id == node_id && *k == RefType::RowToNode && c == "graph"));
    }

    #[test]
    fn concurrent_insert_auto_and_persist_keep_paged_btree_consistent() {
        const WRITERS: usize = 4;
        const PER_WRITER: usize = 150;
        const COLL: &str = "red.control_events";
        let (_guard, path) = temp_path("concurrent_persist_2376");
        let store = Arc::new(UnifiedStore::open(&path).unwrap());
        let done = Arc::new(std::sync::atomic::AtomicUsize::new(0));

        let persister = {
            let (store, done) = (Arc::clone(&store), Arc::clone(&done));
            std::thread::spawn(move || {
                let mut errs = Vec::new();
                while done.load(std::sync::atomic::Ordering::Acquire) < WRITERS {
                    if let Err(e) = store.persist() {
                        errs.push(format!("persist: {e}"));
                    }
                }
                errs
            })
        };
        let writers: Vec<_> = (0..WRITERS)
            .map(|w| {
                let (store, done) = (Arc::clone(&store), Arc::clone(&done));
                std::thread::spawn(move || {
                    let mut errs = Vec::new();
                    for i in 0..PER_WRITER {
                        let row = UnifiedEntity::table_row(
                            EntityId::new(0),
                            COLL,
                            0,
                            vec![Value::text(format!("writer{w}-row{i}"))],
                        );
                        if let Err(e) = store.insert_auto(COLL, row) {
                            errs.push(format!("insert_auto: {e}"));
                        }
                    }
                    done.fetch_add(1, std::sync::atomic::Ordering::Release);
                    errs
                })
            })
            .collect();
        let mut errors: Vec<String> = writers
            .into_iter()
            .flat_map(|w| w.join().unwrap())
            .collect();
        errors.extend(persister.join().unwrap());
        assert!(
            errors.is_empty(),
            "race produced errors:\n{}",
            errors.join("\n")
        );

        store.persist().expect("final persist");
        let total = WRITERS * PER_WRITER;
        let btree = store
            .btree_indices
            .read()
            .get(COLL)
            .cloned()
            .expect("collection B-tree");
        assert_eq!(btree.count().unwrap(), total);
        drop(btree);
        drop(Arc::try_unwrap(store).ok().expect("all threads joined"));
        let reopened = UnifiedStore::open(&path).unwrap();
        assert_eq!(
            reopened
                .get_collection(COLL)
                .map(|m| m.query_all(|_| true).len())
                .unwrap_or(0),
            total
        );
    }

    #[test]
    fn test_config_tree_reopen_replacement_and_noop_skip() {
        let (_guard, path) = temp_path("paged_multi_reopen");
        let initial = {
            let store = UnifiedStore::open(&path).unwrap();
            store.set_config_tree(
                "system",
                &crate::json!({ "hostname": "test-host", "arch": "x86_64", "started_at": 123_u64 }),
            );
            let n = config_rows(&store).len();
            assert!(n >= 3);
            n
        };
        for _ in 0..2 {
            let reopened = UnifiedStore::open(&path).unwrap();
            assert_eq!(config_rows(&reopened).len(), initial);
        }

        let store = UnifiedStore::new();
        store.set_config_tree("system", &crate::json!({ "os": "linux", "pid": 1_u64 }));
        let ids_of = |s: &UnifiedStore| {
            let mut ids: Vec<u64> = config_rows(s).iter().map(|e| e.id.raw()).collect();
            ids.sort_unstable();
            ids
        };
        let first_ids = ids_of(&store);
        store.set_config_tree("system", &crate::json!({ "os": "linux", "pid": 1_u64 }));
        assert_eq!(
            ids_of(&store),
            first_ids,
            "identical values must not rewrite rows"
        );
        for pid in 2..=5_u64 {
            store.set_config_tree("system", &crate::json!({ "pid": pid, "os": "linux" }));
        }
        let after_ids = ids_of(&store);
        assert_eq!(after_ids.len(), first_ids.len());
        assert_ne!(after_ids, first_ids);
        assert_eq!(
            store.get_config("system.pid"),
            Some(Value::UnsignedInteger(5))
        );
        assert_eq!(store.get_config("system.os"), Some(Value::text("linux")));
    }

    #[test]
    fn embedded_config_replacement_wal_publication_and_rollback() {
        for mode in [DurabilityMode::Strict, DurabilityMode::WalDurableGrouped] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("config.rdb");
            let mut store = UnifiedStore::new();
            store
                .try_set_config_tree("system", &crate::json!({"value": "old", "other": 1}))
                .unwrap();
            add_duplicate_system_value(&store);
            let snapshot = store.to_binary_dump_bytes();
            let initial =
                crate::storage::EmbeddedRdbArtifact::create_with_snapshot(&path, &snapshot)
                    .unwrap();
            store.config.embedded_wal_path = Some(path.clone());
            store.config.durability_mode = mode;
            store
                .try_set_config_tree("system", &crate::json!({"value": "new", "other": 2}))
                .unwrap();
            let open = crate::storage::EmbeddedRdbArtifact::open(&path).unwrap();
            assert_eq!(
                open.selected_superblock.generation,
                initial.selected_superblock.generation + 1
            );
            let replay = UnifiedStore::load_from_bytes(&snapshot).unwrap();
            for payload in crate::storage::EmbeddedRdbArtifact::read_wal_payloads(&open).unwrap() {
                replay.apply_encoded_store_wal_action(&payload).unwrap();
            }
            assert_eq!(replay.get_config("system.value"), Some(Value::text("new")));
            assert_eq!(
                replay.get_config("system.other"),
                Some(Value::UnsignedInteger(2))
            );
            assert_eq!(config_rows(&replay).len(), 2);

            let mut failing = UnifiedStore::new();
            failing
                .try_set_config_tree("system", &crate::json!({"value": "old", "other": 1}))
                .unwrap();
            add_duplicate_system_value(&failing);
            failing.config.embedded_wal_path = Some(dir.path().to_path_buf());
            failing.config.durability_mode = mode;
            assert!(failing
                .try_set_config_tree("system", &crate::json!({"value": "new", "other": 2}))
                .is_err());
            assert_eq!(
                failing.get_config("system.value"),
                Some(Value::text("duplicate"))
            );
            assert_eq!(
                failing.get_config("system.other"),
                Some(Value::UnsignedInteger(1))
            );
            assert_eq!(config_rows(&failing).len(), 3);
            assert!(!UnifiedStore::deferred_store_wal_capture_active());
        }
    }

    #[test]
    fn embedded_system_config_batch_survives_interrupted_wal_publication() {
        const CHILD: &str = "REDDB_TEST_SYSTEM_CONFIG_CRASH_PATH";
        if let Some(path) = std::env::var_os(CHILD) {
            let path = PathBuf::from(path);
            let (_, snapshot) =
                crate::storage::EmbeddedRdbArtifact::open_with_snapshot(&path).unwrap();
            let mut store = UnifiedStore::load_from_bytes(&snapshot.unwrap()).unwrap();
            store.config.embedded_wal_path = Some(path);
            store.config.durability_mode =
                if std::env::var("REDDB_TEST_SYSTEM_CONFIG_GROUPED").is_ok() {
                    DurabilityMode::WalDurableGrouped
                } else {
                    DurabilityMode::Strict
                };
            store
                .try_set_config_tree("system", &crate::json!({"value": "new", "other": 2}))
                .unwrap();
            panic!("crash point was not reached");
        }
        let dir = tempfile::tempdir().unwrap();
        for mode in [DurabilityMode::Strict, DurabilityMode::WalDurableGrouped] {
            for point in [
                "wal_after_frame_write",
                "wal_after_frame_sync",
                "wal_after_superblock_write",
            ] {
                let path = dir.path().join(format!("{mode:?}-{point}.rdb"));
                let store = UnifiedStore::new();
                store
                    .try_set_config_tree("system", &crate::json!({"value": "old", "other": 1}))
                    .unwrap();
                crate::storage::EmbeddedRdbArtifact::create_with_snapshot(
                    &path,
                    &store.to_binary_dump_bytes(),
                )
                .unwrap();
                let mut cmd = std::process::Command::new(std::env::current_exe().unwrap());
                cmd.args(["--exact", "storage::unified::store::builder::tests::embedded_system_config_batch_survives_interrupted_wal_publication", "--nocapture"])
                    .env(CHILD, &path)
                    .env("REDDB_EMBEDDED_RDB_CRASH_AT", point);
                if mode == DurabilityMode::WalDurableGrouped {
                    cmd.env("REDDB_TEST_SYSTEM_CONFIG_GROUPED", "1");
                }
                let output = cmd.output().unwrap();
                assert_eq!(
                    output.status.code(),
                    Some(173),
                    "child {point}: {}",
                    String::from_utf8_lossy(&output.stderr)
                );
                let (open, snapshot) =
                    crate::storage::EmbeddedRdbArtifact::open_with_snapshot(&path).unwrap();
                let recovered = UnifiedStore::load_from_bytes(&snapshot.unwrap()).unwrap();
                for payload in
                    crate::storage::EmbeddedRdbArtifact::read_wal_payloads(&open).unwrap()
                {
                    recovered.apply_encoded_store_wal_action(&payload).unwrap();
                }
                let values = (
                    recovered.get_config("system.value"),
                    recovered.get_config("system.other"),
                );
                assert!(
                    values == (Some(Value::text("old")), Some(Value::UnsignedInteger(1)))
                        || values == (Some(Value::text("new")), Some(Value::UnsignedInteger(2))),
                    "partial config after {mode:?} {point}: {values:?}"
                );
                assert_eq!(config_rows(&recovered).len(), 2);
            }
        }
    }
}
