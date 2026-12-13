use super::*;

#[cfg(test)]
thread_local! {
    static ALLOW_LEGACY_CONFIG_KEYS: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

fn canonical_key(legacy: &str) -> Option<&str> {
    legacy
        .strip_prefix("red.config.")
        .or_else(|| legacy.strip_prefix("red."))
        .filter(|key| !key.is_empty())
}

pub(super) fn validate_config_key(key: &str) -> StoreResult<()> {
    #[cfg(test)]
    if ALLOW_LEGACY_CONFIG_KEYS.with(std::cell::Cell::get) {
        return Ok(());
    }
    if key.starts_with("red.") {
        return Err(StoreError::Internal(format!(
            "config key `{key}` is invalid inside red.config: omit the redundant `red.` prefix"
        )));
    }
    Ok(())
}

pub(super) fn validate_config_entity(collection: &str, entity: &UnifiedEntity) -> StoreResult<()> {
    if UnifiedStore::canonical_collection(collection) != "red.config" {
        return Ok(());
    }
    if let Some(Value::Text(key)) = entity.data.as_row().and_then(|row| row.get_field("key")) {
        validate_config_key(key)?;
    }
    Ok(())
}

impl UnifiedStore {
    pub(crate) fn legacy_red_config_key_count(&self) -> StoreResult<usize> {
        let Some(manager) = self.get_collection("red.config") else {
            return Ok(0);
        };
        let mut keys = std::collections::HashSet::new();
        manager.try_for_each_entity(usize::MAX, |entity| {
            let Some(row) = entity.data.as_row() else {
                return true;
            };
            let Some(Value::Text(key)) = row.get_field("key") else {
                return true;
            };
            if key.starts_with("red.") {
                keys.insert(key.to_string());
            }
            true
        })?;
        Ok(keys.len())
    }

    pub(crate) fn require_normalized_red_config_keys(&self) -> StoreResult<()> {
        let legacy = self.legacy_red_config_key_count()?;
        if legacy > 0 {
            return Err(StoreError::Internal(format!(
                "red.config contains {legacy} legacy `red.*` key(s); open the database once in writable mode to migrate them"
            )));
        }
        Ok(())
    }

    /// Move legacy `red.*` histories to their canonical names before runtime config is read.
    ///
    /// This is a boot-only migration. Any canonical history wins over every legacy spelling.
    /// When legacy spellings collide, the spelling with the newest physical row wins and its
    /// complete history is cloned. Every insert and legacy-row deletion is published in one store
    /// batch so a failed WAL publication restores the pre-migration state.
    pub(crate) fn normalize_red_config_keys(&self) -> StoreResult<usize> {
        let Some(manager) = self.get_collection("red.config") else {
            return Ok(0);
        };

        struct LegacySource {
            source_key: String,
            canonical_key: String,
            newest_id: EntityId,
            rows: Vec<(UnifiedEntity, Option<Metadata>)>,
        }

        let mut canonical_keys = std::collections::HashSet::new();
        let mut legacy = BTreeMap::<String, LegacySource>::new();
        let mut deletes = Vec::new();
        let mut invalid_legacy_key = None;
        manager.try_for_each_entity(usize::MAX, |entity| {
            let Some(row) = entity.data.as_row() else {
                return true;
            };
            let Some(Value::Text(key)) = row.get_field("key") else {
                return true;
            };
            if let Some(canonical) = canonical_key(key) {
                deletes.push(("red.config".to_string(), entity.id));
                let source = legacy
                    .entry(key.to_string())
                    .or_insert_with(|| LegacySource {
                        source_key: key.to_string(),
                        canonical_key: canonical.to_string(),
                        newest_id: entity.id,
                        rows: Vec::new(),
                    });
                if entity.id.raw() > source.newest_id.raw() {
                    source.newest_id = entity.id;
                }
                source
                    .rows
                    .push((entity.clone(), manager.get_metadata(entity.id)));
            } else if key.starts_with("red.") {
                invalid_legacy_key = Some(key.to_string());
            } else {
                canonical_keys.insert(key.to_string());
            }
            true
        })?;

        if let Some(key) = invalid_legacy_key {
            return Err(StoreError::Internal(format!(
                "config key `{key}` has a redundant `red.` prefix but no canonical suffix"
            )));
        }

        if legacy.is_empty() {
            return Ok(0);
        }

        let migrated = legacy.len();
        let mut winners = BTreeMap::<String, LegacySource>::new();
        for source in legacy.into_values() {
            if canonical_keys.contains(&source.canonical_key) {
                continue;
            }
            let replace = winners.get(&source.canonical_key).is_none_or(|winner| {
                source.newest_id.raw() > winner.newest_id.raw()
                    || (source.newest_id == winner.newest_id
                        && source.source_key > winner.source_key)
            });
            if replace {
                winners.insert(source.canonical_key.clone(), source);
            }
        }

        let mut inserts = Vec::new();
        for (canonical, mut source) in winners {
            source.rows.sort_by_key(|(entity, _)| entity.id.raw());
            for (mut entity, metadata) in source.rows {
                let EntityData::Row(row) = &mut entity.data else {
                    unreachable!("legacy config source was classified from a row");
                };
                let mut replaced = false;
                if let Some(named) = &mut row.named {
                    if let Some(key) = named.get_mut("key") {
                        *key = Value::text(canonical.as_str());
                        replaced = true;
                    }
                }
                if let Some(schema) = &row.schema {
                    if let Some(index) = schema.iter().position(|field| field == "key") {
                        if let Some(key) = row.columns.get_mut(index) {
                            *key = Value::text(canonical.as_str());
                            replaced = true;
                        }
                    }
                }
                debug_assert!(replaced, "classified config row retains its key field");
                entity.id = EntityId::new(0);
                inserts.push(("red.config".to_string(), entity, metadata));
            }
        }

        self.publish_rows(RowPublication {
            versioned_update: None,
            replacements: Vec::new(),
            inserts,
            deletes,
        })?;
        Ok(migrated)
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    pub(crate) const REPORTED_DATABASE_KEYS: &[&str] = &[
        "cache.blob.l1_bytes_max",
        "cache.blob.l2_bytes_max",
        "cache.blob.max_namespaces",
        "concurrency.locking.enabled",
        "durability.mode",
        "red.ai.default.model",
        "red.ai.default.provider",
        "red.ai.max_embedding_inputs",
        "red.ai.max_prompt_batch",
        "red.ai.timeout.connect_secs",
        "red.ai.timeout.read_secs",
        "red.ai.timeout.write_secs",
        "red.auth.enabled",
        "red.auth.require_auth",
        "red.auth.session_ttl_secs",
        "red.backup.backend",
        "red.backup.enabled",
        "red.backup.interval_secs",
        "red.backup.retention_count",
        "red.backup.upload",
        "red.cdc.buffer_size",
        "red.cdc.enabled",
        "red.config.ai.embeddings.provider",
        "red.config.ai.inference.provider",
        "red.config.ai.providers.openai.models.embeddings",
        "red.config.ai.providers.openai.models.inference",
        "red.config.ai.providers.openai.tokens.default.secret_ref",
        "red.config.secret.auto_decrypt",
        "red.config.secret.auto_encrypt",
        "red.indexes.auto_select",
        "red.indexes.bitmap.enabled",
        "red.indexes.bitmap.max_cardinality",
        "red.indexes.bloom_filter.enabled",
        "red.indexes.bloom_filter.false_positive_rate",
        "red.indexes.bloom_filter.prune_on_scan",
        "red.indexes.hash.enabled",
        "red.indexes.spatial.enabled",
        "red.probabilistic.filter_default_capacity",
        "red.probabilistic.hll_registers",
        "red.probabilistic.sketch_default_depth",
        "red.probabilistic.sketch_default_width",
        "red.query.connection_pool.max_connections",
        "red.query.connection_pool.max_idle",
        "red.query.max_recursion_depth",
        "red.queue.consumer_idle_timeout_ms",
        "red.queue.default_max_attempts",
        "red.queue.default_max_size",
        "red.queue.visibility_timeout_ms",
        "red.search.fusion.dedup_threshold",
        "red.search.fusion.graph_weight",
        "red.search.fusion.table_weight",
        "red.search.fusion.vector_weight",
        "red.search.rag.graph_depth",
        "red.search.rag.max_chunks_per_source",
        "red.search.rag.max_total_chunks",
        "red.search.rag.min_relevance",
        "red.search.rag.similarity_threshold",
        "red.server.max_body_size",
        "red.server.max_scan_limit",
        "red.server.read_timeout_ms",
        "red.server.write_timeout_ms",
        "red.storage.auto_checkpoint_pages",
        "red.storage.bm25.b",
        "red.storage.bm25.k1",
        "red.storage.hnsw.ef_construction",
        "red.storage.hnsw.ef_search",
        "red.storage.hnsw.m",
        "red.storage.ivf.n_lists",
        "red.storage.ivf.n_probes",
        "red.storage.page_cache_capacity",
        "red.storage.page_size",
        "red.storage.segment.compression_level",
        "red.storage.segment.max_bytes",
        "red.storage.segment.max_entities",
        "red.storage.snapshot_retention",
        "red.storage.verify_checksums",
        "red.system.arch",
        "red.system.available_memory_bytes",
        "red.system.cpu_cores",
        "red.system.hostname",
        "red.system.os",
        "red.system.pid",
        "red.system.started_at",
        "red.system.total_memory_bytes",
        "red.timeseries.compression.timestamps",
        "red.timeseries.compression.values",
        "red.timeseries.default_chunk_size",
        "red.timeseries.default_retention_days",
        "red.vcs.author.email",
        "red.vcs.author.name",
        "red.vcs.closure.enabled",
        "red.vcs.closure.lazy",
        "red.vcs.default_branch",
        "red.vcs.merge.default_strategy",
        "red.vcs.merge.fast_forward",
        "red.vcs.protected_branches",
        "red.wal.archive.enabled",
        "red.wal.archive.prefix",
        "red.wal.archive.retention_hours",
        "runtime.result_cache.backend",
        "runtime.result_cache.enabled",
        "storage.bgwriter.delay_ms",
        "storage.btree.lehman_yao",
        "storage.deploy.managed_backup",
        "storage.deploy.packaging",
        "storage.deploy.preset",
        "storage.deploy.profile",
        "storage.deploy.replica_count",
        "storage.deploy.wal_retention",
        "storage.wal.max_interval_ms",
        "system.bootstrap.completed",
        "system.bootstrap.first_admin_id",
        "system.bootstrap.manifest.registry_entries",
        "system.bootstrap.preset",
    ];

    fn make_config_row(
        id: EntityId,
        row_id: u64,
        fields: impl IntoIterator<Item = (&'static str, Value)>,
    ) -> UnifiedEntity {
        UnifiedEntity::new(
            id,
            EntityKind::TableRow {
                table: Arc::from("red.config"),
                row_id,
            },
            EntityData::Row(RowData {
                columns: Vec::new(),
                named: Some(Box::new(
                    fields
                        .into_iter()
                        .map(|(k, v)| (k.to_string(), v))
                        .collect(),
                )),
                schema: None,
            }),
        )
    }

    fn config_entity(key: &str, value: Value) -> UnifiedEntity {
        make_config_row(
            EntityId::new(0),
            0,
            [("key", Value::text(key)), ("value", value)],
        )
    }

    fn insert_raw_config(store: &UnifiedStore, key: &str, value: Value) -> EntityId {
        let id = store.next_entity_id();
        let row_id = store.get_or_create_collection("red.config").next_row_id();
        let mut entity = make_config_row(id, row_id, [("key", Value::text(key)), ("value", value)]);
        entity.ensure_table_logical_id();
        store
            .get_collection("red.config")
            .expect("red.config")
            .insert(entity)
            .expect("inject config");
        id
    }

    fn insert_persisted_legacy_config(store: &UnifiedStore, key: &str, value: Value) {
        ALLOW_LEGACY_CONFIG_KEYS.with(|allow| {
            assert!(
                !allow.replace(true),
                "legacy config test bypass cannot nest"
            );
            let result = store.insert_auto("red.config", config_entity(key, value));
            allow.set(false);
            result.expect("insert legacy config");
        });
    }

    fn insert_config_version(
        store: &UnifiedStore,
        key: &str,
        version: i64,
        value: &str,
        tombstone: bool,
        tag: &str,
    ) -> EntityId {
        let manager = store.get_or_create_collection("red.config");
        let id = store.next_entity_id();
        let mut entity = make_config_row(
            id,
            manager.next_row_id(),
            [
                ("key", Value::text(key)),
                ("value", Value::text(value)),
                ("version", Value::Integer(version)),
                ("tombstone", Value::Boolean(tombstone)),
                ("tags", Value::Array(vec![Value::text(tag)])),
            ],
        );
        entity.created_at = 100 + version as u64;
        entity.updated_at = 200 + version as u64;
        entity.sequence_id = 300 + version as u64;
        entity.xmin = 400 + version as u64;
        entity.xmax = if tombstone { 500 + version as u64 } else { 0 };
        entity.ensure_table_logical_id();
        manager.insert(entity).expect("inject history row");
        store
            .set_metadata(
                "red.config",
                id,
                Metadata::with_fields(HashMap::from([(
                    "source".to_string(),
                    MetadataValue::String(format!("{key}:{version}")),
                )])),
            )
            .expect("attach metadata");
        id
    }

    fn query_key_rows(store: &UnifiedStore, key_name: &str) -> Vec<UnifiedEntity> {
        store.get_collection("red.config").expect("red.config").query_all(|entity| {
            matches!(entity.data.as_row().and_then(|r| r.get_field("key")), Some(Value::Text(k)) if k.as_ref() == key_name)
        })
    }

    fn stored_config_keys(store: &UnifiedStore) -> Vec<String> {
        let mut keys = Vec::new();
        store
            .get_collection("red.config")
            .expect("red.config")
            .try_for_each_entity(usize::MAX, |entity| {
                if let Some(key) = entity
                    .data
                    .as_row()
                    .and_then(|r| r.get_field("key"))
                    .and_then(Value::as_text)
                {
                    keys.push(key.to_owned());
                }
                true
            })
            .expect("scan keys");
        keys.sort();
        keys
    }

    fn seed_legacy_db(
        name: &str,
        entries: &[(&str, Value)],
    ) -> (tempfile::TempDir, std::path::PathBuf) {
        let dir = tempfile::tempdir().expect("fixture");
        let path = dir.path().join(name);
        let store = UnifiedStore::open(&path).expect("open legacy store");
        for (k, v) in entries {
            insert_raw_config(&store, k, v.clone());
        }
        store.persist().expect("persist legacy fixture");
        (dir, path)
    }

    #[test]
    fn normalizes_every_legacy_red_config_shape_without_overwriting_canonical_values() {
        let store = UnifiedStore::new();
        insert_raw_config(&store, "red.ai.default.provider", Value::text("openai"));
        insert_raw_config(
            &store,
            "red.config.ai.inference.provider",
            Value::text("groq"),
        );
        insert_raw_config(&store, "red.auth.require_auth", Value::Boolean(true));
        insert_raw_config(&store, "auth.require_auth", Value::Boolean(false));
        insert_raw_config(
            &store,
            "cache.blob.l1_bytes_max",
            Value::UnsignedInteger(64),
        );

        assert_eq!(store.normalize_red_config_keys().expect("normalize"), 3);
        assert_eq!(
            store.get_config("ai.default.provider"),
            Some(Value::text("openai"))
        );
        assert_eq!(
            store.get_config("ai.inference.provider"),
            Some(Value::text("groq"))
        );
        assert_eq!(
            store.get_config("auth.require_auth"),
            Some(Value::Boolean(false)),
            "canonical wins collision"
        );
        assert_eq!(
            store.get_config("cache.blob.l1_bytes_max"),
            Some(Value::UnsignedInteger(64))
        );
        assert!(stored_config_keys(&store)
            .iter()
            .all(|k| !k.starts_with("red.")));
        assert_eq!(store.normalize_red_config_keys().unwrap(), 0);
    }

    #[test]
    fn preserves_the_complete_newest_legacy_history_group_and_physical_metadata() {
        let store = UnifiedStore::new();
        insert_config_version(&store, "red.ai.default.model", 1, "old-a", false, "a1");
        insert_config_version(
            &store,
            "red.config.ai.default.model",
            7,
            "losing-b",
            false,
            "b7",
        );
        insert_config_version(&store, "red.ai.default.model", 2, "new-a", false, "a2");
        insert_config_version(&store, "red.ai.default.model", 3, "deleted-a", true, "a3");

        let source_rows: Vec<_> = query_key_rows(&store, "red.ai.default.model")
            .into_iter()
            .map(|e| (store.get_metadata("red.config", e.id), e))
            .collect();
        assert_eq!(source_rows.len(), 3);
        assert_eq!(store.normalize_red_config_keys().unwrap(), 2);

        let migrated_rows = query_key_rows(&store, "ai.default.model");
        assert_eq!(migrated_rows.len(), 3);
        assert_eq!(store.legacy_red_config_key_count().unwrap(), 0);

        for (source_metadata, source) in source_rows {
            let src_row = source.data.as_row().unwrap();
            let src_ver = src_row.get_field("version").unwrap();
            let migrated = migrated_rows
                .iter()
                .find(|e| e.data.as_row().and_then(|r| r.get_field("version")) == Some(src_ver))
                .unwrap();
            let mig_row = migrated.data.as_row().unwrap();
            for field in ["value", "version", "tombstone", "tags"] {
                assert_eq!(mig_row.get_field(field), src_row.get_field(field));
            }
            assert_ne!(migrated.id, source.id);
            assert_eq!(migrated.logical_id(), source.logical_id());
            assert_eq!(
                (
                    migrated.created_at,
                    migrated.updated_at,
                    migrated.xmin,
                    migrated.xmax
                ),
                (
                    source.created_at,
                    source.updated_at,
                    source.xmin,
                    source.xmax
                )
            );
            assert_eq!(
                store
                    .get_metadata("red.config", migrated.id)
                    .map(|m| m.fields),
                source_metadata.map(|m| m.fields)
            );
        }
    }

    #[test]
    fn failed_publication_restores_the_complete_legacy_state() {
        let store = UnifiedStore::new();
        let first = insert_config_version(&store, "red.auth.require_auth", 1, "false", false, "v1");
        let second = insert_config_version(&store, "red.auth.require_auth", 2, "true", false, "v2");
        let before = stored_config_keys(&store);
        let (first_meta, second_meta) = (
            store.get_metadata("red.config", first),
            store.get_metadata("red.config", second),
        );

        store
            .test_fail_deferred_wal_append
            .store(true, std::sync::atomic::Ordering::Release);
        assert!(store.normalize_red_config_keys().is_err());
        assert_eq!(stored_config_keys(&store), before);
        assert_eq!(store.legacy_red_config_key_count().unwrap(), 1);
        assert!(query_key_rows(&store, "auth.require_auth").is_empty());
        assert_eq!(
            store.get_metadata("red.config", first).map(|m| m.fields),
            first_meta.map(|m| m.fields)
        );
        assert_eq!(
            store.get_metadata("red.config", second).map(|m| m.fields),
            second_meta.map(|m| m.fields)
        );
        assert_eq!(store.normalize_red_config_keys().unwrap(), 1);
        assert_eq!(store.legacy_red_config_key_count().unwrap(), 0);
    }

    #[test]
    fn normalizes_the_complete_reported_database_inventory_without_loss() {
        let store = UnifiedStore::new();
        for key in REPORTED_DATABASE_KEYS {
            insert_raw_config(&store, key, Value::text(*key));
        }
        let expected_migrations = REPORTED_DATABASE_KEYS
            .iter()
            .filter(|k| canonical_key(k).is_some())
            .count();
        assert_eq!(
            store.normalize_red_config_keys().unwrap(),
            expected_migrations
        );
        let stored = stored_config_keys(&store);
        assert_eq!(stored.len(), REPORTED_DATABASE_KEYS.len());
        assert!(stored.iter().all(|k| !k.starts_with("red.")));
        for legacy in REPORTED_DATABASE_KEYS {
            let canonical = canonical_key(legacy).unwrap_or(legacy);
            assert_eq!(
                store.get_config(canonical),
                Some(Value::text(*legacy)),
                "migrating {legacy} -> {canonical}"
            );
        }
    }

    #[test]
    fn rejects_new_redundant_red_prefixes_across_all_surfaces() {
        let store = UnifiedStore::new();
        store
            .try_set_config_tree("red", &crate::json!(true))
            .expect("exact key `red` allowed");
        let err = store
            .try_set_config_tree("red.auth.require_auth", &crate::json!(true))
            .expect_err("legacy rejected");
        assert!(err.to_string().contains("omit the redundant `red.` prefix"));
        assert!(store.try_get_config("red.auth.require_auth").is_err());
        assert_eq!(store.get_config("red"), Some(Value::Boolean(true)));

        let store = UnifiedStore::new();
        store.get_or_create_collection("red.config");
        let tree: crate::serde_json::Value =
            crate::serde_json::from_str(r#"{"allowed":true,"red":{"auth":{"enabled":true}}}"#)
                .unwrap();
        assert!(store
            .try_set_config_tree("", &tree)
            .unwrap_err()
            .to_string()
            .contains("omit the redundant `red.` prefix"));
        assert_eq!(store.get_config("allowed"), None);
        assert!(stored_config_keys(&store).is_empty());

        let legacy = || config_entity("red.auth.enabled", Value::Boolean(true));
        for res in [
            store.insert_auto("red.config", legacy()).map(|_| ()),
            store.insert("red.config", legacy()).map(|_| ()),
            store.bulk_insert("red.config", vec![legacy()]).map(|_| ()),
        ] {
            assert!(res
                .unwrap_err()
                .to_string()
                .contains("omit the redundant `red.` prefix"));
        }
        assert!(stored_config_keys(&store).is_empty());

        let err = store
            .prepare_and_publish_rows(move |_, _| {
                Ok((
                    RowPublication {
                        versioned_update: None,
                        replacements: Vec::new(),
                        inserts: vec![
                            (
                                "publication.must.not.exist".to_string(),
                                UnifiedEntity::table_row(
                                    EntityId::new(0),
                                    "publication.must.not.exist",
                                    0,
                                    vec![Value::Boolean(true)],
                                ),
                                None,
                            ),
                            ("red.config".to_string(), legacy(), None),
                        ],
                        deletes: Vec::new(),
                    },
                    (),
                ))
            })
            .unwrap_err();
        assert!(err.to_string().contains("omit the redundant `red.` prefix"));
        assert!(store.get_collection("publication.must.not.exist").is_none());
        assert!(stored_config_keys(&store).is_empty());
    }

    #[test]
    fn versioned_update_and_empty_legacy_suffix_rejection() {
        let store = UnifiedStore::new();
        let original_id = store
            .insert_auto(
                "red.config",
                config_entity("auth.enabled", Value::Boolean(false)),
            )
            .unwrap();
        let original = store.get("red.config", original_id).unwrap();
        let mut old_version = original.clone();
        old_version.set_xmax(77);
        let mut new_version = config_entity("red.auth.enabled", Value::Boolean(true));
        new_version.id = store.next_entity_id();
        new_version.set_logical_id(original.logical_id());
        new_version.set_xmin(77);
        assert!(store
            .install_versioned_table_row_update("red.config", old_version, new_version, None)
            .unwrap_err()
            .to_string()
            .contains("omit the redundant `red.` prefix"));
        assert_eq!(store.get("red.config", original_id).unwrap().xmax, 0);
        assert_eq!(stored_config_keys(&store), vec!["auth.enabled".to_string()]);

        let store = UnifiedStore::new();
        insert_raw_config(&store, "red.", Value::Boolean(true));
        assert_eq!(store.legacy_red_config_key_count().unwrap(), 1);
        assert!(store
            .normalize_red_config_keys()
            .unwrap_err()
            .to_string()
            .contains("no canonical suffix"));
        assert_eq!(stored_config_keys(&store), vec!["red.".to_string()]);
    }

    #[test]
    fn normalization_persists_and_writable_open_migrates_while_read_only_refuses() {
        let (_d1, p1) = seed_legacy_db(
            "legacy.rdb",
            &[
                (
                    "red.config.ai.providers.openai.models.inference",
                    Value::text("gpt-5"),
                ),
                ("red.cdc.enabled", Value::Boolean(false)),
            ],
        );
        {
            let store = UnifiedStore::open(&p1).unwrap();
            assert_eq!(store.legacy_red_config_key_count().unwrap(), 0);
            store.persist().unwrap();
        }
        let reopened = UnifiedStore::open(&p1).unwrap();
        assert_eq!(reopened.legacy_red_config_key_count().unwrap(), 0);
        assert_eq!(
            reopened.get_config("ai.providers.openai.models.inference"),
            Some(Value::text("gpt-5"))
        );
        assert_eq!(
            reopened.get_config("cdc.enabled"),
            Some(Value::Boolean(false))
        );

        let (_d2, p2) = seed_legacy_db(
            "legacy-read-only-open.rdb",
            &[("red.auth.require_auth", Value::Boolean(true))],
        );
        let before = std::fs::read(&p2).unwrap();
        let err = UnifiedStore::open_read_only_with_config(&p2, UnifiedStoreConfig::default())
            .err()
            .expect("read-only must refuse");
        assert!(err
            .to_string()
            .contains("open the database once in writable mode"));
        assert_eq!(std::fs::read(&p2).unwrap(), before);

        let rt_err = crate::RedDBRuntime::with_options(
            crate::RedDBOptions::persistent(&p2).with_read_only(true),
        )
        .err()
        .expect("read-only runtime must refuse");
        assert!(rt_err
            .to_string()
            .contains("open the database once in writable mode"));
        assert_eq!(std::fs::read(&p2).unwrap(), before);

        let migrated = UnifiedStore::open(&p2).expect("writable open migrates");
        assert_eq!(migrated.legacy_red_config_key_count().unwrap(), 0);
        assert_eq!(
            migrated.get_config("auth.require_auth"),
            Some(Value::Boolean(true))
        );
    }

    #[test]
    fn runtime_boot_normalizes_legacy_keys_before_config_consumers_run() {
        let (_dir, path) = seed_legacy_db(
            "legacy-runtime.rdb",
            &[
                ("red.auth.require_auth", Value::Boolean(false)),
                ("red.config.ai.inference.provider", Value::text("openai")),
            ],
        );
        {
            let runtime = crate::RedDBRuntime::with_options(crate::RedDBOptions::persistent(&path))
                .expect("runtime boots");
            let store = runtime.db().store();
            assert_eq!(store.legacy_red_config_key_count().unwrap(), 0);
            assert_eq!(
                store.get_config("auth.require_auth"),
                Some(Value::Boolean(false))
            );
            assert_eq!(
                store.get_config("ai.inference.provider"),
                Some(Value::text("openai"))
            );
            assert!(store.get_config("red.auth.require_auth").is_none());
        }
        let reopened = UnifiedStore::open(&path).expect("reopen");
        assert_eq!(reopened.legacy_red_config_key_count().unwrap(), 0);
        assert_eq!(
            reopened.get_config("auth.require_auth"),
            Some(Value::Boolean(false))
        );
    }

    #[test]
    fn bounded_runtime_boot_normalization_survives_a_second_cold_reopen() {
        let dir = tempfile::tempdir().expect("bounded fixture");
        let path = dir.path().join("legacy-bounded-runtime.rdb");
        {
            let config = UnifiedStoreConfig {
                resident_memory_bytes_max: Some(64 * 1024 * 1024),
                ..Default::default()
            };
            let store = UnifiedStore::open_with_config(&path, config).expect("open bounded");
            for key in REPORTED_DATABASE_KEYS {
                insert_persisted_legacy_config(&store, key, Value::text(*key));
            }
            assert_eq!(
                stored_config_keys(&store).len(),
                REPORTED_DATABASE_KEYS.len()
            );
            store.persist().expect("persist bounded");
            assert_eq!(
                stored_config_keys(&store).len(),
                REPORTED_DATABASE_KEYS.len()
            );
        }
        let options = || crate::RedDBOptions::persistent(&path).with_bounded_disk_residency(true);
        let mut expected_provider = None;
        for boot in 0..=2 {
            let runtime = crate::RedDBRuntime::with_options(options())
                .unwrap_or_else(|e| panic!("bounded boot {boot}: {e}"));
            let store = runtime.db().store();
            assert_eq!(store.legacy_red_config_key_count().unwrap(), 0);
            assert!(
                stored_config_keys(&store).len() >= REPORTED_DATABASE_KEYS.len(),
                "boot {boot}"
            );
            for legacy in REPORTED_DATABASE_KEYS {
                let canonical = canonical_key(legacy).unwrap_or(legacy);
                assert!(
                    store.get_config(canonical).is_some(),
                    "boot {boot} lost {legacy} as {canonical}"
                );
            }
            let provider = store
                .get_config("ai.inference.provider")
                .expect("migrated provider");
            if let Some(ref exp) = expected_provider {
                assert_eq!(&provider, exp, "boot {boot} changed provider");
            } else {
                expected_provider = Some(provider);
            }
        }
    }
}
