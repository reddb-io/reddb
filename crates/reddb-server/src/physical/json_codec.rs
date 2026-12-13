use super::*;

pub(super) fn manifest_to_json(manifest: &SchemaManifest) -> JsonValue {
    file_json_to_server_json(
        reddb_file::encode_physical_schema_manifest_json(&schema_manifest_to_persisted(manifest))
            .expect("reddb-file must encode physical schema manifest JSON"),
    )
}

pub(super) fn manifest_from_json(value: &JsonValue) -> io::Result<SchemaManifest> {
    let persisted = reddb_file::decode_physical_schema_manifest_json(&value.to_string_compact())
        .map_err(|err| invalid_data(format!("decode physical schema manifest: {err}")))?;
    schema_manifest_from_persisted(persisted)
}

fn schema_manifest_to_persisted(manifest: &SchemaManifest) -> reddb_file::PhysicalSchemaManifest {
    reddb_file::PhysicalSchemaManifest {
        format_version: manifest.format_version,
        created_at_unix_ms: manifest.created_at_unix_ms,
        updated_at_unix_ms: manifest.updated_at_unix_ms,
        collection_count: manifest.collection_count,
        options: reddb_file::PhysicalSchemaOptions {
            mode: match manifest.options.mode {
                StorageMode::Persistent => "persistent".to_string(),
                StorageMode::InMemory => "memory".to_string(),
            },
            data_path: manifest
                .options
                .data_path
                .as_ref()
                .map(|path| path.display().to_string()),
            read_only: manifest.options.read_only,
            create_if_missing: manifest.options.create_if_missing,
            verify_checksums: manifest.options.verify_checksums,
            durability_mode: Some(manifest.options.durability_mode.as_str().to_string()),
            group_commit_window_ms: Some(manifest.options.group_commit.window_ms),
            group_commit_max_statements: Some(manifest.options.group_commit.max_statements),
            group_commit_max_wal_bytes: Some(manifest.options.group_commit.max_wal_bytes),
            auto_checkpoint_pages: manifest.options.auto_checkpoint_pages,
            cache_pages: manifest.options.cache_pages,
            snapshot_retention: Some(manifest.options.snapshot_retention),
            export_retention: Some(manifest.options.export_retention),
            force_create: manifest.options.force_create,
            capabilities: manifest
                .options
                .feature_gates
                .as_slice()
                .into_iter()
                .map(|capability| capability.as_str().to_string())
                .collect(),
            metadata: manifest.options.metadata.clone(),
        },
    }
}

fn schema_manifest_from_persisted(
    manifest: reddb_file::PhysicalSchemaManifest,
) -> io::Result<SchemaManifest> {
    let options = manifest.options;
    let mut runtime_options = RedDBOptions {
        mode: match options.mode.as_str() {
            "persistent" | "in_memory" => StorageMode::Persistent,
            "memory" => StorageMode::InMemory,
            other => {
                return Err(invalid_data(format!(
                    "unsupported storage mode in manifest: {other}"
                )))
            }
        },
        data_path: options.data_path.map(PathBuf::from),
        read_only: options.read_only,
        create_if_missing: options.create_if_missing,
        verify_checksums: options.verify_checksums,
        durability_mode: options
            .durability_mode
            .as_deref()
            .and_then(crate::api::DurabilityMode::from_str)
            .unwrap_or(crate::api::DurabilityMode::Strict),
        group_commit: crate::api::GroupCommitOptions {
            window_ms: options
                .group_commit_window_ms
                .unwrap_or(crate::api::DEFAULT_GROUP_COMMIT_WINDOW_MS)
                .max(1),
            max_statements: options
                .group_commit_max_statements
                .unwrap_or(crate::api::DEFAULT_GROUP_COMMIT_MAX_STATEMENTS)
                .max(1),
            max_wal_bytes: options
                .group_commit_max_wal_bytes
                .unwrap_or(crate::api::DEFAULT_GROUP_COMMIT_MAX_WAL_BYTES)
                .max(1),
        },
        auto_checkpoint_pages: options.auto_checkpoint_pages,
        cache_pages: options.cache_pages,
        snapshot_retention: options
            .snapshot_retention
            .unwrap_or(crate::api::DEFAULT_SNAPSHOT_RETENTION)
            .max(1),
        export_retention: options
            .export_retention
            .unwrap_or(crate::api::DEFAULT_EXPORT_RETENTION)
            .max(1),
        force_create: options.force_create,
        metadata: options.metadata,
        ..Default::default()
    };
    runtime_options.feature_gates =
        options
            .capabilities
            .iter()
            .fold(Default::default(), |set, value| match value.as_str() {
                "table" => set.with(crate::api::Capability::Table),
                "graph" => set.with(crate::api::Capability::Graph),
                "vector" => set.with(crate::api::Capability::Vector),
                "fulltext" => set.with(crate::api::Capability::FullText),
                "security" => set.with(crate::api::Capability::Security),
                "encryption" => set.with(crate::api::Capability::Encryption),
                _ => set,
            });
    Ok(SchemaManifest {
        format_version: manifest.format_version,
        created_at_unix_ms: manifest.created_at_unix_ms,
        updated_at_unix_ms: manifest.updated_at_unix_ms,
        options: runtime_options,
        collection_count: manifest.collection_count,
    })
}

pub(super) fn catalog_to_json(catalog: &CatalogSnapshot) -> JsonValue {
    file_json_to_server_json(
        reddb_file::encode_physical_catalog_snapshot_json(&catalog_to_persisted(catalog))
            .expect("reddb-file must encode physical catalog snapshot JSON"),
    )
}

pub(super) fn catalog_from_json(value: &JsonValue) -> io::Result<CatalogSnapshot> {
    let persisted =
        reddb_file::decode_physical_catalog_snapshot_json(&value.to_string_compact())
            .map_err(|err| invalid_data(format!("decode physical catalog snapshot: {err}")))?;
    catalog_from_persisted(persisted)
}

fn catalog_to_persisted(catalog: &CatalogSnapshot) -> reddb_file::PhysicalCatalogSnapshot {
    let mut stats_by_collection = BTreeMap::new();
    for (name, stat) in &catalog.stats_by_collection {
        stats_by_collection.insert(
            name.clone(),
            reddb_file::PhysicalCatalogCollectionStats {
                entities: stat.entities,
                cross_refs: stat.cross_refs,
                segments: stat.segments,
            },
        );
    }

    reddb_file::PhysicalCatalogSnapshot {
        name: catalog.name.clone(),
        total_entities: catalog.total_entities,
        total_collections: catalog.total_collections,
        updated_at_unix_ms: catalog
            .updated_at
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis(),
        stats_by_collection,
    }
}

fn catalog_from_persisted(
    catalog: reddb_file::PhysicalCatalogSnapshot,
) -> io::Result<CatalogSnapshot> {
    let stats_by_collection = catalog
        .stats_by_collection
        .into_iter()
        .map(|(name, stat)| {
            (
                name,
                CollectionStats {
                    entities: stat.entities,
                    cross_refs: stat.cross_refs,
                    segments: stat.segments,
                },
            )
        })
        .collect();

    Ok(CatalogSnapshot {
        name: catalog.name,
        total_entities: catalog.total_entities,
        total_collections: catalog.total_collections,
        stats_by_collection,
        updated_at: UNIX_EPOCH
            + std::time::Duration::from_millis(
                catalog.updated_at_unix_ms.try_into().unwrap_or(u64::MAX),
            ),
    })
}

pub(super) use reddb_engine::catalog::codec::*;

macro_rules! file_json_codec {
    ($to_fn:ident, $from_fn:ident, $ty:ty, $encode:path, $decode:path, $label:literal) => {
        pub(super) fn $to_fn(value: &$ty) -> JsonValue {
            file_json_to_server_json($encode(value).expect(concat!(
                "reddb-file must encode ",
                $label,
                " JSON"
            )))
        }

        pub(super) fn $from_fn(value: &JsonValue) -> io::Result<$ty> {
            $decode(&value.to_string_compact())
                .map_err(|err| invalid_data(format!(concat!("decode ", $label, ": {}"), err)))
        }
    };
}

file_json_codec!(
    superblock_to_json,
    superblock_from_json,
    SuperblockHeader,
    reddb_file::encode_physical_superblock_json,
    reddb_file::decode_physical_superblock_json,
    "physical superblock"
);

file_json_codec!(
    manifest_event_to_json,
    manifest_event_from_json,
    ManifestEvent,
    reddb_file::encode_physical_manifest_event_json,
    reddb_file::decode_physical_manifest_event_json,
    "physical manifest event"
);

fn file_json_to_server_json(json: String) -> JsonValue {
    crate::serde_json::from_str(&json).expect("reddb-file emitted JSON the server can parse")
}

file_json_codec!(
    snapshot_descriptor_to_json,
    snapshot_descriptor_from_json,
    SnapshotDescriptor,
    reddb_file::encode_physical_snapshot_descriptor_json,
    reddb_file::decode_physical_snapshot_descriptor_json,
    "physical snapshot descriptor"
);

pub(super) fn index_state_to_json(index: &PhysicalIndexState) -> JsonValue {
    file_json_to_server_json(
        reddb_file::encode_persisted_physical_index_state_json(&index_state_to_persisted(index))
            .expect("reddb-file must encode physical index state JSON"),
    )
}

pub(super) fn index_state_from_json(value: &JsonValue) -> io::Result<PhysicalIndexState> {
    let persisted =
        reddb_file::decode_persisted_physical_index_state_json(&value.to_string_compact())
            .map_err(|err| invalid_data(format!("decode physical index state: {err}")))?;
    Ok(PhysicalIndexState {
        name: persisted.name,
        kind: index_kind_from_str(&persisted.kind)?,
        collection: persisted.collection,
        enabled: persisted.enabled,
        entries: persisted.entries,
        estimated_memory_bytes: persisted.estimated_memory_bytes,
        last_refresh_ms: persisted.last_refresh_ms,
        backend: persisted.backend,
        artifact_kind: persisted.artifact_kind,
        artifact_root_page: persisted.artifact_root_page,
        artifact_checksum: persisted.artifact_checksum,
        build_state: persisted.build_state,
    })
}

fn index_state_to_persisted(index: &PhysicalIndexState) -> reddb_file::PersistedPhysicalIndexState {
    reddb_file::PersistedPhysicalIndexState {
        name: index.name.clone(),
        kind: index.kind.as_str().to_string(),
        collection: index.collection.clone(),
        enabled: index.enabled,
        entries: index.entries,
        estimated_memory_bytes: index.estimated_memory_bytes,
        last_refresh_ms: index.last_refresh_ms,
        backend: index.backend.clone(),
        artifact_kind: index.artifact_kind.clone(),
        artifact_root_page: index.artifact_root_page,
        artifact_checksum: index.artifact_checksum,
        build_state: index.build_state.clone(),
    }
}

file_json_codec!(
    graph_projection_to_json,
    graph_projection_from_json,
    PhysicalGraphProjection,
    reddb_file::encode_physical_graph_projection_json,
    reddb_file::decode_physical_graph_projection_json,
    "physical graph projection"
);

file_json_codec!(
    analytics_job_to_json,
    analytics_job_from_json,
    PhysicalAnalyticsJob,
    reddb_file::encode_physical_analytics_job_json,
    reddb_file::decode_physical_analytics_job_json,
    "physical analytics job"
);

file_json_codec!(
    tree_definition_to_json,
    tree_definition_from_json,
    PhysicalTreeDefinition,
    reddb_file::encode_physical_tree_definition_json,
    reddb_file::decode_physical_tree_definition_json,
    "physical tree definition"
);

pub(super) fn hypertable_to_json(hypertable: &PhysicalHypertable) -> JsonValue {
    file_json_to_server_json(
        reddb_file::encode_persisted_physical_hypertable_json(&hypertable_to_persisted(hypertable))
            .expect("reddb-file must encode physical hypertable JSON"),
    )
}

pub(super) fn hypertable_from_json(value: &JsonValue) -> io::Result<PhysicalHypertable> {
    let persisted =
        reddb_file::decode_persisted_physical_hypertable_json(&value.to_string_compact())
            .map_err(|err| invalid_data(format!("decode physical hypertable: {err}")))?;
    Ok(hypertable_from_persisted(persisted))
}

fn hypertable_to_persisted(
    hypertable: &PhysicalHypertable,
) -> reddb_file::PersistedPhysicalHypertable {
    reddb_file::PersistedPhysicalHypertable {
        name: hypertable.name.clone(),
        time_column: hypertable.time_column.clone(),
        chunk_interval_ns: hypertable.chunk_interval_ns,
        default_ttl_ns: hypertable.default_ttl_ns,
        chunks: hypertable
            .chunks
            .iter()
            .map(hypertable_chunk_to_persisted)
            .collect(),
    }
}

fn hypertable_from_persisted(
    hypertable: reddb_file::PersistedPhysicalHypertable,
) -> PhysicalHypertable {
    PhysicalHypertable {
        name: hypertable.name,
        time_column: hypertable.time_column,
        chunk_interval_ns: hypertable.chunk_interval_ns,
        default_ttl_ns: hypertable.default_ttl_ns,
        chunks: hypertable
            .chunks
            .into_iter()
            .map(hypertable_chunk_from_persisted)
            .collect(),
    }
}

fn hypertable_chunk_to_persisted(
    chunk: &PhysicalHypertableChunk,
) -> reddb_file::PersistedPhysicalHypertableChunk {
    reddb_file::PersistedPhysicalHypertableChunk {
        start_ns: chunk.start_ns,
        end_ns_exclusive: chunk.end_ns_exclusive,
        row_count: chunk.row_count,
        min_ts_ns: chunk.min_ts_ns,
        max_ts_ns: chunk.max_ts_ns,
        sealed: chunk.sealed,
        ttl_override_ns: chunk.ttl_override_ns,
        columnar_page: chunk
            .columnar_page
            .map(|loc| reddb_file::PhysicalPageLocation {
                page_id: loc.page_id,
                offset: loc.offset,
                length: loc.length,
            }),
        columnar_derived: chunk.columnar_derived,
    }
}

fn hypertable_chunk_from_persisted(
    chunk: reddb_file::PersistedPhysicalHypertableChunk,
) -> PhysicalHypertableChunk {
    let columnar_page = chunk
        .columnar_page
        .map(|loc| crate::storage::engine::PageLocation {
            page_id: loc.page_id,
            offset: loc.offset,
            length: loc.length,
        });
    PhysicalHypertableChunk {
        start_ns: chunk.start_ns,
        end_ns_exclusive: chunk.end_ns_exclusive,
        row_count: chunk.row_count,
        min_ts_ns: chunk.min_ts_ns,
        max_ts_ns: chunk.max_ts_ns,
        sealed: chunk.sealed,
        ttl_override_ns: chunk.ttl_override_ns,
        columnar_page,
        columnar_derived: chunk.columnar_derived,
    }
}

pub(super) fn index_kind_from_str(value: &str) -> io::Result<IndexKind> {
    match value {
        "btree" => Ok(IndexKind::BTree),
        "vector.hnsw" => Ok(IndexKind::VectorHnsw),
        "vector.inverted" => Ok(IndexKind::VectorInverted),
        "vector.turbo" => Ok(IndexKind::VectorTurbo),
        "graph.adjacency" => Ok(IndexKind::GraphAdjacency),
        "text.fulltext" => Ok(IndexKind::FullText),
        "document.pathvalue" => Ok(IndexKind::DocumentPathValue),
        "search.hybrid" => Ok(IndexKind::HybridSearch),
        other => Err(invalid_data(format!("unsupported index kind '{other}'"))),
    }
}

file_json_codec!(
    export_descriptor_to_json,
    export_descriptor_from_json,
    ExportDescriptor,
    reddb_file::encode_physical_export_descriptor_json,
    reddb_file::decode_physical_export_descriptor_json,
    "physical export descriptor"
);

#[cfg(test)]
mod tests {
    use super::*;

    fn hypertable_chunk_to_json(chunk: &PhysicalHypertableChunk) -> JsonValue {
        file_json_to_server_json(
            reddb_file::encode_persisted_physical_hypertable_chunk_json(
                &hypertable_chunk_to_persisted(chunk),
            )
            .expect("reddb-file must encode physical hypertable chunk JSON"),
        )
    }

    fn hypertable_chunk_from_json(value: &JsonValue) -> io::Result<PhysicalHypertableChunk> {
        let persisted =
            reddb_file::decode_persisted_physical_hypertable_chunk_json(&value.to_string_compact())
                .map_err(|err| invalid_data(format!("decode physical hypertable chunk: {err}")))?;
        Ok(hypertable_chunk_from_persisted(persisted))
    }

    fn minimal_contract_object(with_ctx_enabled: Option<bool>) -> JsonValue {
        let mut obj = crate::json!({
            "name": "docs",
            "declared_model": "table",
            "schema_mode": "dynamic",
            "origin": "explicit",
            "version": 1.0,
            "created_at_unix_ms": 0.0,
            "updated_at_unix_ms": 0.0,
            "default_ttl_ms": JsonValue::Null,
            "table_def": JsonValue::Null,
            "context_index_fields": JsonValue::Array(Vec::new()),
            "declared_columns": JsonValue::Array(Vec::new()),
            "timestamps_enabled": false,
        });
        if let Some(v) = with_ctx_enabled {
            obj["context_index_enabled"] = JsonValue::Bool(v);
        }
        obj
    }

    #[test]
    fn legacy_sidecar_missing_context_index_defaults_true() {
        let value = minimal_contract_object(None);
        let contract = collection_contract_from_json(&value).expect("decode");
        assert!(
            contract.context_index_enabled,
            "missing key must default to true to preserve pre-PR behavior on upgrade"
        );
    }

    #[test]
    fn explicit_context_index_false_is_respected() {
        let value = minimal_contract_object(Some(false));
        let contract = collection_contract_from_json(&value).expect("decode");
        assert!(!contract.context_index_enabled);
    }

    #[test]
    fn explicit_context_index_true_is_respected() {
        let value = minimal_contract_object(Some(true));
        let contract = collection_contract_from_json(&value).expect("decode");
        assert!(contract.context_index_enabled);
    }

    #[test]
    fn columnar_page_round_trips_through_chunk_json() {
        // The migration discriminant MUST survive the sidecar (PRD #850).
        let chunk = PhysicalHypertableChunk {
            start_ns: 10,
            end_ns_exclusive: 20,
            row_count: 3,
            min_ts_ns: 11,
            max_ts_ns: 19,
            sealed: true,
            ttl_override_ns: Some(99),
            columnar_page: Some(crate::storage::engine::PageLocation::new(7, 0, 1234)),
            columnar_derived: true,
        };
        let decoded =
            hypertable_chunk_from_json(&hypertable_chunk_to_json(&chunk)).expect("decode");
        assert_eq!(
            decoded.columnar_page,
            Some(crate::storage::engine::PageLocation::new(7, 0, 1234))
        );
        assert!(decoded.columnar_derived);
        assert!(decoded.sealed);
        assert_eq!(decoded.ttl_override_ns, Some(99));
    }

    #[test]
    fn legacy_chunk_without_columnar_page_decodes_none() {
        // A sidecar written before the feature lacks the key — a
        // row-stored chunk must never be mis-read as columnar.
        let obj = crate::json!({
            "start_ns": 0.0,
            "end_ns_exclusive": 1.0,
            "row_count": 0.0,
            "min_ts_ns": 0.0,
            "max_ts_ns": 0.0,
        });
        let decoded = hypertable_chunk_from_json(&obj).expect("decode");
        assert_eq!(decoded.columnar_page, None);
        assert!(!decoded.columnar_derived);
    }

    #[test]
    fn analytical_storage_round_trips_and_defaults_none() {
        // Absent key (legacy sidecar) → row engine (None).
        let contract = collection_contract_from_json(&minimal_contract_object(None)).expect("dec");
        assert!(contract.analytical_storage.is_none());

        // Present + columnar → preserved verbatim.
        let mut obj = minimal_contract_object(None);
        obj["analytical_storage"] = crate::json!({
            "columnar": true,
            "time_key": "ts",
            "order_by_key": "host",
        });
        let contract = collection_contract_from_json(&obj).expect("dec");
        let cfg = contract.analytical_storage.expect("present");
        assert!(cfg.columnar);
        assert_eq!(cfg.time_key, "ts");
        assert_eq!(cfg.order_by_key.as_deref(), Some("host"));
    }

    #[test]
    fn ai_policy_round_trips_and_defaults_none() {
        // Legacy sidecar lacking the key (issue #1271) → None, migration-safe.
        let contract = collection_contract_from_json(&minimal_contract_object(None)).expect("dec");
        assert!(contract.ai_policy.is_none());

        // A full policy survives encode → decode identical.
        let mut contract =
            collection_contract_from_json(&minimal_contract_object(None)).expect("dec");
        contract.ai_policy = Some(crate::catalog::AiPolicy {
            embed: Some(crate::catalog::EmbedPolicy {
                fields: vec!["title".to_string(), "body".to_string()],
                provider: "openai".to_string(),
                model: "text-embedding-3-small".to_string(),
            }),
            moderate: Some(crate::catalog::ModeratePolicy {
                fields: vec!["body".to_string()],
                provider: "openai".to_string(),
                model: "omni-moderation-latest".to_string(),
                sync_gate: true,
                degraded_mode: crate::catalog::ModerateDegradedMode::Closed,
                reject_action: crate::catalog::ModerateRejectAction::Redact,
                hard_delete_on_reject: true,
            }),
            vision: Some(crate::catalog::VisionPolicy {
                image_field: "photo".to_string(),
                output_kinds: vec!["caption".to_string()],
                provider: "openai".to_string(),
                model: "gpt-4o".to_string(),
            }),
        });

        let encoded = collection_contract_to_json(&contract);
        let decoded = collection_contract_from_json(&encoded).expect("decode round-trip");
        assert_eq!(decoded.ai_policy, contract.ai_policy);
    }
}
