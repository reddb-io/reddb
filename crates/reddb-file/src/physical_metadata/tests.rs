use super::*;

fn s(v: &str) -> String {
    v.to_string()
}

fn assert_json_roundtrip<T: PartialEq + std::fmt::Debug>(
    val: &T,
    enc: fn(&T) -> RdbFileResult<String>,
    dec: fn(&str) -> RdbFileResult<T>,
    must_contain: &[&str],
) -> String {
    let json = enc(val).unwrap();
    for needle in must_contain {
        assert!(json.contains(needle), "expected {needle:?} in {json}");
    }
    assert_eq!(dec(&json).unwrap(), *val);
    json
}

#[test]
fn imported_sidecar_cleanup_preserves_database_and_unrecognized_files() {
    let directory = tempfile::tempdir().unwrap();
    let data = directory.path().join("data.rdb");
    let preserved = [
        data.clone(),
        crate::layout::unified_wal_path(&data),
        directory.path().join("data.rdb.meta.rdbx.seq-backup"),
        directory.path().join("other.rdb.meta.rdbx"),
    ];
    let retired = [
        crate::layout::physical_metadata_binary_path(&data),
        crate::layout::physical_metadata_json_path(&data),
        crate::layout::physical_metadata_journal_path(&data, 7),
    ];
    for path in &preserved {
        fs::write(path, b"preserve").unwrap();
    }
    for path in &retired {
        fs::write(path, b"imported").unwrap();
    }
    for _ in 0..2 {
        remove_imported_physical_metadata_sidecars(&data).unwrap();
        for path in &retired {
            assert!(!path.exists());
        }
        for path in &preserved {
            assert_eq!(fs::read(path).unwrap(), b"preserve");
        }
    }
}

#[test]
fn physical_metadata_documents_validate_json_before_publish_and_decode() {
    assert!(encode_physical_metadata_json_document(r#"{"ok":true}"#).is_ok());
    assert!(encode_physical_metadata_binary_document(r#"{"ok":true}"#).is_ok());
    assert!(encode_physical_metadata_json_document("{").is_err());
    assert!(encode_physical_metadata_binary_document("{").is_err());
    assert_eq!(
        decode_physical_metadata_document(br#"{"sequence":1}"#).unwrap(),
        r#"{"sequence":1}"#
    );
    assert!(decode_physical_metadata_document(b"not-json").is_err());
}

#[test]
fn physical_metadata_journal_paths_are_listed_and_pruned_by_file_contract() {
    let dir = tempfile::tempdir().unwrap();
    let data_path = dir.path().join("main.rdb");
    for sequence in [1, 2, 3] {
        fs::write(
            crate::layout::physical_metadata_journal_path(&data_path, sequence),
            b"{}",
        )
        .unwrap();
    }
    let ignored = dir.path().join("main.rdb.meta.rdbx.not-a-journal");
    fs::write(&ignored, b"{}").unwrap();

    let paths = list_physical_metadata_journal_paths(&data_path).unwrap();
    assert_eq!(paths.len(), 3);
    assert!(paths[0].ends_with("main.rdb.meta.rdbx.seq-00000000000000000001"));

    prune_physical_metadata_journal_paths(&data_path, 1).unwrap();
    let paths = list_physical_metadata_journal_paths(&data_path).unwrap();
    assert_eq!(paths.len(), 1);
    assert!(paths[0].ends_with("main.rdb.meta.rdbx.seq-00000000000000000003"));
    assert!(ignored.exists());
}

/// #2376: a plain truncate-then-write let a concurrent reader observe an
/// empty or half-written document. Saves must publish atomically.
#[test]
fn physical_metadata_saves_are_atomic_for_concurrent_readers() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;

    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("main.rdb");
    let binary_path = crate::layout::physical_metadata_binary_path(&data);
    let json_path = crate::layout::physical_metadata_json_path(&data);
    let small = r#"{"sequence":1}"#.to_string();
    let large = format!(r#"{{"sequence":2,"pad":"{}"}}"#, "x".repeat(256 * 1024));
    write_physical_metadata_binary_document(&binary_path, &small).unwrap();
    write_physical_metadata_json_document(&json_path, &small).unwrap();

    let stop = Arc::new(AtomicBool::new(false));
    let readers: Vec<_> = [binary_path.clone(), json_path.clone()]
        .into_iter()
        .map(|path| {
            let stop = Arc::clone(&stop);
            std::thread::spawn(move || {
                let mut torn = 0usize;
                while !stop.load(Ordering::Acquire) {
                    if read_physical_metadata_document(&path).is_err() {
                        torn += 1;
                    }
                }
                torn
            })
        })
        .collect();
    for i in 0..200 {
        let document = if i % 2 == 0 { &large } else { &small };
        write_physical_metadata_binary_document(&binary_path, document).unwrap();
        write_physical_metadata_json_document(&json_path, document).unwrap();
    }
    stop.store(true, Ordering::Release);
    let torn_reads: usize = readers
        .into_iter()
        .map(|r| r.join().expect("reader thread"))
        .sum();
    assert_eq!(torn_reads, 0, "readers observed a torn metadata document");

    let mut leftovers: Vec<_> = fs::read_dir(dir.path())
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    leftovers.sort();
    assert_eq!(
        leftovers,
        vec![s("main.rdb.meta.json"), s("main.rdb.meta.rdbx")],
        "no temporary file may outlive a save"
    );
}

#[test]
fn physical_metadata_document_root_envelope_round_trips() {
    let document = PhysicalMetadataDocumentEnvelope {
        protocol_version: s(PHYSICAL_METADATA_PROTOCOL_VERSION),
        generated_at_unix_ms: 123,
        last_loaded_from: Some(s("binary")),
        last_healed_at_unix_ms: Some(456),
        manifest_json: s(r#"{"format_version":2}"#),
        catalog_json: s(r#"{"total_collections":1}"#),
        manifest_events_json: vec![s(r#"{"kind":"checkpoint"}"#)],
        indexes_json: vec![s(r#"{"name":"idx"}"#)],
        graph_projections_json: vec![s(r#"{"name":"graph"}"#)],
        analytics_jobs_json: vec![s(r#"{"id":"job"}"#)],
        tree_definitions_json: vec![s(r#"{"name":"tree"}"#)],
        pg_publication_names: vec!["flights".into()],
        collection_ttl_defaults_ms: BTreeMap::from([(s("events"), 86_400_000)]),
        collection_contracts_json: vec![s(r#"{"name":"events"}"#)],
        hypertables_json: vec![s(r#"{"name":"metrics"}"#)],
        exports_json: vec![s(r#"{"name":"dump"}"#)],
        superblock_json: s(r#"{"sequence":"9"}"#),
        snapshots_json: vec![s(r#"{"snapshot_id":"9"}"#)],
    };

    let json = encode_physical_metadata_document_root_json(&document, false).unwrap();
    for key in [
        "\"protocol_version\"",
        "\"manifest_events\"",
        "\"collection_ttl_defaults_ms\"",
    ] {
        assert!(json.contains(key));
    }
    let decoded = decode_physical_metadata_document_root_json(&json).unwrap();
    assert_eq!(decoded.protocol_version, document.protocol_version);
    assert_eq!(decoded.generated_at_unix_ms, 123);
    assert_eq!(decoded.last_loaded_from.as_deref(), Some("binary"));
    assert_eq!(decoded.last_healed_at_unix_ms, Some(456));
    assert_eq!(decoded.manifest_events_json.len(), 1);
    assert_eq!(
        decoded.collection_ttl_defaults_ms.get("events"),
        Some(&86_400_000)
    );
    assert_eq!(decoded.snapshots_json.len(), 1);
}

#[test]
fn physical_schema_catalog_storage_subscription_and_view_round_trip() {
    let manifest = PhysicalSchemaManifest {
        format_version: 9,
        created_at_unix_ms: 123,
        updated_at_unix_ms: 456,
        collection_count: 7,
        options: PhysicalSchemaOptions {
            mode: s("persistent"),
            data_path: Some(s("/var/lib/reddb/main.rdb")),
            read_only: false,
            create_if_missing: true,
            verify_checksums: true,
            durability_mode: Some(s("wal_durable_grouped")),
            group_commit_window_ms: Some(8),
            group_commit_max_statements: Some(9),
            group_commit_max_wal_bytes: Some(10),
            auto_checkpoint_pages: 11,
            cache_pages: 12,
            snapshot_retention: Some(13),
            export_retention: Some(14),
            force_create: false,
            capabilities: vec![s("table"), s("graph")],
            metadata: BTreeMap::from([(s("owner"), s("ops"))]),
        },
    };
    assert_json_roundtrip(
        &manifest,
        encode_physical_schema_manifest_json,
        decode_physical_schema_manifest_json,
        &["\"capabilities\"", "\"group_commit_window_ms\""],
    );

    let catalog = PhysicalCatalogSnapshot {
        name: s("main"),
        total_entities: 10,
        total_collections: 1,
        updated_at_unix_ms: 123,
        stats_by_collection: BTreeMap::from([(
            s("events"),
            PhysicalCatalogCollectionStats {
                entities: 10,
                cross_refs: 2,
                segments: 1,
            },
        )]),
    };
    assert_json_roundtrip(
        &catalog,
        encode_physical_catalog_snapshot_json,
        decode_physical_catalog_snapshot_json,
        &["\"stats_by_collection\""],
    );

    let storage = PhysicalAnalyticalStorageConfig {
        columnar: true,
        time_key: s("ts"),
        order_by_key: Some(s("tenant_id")),
    };
    assert_json_roundtrip(
        &storage,
        encode_physical_analytical_storage_json,
        decode_physical_analytical_storage_json,
        &["\"columnar\""],
    );

    let subscription = PhysicalSubscriptionDescriptor {
        name: s("audit"),
        source: s("events"),
        target_queue: s("audit_queue"),
        ops_filter: vec![s("insert"), s("delete")],
        where_filter: Some(s("tenant_id = current_tenant()")),
        redact_fields: vec![s("secret")],
        enabled: true,
        all_tenants: false,
    };
    assert_json_roundtrip(
        &subscription,
        encode_physical_subscription_descriptor_json,
        decode_physical_subscription_descriptor_json,
        &["\"target_queue\""],
    );

    let view = PhysicalAnalyticsViewDescriptor {
        output: s("communities"),
        algorithm: Some(s("louvain")),
        resolution: Some(1.25),
        max_iterations: Some(42),
        tolerance: Some(0.0001),
    };
    assert_json_roundtrip(
        &view,
        encode_physical_analytics_view_descriptor_json,
        decode_physical_analytics_view_descriptor_json,
        &["\"max_iterations\""],
    );
}

#[test]
fn physical_column_and_collection_contracts_round_trip() {
    let column = PhysicalDeclaredColumnContract {
        name: s("amount"),
        description: Some(s("Monetary amount")),
        description_generated: true,
        data_type: s("DECIMAL(12, 2)"),
        sql_type: Some(PhysicalSqlTypeName {
            name: s("DECIMAL"),
            modifiers: vec![
                PhysicalTypeModifier::Number(12),
                PhysicalTypeModifier::Type(Box::new(PhysicalSqlTypeName {
                    name: s("VARCHAR"),
                    modifiers: vec![PhysicalTypeModifier::Number(32)],
                })),
            ],
        }),
        not_null: true,
        default: Some(s("0")),
        compress: Some(3),
        enum_variants: vec![s("pending"), s("paid")],
        array_element: Some(s("TEXT")),
        decimal_precision: Some(12),
        ..Default::default()
    };
    assert_json_roundtrip(
        &column,
        encode_physical_declared_column_contract_json,
        decode_physical_declared_column_contract_json,
        &["\"enum_variants\""],
    );

    let expr_col = PhysicalDeclaredColumnContract {
        name: "total".into(),
        data_type: "INTEGER".into(),
        generated: Some("price * quantity".into()),
        check: Some("total < 100".into()),
        ..Default::default()
    };
    let encoded = assert_json_roundtrip(
        &expr_col,
        encode_physical_declared_column_contract_json,
        decode_physical_declared_column_contract_json,
        &[],
    );
    let mut legacy: serde_json::Value = serde_json::from_str(&encoded).unwrap();
    for key in ["generated", "check"] {
        legacy.as_object_mut().unwrap().remove(key);
    }
    let decoded = decode_physical_declared_column_contract_json(&legacy.to_string()).unwrap();
    assert!(decoded.generated.is_none() && decoded.check.is_none());

    let contract = PhysicalCollectionContract {
        name: s("orders"),
        description: Some(s("Customer orders")),
        declared_model: s("table"),
        schema_mode: s("strict"),
        origin: s("explicit"),
        version: 7,
        created_at_unix_ms: 100,
        updated_at_unix_ms: 200,
        default_ttl_ms: Some(30_000),
        vector_dimension: Some(128),
        vector_metric: Some(s("cosine")),
        context_index_fields: vec![s("body")],
        declared_columns: vec![PhysicalDeclaredColumnContract {
            name: s("id"),
            description: Some(s("Order identifier")),
            description_generated: true,
            data_type: s("UUID"),
            sql_type: Some(PhysicalSqlTypeName {
                name: s("UUID"),
                modifiers: Vec::new(),
            }),
            not_null: true,
            unique: true,
            primary_key: true,
            ..Default::default()
        }],
        table_def_hex: Some(s("00ff")),
        timestamps_enabled: true,
        context_index_enabled: false,
        metrics_raw_retention_ms: Some(60_000),
        metrics_rollup_policies: vec![s("1m")],
        metrics_tenant_identity: Some(s("tenant_id")),
        metrics_namespace: Some(s("default")),
        append_only: true,
        subscriptions: vec![PhysicalSubscriptionDescriptor {
            name: s("audit"),
            source: s("orders"),
            target_queue: s("audit_queue"),
            ops_filter: vec![s("insert")],
            enabled: true,
            ..Default::default()
        }],
        analytics_config: vec![PhysicalAnalyticsViewDescriptor {
            output: s("centrality"),
            algorithm: Some(s("pagerank")),
            max_iterations: Some(20),
            tolerance: Some(0.01),
            ..Default::default()
        }],
        session_key: Some(s("session_id")),
        session_gap_ms: Some(10_000),
        retention_duration_ms: Some(86_400_000),
        analytical_storage: Some(PhysicalAnalyticalStorageConfig {
            columnar: true,
            time_key: s("ts"),
            order_by_key: Some(s("id")),
        }),
        ..Default::default()
    };
    let json = assert_json_roundtrip(
        &contract,
        encode_physical_collection_contract_json,
        decode_physical_collection_contract_json,
        &["\"context_index_enabled\""],
    );
    let mut legacy: serde_json::Value = serde_json::from_str(&json).unwrap();
    for key in ["description", "description_generated"] {
        legacy.as_object_mut().unwrap().remove(key);
    }
    let decoded = decode_physical_collection_contract_json(&legacy.to_string()).unwrap();
    assert_eq!(decoded.description, None);
    assert!(!decoded.description_generated);
}

#[test]
fn physical_collection_contract_with_ai_policy_round_trips() {
    let base = PhysicalCollectionContract {
        name: s("posts"),
        declared_model: s("table"),
        schema_mode: s("strict"),
        origin: s("explicit"),
        version: 1,
        created_at_unix_ms: 1,
        updated_at_unix_ms: 2,
        ..Default::default()
    };
    let with_ai = PhysicalCollectionContract {
        ai_policy: Some(PhysicalAiPolicy {
            embed: Some(PhysicalAiEmbedPolicy {
                fields: vec![s("title"), s("body")],
                provider: s("openai"),
                model: s("text-embedding-3-small"),
            }),
            moderate: Some(PhysicalAiModeratePolicy {
                fields: vec![s("body")],
                provider: s("openai"),
                model: s("omni-moderation-latest"),
                sync_gate: true,
                degraded_mode: s("closed"),
                reject_action: s("flag"),
                hard_delete_on_reject: true,
            }),
            vision: Some(PhysicalAiVisionPolicy {
                image_field: s("photo"),
                output_kinds: vec![s("caption"), s("tags")],
                provider: s("openai"),
                model: s("gpt-4o"),
            }),
        }),
        ..base.clone()
    };
    assert_json_roundtrip(
        &with_ai,
        encode_physical_collection_contract_json,
        decode_physical_collection_contract_json,
        &["\"hard_delete_on_reject\""],
    );
    let bare = PhysicalCollectionContract {
        ai_policy: Some(PhysicalAiPolicy::default()),
        ..base
    };
    assert_json_roundtrip(
        &bare,
        encode_physical_collection_contract_json,
        decode_physical_collection_contract_json,
        &[],
    );
}

#[test]
fn physical_metadata_core_contracts_round_trip() {
    let superblock = SuperblockHeader {
        format_version: 2,
        sequence: u64::MAX,
        copies: 4,
        manifest: ManifestPointers {
            oldest: BlockReference {
                index: 1,
                checksum: u128::MAX,
            },
            newest: BlockReference {
                index: 2,
                checksum: 99,
            },
        },
        free_set: BlockReference {
            index: 3,
            checksum: 100,
        },
        collection_roots: BTreeMap::from([(s("docs"), 42)]),
    };
    let json = encode_physical_superblock_json(&superblock).unwrap();
    assert!(json.contains(&format!("\"sequence\":\"{}\"", u64::MAX)));
    assert!(json.contains(&format!("\"checksum\":\"{}\"", u128::MAX)));
    assert_eq!(
        decode_physical_superblock_json(&json)
            .unwrap()
            .manifest
            .oldest
            .checksum,
        u128::MAX
    );

    let event = ManifestEvent {
        collection: s("docs"),
        object_key: s("a"),
        kind: ManifestEventKind::Checkpoint,
        block: BlockReference {
            index: 7,
            checksum: 8,
        },
        snapshot_min: 9,
        snapshot_max: Some(10),
    };
    let decoded =
        decode_physical_manifest_event_json(&encode_physical_manifest_event_json(&event).unwrap())
            .unwrap();
    assert_eq!(
        (
            decoded.collection.as_str(),
            decoded.kind,
            decoded.snapshot_max
        ),
        ("docs", ManifestEventKind::Checkpoint, Some(10))
    );

    let reference = physical_manifest_block_reference(7, 9);
    assert_eq!(
        (reference.index, reference.checksum),
        (7, ((7u128) << 64) | 9u128)
    );
    assert_eq!(physical_superblock_object_key(9), "superblock:9");
    let checkpoint = physical_superblock_checkpoint_event(9);
    assert_eq!(
        (
            checkpoint.collection.as_str(),
            checkpoint.object_key.as_str(),
            checkpoint.kind,
            checkpoint.block
        ),
        (
            PHYSICAL_SYSTEM_COLLECTION,
            "superblock:9",
            ManifestEventKind::Checkpoint,
            physical_manifest_block_reference(9, 9)
        )
    );

    let snapshot = SnapshotDescriptor {
        snapshot_id: 11,
        created_at_unix_ms: 12,
        superblock_sequence: 13,
        collection_count: 14,
        total_entities: 15,
    };
    assert_eq!(
        decode_physical_snapshot_descriptor_json(
            &encode_physical_snapshot_descriptor_json(&snapshot).unwrap()
        )
        .unwrap()
        .snapshot_id,
        11
    );

    let export = ExportDescriptor {
        name: s("daily"),
        created_at_unix_ms: 16,
        snapshot_id: Some(17),
        superblock_sequence: 18,
        data_path: s("data.rdb"),
        metadata_path: s("data.meta.rdbx"),
        collection_count: 19,
        total_entities: 20,
    };
    let decoded_export = decode_physical_export_descriptor_json(
        &encode_physical_export_descriptor_json(&export).unwrap(),
    )
    .unwrap();
    assert_eq!(
        (decoded_export.name.as_str(), decoded_export.snapshot_id),
        ("daily", Some(17))
    );

    let projection = PhysicalGraphProjection {
        name: s("g"),
        created_at_unix_ms: 21,
        updated_at_unix_ms: 22,
        state: s("ready"),
        source: s("docs"),
        node_labels: vec![s("Person")],
        node_types: vec![s("person")],
        edge_labels: vec![s("KNOWS")],
        last_materialized_sequence: Some(23),
    };
    let decoded_proj = decode_physical_graph_projection_json(
        &encode_physical_graph_projection_json(&projection).unwrap(),
    )
    .unwrap();
    assert_eq!(decoded_proj.node_labels, vec!["Person"]);
    assert_eq!(decoded_proj.last_materialized_sequence, Some(23));

    let job = PhysicalAnalyticsJob {
        id: s("job"),
        kind: s("materialize"),
        state: s("queued"),
        projection: Some(s("g")),
        created_at_unix_ms: 24,
        updated_at_unix_ms: 25,
        last_run_sequence: Some(26),
        metadata: BTreeMap::from([(s("k"), s("v"))]),
    };
    let decoded_job =
        decode_physical_analytics_job_json(&encode_physical_analytics_job_json(&job).unwrap())
            .unwrap();
    assert_eq!(decoded_job.projection.as_deref(), Some("g"));
    assert_eq!(decoded_job.metadata.get("k").map(String::as_str), Some("v"));

    let tree = PhysicalTreeDefinition {
        collection: s("docs"),
        name: s("comments"),
        root_id: 27,
        default_max_children: 28,
        ordered_children: true,
        ownership: s("owned"),
        auto_fix_mode: s("conservative"),
        created_at_unix_ms: 29,
        updated_at_unix_ms: 30,
    };
    let decoded_tree =
        decode_physical_tree_definition_json(&encode_physical_tree_definition_json(&tree).unwrap())
            .unwrap();
    assert_eq!(
        (decoded_tree.root_id, decoded_tree.ordered_children),
        (27, true)
    );

    let index = PersistedPhysicalIndexState {
        name: s("idx_docs"),
        kind: s("btree"),
        collection: Some(s("docs")),
        enabled: true,
        entries: 31,
        estimated_memory_bytes: 32,
        last_refresh_ms: Some(33),
        backend: s("native"),
        artifact_kind: Some(s("btree")),
        artifact_root_page: Some(34),
        artifact_checksum: Some(35),
        build_state: s("ready"),
    };
    let decoded_idx = decode_persisted_physical_index_state_json(
        &encode_persisted_physical_index_state_json(&index).unwrap(),
    )
    .unwrap();
    assert_eq!(
        (decoded_idx.kind.as_str(), decoded_idx.artifact_checksum),
        ("btree", Some(35))
    );

    let hypertable = PersistedPhysicalHypertable {
        name: s("metrics"),
        time_column: s("ts"),
        chunk_interval_ns: 36,
        default_ttl_ns: Some(37),
        chunks: vec![PersistedPhysicalHypertableChunk {
            start_ns: 38,
            end_ns_exclusive: 39,
            row_count: 40,
            min_ts_ns: 41,
            max_ts_ns: 42,
            sealed: true,
            ttl_override_ns: Some(43),
            columnar_page: Some(PhysicalPageLocation {
                page_id: 44,
                offset: 45,
                length: 46,
            }),
            columnar_derived: true,
        }],
    };
    let decoded_ht = decode_persisted_physical_hypertable_json(
        &encode_persisted_physical_hypertable_json(&hypertable).unwrap(),
    )
    .unwrap();
    assert_eq!(decoded_ht.name, "metrics");
    assert_eq!(
        decoded_ht.chunks[0].columnar_page,
        Some(PhysicalPageLocation {
            page_id: 44,
            offset: 45,
            length: 46
        })
    );
    assert!(decoded_ht.chunks[0].columnar_derived);
}
