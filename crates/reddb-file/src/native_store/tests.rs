use super::*;
use crate::physical_metadata::BlockReference;

fn s(v: &str) -> String {
    v.to_string()
}

fn manifest_event(
    collection: &str,
    object_key: &str,
    kind: ManifestEventKind,
    index: u64,
    checksum: u128,
    snapshot_min: u64,
    snapshot_max: Option<u64>,
) -> ManifestEvent {
    ManifestEvent {
        collection: s(collection),
        object_key: s(object_key),
        kind,
        block: BlockReference { index, checksum },
        snapshot_min,
        snapshot_max,
    }
}

fn assert_page_roundtrip<T: PartialEq + std::fmt::Debug>(
    val: &T,
    enc: fn(&T) -> Vec<u8>,
    dec: fn(&[u8]) -> RdbFileResult<T>,
) -> Vec<u8> {
    let bytes = enc(val);
    assert_eq!(dec(&bytes).unwrap(), *val);
    assert!(dec(b"NOPE").is_err());
    bytes
}

#[test]
fn ownership_epoch_is_optional_for_legacy_and_strict_when_present() {
    let mut legacy_pos = 0;
    assert_eq!(
        decode_native_paged_ownership_epoch(&[0; 16], &mut legacy_pos).unwrap(),
        None
    );
    assert_eq!(legacy_pos, 0);
    let mut bytes = Vec::new();
    encode_native_paged_ownership_epoch(&mut bytes, 42).unwrap();
    let mut pos = 0;
    assert_eq!(
        decode_native_paged_ownership_epoch(&bytes, &mut pos).unwrap(),
        Some(42)
    );
    assert_eq!(pos, bytes.len());
    for length in 4..bytes.len() {
        assert!(decode_native_paged_ownership_epoch(&bytes[..length], &mut 0).is_err());
    }
    assert!(encode_native_paged_ownership_epoch(&mut Vec::new(), 0).is_err());
    bytes[4..].fill(0);
    assert!(decode_native_paged_ownership_epoch(&bytes, &mut 0).is_err());
}

#[test]
fn retirement_extension_accepts_legacy_padding_and_roundtrips() {
    let mut pos = 0;
    assert!(decode_native_paged_retired_trees(&[0; 32], &mut pos)
        .expect("legacy")
        .is_empty());
    assert_eq!(pos, 0);
    let mut bytes = Vec::new();
    encode_native_paged_retired_trees(&mut bytes, &[70, 90]).expect("encode");
    bytes.resize(32, 0);
    assert_eq!(
        decode_native_paged_retired_trees(&bytes, &mut pos).expect("decode"),
        [70, 90]
    );
    assert_eq!(pos, 16);
}

#[test]
fn retirement_extension_rejects_truncation_duplicates_and_zero_roots() {
    let mut valid = Vec::new();
    encode_native_paged_retired_trees(&mut valid, &[70, 90]).expect("encode");
    for length in 4..valid.len() {
        assert!(decode_native_paged_retired_trees(&valid[..length], &mut 0).is_err());
    }
    let mut duplicate = Vec::new();
    encode_native_paged_retired_trees(&mut duplicate, &[70, 70]).expect("encode duplicate");
    assert!(decode_native_paged_retired_trees(&duplicate, &mut 0).is_err());
    valid[8..12].copy_from_slice(&0u32.to_le_bytes());
    assert!(decode_native_paged_retired_trees(&valid, &mut 0).is_err());
}

#[test]
fn native_store_dump_header_and_crc_footer_are_canonical() {
    let mut bytes = encode_native_store_header(STORE_VERSION_CURRENT);
    bytes.extend_from_slice(b"payload");
    append_native_store_crc32_footer(&mut bytes);
    let mut corrupt = bytes.clone();

    let version = decode_native_store_header(&bytes).unwrap();
    assert_eq!(version, STORE_VERSION_CURRENT);
    let original_len = bytes.len();
    verify_native_store_crc32_footer(&mut bytes, version).unwrap();
    assert_eq!(bytes.len(), original_len - 4);
    assert_eq!(&bytes[0..4], STORE_MAGIC);
    assert_eq!(&bytes[8..], b"payload");

    corrupt[8] ^= 0xff;
    assert!(verify_native_store_crc32_footer(&mut corrupt, STORE_VERSION_CURRENT).is_err());
}

#[test]
fn native_store_magic_matcher_is_canonical() {
    assert!(native_store_magic_matches(b"RDSTpayload"));
    assert!(!native_store_magic_matches(b"RDS"));
    assert!(!native_store_magic_matches(b"NOPEpayload"));
}

#[test]
fn native_entity_record_frame_round_trips_and_validates() {
    let encoded = encode_native_entity_record_frame(b"entity", Some(b"metadata"));
    let decoded = decode_native_entity_record_frame(&encoded)
        .expect("decode frame")
        .expect("entity record frame");
    assert_eq!(
        (decoded.entity, decoded.metadata),
        (&b"entity"[..], &b"metadata"[..])
    );

    let mut truncated = encoded;
    truncated.pop();
    assert!(decode_native_entity_record_frame(&truncated).is_err());

    let no_meta = encode_native_entity_record_frame(b"entity", None);
    let decoded = decode_native_entity_record_frame(&no_meta)
        .expect("decode frame")
        .expect("entity record frame");
    assert_eq!(
        (decoded.entity, decoded.metadata),
        (&b"entity"[..], &b""[..])
    );
    assert!(decode_native_entity_record_frame(b"legacy-entity")
        .expect("decode legacy")
        .is_none());
}

#[test]
fn native_metadata_overflow_headers_round_trip_and_reject_short() {
    let hdr = NativeMetadataOverflowHeader {
        format_version: 9,
        total_payload_bytes: 1024,
        next_overflow_page_id: 42,
    };
    let mut page1 = [0u8; METADATA_OVERFLOW_HEADER_BYTES];
    encode_native_metadata_overflow_header(&mut page1, hdr).expect("encode page1 header");
    assert_eq!(
        decode_native_metadata_overflow_header(&page1)
            .expect("decode page1 header")
            .expect("overflow header"),
        hdr
    );
    assert!(decode_native_metadata_overflow_header(b"RDM2payload")
        .expect("decode non-overflow")
        .is_none());

    let cont = NativeMetadataOverflowContinuationHeader {
        next_overflow_page_id: 77,
        chunk_bytes: 2048,
    };
    let mut continuation = [0u8; METADATA_OVERFLOW_CONTINUATION_HEADER_BYTES];
    encode_native_metadata_overflow_continuation_header(&mut continuation, cont)
        .expect("encode continuation header");
    assert_eq!(
        decode_native_metadata_overflow_continuation_header(&continuation)
            .expect("decode continuation header"),
        cont
    );

    let mut short = [0u8; METADATA_OVERFLOW_HEADER_BYTES - 1];
    assert!(encode_native_metadata_overflow_header(
        &mut short,
        NativeMetadataOverflowHeader {
            format_version: 1,
            total_payload_bytes: 2,
            next_overflow_page_id: 3,
        },
    )
    .is_err());
    assert!(decode_native_metadata_overflow_header(b"RDM3short").is_err());
    assert!(decode_native_metadata_overflow_header(b"NOPE")
        .unwrap()
        .is_none());

    let mut short_cont = [0u8; METADATA_OVERFLOW_CONTINUATION_HEADER_BYTES - 1];
    assert!(encode_native_metadata_overflow_continuation_header(
        &mut short_cont,
        NativeMetadataOverflowContinuationHeader {
            next_overflow_page_id: 1,
            chunk_bytes: 2,
        },
    )
    .is_err());
    assert!(decode_native_metadata_overflow_continuation_header(&short_cont).is_err());
}

#[test]
fn native_paged_metadata_header_round_trips_and_skips_legacy_payloads() {
    let hdr = NativePagedMetadataHeader {
        format_version: 9,
        collection_count: 200,
    };
    let mut bytes = Vec::new();
    encode_native_paged_metadata_header(&mut bytes, hdr);
    assert_eq!(
        decode_native_paged_metadata_header(&bytes)
            .expect("decode header")
            .expect("metadata header"),
        hdr
    );
    assert!(decode_native_paged_metadata_header(&123u32.to_le_bytes())
        .expect("decode legacy")
        .is_none());
    assert!(decode_native_paged_metadata_header(b"RDM2").is_err());
}

#[test]
fn catalog_epoch_is_decoded_without_following_roots() {
    for legacy in [false, true] {
        let mut bytes = Vec::new();
        if legacy {
            bytes.extend_from_slice(&1_u32.to_le_bytes());
        } else {
            encode_native_paged_metadata_header(
                &mut bytes,
                NativePagedMetadataHeader {
                    format_version: STORE_VERSION_CURRENT,
                    collection_count: 1,
                },
            );
        }
        encode_native_paged_collection_root(&mut bytes, "rows", 42);
        let roots_end = bytes.len();
        assert_eq!(
            decode_native_paged_catalog_ownership_epoch(&bytes).expect("legacy catalog"),
            None
        );
        bytes.extend_from_slice(&1_u32.to_le_bytes());
        encode_native_paged_cross_ref(&mut bytes, 10, 20, 3, "rows");
        encode_native_paged_retired_trees(&mut bytes, &[43]).expect("retired roots");
        encode_native_paged_deferred_pages(&mut bytes, &[44, 45]).expect("deferred pages");
        let epoch_start = bytes.len();
        encode_native_paged_ownership_epoch(&mut bytes, 67).expect("epoch");
        assert_eq!(
            decode_native_paged_catalog_ownership_epoch(&bytes).expect("epoch without pages"),
            Some(67)
        );
        for end in (roots_end + 1..roots_end + 4).chain(epoch_start + 4..bytes.len()) {
            assert!(decode_native_paged_catalog_ownership_epoch(&bytes[..end]).is_err());
        }
        bytes[epoch_start + 4..].fill(0);
        assert!(decode_native_paged_catalog_ownership_epoch(&bytes).is_err());
    }
}

#[test]
fn native_paged_primitives_round_trip_and_reject_truncation() {
    let mut bytes = Vec::new();
    encode_native_len_prefixed_str(&mut bytes, "collection");
    encode_native_len_prefixed_bytes(&mut bytes, b"\0payload");
    let mut pos = 0;
    assert_eq!(
        decode_native_len_prefixed_string(&bytes, &mut pos).unwrap(),
        "collection"
    );
    assert_eq!(
        decode_native_len_prefixed_bytes(&bytes, &mut pos).unwrap(),
        b"\0payload"
    );
    assert_eq!(pos, bytes.len());
    bytes.pop();
    let mut pos = 0;
    decode_native_len_prefixed_string(&bytes, &mut pos).unwrap();
    assert!(decode_native_len_prefixed_bytes(&bytes, &mut pos).is_err());

    let mut root_bytes = Vec::new();
    encode_native_paged_collection_root(&mut root_bytes, "events", 42);
    let mut pos = 0;
    assert_eq!(
        decode_native_paged_collection_root(&root_bytes, &mut pos).unwrap(),
        NativePagedCollectionRoot {
            collection: s("events"),
            root_page: 42
        }
    );
    assert_eq!(pos, root_bytes.len());
    root_bytes.pop();
    assert!(decode_native_paged_collection_root(&root_bytes, &mut 0).is_err());

    let mut xref_bytes = Vec::new();
    encode_native_paged_cross_ref(&mut xref_bytes, 10, 20, 3, "accounts");
    let mut pos = 0;
    assert_eq!(
        decode_native_paged_cross_ref(&xref_bytes, &mut pos).unwrap(),
        NativePagedCrossRef {
            source_id: 10,
            target_id: 20,
            ref_type: 3,
            target_collection: s("accounts"),
        }
    );
    assert_eq!(pos, xref_bytes.len());
    xref_bytes.pop();
    assert!(decode_native_paged_cross_ref(&xref_bytes, &mut 0).is_err());
}

#[test]
fn native_dump_envelope_round_trips() {
    let mut bytes = Vec::new();
    encode_native_dump_count(&mut bytes, 1);
    encode_native_dump_collection_header(&mut bytes, "users", 2);
    encode_native_dump_entity_record(&mut bytes, b"entity-a");
    encode_native_dump_entity_record(&mut bytes, b"entity-b");
    encode_native_dump_count(&mut bytes, 1);
    encode_native_dump_cross_ref(&mut bytes, 10, 20, 4, "accounts");

    let mut pos = 0;
    assert_eq!(decode_native_dump_count(&bytes, &mut pos).unwrap(), 1);
    assert_eq!(
        decode_native_dump_collection_header(&bytes, &mut pos).unwrap(),
        NativeDumpCollectionHeader {
            name: s("users"),
            entity_count: 2
        }
    );
    assert_eq!(
        decode_native_dump_entity_record(&bytes, &mut pos).unwrap(),
        b"entity-a"
    );
    assert_eq!(
        decode_native_dump_entity_record(&bytes, &mut pos).unwrap(),
        b"entity-b"
    );
    assert_eq!(decode_native_dump_count(&bytes, &mut pos).unwrap(), 1);
    assert_eq!(
        decode_native_dump_cross_ref(&bytes, &mut pos).unwrap(),
        NativeDumpCrossRef {
            source_id: 10,
            target_id: 20,
            ref_type: 4,
            target_collection: s("accounts"),
        }
    );
    assert_eq!(pos, bytes.len());

    bytes.pop();
    let mut pos = 0;
    assert!(decode_native_dump_count(&bytes, &mut pos).is_ok());
    assert!(decode_native_dump_collection_header(&bytes, &mut pos).is_ok());
    assert!(decode_native_dump_entity_record(&bytes, &mut pos).is_ok());
    assert!(decode_native_dump_entity_record(&bytes, &mut pos).is_ok());
    assert!(decode_native_dump_count(&bytes, &mut pos).is_ok());
    assert!(decode_native_dump_cross_ref(&bytes, &mut pos).is_err());
}

#[test]
fn native_collection_roots_page_round_trips_and_validates() {
    let roots = BTreeMap::from([(s("events"), 10), (s("users"), 42)]);
    let mut bytes = assert_page_roundtrip(
        &roots,
        encode_native_collection_roots_page,
        decode_native_collection_roots_page,
    );
    bytes.truncate(bytes.len() - 3);
    assert_eq!(
        decode_native_collection_roots_page(&bytes).unwrap().len(),
        1
    );

    let mut invalid = Vec::new();
    invalid.extend_from_slice(NATIVE_COLLECTION_ROOTS_MAGIC);
    invalid.extend_from_slice(&1u32.to_le_bytes());
    invalid.extend_from_slice(&1u32.to_le_bytes());
    invalid.push(0xff);
    invalid.extend_from_slice(&1u64.to_le_bytes());
    assert!(decode_native_collection_roots_page(&invalid).is_err());
}

#[test]
fn native_manifest_summary_page_round_trips_sample() {
    let events: Vec<ManifestEvent> = (0..20)
        .map(|i| {
            manifest_event(
                "events",
                &format!("k{i}"),
                ManifestEventKind::Checkpoint,
                i,
                i as u128 + 1,
                i,
                Some(i + 100),
            )
        })
        .collect();
    let decoded =
        decode_native_manifest_summary_page(&encode_native_manifest_summary_page(7, &events))
            .unwrap();
    assert_eq!(decoded.sequence, 7);
    assert_eq!(decoded.event_count, 20);
    assert!(!decoded.events_complete);
    assert_eq!(decoded.omitted_event_count, 4);
    assert_eq!(decoded.recent_events.len(), NATIVE_MANIFEST_SAMPLE_LIMIT);
    assert_eq!(decoded.recent_events[0].object_key, "k4");
}

#[test]
fn native_store_header_and_crc_reject_bad_inputs() {
    assert!(decode_native_store_header(b"short").is_err());
    let mut bad_magic = encode_native_store_header(STORE_VERSION_CURRENT);
    bad_magic[0] = b'X';
    assert!(decode_native_store_header(&bad_magic).is_err());
    assert!(decode_native_store_header(&encode_native_store_header(
        FOREIGN_KEY_SNAPSHOT_VERSION + 1
    ))
    .is_err());
    assert!(is_supported_store_version(STORE_VERSION_V1));
    assert!(is_supported_store_version(STORE_VERSION_V9));
    assert!(!is_supported_store_version(STORE_VERSION_CURRENT + 1));

    let mut legacy = encode_native_store_header(STORE_VERSION_V2);
    legacy.extend_from_slice(b"payload");
    verify_native_store_crc32_footer(&mut legacy, STORE_VERSION_V2).unwrap();
    assert_eq!(&legacy[8..], b"payload");

    let mut too_short = encode_native_store_header(STORE_VERSION_CURRENT);
    assert!(verify_native_store_crc32_footer(&mut too_short, STORE_VERSION_CURRENT).is_err());
}

#[test]
fn zstd_compact_snapshot_roundtrips_and_rejects_tampered_length() {
    let mut raw = encode_native_store_header(COMPACT_SNAPSHOT_VERSION);
    for i in 0..2048u32 {
        raw.extend_from_slice(b"RER3repeated_table_row_payload_");
        raw.extend_from_slice(&i.to_le_bytes());
    }
    let expected = raw.clone();
    let mut framed = compress_native_store_snapshot_if_smaller(raw, COMPACT_SNAPSHOT_VERSION);
    assert!(
        framed.len() < expected.len() / 4,
        "repetitive compact snapshot must compress dramatically"
    );
    append_native_store_crc32_footer(&mut framed);

    let ver = decode_native_store_header(&framed).unwrap();
    assert_eq!(ver, COMPACT_SNAPSHOT_VERSION);
    assert_eq!(
        native_store_payload_decoded(&framed, ver).unwrap().as_ref(),
        expected.as_slice()
    );

    let mut bad = framed[..framed.len() - 4].to_vec();
    bad[16..20].copy_from_slice(&999_999u32.to_le_bytes());
    append_native_store_crc32_footer(&mut bad);
    assert!(native_store_payload_decoded(&bad, ver).is_err());

    let mut small = encode_native_store_header(COMPACT_SNAPSHOT_VERSION);
    small.extend_from_slice(b"tiny payload");
    let small_expected = small.clone();
    let mut small_framed =
        compress_native_store_snapshot_if_smaller(small, COMPACT_SNAPSHOT_VERSION);
    assert_eq!(small_framed, small_expected);
    append_native_store_crc32_footer(&mut small_framed);
    let small_decoded =
        native_store_payload_decoded(&small_framed, COMPACT_SNAPSHOT_VERSION).unwrap();
    assert!(matches!(small_decoded, std::borrow::Cow::Borrowed(_)));
    assert_eq!(small_decoded.as_ref(), small_expected.as_slice());

    let samples = [
        0i64,
        1,
        -1,
        127,
        -128,
        4242,
        -4242,
        1_700_000_000,
        i64::MIN,
        i64::MAX,
    ];
    let mut writer = crate::native_value::StorageValueWriter::default();
    let mut encoded = Vec::new();
    for &n in &samples {
        writer.write(&mut encoded, &reddb_types::Value::BigInt(n));
    }
    assert!(
        encoded.len() < samples.len() * 9,
        "small BigInts must use compact varint encoding"
    );
    let mut pos = 0;
    let mut budget = crate::native_value::DecodeBudget::new(4096);
    let mut reader =
        crate::native_value::NativeReader::with_budget(&encoded, &mut pos, &mut budget)
            .with_reference_names(writer.names());
    for &n in &samples {
        assert_eq!(reader.value().unwrap(), reddb_types::Value::BigInt(n));
    }
    assert_eq!(pos, encoded.len());
}

#[test]
fn native_low_level_decoders_reject_invalid_utf8_and_varints() {
    let mut invalid_utf8 = Vec::new();
    encode_native_len_prefixed_bytes(&mut invalid_utf8, &[0xff]);
    assert!(decode_native_len_prefixed_string(&invalid_utf8, &mut 0).is_err());

    let invalid_collection = [0x01, 0xff, 0];
    assert!(decode_native_dump_collection_header(&invalid_collection, &mut 0).is_err());

    let invalid_varu32 = [0x80; 5];
    assert!(decode_native_dump_count(&invalid_varu32, &mut 0).is_err());

    let mut invalid_varu64 = vec![0x80; 10];
    invalid_varu64.push(0);
    assert!(decode_native_dump_cross_ref(&invalid_varu64, &mut 0).is_err());
}

#[test]
fn native_manifest_summary_covers_all_kinds_none_and_unknown_snapshot_flags() {
    let events = vec![
        manifest_event("c", "i", ManifestEventKind::Insert, 1, 11, 1, None),
        manifest_event("c", "u", ManifestEventKind::Update, 2, 22, 2, Some(12)),
        manifest_event("c", "r", ManifestEventKind::Remove, 3, 33, 3, None),
        manifest_event("c", "ck", ManifestEventKind::Checkpoint, 4, 44, 4, Some(14)),
    ];
    let bytes = encode_native_manifest_summary_page(9, &events);
    let decoded = decode_native_manifest_summary_page(&bytes).unwrap();
    assert_eq!(decoded.sequence, 9);
    assert!(decoded.events_complete);
    let kinds: Vec<_> = decoded
        .recent_events
        .iter()
        .map(|e| e.kind.as_str())
        .collect();
    assert_eq!(kinds, vec!["insert", "update", "remove", "checkpoint"]);
    assert_eq!(
        (
            decoded.recent_events[0].snapshot_max,
            decoded.recent_events[1].snapshot_max
        ),
        (None, Some(12))
    );
    assert!(decode_native_manifest_summary_page(b"NOPE").is_err());

    let mut unknown_kind = bytes.clone();
    unknown_kind[25] = 99;
    assert_eq!(
        decode_native_manifest_summary_page(&unknown_kind)
            .unwrap()
            .recent_events[0]
            .kind,
        "unknown"
    );

    let flag_pos = 25 + 1 + 2 + 1 + 2 + 1 + 8 + 16 + 8;
    let mut unknown_snapshot_flag = bytes.clone();
    unknown_snapshot_flag[flag_pos] = 7;
    assert_eq!(
        decode_native_manifest_summary_page(&unknown_snapshot_flag)
            .unwrap()
            .recent_events[0]
            .snapshot_max,
        None
    );

    let second_flag = flag_pos + 1 + (1 + 2 + 1 + 2 + 1 + 8 + 16 + 8);
    let mut truncated_snapshot_max = bytes;
    truncated_snapshot_max[second_flag] = 1;
    truncated_snapshot_max.truncate(second_flag + 1);
    assert!(decode_native_manifest_summary_page(&truncated_snapshot_max).is_err());
}

#[test]
fn native_registry_summary_round_trips_full_samples() {
    let summary = NativeRegistrySummary {
        collection_count: 2,
        index_count: 2,
        graph_projection_count: 1,
        analytics_job_count: 1,
        vector_artifact_count: 1,
        collections_complete: true,
        indexes_complete: false,
        graph_projections_complete: true,
        analytics_jobs_complete: false,
        vector_artifacts_complete: true,
        omitted_collection_count: 0,
        omitted_index_count: 1,
        omitted_graph_projection_count: 0,
        omitted_analytics_job_count: 2,
        omitted_vector_artifact_count: 0,
        collection_names: vec![s("users"), s("events")],
        indexes: vec![
            NativeRegistryIndexSummary {
                name: s("idx_users_email"),
                kind: s("btree"),
                collection: Some(s("users")),
                enabled: true,
                entries: 10,
                estimated_memory_bytes: 2048,
                last_refresh_ms: Some(123),
                backend: s("native"),
            },
            NativeRegistryIndexSummary {
                name: s("idx_global"),
                kind: s("vector"),
                collection: None,
                enabled: false,
                entries: 0,
                estimated_memory_bytes: 0,
                last_refresh_ms: None,
                backend: s("cold"),
            },
        ],
        graph_projections: vec![NativeRegistryProjectionSummary {
            name: s("social"),
            source: s("users"),
            created_at_unix_ms: 1,
            updated_at_unix_ms: 2,
            node_labels: vec![s("User")],
            node_types: vec![s("person")],
            edge_labels: vec![s("FOLLOWS")],
            last_materialized_sequence: Some(77),
        }],
        analytics_jobs: vec![NativeRegistryJobSummary {
            id: s("job-1"),
            kind: s("rollup"),
            projection: Some(s("social")),
            state: s("ready"),
            created_at_unix_ms: 3,
            updated_at_unix_ms: 4,
            last_run_sequence: Some(88),
            metadata: BTreeMap::from([(s("window"), s("daily"))]),
        }],
        vector_artifacts: vec![NativeVectorArtifactSummary {
            collection: s("vectors"),
            artifact_kind: s("hnsw"),
            vector_count: 100,
            dimension: 384,
            max_layer: 4,
            serialized_bytes: 4096,
            checksum: 55,
        }],
    };
    let mut bytes = assert_page_roundtrip(
        &summary,
        encode_native_registry_summary_page,
        decode_native_registry_summary_page,
    );
    bytes.pop();
    assert!(decode_native_registry_summary_page(&bytes).is_ok());
}

#[test]
fn native_recovery_catalog_metadata_blob_and_vector_pages_round_trip() {
    let recovery = NativeRecoverySummary {
        snapshot_count: 2,
        export_count: 2,
        snapshots_complete: true,
        exports_complete: false,
        omitted_snapshot_count: 0,
        omitted_export_count: 1,
        snapshots: vec![NativeSnapshotSummary {
            snapshot_id: 1,
            created_at_unix_ms: 2,
            superblock_sequence: 3,
            collection_count: 4,
            total_entities: 5,
        }],
        exports: vec![
            NativeExportSummary {
                name: s("exp-a"),
                created_at_unix_ms: 6,
                snapshot_id: Some(7),
                superblock_sequence: 8,
                collection_count: 9,
                total_entities: 10,
            },
            NativeExportSummary {
                name: s("exp-b"),
                created_at_unix_ms: 11,
                snapshot_id: None,
                superblock_sequence: 12,
                collection_count: 13,
                total_entities: 14,
            },
        ],
    };
    assert_page_roundtrip(
        &recovery,
        encode_native_recovery_summary_page,
        decode_native_recovery_summary_page,
    );

    let catalog = NativeCatalogSummary {
        collection_count: 1,
        total_entities: 10,
        collections_complete: true,
        omitted_collection_count: 0,
        collections: vec![NativeCatalogCollectionSummary {
            name: s("users"),
            entities: 10,
            cross_refs: 2,
            segments: 3,
        }],
    };
    assert_page_roundtrip(
        &catalog,
        encode_native_catalog_summary_page,
        decode_native_catalog_summary_page,
    );

    for (loaded, healed) in [(Some(s("disk")), Some(2)), (None, None)] {
        let metadata = NativeMetadataStateSummary {
            protocol_version: s("v1"),
            generated_at_unix_ms: 1,
            last_loaded_from: loaded,
            last_healed_at_unix_ms: healed,
        };
        assert_page_roundtrip(
            &metadata,
            encode_native_metadata_state_summary_page,
            decode_native_metadata_state_summary_page,
        );
    }

    assert_eq!(native_blob_chunk_capacity(128, 16), 100);
    let mut blob = encode_native_blob_page(42, b"chunk");
    assert_eq!(
        decode_native_blob_page(&blob).unwrap(),
        (42, b"chunk".to_vec())
    );
    assert!(decode_native_blob_page(b"NOPE").is_err());
    blob.pop();
    assert!(decode_native_blob_page(&blob).is_err());

    let artifacts = vec![NativeVectorArtifactPageSummary {
        collection: s("vectors"),
        artifact_kind: s("ivf"),
        root_page: 4,
        page_count: 5,
        byte_len: 6,
        checksum: 7,
    }];
    let bytes = encode_native_vector_artifact_store_page(&artifacts);
    assert_eq!(
        decode_native_vector_artifact_store_page(&bytes).unwrap(),
        artifacts
    );
    assert!(decode_native_vector_artifact_store_page(b"NOPE").is_err());
}

#[test]
fn native_summary_decoders_tolerate_partial_samples_without_panics() {
    let mut reg = encode_native_registry_summary_page(&NativeRegistrySummary {
        collection_count: 1,
        index_count: 1,
        graph_projection_count: 1,
        analytics_job_count: 1,
        vector_artifact_count: 1,
        collections_complete: false,
        indexes_complete: false,
        graph_projections_complete: false,
        analytics_jobs_complete: false,
        vector_artifacts_complete: false,
        omitted_collection_count: 0,
        omitted_index_count: 0,
        omitted_graph_projection_count: 0,
        omitted_analytics_job_count: 0,
        omitted_vector_artifact_count: 0,
        collection_names: vec![s("users")],
        indexes: vec![NativeRegistryIndexSummary {
            name: s("idx"),
            kind: s("btree"),
            collection: Some(s("users")),
            enabled: true,
            entries: 1,
            estimated_memory_bytes: 2,
            last_refresh_ms: None,
            backend: s("native"),
        }],
        graph_projections: vec![NativeRegistryProjectionSummary {
            name: s("p"),
            source: s("users"),
            created_at_unix_ms: 1,
            updated_at_unix_ms: 2,
            node_labels: vec![],
            node_types: vec![],
            edge_labels: vec![],
            last_materialized_sequence: None,
        }],
        analytics_jobs: vec![NativeRegistryJobSummary {
            id: s("j"),
            kind: s("rollup"),
            projection: None,
            state: s("new"),
            created_at_unix_ms: 1,
            updated_at_unix_ms: 2,
            last_run_sequence: None,
            metadata: BTreeMap::new(),
        }],
        vector_artifacts: vec![NativeVectorArtifactSummary {
            collection: s("vectors"),
            artifact_kind: s("hnsw"),
            vector_count: 1,
            dimension: 2,
            max_layer: 3,
            serialized_bytes: 4,
            checksum: 5,
        }],
    });
    reg.truncate(90);
    assert!(decode_native_registry_summary_page(&reg).is_err());

    let mut rec = encode_native_recovery_summary_page(&NativeRecoverySummary {
        snapshot_count: 1,
        export_count: 1,
        snapshots_complete: false,
        exports_complete: false,
        omitted_snapshot_count: 0,
        omitted_export_count: 0,
        snapshots: vec![NativeSnapshotSummary {
            snapshot_id: 1,
            created_at_unix_ms: 2,
            superblock_sequence: 3,
            collection_count: 4,
            total_entities: 5,
        }],
        exports: vec![NativeExportSummary {
            name: s("exp"),
            created_at_unix_ms: 6,
            snapshot_id: Some(7),
            superblock_sequence: 8,
            collection_count: 9,
            total_entities: 10,
        }],
    });
    rec.truncate(40);
    assert!(decode_native_recovery_summary_page(&rec)
        .unwrap()
        .snapshots
        .is_empty());

    let mut cat = encode_native_catalog_summary_page(&NativeCatalogSummary {
        collection_count: 1,
        total_entities: 1,
        collections_complete: false,
        omitted_collection_count: 0,
        collections: vec![NativeCatalogCollectionSummary {
            name: s("users"),
            entities: 1,
            cross_refs: 2,
            segments: 3,
        }],
    });
    cat.truncate(cat.len() - 2);
    assert!(decode_native_catalog_summary_page(&cat)
        .unwrap()
        .collections
        .is_empty());

    let mut meta = encode_native_metadata_state_summary_page(&NativeMetadataStateSummary {
        protocol_version: s("v1"),
        generated_at_unix_ms: 1,
        last_loaded_from: None,
        last_healed_at_unix_ms: Some(2),
    });
    meta.pop();
    assert!(decode_native_metadata_state_summary_page(&meta).is_err());

    let mut vec_page =
        encode_native_vector_artifact_store_page(&[NativeVectorArtifactPageSummary {
            collection: s("vectors"),
            artifact_kind: s("hnsw"),
            root_page: 1,
            page_count: 2,
            byte_len: 3,
            checksum: 4,
        }]);
    vec_page.pop();
    assert!(decode_native_vector_artifact_store_page(&vec_page)
        .unwrap()
        .is_empty());
}
