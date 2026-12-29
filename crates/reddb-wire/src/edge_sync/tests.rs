use super::*;

fn sample_stream() -> StreamIdentity {
    StreamIdentity::new("plant-east", "sensor-042", "vibration-hz", 3)
        .expect("invariant: valid fixture stream identity")
}

fn sample_batch() -> SyncBatch {
    let r1 = SampleRecord::new(101, 1_735_000_000_000_000_000, b"temp=21.4;hum=44".to_vec())
        .expect("invariant: valid record 1");
    let r2 = SampleRecord::new(102, 1_735_000_000_001_000_000, vec![0x00, 0x01, 0xff, 0x42])
        .expect("invariant: valid record 2");
    SyncBatch::new(sample_stream(), vec![r1, r2]).expect("invariant: valid fixture batch")
}

fn sample_receipt_payload(
    custody_tier: CustodyTier,
    durable_replica_count: u16,
) -> CustodyReceiptPayload {
    CustodyReceiptPayload {
        protocol_version: EDGE_SYNC_PROTOCOL_VERSION,
        custody_tier,
        authority_id: "cloud-us-east-1".to_string(),
        key_id: "ed25519-k2026".to_string(),
        stream: sample_stream(),
        contiguous_seq: 102,
        durable_replica_count,
        issued_at_ms: 1_735_000_005_000,
    }
}

fn sample_receipt() -> CustodyReceipt {
    CustodyReceipt::new(
        sample_receipt_payload(CustodyTier::Cloud, 3),
        vec![0xab; 64],
    )
    .expect("invariant: valid fixture receipt")
}

#[test]
fn sync_batch_binary_and_json_round_trip() {
    let batch = sample_batch();
    let encoded_bin = encode_sync_batch(&batch).expect("binary encode succeeds");
    let decoded_bin = decode_sync_batch(&encoded_bin).expect("binary decode succeeds");
    assert_eq!(decoded_bin, batch);

    let encoded_json = encode_sync_batch_json(&batch).expect("json encode succeeds");
    let decoded_json = decode_sync_batch_json(&encoded_json).expect("json decode succeeds");
    assert_eq!(decoded_json, batch);
}

#[test]
fn custody_receipt_binary_and_json_round_trip() {
    let receipt = sample_receipt();
    let encoded_bin = encode_custody_receipt(&receipt).expect("binary encode succeeds");
    let decoded_bin = decode_custody_receipt(&encoded_bin).expect("binary decode succeeds");
    assert_eq!(decoded_bin, receipt);

    let encoded_json = encode_custody_receipt_json(&receipt).expect("json encode succeeds");
    let decoded_json = decode_custody_receipt_json(&encoded_json).expect("json decode succeeds");
    assert_eq!(decoded_json, receipt);
}

#[test]
fn canonical_signing_bytes_matches_golden_layout_and_domain() {
    let payload = sample_receipt_payload(CustodyTier::RedundantGateway, 2);
    let signing_bytes = payload
        .canonical_signing_bytes()
        .expect("valid gateway receipt payload");

    let mut expected = Vec::new();
    expected.extend_from_slice(b"REDDB-EDGE-CUSTODY-RECEIPT-V1\0");
    expected.extend_from_slice(&1u16.to_le_bytes());
    expected.push(CUSTODY_TIER_REDUNDANT_GATEWAY_BYTE);
    for text in [
        "cloud-us-east-1",
        "ed25519-k2026",
        "plant-east",
        "sensor-042",
        "vibration-hz",
    ] {
        let len = u32::try_from(text.len()).expect("fixture length fits in u32");
        expected.extend_from_slice(&len.to_le_bytes());
        expected.extend_from_slice(text.as_bytes());
    }
    expected.extend_from_slice(&3u64.to_le_bytes());
    expected.extend_from_slice(&102u64.to_le_bytes());
    expected.extend_from_slice(&2u16.to_le_bytes());
    expected.extend_from_slice(&1_735_000_005_000u64.to_le_bytes());

    assert_eq!(signing_bytes, expected);

    // Changing any signed field changes the canonical signing input.
    let mut altered = payload.clone();
    altered.contiguous_seq = 103;
    assert_ne!(
        altered
            .canonical_signing_bytes()
            .expect("altered payload valid"),
        signing_bytes
    );
}

#[test]
fn relay_envelope_and_stream_status_round_trip() {
    let envelope =
        RelayEnvelope::new("mesh-peer-7", 2, sample_batch()).expect("valid relay envelope");
    assert!(!envelope.authorizes_eviction());
    assert!(!envelope.status.authorizes_eviction());
    let encoded_relay = encode_relay_envelope_json(&envelope).expect("relay json encode succeeds");
    let decoded_relay =
        decode_relay_envelope_json(&encoded_relay).expect("relay json decode succeeds");
    assert_eq!(decoded_relay, envelope);

    let status = StreamStatus {
        stream: sample_stream(),
        last_contiguous_seq: 101,
        last_contact_ms: 1_735_000_010_000,
        known_gaps: vec![
            GapRange::new(102, 102).expect("valid single gap"),
            GapRange::new(105, 110).expect("valid multi gap"),
        ],
        read_only: true,
    };
    let encoded_status = encode_stream_status_json(&status).expect("status json encode succeeds");
    let decoded_status =
        decode_stream_status_json(&encoded_status).expect("status json decode succeeds");
    assert_eq!(decoded_status, status);
}

#[test]
fn rejects_mismatched_payload_hash_and_conflicting_payload() {
    let mut batch = sample_batch();
    batch.records[0].payload[0] ^= 0xff;
    assert_eq!(
        batch.records[0].verify_payload_hash(),
        Err(EdgeSyncError::PayloadHashMismatch { sequence: 101 })
    );
    assert_eq!(
        encode_sync_batch(&batch),
        Err(EdgeSyncError::PayloadHashMismatch { sequence: 101 })
    );

    // Corrupt a single payload byte in the encoded wire stream and verify decode catches it.
    let mut wire = encode_sync_batch(&sample_batch()).expect("valid encode");
    let last_idx = wire.len() - 1;
    wire[last_idx] ^= 0x01;
    assert_eq!(
        decode_sync_batch(&wire),
        Err(EdgeSyncError::PayloadHashMismatch { sequence: 102 })
    );
}

#[test]
fn rejects_non_monotonic_sequences_and_zero_identities() {
    assert_eq!(
        StreamIdentity::new("t", "d", "s", 0),
        Err(EdgeSyncError::InvalidGeneration { generation: 0 })
    );
    assert_eq!(
        SampleIdentity::new(sample_stream(), 0),
        Err(EdgeSyncError::InvalidSequence { sequence: 0 })
    );
    assert_eq!(
        SampleRecord::new(0, 10, b"x".to_vec()),
        Err(EdgeSyncError::InvalidSequence { sequence: 0 })
    );
    assert_eq!(
        StreamIdentity::new("t\n", "d", "s", 1),
        Err(EdgeSyncError::InvalidIdentifier {
            field: "tenant",
            reason: "must not contain control characters",
        })
    );
    assert_eq!(
        StreamIdentity::new("a".repeat(EDGE_ID_LEN_MAX + 1), "d", "s", 1),
        Err(EdgeSyncError::InvalidIdentifier {
            field: "tenant",
            reason: "exceeds max length",
        })
    );

    let r1 = SampleRecord::new(5, 10, b"a".to_vec()).expect("valid r1");
    let r2 = SampleRecord::new(5, 20, b"b".to_vec()).expect("valid r2");
    assert_eq!(
        SyncBatch::new(sample_stream(), vec![r1, r2]),
        Err(EdgeSyncError::NonMonotonicSequence {
            previous_seq: 5,
            current_seq: 5,
        })
    );

    let r_high = SampleRecord::new(10, 10, b"a".to_vec()).expect("valid r_high");
    let r_low = SampleRecord::new(9, 20, b"b".to_vec()).expect("valid r_low");
    assert_eq!(
        SyncBatch::new(sample_stream(), vec![r_high, r_low]),
        Err(EdgeSyncError::NonMonotonicSequence {
            previous_seq: 10,
            current_seq: 9,
        })
    );
}

#[test]
fn rejects_oversized_payload_and_batch_and_invalid_gaps() {
    assert_eq!(
        SampleRecord::new(1, 0, vec![0u8; EDGE_SAMPLE_PAYLOAD_BYTES_MAX + 1]),
        Err(EdgeSyncError::PayloadTooLarge {
            size_bytes: EDGE_SAMPLE_PAYLOAD_BYTES_MAX + 1,
            max_bytes: EDGE_SAMPLE_PAYLOAD_BYTES_MAX,
        })
    );

    let records: Vec<SampleRecord> = (1..=u64::try_from(EDGE_BATCH_RECORDS_MAX + 1)
        .expect("invariant: max batch size fits in u64"))
        .map(|seq| SampleRecord::new(seq, 0, vec![1]).expect("valid small record"))
        .collect();
    assert_eq!(
        SyncBatch::new(sample_stream(), records),
        Err(EdgeSyncError::BatchTooLarge {
            count: EDGE_BATCH_RECORDS_MAX + 1,
            max_records: EDGE_BATCH_RECORDS_MAX,
        })
    );

    assert_eq!(
        GapRange::new(0, 5),
        Err(EdgeSyncError::InvalidGapRange {
            start_seq: 0,
            end_seq_inclusive: 5,
        })
    );
    assert_eq!(
        GapRange::new(10, 9),
        Err(EdgeSyncError::InvalidGapRange {
            start_seq: 10,
            end_seq_inclusive: 9,
        })
    );
}

#[test]
fn enforces_custody_tier_policy_and_gateway_replica_minimum() {
    assert!(CustodyTier::Cloud.authorizes_eviction(false));
    assert!(CustodyTier::Cloud.authorizes_eviction(true));
    assert!(!CustodyTier::RedundantGateway.authorizes_eviction(false));
    assert!(CustodyTier::RedundantGateway.authorizes_eviction(true));

    let bad_gateway = sample_receipt_payload(CustodyTier::RedundantGateway, 1);
    assert_eq!(
        bad_gateway.validate(),
        Err(EdgeSyncError::InvalidReplicaCount {
            custody_tier: CustodyTier::RedundantGateway,
            durable_replica_count: 1,
            min_required: 2,
        })
    );
    assert_eq!(
        bad_gateway.canonical_signing_bytes(),
        Err(EdgeSyncError::InvalidReplicaCount {
            custody_tier: CustodyTier::RedundantGateway,
            durable_replica_count: 1,
            min_required: 2,
        })
    );

    let bad_cloud = sample_receipt_payload(CustodyTier::Cloud, 0);
    assert_eq!(
        bad_cloud.validate(),
        Err(EdgeSyncError::InvalidReplicaCount {
            custody_tier: CustodyTier::Cloud,
            durable_replica_count: 0,
            min_required: 1,
        })
    );

    let valid_gateway = CustodyReceipt::new(
        sample_receipt_payload(CustodyTier::RedundantGateway, 2),
        vec![0x55; 64],
    )
    .expect("gateway receipt with 2 replicas is valid");
    assert!(!valid_gateway.authorizes_eviction(false));
    assert!(valid_gateway.authorizes_eviction(true));
}

#[test]
fn rejects_truncated_trailing_bad_magic_and_bad_version_wire_inputs() {
    let mut batch_wire = encode_sync_batch(&sample_batch()).expect("valid batch encode");
    assert_eq!(
        decode_sync_batch(&batch_wire[..batch_wire.len() - 1]),
        Err(EdgeSyncError::TruncatedWireInput)
    );

    batch_wire.push(0x99);
    assert_eq!(
        decode_sync_batch(&batch_wire),
        Err(EdgeSyncError::TrailingWireBytes { remaining_bytes: 1 })
    );

    let mut bad_magic = encode_sync_batch(&sample_batch()).expect("valid batch encode");
    bad_magic[0] = b'X';
    assert_eq!(
        decode_sync_batch(&bad_magic),
        Err(EdgeSyncError::InvalidWireMagic {
            expected: SYNC_BATCH_WIRE_MAGIC,
            actual: *b"XDEB",
        })
    );

    let mut bad_version = encode_sync_batch(&sample_batch()).expect("valid batch encode");
    bad_version[4..6].copy_from_slice(&99u16.to_le_bytes());
    assert_eq!(
        decode_sync_batch(&bad_version),
        Err(EdgeSyncError::UnsupportedProtocolVersion {
            expected: EDGE_SYNC_PROTOCOL_VERSION,
            actual: 99,
        })
    );

    // Receipt wire: truncated, trailing, and gateway replica_count < 2 crafted on wire.
    let mut receipt_wire = encode_custody_receipt(&sample_receipt()).expect("valid receipt encode");
    assert_eq!(
        decode_custody_receipt(&receipt_wire[..10]),
        Err(EdgeSyncError::TruncatedWireInput)
    );
    receipt_wire.push(0x00);
    assert_eq!(
        decode_custody_receipt(&receipt_wire),
        Err(EdgeSyncError::TrailingWireBytes { remaining_bytes: 1 })
    );

    let mut gw_wire = encode_custody_receipt(
        &CustodyReceipt::new(
            sample_receipt_payload(CustodyTier::RedundantGateway, 2),
            vec![0x11; 64],
        )
        .expect("valid gateway receipt"),
    )
    .expect("valid encode");
    // Mutate durable_replica_count (right before issued_at_ms(8) + sig_len(4) + sig(64))
    // from 2 down to 1 to prove decode enforces the gateway >= 2 rule on wire input.
    let replica_offset = gw_wire.len() - 64 - 4 - 8 - 2;
    gw_wire[replica_offset..replica_offset + 2].copy_from_slice(&1u16.to_le_bytes());
    assert_eq!(
        decode_custody_receipt(&gw_wire),
        Err(EdgeSyncError::InvalidReplicaCount {
            custody_tier: CustodyTier::RedundantGateway,
            durable_replica_count: 1,
            min_required: 2,
        })
    );
}
