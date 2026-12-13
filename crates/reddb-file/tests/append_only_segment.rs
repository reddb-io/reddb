use std::collections::BTreeMap;
use std::fs;
use std::path::PathBuf;

use reddb_file::{
    append_only_segment_primary_bloom_might_contain, decode_append_only_segment,
    encode_append_only_segment, AppendOnlySegmentCodec, AppendOnlySegmentRow,
    AppendOnlySegmentState, OperationalManifest, APPEND_ONLY_SEGMENT_CHUNK_BYTES,
};

fn bootstrapped_manifest(name: &str) -> (tempfile::TempDir, PathBuf, OperationalManifest) {
    let dir = tempfile::tempdir().expect("tempdir");
    let db_path = dir.path().join(name);
    let manifest = OperationalManifest::for_db_path(&db_path);
    manifest.recover_or_bootstrap(&[]).expect("bootstrap");
    (dir, db_path, manifest)
}

fn one_row_segment(codec: AppendOnlySegmentCodec, pk: &[u8], payload: &[u8]) -> Vec<u8> {
    encode_append_only_segment(
        codec,
        &[AppendOnlySegmentRow {
            primary_key: pk.to_vec(),
            payload: payload.to_vec(),
        }],
    )
    .expect("encode segment")
}

#[test]
fn append_only_segment_frame_round_trips_metadata_and_checksums() {
    let rows = vec![
        AppendOnlySegmentRow {
            primary_key: b"0001".to_vec(),
            payload: b"{\"id\":1,\"v\":\"a\"}".to_vec(),
        },
        AppendOnlySegmentRow {
            primary_key: b"0002".to_vec(),
            payload: b"{\"id\":2,\"v\":\"b\"}".to_vec(),
        },
    ];
    let encoded = encode_append_only_segment(AppendOnlySegmentCodec::None, &rows).expect("encode");
    let decoded = decode_append_only_segment(&encoded).expect("decode");

    assert_eq!(decoded.version, 1);
    assert_eq!(decoded.codec, AppendOnlySegmentCodec::None);
    assert_eq!(decoded.chunk_size, APPEND_ONLY_SEGMENT_CHUNK_BYTES);
    assert_eq!(decoded.rows, rows);
    assert_eq!(decoded.primary_min.as_deref(), Some(&b"0001"[..]));
    assert_eq!(decoded.primary_max.as_deref(), Some(&b"0002"[..]));
    let bloom = decoded.primary_bloom.as_ref().expect("primary bloom");
    assert!(append_only_segment_primary_bloom_might_contain(
        bloom, b"0001"
    ));
    assert!(append_only_segment_primary_bloom_might_contain(
        bloom, b"0002"
    ));
    assert!(!append_only_segment_primary_bloom_might_contain(
        bloom, b"9999"
    ));
    assert!(!decoded.chunk_checksums.is_empty());
    assert!(decoded
        .chunk_checksums
        .iter()
        .all(|c| c.checksum.starts_with("crc32:")));
}

#[test]
fn operational_manifest_publishes_closed_append_only_segment_once() {
    let (_dir, _db_path, manifest) = bootstrapped_manifest("data.rdb");
    let encoded = one_row_segment(AppendOnlySegmentCodec::None, b"42", b"{\"id\":42}");
    let segment = manifest
        .publish_append_only_segment("events", 7, AppendOnlySegmentCodec::None, &encoded)
        .expect("publish");

    assert_eq!(
        (segment.collection.as_str(), segment.segment_id),
        ("events", 7)
    );
    assert_eq!(
        (segment.codec, segment.chunk_size, segment.row_count),
        (
            AppendOnlySegmentCodec::None,
            APPEND_ONLY_SEGMENT_CHUNK_BYTES,
            1
        )
    );
    assert!(
        segment.primary_min.is_some()
            && segment.primary_max.is_some()
            && segment.primary_bloom.is_some()
    );
    assert!(!segment.chunk_checksums.is_empty() && segment.path.ends_with(".raos"));
    assert!(manifest
        .append_only_segment_path_for_test(&segment.path)
        .exists());

    assert!(
        manifest
            .publish_append_only_segment(
                "events",
                7,
                AppendOnlySegmentCodec::None,
                b"different bytes"
            )
            .is_err(),
        "closed append-only segment path must not be modified in place"
    );
    assert_eq!(
        manifest.append_only_segments_for_test().expect("segments"),
        vec![segment]
    );
}

#[test]
fn retention_candidates_obey_cutoff_budget_and_recovery_state() {
    let (_dir, db_path, manifest) = bootstrapped_manifest("data.rdb");
    let encoded = one_row_segment(AppendOnlySegmentCodec::None, b"1", b"v");
    for (id, max) in [(1, Some(5)), (2, Some(9)), (3, Some(10)), (4, None)] {
        manifest
            .publish_append_only_segment_with_retention_column(
                "events",
                id,
                AppendOnlySegmentCodec::None,
                &encoded,
                (max, max),
                Some("ts"),
            )
            .expect("publish");
    }
    let cutoffs = BTreeMap::from([("events".to_string(), (10, "ts".to_string()))]);
    assert_eq!(
        manifest
            .append_only_retention_candidates(&cutoffs, 1)
            .expect("cand"),
        vec![("events".into(), 1)]
    );
    assert!(manifest
        .append_only_retention_candidates(&cutoffs, 0)
        .expect("cand")
        .is_empty());
    manifest
        .begin_retire_append_only_segment("events", 1)
        .expect("begin retire");
    assert_eq!(
        manifest
            .append_only_retention_candidates(&cutoffs, 10)
            .expect("cand"),
        vec![("events".into(), 2)]
    );
    drop(manifest);

    let reopened = OperationalManifest::for_db_path(&db_path);
    reopened.recover_or_bootstrap(&[]).expect("recover");
    assert_eq!(
        reopened
            .append_only_retention_candidates(&cutoffs, 10)
            .expect("cand"),
        vec![("events".into(), 2)]
    );
    assert_eq!(reopened.append_only_segments().expect("segments").len(), 3);
}

#[test]
fn historical_manifest_without_segment_state_or_retirement_data_recovers() {
    let (_dir, db_path, manifest) = bootstrapped_manifest("historical.rdb");
    let bytes = one_row_segment(AppendOnlySegmentCodec::None, b"1", b"legacy");
    let original = manifest
        .publish_append_only_segment("events", 7, AppendOnlySegmentCodec::None, &bytes)
        .expect("publish");
    let path = manifest.current_manifest_path_for_test();
    let mut body: serde_json::Value =
        serde_json::from_slice(&manifest.legacy_manifest_bytes_for_test().expect("legacy"))
            .expect("json");
    let entry = body["append_only_segments"].as_array_mut().expect("arr")[0]
        .as_object_mut()
        .expect("obj");
    for key in [
        "state",
        "primary_bloom",
        "retention_timestamp_column",
        "retention_min_ms",
        "retention_max_ms",
    ] {
        entry.remove(key);
    }
    let root = body.as_object_mut().expect("root");
    root.remove("append_only_retired");
    root.remove("checksum");
    let checksum = crc32fast::hash(&serde_json::to_vec(&body).expect("json"));
    body["checksum"] = serde_json::Value::String(format!("{checksum:08x}"));
    fs::write(&path, serde_json::to_vec_pretty(&body).expect("pretty")).expect("write");
    drop(manifest);

    let reopened = OperationalManifest::for_db_path(&db_path);
    reopened.recover_or_bootstrap(&[]).expect("recover");
    let entries = reopened.append_only_segments().expect("segments");
    assert_eq!(entries.len(), 1);
    assert_eq!(
        (entries[0].state, entries[0].segment_id),
        (AppendOnlySegmentState::Active, original.segment_id)
    );
    assert_eq!(
        reopened
            .next_append_only_segment_id("events")
            .expect("next id"),
        8
    );
    assert_eq!(
        reopened.append_only_published_rows("events").expect("rows"),
        1
    );
    assert_eq!(
        reopened
            .read_append_only_segment_bounded(&entries[0], bytes.len(), 8192)
            .expect("read")
            .expect("fits")
            .rows[0]
            .payload,
        b"legacy"
    );
}

#[test]
fn legacy_revalidation_is_bounded_and_rejects_changed_artifacts() {
    let (_dir, db_path, manifest) = bootstrapped_manifest("legacy.rdb");
    let bytes = one_row_segment(AppendOnlySegmentCodec::Zstd, b"1", &vec![42; 1024]);
    let first = manifest
        .publish_append_only_segment_with_retention_bounds(
            "events",
            1,
            AppendOnlySegmentCodec::Zstd,
            &bytes,
            Some(0),
            Some(0),
        )
        .expect("first");
    let second = manifest
        .publish_append_only_segment_with_retention_bounds(
            "events",
            2,
            AppendOnlySegmentCodec::Zstd,
            &bytes,
            Some(0),
            Some(0),
        )
        .expect("second");
    let cutoffs = BTreeMap::from([("events".to_string(), (10, "ts".to_string()))]);
    assert!(manifest
        .next_unverified_append_only_segment(&cutoffs, None, 0)
        .expect("unverified")
        .is_none());
    assert!(!manifest
        .publish_revalidated_append_only_bounds(&first, "ts", (5, 8), 0)
        .expect("bounds"));
    assert_eq!(
        manifest
            .next_unverified_append_only_segment(&cutoffs, None, 1024 * 1024)
            .expect("1st"),
        Some(first.clone())
    );
    assert_eq!(
        manifest
            .next_unverified_append_only_segment(&cutoffs, Some(("events", 1)), 1024 * 1024)
            .expect("2nd"),
        Some(second.clone())
    );
    assert_eq!(
        manifest
            .next_unverified_append_only_segment(&cutoffs, Some(("events", 2)), 1024 * 1024)
            .expect("wrap"),
        Some(first.clone())
    );
    assert!(manifest
        .read_append_only_segment_bounded(&first, bytes.len() - 1, 8192)
        .expect("bounded")
        .is_none());
    assert!(manifest
        .retire_append_only_retention_batch(&cutoffs, 10)
        .expect("retire")
        .is_empty());
    assert!(manifest
        .append_only_segment_path_for_test(&first.path)
        .exists());
    assert!(manifest
        .read_append_only_segment_bounded(&first, bytes.len(), 100)
        .is_err());
    assert_eq!(
        manifest
            .read_append_only_segment_bounded(&first, bytes.len(), 8192)
            .expect("read")
            .expect("fits")
            .rows
            .len(),
        1
    );
    let segment_path = manifest.append_only_segment_path_for_test(&first.path);
    let mut corrupted = bytes.clone();
    *corrupted.last_mut().expect("non-empty") ^= 1;
    fs::write(&segment_path, &corrupted).expect("corrupt");
    assert!(manifest
        .read_append_only_segment_bounded(&first, bytes.len(), 8192)
        .is_err());
    fs::write(segment_path, &bytes).expect("restore");
    assert!(manifest
        .publish_revalidated_append_only_bounds(&first, "ts", (5, 8), 1024 * 1024)
        .expect("publish"));
    assert!(!manifest
        .publish_revalidated_append_only_bounds(&first, "ts", (1, 2), 1024 * 1024)
        .expect("stale"));
    drop(manifest);

    let reopened = OperationalManifest::for_db_path(&db_path);
    reopened.recover_or_bootstrap(&[]).expect("recover");
    assert_eq!(
        reopened
            .next_unverified_append_only_segment(&cutoffs, None, 1024 * 1024)
            .expect("next"),
        Some(second)
    );
    assert_eq!(
        reopened
            .append_only_retention_candidates(&cutoffs, 10)
            .expect("cand"),
        vec![("events".to_string(), 1)]
    );
}

#[test]
fn retention_batch_publishes_once_per_phase_and_recovers() {
    let (_dir, path, manifest) = bootstrapped_manifest("data.rdb");
    let bytes = one_row_segment(AppendOnlySegmentCodec::None, b"1", b"row");
    for (id, time) in [(1, 1), (2, 2), (3, 20)] {
        manifest
            .publish_append_only_segment_with_retention_column(
                "events",
                id,
                AppendOnlySegmentCodec::None,
                &bytes,
                (Some(time), Some(time)),
                Some("ts"),
            )
            .expect("publish");
    }
    let generation = manifest.read_generation_for_test().expect("gen");
    let cutoffs = BTreeMap::from([("events".to_string(), (10, "ts".to_string()))]);
    assert_eq!(
        manifest
            .retire_append_only_retention_batch(&cutoffs, 2)
            .expect("retire"),
        vec![("events".to_string(), 1), ("events".to_string(), 2)]
    );
    assert_eq!(
        manifest.read_generation_for_test().expect("gen"),
        generation + 2
    );
    drop(manifest);

    let reopened = OperationalManifest::for_db_path(&path);
    reopened.recover_or_bootstrap(&[]).expect("recover");
    let ids: Vec<_> = reopened
        .append_only_segments()
        .expect("segments")
        .iter()
        .map(|e| e.segment_id)
        .collect();
    assert_eq!(ids, vec![3]);
    assert_eq!(
        reopened.append_only_published_rows("events").expect("rows"),
        3
    );
}

#[test]
fn legacy_bounds_and_changed_timestamp_column_do_not_retire_segments() {
    let (_dir, db_path, manifest) = bootstrapped_manifest("data.rdb");
    let encoded = one_row_segment(AppendOnlySegmentCodec::None, b"1", b"v");
    let legacy = manifest
        .publish_append_only_segment_with_retention_bounds(
            "events",
            1,
            AppendOnlySegmentCodec::None,
            &encoded,
            Some(1),
            Some(1),
        )
        .expect("legacy");
    manifest
        .publish_append_only_segment_with_retention_column(
            "events",
            2,
            AppendOnlySegmentCodec::None,
            &encoded,
            (Some(1), Some(1)),
            Some("ts"),
        )
        .expect("current");
    let path = manifest.append_only_segment_path_for_test(&legacy.path);
    drop(manifest);

    let reopened = OperationalManifest::for_db_path(&db_path);
    reopened.recover_or_bootstrap(&[]).expect("recover");
    assert!(path.exists());
    let other_column = BTreeMap::from([("events".to_string(), (10, "other_ts".to_string()))]);
    assert!(reopened
        .append_only_retention_candidates(&other_column, 10)
        .expect("other")
        .is_empty());
    let original_column = BTreeMap::from([("events".to_string(), (10, "ts".to_string()))]);
    assert_eq!(
        reopened
            .append_only_retention_candidates(&original_column, 10)
            .expect("orig"),
        vec![("events".to_string(), 2)]
    );
    assert_eq!(reopened.append_only_segments().expect("segments").len(), 2);
}

#[test]
fn operational_manifest_renames_append_only_identity_without_moving_segment() {
    let (_dir, _db_path, manifest) = bootstrapped_manifest("data.rdb");
    let encoded = one_row_segment(AppendOnlySegmentCodec::None, b"1", b"audit");
    let segment = manifest
        .publish_append_only_segment("red_ask_audit", 1, AppendOnlySegmentCodec::None, &encoded)
        .expect("publish");
    let path = manifest.append_only_segment_path_for_test(&segment.path);

    manifest
        .rename_collections(&[("red_ask_audit", "red.ask.audit")])
        .expect("rename");
    let renamed = manifest.append_only_segments().expect("segments");
    assert_eq!(renamed.len(), 1);
    assert_eq!(
        (renamed[0].collection.as_str(), renamed[0].path.as_str()),
        ("red.ask.audit", segment.path.as_str())
    );
    assert!(path.exists());
    assert_eq!(
        manifest
            .append_only_published_rows("red.ask.audit")
            .expect("rows"),
        1
    );
    assert_eq!(
        manifest
            .next_append_only_segment_id("red.ask.audit")
            .expect("next"),
        2
    );
}

#[test]
fn unpublished_append_only_segment_files_are_quarantined_on_recover() {
    let (_dir, _db_path, manifest) = bootstrapped_manifest("data.rdb");
    let orphan = manifest.append_only_segment_path_for_test("events-000000000009.raos");
    fs::write(&orphan, b"unpublished").expect("write orphan");
    manifest.recover_or_bootstrap(&[]).expect("recover");
    assert!(!orphan.exists());
    assert!(manifest
        .quarantine_path_for_test("events-000000000009.raos")
        .exists());
}

#[test]
fn interrupted_append_only_segment_retirement_recovers_without_orphaning_live_segments() {
    let (_dir, _db_path, manifest) = bootstrapped_manifest("data.rdb");
    let expired = one_row_segment(AppendOnlySegmentCodec::None, b"0001", b"{\"id\":1}");
    let live = one_row_segment(AppendOnlySegmentCodec::None, b"0002", b"{\"id\":2}");
    let expired_segment = manifest
        .publish_append_only_segment("events", 1, AppendOnlySegmentCodec::None, &expired)
        .expect("expired");
    let live_segment = manifest
        .publish_append_only_segment("events", 2, AppendOnlySegmentCodec::None, &live)
        .expect("live");
    let expired_path = manifest.append_only_segment_path_for_test(&expired_segment.path);
    let live_path = manifest.append_only_segment_path_for_test(&live_segment.path);

    assert!(manifest
        .begin_retire_append_only_segment("events", 1)
        .expect("begin"));
    assert!(
        expired_path.exists(),
        "begin phase must not remove bytes yet"
    );
    let pending = manifest
        .append_only_segments_with_pending_for_test()
        .expect("pending");
    assert_eq!(
        (pending[0].state, pending[1].state),
        (
            AppendOnlySegmentState::PendingDrop,
            AppendOnlySegmentState::Active
        )
    );

    manifest.recover_or_bootstrap(&[]).expect("recover");
    assert!(
        !expired_path.exists(),
        "recovery completes pending retirement"
    );
    assert!(live_path.exists(), "live segment must not be touched");
    assert!(!manifest
        .quarantine_path_for_test(&expired_segment.path)
        .exists());
    assert_eq!(
        manifest.append_only_segments_for_test().expect("segments"),
        vec![live_segment]
    );
    assert_eq!(
        manifest
            .append_only_published_rows_for_test("events")
            .expect("rows"),
        2
    );
}
