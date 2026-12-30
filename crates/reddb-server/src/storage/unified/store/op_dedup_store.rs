//! Durable range-colocated operation-ID deduplication store (ADR 0089 Step 4).
//!
//! Records and monotonic retention floors live in [`OP_DEDUP_COLLECTION`]
//! (`red.cluster.op_dedup`) under deterministic range-scoped keys so they join
//! the caller's active [`StoreWalCaptureGuard`] and commit atomically in the
//! same WAL batch as user rows and [`RangeCursor`] updates.

use std::collections::BTreeMap;

use super::*;
use crate::api::{RedDBError, RedDBResult};
use crate::cluster::op_dedup::{
    decode_record, encode_record, OpDedupError, OpDedupRecord, RangeOpDedupTable,
};

pub(crate) const OP_DEDUP_COLLECTION: &str =
    reddb_wire::replication::change_record::OP_DEDUP_SYSTEM_COLLECTION;

const FLOOR_MAGIC: [u8; 4] = *b"RDOF";
const FLOOR_CODEC_VERSION: u8 = 1;
const FLOOR_HEADER_LEN: usize = 4 + 1 + 8;
const FLOOR_DIGEST_LEN: usize = 32;
const FLOOR_PAYLOAD_LEN: usize = FLOOR_HEADER_LEN + FLOOR_DIGEST_LEN;

const _: () = assert!(FLOOR_HEADER_LEN == 13);
const _: () = assert!(FLOOR_PAYLOAD_LEN == 45);

fn validate_target_collection(collection: &str) -> RedDBResult<()> {
    if collection.is_empty()
        || collection.contains('/')
        || collection == OP_DEDUP_COLLECTION
        || collection.chars().any(char::is_control)
    {
        return Err(RedDBError::InvalidOperation(format!(
            "invalid op-dedup target collection {collection:?}"
        )));
    }
    Ok(())
}

fn op_dedup_record_prefix(collection: &str, range_id: u64) -> String {
    format!("{range_id}/{collection}/op/")
}

fn op_dedup_record_key(collection: &str, range_id: u64, client_op_id: &str) -> String {
    format!("{range_id}/{collection}/op/{client_op_id}")
}

fn op_dedup_floor_key(collection: &str, range_id: u64) -> String {
    format!("{range_id}/{collection}/floor")
}

fn encode_floor_blob(floor_ts_ms: u64) -> Vec<u8> {
    let mut out = Vec::with_capacity(FLOOR_PAYLOAD_LEN);
    out.extend_from_slice(&FLOOR_MAGIC);
    out.push(FLOOR_CODEC_VERSION);
    out.extend_from_slice(&floor_ts_ms.to_le_bytes());
    let digest = blake3::hash(&out);
    out.extend_from_slice(digest.as_bytes());
    assert_eq!(
        out.len(),
        FLOOR_PAYLOAD_LEN,
        "invariant: encoded op-dedup floor blob length is fixed"
    );
    out
}

fn decode_floor_blob(bytes: &[u8]) -> RedDBResult<u64> {
    if bytes.len() != FLOOR_PAYLOAD_LEN {
        return Err(RedDBError::Internal(format!(
            "corrupt op-dedup floor payload length: expected {FLOOR_PAYLOAD_LEN}, got {}",
            bytes.len()
        )));
    }
    if bytes[..4] != FLOOR_MAGIC {
        return Err(RedDBError::Internal(
            "corrupt op-dedup floor payload: invalid magic".into(),
        ));
    }
    if bytes[4] != FLOOR_CODEC_VERSION {
        return Err(RedDBError::Internal(format!(
            "unsupported op-dedup floor codec version {}",
            bytes[4]
        )));
    }
    let expected_digest = blake3::hash(&bytes[..FLOOR_HEADER_LEN]);
    if expected_digest.as_bytes().as_slice() != &bytes[FLOOR_HEADER_LEN..] {
        return Err(RedDBError::Internal(
            "op-dedup floor BLAKE3 checksum mismatch".into(),
        ));
    }
    let raw: [u8; 8] = bytes[5..FLOOR_HEADER_LEN]
        .try_into()
        .expect("invariant: floor timestamp slice is 8 bytes");
    Ok(u64::from_le_bytes(raw))
}

fn map_op_dedup_error(err: OpDedupError) -> RedDBError {
    match err {
        OpDedupError::ChecksumMismatch
        | OpDedupError::CorruptEncoding { .. }
        | OpDedupError::UnsupportedVersion { .. }
        | OpDedupError::DuplicateSnapshotEntry { .. }
        | OpDedupError::EntryCountExceedsHardCap { .. } => RedDBError::Internal(err.to_string()),
        _ => RedDBError::InvalidOperation(err.to_string()),
    }
}

fn check_existing_record_conflict(
    key: &str,
    existing_value: reddb_types::Value,
    incoming: &OpDedupRecord,
    encoded_incoming: &[u8],
) -> RedDBResult<bool> {
    let reddb_types::Value::Blob(existing_bytes) = existing_value else {
        return Err(RedDBError::Internal(format!(
            "corrupt op-dedup record row at key {key:?}: expected binary blob"
        )));
    };
    let existing = decode_record(&existing_bytes).map_err(map_op_dedup_error)?;
    if existing.request_fingerprint_blake3 != incoming.request_fingerprint_blake3 {
        return Err(map_op_dedup_error(OpDedupError::ConflictingFingerprint {
            client_op_id: incoming.operation_id.client_op_id.clone(),
            expected_fingerprint: existing.request_fingerprint_blake3,
            received_fingerprint: incoming.request_fingerprint_blake3,
        }));
    }
    if existing.outcome != incoming.outcome {
        return Err(map_op_dedup_error(OpDedupError::ConflictingOutcome {
            client_op_id: incoming.operation_id.client_op_id.clone(),
            existing_lsn: existing.outcome.applied_lsn,
            received_lsn: incoming.outcome.applied_lsn,
        }));
    }
    Ok(existing_bytes.as_slice() == encoded_incoming)
}

impl UnifiedStore {
    fn read_op_dedup_key_value(&self, key: &str) -> RedDBResult<Option<reddb_types::Value>> {
        let Some(manager) = self.get_collection(OP_DEDUP_COLLECTION) else {
            return Ok(None);
        };
        let _publication = manager
            .has_backing()
            .then(|| self.vault_publication_lock.lock());
        let mut latest: Option<(EntityId, Option<reddb_types::Value>)> = None;
        manager
            .try_for_each_key_entity(key, |entity| {
                if let EntityData::Row(row) = &entity.data {
                    let key_matches = matches!(
                        row.get_field("key"),
                        Some(reddb_types::Value::Text(stored)) if stored.as_ref() == key
                    );
                    if key_matches
                        && latest
                            .as_ref()
                            .is_none_or(|(prev_id, _)| entity.id >= *prev_id)
                    {
                        latest = Some((entity.id, row.get_field("value").cloned()));
                    }
                }
                true
            })
            .map_err(RedDBError::from)?;
        match latest {
            None => Ok(None),
            Some((_, Some(value))) => Ok(Some(value)),
            Some((_, None)) => Err(RedDBError::Internal(format!(
                "corrupt op-dedup row at key {key:?}: missing value field"
            ))),
        }
    }

    fn read_op_dedup_floor(&self, collection: &str, range_id: u64) -> RedDBResult<Option<u64>> {
        let key = op_dedup_floor_key(collection, range_id);
        match self.read_op_dedup_key_value(&key)? {
            None => Ok(None),
            Some(reddb_types::Value::Blob(bytes)) => decode_floor_blob(&bytes).map(Some),
            Some(_) => Err(RedDBError::Internal(format!(
                "corrupt op-dedup floor row at key {key:?}: expected binary blob"
            ))),
        }
    }

    /// Stage one verified [`OpDedupRecord`] at deterministic key
    /// `"{range_id}/{collection}/op/{client_op_id}"` inside `red.cluster.op_dedup`.
    ///
    /// Automatically joins the caller's active [`StoreWalCaptureGuard`] so the
    /// record commits atomically with user rows and [`RangeCursor`] updates.
    /// Fails closed on invalid records, corrupt existing blobs, or conflicting
    /// fingerprints/outcomes for the same `client_op_id`.
    pub(crate) fn stage_op_dedup_record(
        &self,
        collection: &str,
        range_id: u64,
        record: &OpDedupRecord,
    ) -> RedDBResult<()> {
        validate_target_collection(collection)?;
        let encoded = encode_record(record).map_err(map_op_dedup_error)?;
        let key = op_dedup_record_key(collection, range_id, &record.operation_id.client_op_id);
        let _publication = self.vault_publication_lock.lock();
        if let Some(existing_value) = self.read_op_dedup_key_value(&key)? {
            let identical = check_existing_record_conflict(&key, existing_value, record, &encoded)?;
            if identical {
                return Ok(());
            }
        }
        self.try_set_key_value_pairs(
            OP_DEDUP_COLLECTION,
            &key,
            vec![(key.clone(), reddb_types::Value::Blob(encoded))],
            None,
        )?;
        Ok(())
    }

    /// Monotonically advance the range's persisted `dedup_floor_ts_ms` at
    /// `"{range_id}/{collection}/floor"`, refusing to regress below the
    /// currently persisted floor. Returns the resulting persisted floor.
    pub(crate) fn stage_op_dedup_floor(
        &self,
        collection: &str,
        range_id: u64,
        floor_ts_ms: u64,
    ) -> RedDBResult<u64> {
        validate_target_collection(collection)?;
        let _publication = self.vault_publication_lock.lock();
        let existing = self.read_op_dedup_floor(collection, range_id)?;
        let previous = existing.unwrap_or(0);
        let effective_floor = previous.max(floor_ts_ms);
        if existing.is_some() && effective_floor == previous {
            return Ok(effective_floor);
        }
        let key = op_dedup_floor_key(collection, range_id);
        let blob = encode_floor_blob(effective_floor);
        self.try_set_key_value_pairs(
            OP_DEDUP_COLLECTION,
            &key,
            vec![(key.clone(), reddb_types::Value::Blob(blob))],
            None,
        )?;
        assert!(
            effective_floor >= previous,
            "invariant: persisted op-dedup floor must never regress"
        );
        Ok(effective_floor)
    }

    /// Read-only reconstruction of a range's [`RangeOpDedupTable`] from disk.
    ///
    /// Verifies every persisted record and floor checksum with BLAKE3 and fails
    /// closed on any corrupt, truncated, mismatched-key, or conflicting row.
    /// Callers invoke [`RangeOpDedupTable::collect_garbage`] explicitly when
    /// eviction is desired.
    pub(crate) fn load_range_op_dedup_table(
        &self,
        collection: &str,
        range_id: u64,
    ) -> RedDBResult<RangeOpDedupTable> {
        validate_target_collection(collection)?;
        let Some(manager) = self.get_collection(OP_DEDUP_COLLECTION) else {
            return Ok(RangeOpDedupTable::new());
        };
        let _publication = manager
            .has_backing()
            .then(|| self.vault_publication_lock.lock());
        let floor_key = op_dedup_floor_key(collection, range_id);
        let op_prefix = op_dedup_record_prefix(collection, range_id);

        let mut latest_floor: Option<(EntityId, Option<reddb_types::Value>)> = None;
        let mut latest_ops: BTreeMap<String, (EntityId, Option<reddb_types::Value>)> =
            BTreeMap::new();

        manager.try_for_each_entity(usize::MAX, |entity| {
            if let EntityData::Row(row) = &entity.data {
                if let Some(reddb_types::Value::Text(key)) = row.get_field("key") {
                    let key_str = key.as_ref();
                    if key_str == floor_key {
                        if latest_floor
                            .as_ref()
                            .is_none_or(|(prev_id, _)| entity.id >= *prev_id)
                        {
                            latest_floor = Some((entity.id, row.get_field("value").cloned()));
                        }
                    } else if key_str.starts_with(&op_prefix) {
                        match latest_ops.get(key_str) {
                            Some((prev_id, _)) if entity.id < *prev_id => {}
                            _ => {
                                latest_ops.insert(
                                    key_str.to_owned(),
                                    (entity.id, row.get_field("value").cloned()),
                                );
                            }
                        }
                    }
                }
            }
            true
        })?;

        let floor_ts_ms = match latest_floor {
            None => 0,
            Some((_, Some(reddb_types::Value::Blob(bytes)))) => decode_floor_blob(&bytes)?,
            Some((_, _)) => {
                return Err(RedDBError::Internal(format!(
                    "corrupt op-dedup floor row at key {floor_key:?}: expected binary blob"
                )));
            }
        };

        let mut table = RangeOpDedupTable::with_floor(floor_ts_ms);
        for (key, (_, value)) in latest_ops {
            let key_op_id = key
                .strip_prefix(&op_prefix)
                .expect("invariant: collected op key matches range prefix");
            let Some(reddb_types::Value::Blob(bytes)) = value else {
                return Err(RedDBError::Internal(format!(
                    "corrupt op-dedup record row at key {key:?}: expected binary blob"
                )));
            };
            let record = decode_record(&bytes).map_err(map_op_dedup_error)?;
            if record.operation_id.client_op_id != key_op_id {
                return Err(RedDBError::Internal(format!(
                    "corrupt op-dedup key {key:?}: client_op_id mismatch {:?}",
                    record.operation_id.client_op_id
                )));
            }
            table.record_applied(record).map_err(map_op_dedup_error)?;
        }
        Ok(table)
    }

    /// Decode, BLAKE3-verify, and stage a full op-dedup snapshot and its
    /// monotonic floor inside the caller's active [`StoreWalCaptureGuard`].
    ///
    /// Enforces `snapshot.dedup_floor_ts_ms >= max(persisted_floor, min_floor_ts_ms)`
    /// so stale snapshot backfills can never regress the eviction floor.
    pub(crate) fn stage_op_dedup_snapshot(
        &self,
        collection: &str,
        range_id: u64,
        snapshot_bytes: &[u8],
        min_floor_ts_ms: u64,
    ) -> RedDBResult<RangeOpDedupTable> {
        validate_target_collection(collection)?;
        let _publication = self.vault_publication_lock.lock();
        let existing_floor = self.read_op_dedup_floor(collection, range_id)?.unwrap_or(0);
        let effective_min_floor = existing_floor.max(min_floor_ts_ms);
        let table =
            RangeOpDedupTable::decode_snapshot_with_min_floor(snapshot_bytes, effective_min_floor)
                .map_err(map_op_dedup_error)?;

        let mut pairs = Vec::with_capacity(table.len());
        for record in table.entries().values() {
            let encoded = encode_record(record).map_err(map_op_dedup_error)?;
            let key = op_dedup_record_key(collection, range_id, &record.operation_id.client_op_id);
            if let Some(existing_value) = self.read_op_dedup_key_value(&key)? {
                let identical =
                    check_existing_record_conflict(&key, existing_value, record, &encoded)?;
                if identical {
                    continue;
                }
            }
            pairs.push((key, reddb_types::Value::Blob(encoded)));
        }

        if !pairs.is_empty() {
            let prefix = op_dedup_record_prefix(collection, range_id);
            self.try_set_key_value_pairs(OP_DEDUP_COLLECTION, &prefix, pairs, None)?;
        }
        let persisted_floor =
            self.stage_op_dedup_floor(collection, range_id, table.dedup_floor_ts_ms())?;
        assert!(
            persisted_floor >= effective_min_floor && persisted_floor >= table.dedup_floor_ts_ms(),
            "invariant: snapshot backfill floor must stay monotonic"
        );

        // Prune any pre-existing on-disk entries strictly below the new
        // monotonic floor that were already evicted in the snapshot.
        if let Some(manager) = self.get_collection(OP_DEDUP_COLLECTION) {
            let op_prefix = op_dedup_record_prefix(collection, range_id);
            let mut stale_ids = Vec::new();
            let mut scan_error: Option<RedDBError> = None;
            manager.try_for_each_entity(usize::MAX, |entity| {
                if let EntityData::Row(row) = &entity.data {
                    if let Some(reddb_types::Value::Text(key)) = row.get_field("key") {
                        if let Some(client_op_id) = key.strip_prefix(&op_prefix) {
                            if table.get(client_op_id).is_none() {
                                match row.get_field("value") {
                                    Some(reddb_types::Value::Blob(bytes)) => {
                                        match decode_record(bytes) {
                                            Ok(existing)
                                                if existing.operation_id.created_at_ms
                                                    < persisted_floor =>
                                            {
                                                stale_ids.push(entity.id);
                                            }
                                            Ok(_) => {}
                                            Err(err) => {
                                                scan_error = Some(map_op_dedup_error(err));
                                                return false;
                                            }
                                        }
                                    }
                                    _ => {
                                        scan_error = Some(RedDBError::Internal(format!(
                                            "corrupt op-dedup row at key {key:?}"
                                        )));
                                        return false;
                                    }
                                }
                            }
                        }
                    }
                }
                true
            })?;
            if let Some(err) = scan_error {
                return Err(err);
            }
            if !stale_ids.is_empty() {
                self.delete_batch(OP_DEDUP_COLLECTION, &stale_ids)?;
            }
        }

        Ok(table)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::op_dedup::{
        compute_request_fingerprint, OpDedupLookup, OpOutcomeSummary, OperationId,
    };

    fn make_record(
        collection: &str,
        range_id: u64,
        op_id: &str,
        created_at_ms: u64,
        lsn: u64,
        epoch: u64,
        payload: &[u8],
    ) -> OpDedupRecord {
        OpDedupRecord {
            operation_id: OperationId::new(op_id, created_at_ms).expect("valid test op id"),
            request_fingerprint_blake3: compute_request_fingerprint(collection, range_id, payload),
            outcome: OpOutcomeSummary {
                applied_lsn: lsn,
                ownership_epoch: epoch,
                affected_rows: 1,
                result_digest_blake3: *blake3::hash(&lsn.to_le_bytes()).as_bytes(),
            },
        }
    }

    fn make_order_row(entity_id: u64, order_code: &str) -> UnifiedEntity {
        UnifiedEntity::new(
            EntityId::new(entity_id),
            EntityKind::TableRow {
                table: Arc::from("orders"),
                row_id: entity_id,
            },
            EntityData::Row(RowData::with_names(
                vec![
                    reddb_types::Value::Integer(
                        i64::try_from(entity_id).expect("test id fits i64"),
                    ),
                    reddb_types::Value::text(order_code),
                ],
                vec!["id".to_string(), "code".to_string()],
            )),
        )
    }

    #[test]
    fn op_dedup_store_atomic_commit_and_monotonic_floor_survive_crash_restart() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("op_dedup_crash.rdb");
        let config = UnifiedStoreConfig {
            durability_mode: DurabilityMode::WalDurableGrouped,
            ..UnifiedStoreConfig::default()
        };

        let rec1 = make_record("orders", 7, "op-committed", 2_000, 10, 2, b"debit:100");
        let rec2_aborted = make_record("orders", 7, "op-aborted", 2_100, 11, 2, b"debit:200");
        let cursor1 = RangeCursor {
            epoch: 2,
            term: 5,
            lsn: 10,
            tail: Some([0x11; 32]),
        };
        let cursor2_aborted = RangeCursor {
            epoch: 2,
            term: 5,
            lsn: 11,
            tail: Some([0x22; 32]),
        };

        // 1. Commit user row + op-dedup record + monotonic floor + RangeCursor v2
        //    atomically inside ONE StoreWalCaptureGuard, then simulate an aborted
        //    guard drop (crash before WAL append).
        {
            let store = UnifiedStore::open_with_config(&path, config.clone()).expect("open");
            store.create_collection("orders").expect("create orders");

            {
                let _pub_lock = store.vault_publication_lock.lock();
                let capture = StoreWalCaptureGuard::begin(None);
                store
                    .insert("orders", make_order_row(101, "ord-101"))
                    .expect("insert order 101");
                store
                    .stage_op_dedup_record("orders", 7, &rec1)
                    .expect("stage rec1");
                let floor = store
                    .stage_op_dedup_floor("orders", 7, 1_500)
                    .expect("stage floor 1500");
                assert_eq!(floor, 1_500);
                // Floor must refuse to regress immediately.
                assert_eq!(
                    store
                        .stage_op_dedup_floor("orders", 7, 900)
                        .expect("ignore lower floor"),
                    1_500
                );
                store
                    .stage_range_cursor_with_committed_lsn("orders", 7, Some((cursor1, 10)))
                    .expect("stage cursor1 v2");
                let actions = capture.finish();
                store
                    .append_deferred_store_wal_actions(actions)
                    .expect("append atomic commit");
            }

            // Simulate crash before WAL append: drop StoreWalCaptureGuard without finishing.
            {
                let _pub_lock = store.vault_publication_lock.lock();
                let _aborted_capture = StoreWalCaptureGuard::begin(None);
                store
                    .insert("orders", make_order_row(102, "ord-102-aborted"))
                    .expect("stage aborted order");
                store
                    .stage_op_dedup_record("orders", 7, &rec2_aborted)
                    .expect("stage aborted op-dedup");
                store
                    .stage_op_dedup_floor("orders", 7, 9_999)
                    .expect("stage aborted floor");
                store
                    .stage_range_cursor_with_committed_lsn("orders", 7, Some((cursor2_aborted, 11)))
                    .expect("stage aborted cursor");
                // Intentionally drop `_aborted_capture` without finish/append!
            }
        }

        // 2. Reopen after crash: committed row, op-dedup record, monotonic floor,
        //    and RangeCursor v2 committed_lsn all survive; aborted guard left NONE.
        let reopened = UnifiedStore::open_with_config(&path, config.clone()).expect("reopen 1");
        assert!(
            reopened.get("orders", EntityId::new(101)).is_some(),
            "committed user row must survive crash restart"
        );
        assert!(
            reopened.get("orders", EntityId::new(102)).is_none(),
            "aborted user row must not survive crash restart"
        );
        assert_eq!(
            reopened
                .range_cursor_with_committed_lsn("orders", 7)
                .expect("read cursor v2"),
            Some((cursor1, 10))
        );
        let loaded = reopened
            .load_range_op_dedup_table("orders", 7)
            .expect("reload op-dedup table");
        assert_eq!(loaded.dedup_floor_ts_ms(), 1_500);
        assert_eq!(loaded.len(), 1);
        assert_eq!(loaded.get("op-committed"), Some(&rec1));
        assert_eq!(loaded.get("op-aborted"), None);

        // Floor stays monotonic across restart and rejects stale snapshot backfill.
        assert_eq!(
            reopened
                .stage_op_dedup_floor("orders", 7, 1_200)
                .expect("floor must not regress after restart"),
            1_500
        );
        let stale_snap = RangeOpDedupTable::with_floor(1_400)
            .encode_snapshot()
            .expect("encode stale snapshot");
        assert!(
            reopened
                .stage_op_dedup_snapshot("orders", 7, &stale_snap, 0)
                .is_err(),
            "stale snapshot with floor < persisted floor must fail closed"
        );

        // 3. Valid snapshot backfill advances floor monotonically, stages records,
        //    and survives a checkpoint + second restart (paged backing scan!).
        let mut backfill = RangeOpDedupTable::with_floor(2_500);
        let rec3 = make_record("orders", 7, "op-backfill", 2_600, 12, 2, b"credit:50");
        backfill.record_applied(rec3.clone()).expect("insert rec3");
        let snap_bytes = backfill.encode_snapshot().expect("encode backfill");
        {
            let _pub_lock = reopened.vault_publication_lock.lock();
            let capture = StoreWalCaptureGuard::begin(None);
            let installed = reopened
                .stage_op_dedup_snapshot("orders", 7, &snap_bytes, 1_500)
                .expect("stage snapshot backfill");
            assert_eq!(installed.dedup_floor_ts_ms(), 2_500);
            let actions = capture.finish();
            reopened
                .append_deferred_store_wal_actions(actions)
                .expect("commit snapshot backfill");
        }
        reopened.persist().expect("checkpoint to paged base");
        drop(reopened);

        let reopened2 = UnifiedStore::open_with_config(&path, config).expect("reopen 2");
        let reloaded = reopened2
            .load_range_op_dedup_table("orders", 7)
            .expect("reload from paged base");
        assert_eq!(reloaded.dedup_floor_ts_ms(), 2_500);
        assert_eq!(reloaded.get("op-backfill"), Some(&rec3));
        assert_eq!(
            reloaded.get("op-committed"),
            None,
            "entry below advanced snapshot floor must be pruned"
        );
        let retry_old = OperationId::new("op-committed", 2_000).expect("valid op");
        assert_eq!(
            reloaded
                .lookup(
                    &retry_old,
                    compute_request_fingerprint("orders", 7, b"debit:100"),
                    12
                )
                .expect("lookup"),
            OpDedupLookup::WindowExpired {
                op_created_at_ms: 2_000,
                dedup_floor_ts_ms: 2_500,
            }
        );
    }

    #[test]
    fn op_dedup_store_fails_closed_on_tampered_blake3_record_and_floor() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("op_dedup_tamper.rdb");
        let config = UnifiedStoreConfig {
            durability_mode: DurabilityMode::WalDurableGrouped,
            ..UnifiedStoreConfig::default()
        };

        // 1. Corrupt record BLAKE3 checksum fails closed on reload.
        {
            let store = UnifiedStore::open_with_config(&path, config.clone()).expect("open");
            let rec = make_record("orders", 7, "op-bad", 5_000, 1, 1, b"payload");
            let mut tampered = encode_record(&rec).expect("encode");
            let last = tampered.len() - 1;
            tampered[last] ^= 0xFF;
            let key = op_dedup_record_key("orders", 7, "op-bad");
            store
                .try_set_key_value_pairs(
                    OP_DEDUP_COLLECTION,
                    &key,
                    vec![(key.clone(), reddb_types::Value::Blob(tampered))],
                    None,
                )
                .expect("write tampered record");

            // Also write a tampered floor blob on a separate range (range 8).
            let mut tampered_floor = encode_floor_blob(7_777);
            let floor_last = tampered_floor.len() - 1;
            tampered_floor[floor_last] ^= 0x55;
            let floor_key = op_dedup_floor_key("orders", 8);
            store
                .try_set_key_value_pairs(
                    OP_DEDUP_COLLECTION,
                    &floor_key,
                    vec![(floor_key.clone(), reddb_types::Value::Blob(tampered_floor))],
                    None,
                )
                .expect("write tampered floor");
        }

        let reopened = UnifiedStore::open_with_config(&path, config).expect("reopen");
        assert!(
            reopened.load_range_op_dedup_table("orders", 7).is_err(),
            "tampered op-dedup record BLAKE3 must fail closed on reload"
        );
        assert!(
            reopened.load_range_op_dedup_table("orders", 8).is_err(),
            "tampered op-dedup floor BLAKE3 must fail closed on reload"
        );
        assert!(
            reopened.stage_op_dedup_floor("orders", 8, 9_000).is_err(),
            "advancing over a corrupt floor row must fail closed"
        );
    }

    #[test]
    fn op_dedup_store_rejects_conflicting_fingerprint_and_isolates_ranges() {
        let store = UnifiedStore::new();
        let rec_r1 = make_record("orders", 1, "op-shared-id", 1_000, 5, 1, b"debit:10");
        let rec_r2 = make_record("orders", 2, "op-shared-id", 1_000, 5, 1, b"debit:99");
        let conflict_r1 = make_record("orders", 1, "op-shared-id", 1_000, 6, 1, b"debit:999");

        store
            .stage_op_dedup_record("orders", 1, &rec_r1)
            .expect("stage range 1");
        // Idempotent re-stage of identical record succeeds.
        store
            .stage_op_dedup_record("orders", 1, &rec_r1)
            .expect("idempotent re-stage");
        // Same op ID on a different range is isolated.
        store
            .stage_op_dedup_record("orders", 2, &rec_r2)
            .expect("stage range 2");
        // Different fingerprint for same op ID on same range fails closed.
        assert!(store
            .stage_op_dedup_record("orders", 1, &conflict_r1)
            .is_err());

        let t1 = store
            .load_range_op_dedup_table("orders", 1)
            .expect("load range 1");
        let t2 = store
            .load_range_op_dedup_table("orders", 2)
            .expect("load range 2");
        assert_eq!(t1.get("op-shared-id"), Some(&rec_r1));
        assert_eq!(t2.get("op-shared-id"), Some(&rec_r2));
    }
}
