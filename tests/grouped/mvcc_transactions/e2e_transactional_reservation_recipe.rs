//! Canonical transactional reservation recipe.
//!
//! Expressed through public SQL: combines `UPDATE ... CLAIM`, an
//! application-owned idempotency table, and queue work inside one transaction.

use crate::support::{self, exec, in_memory_runtime, text};
use reddb::api::DurabilityMode;
use reddb::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
use reddb::storage::wal::{WalReader, WalRecord};
use reddb::{RedDBOptions, RedDBRuntime, StorageDeployPreset};
use reddb_engine::storage::store_wal::StoreWalAction;
use reddb_types::Value;
use std::path::Path;

const TRANSACTIONS_DOC: &str = include_str!("../../../docs/legacy/query/transactions.md");

#[derive(Debug, PartialEq)]
enum ReservationAttempt {
    Created {
        reservation_id: String,
        units_claimed: i64,
    },
    Existing {
        reservation_id: String,
        units_claimed: i64,
    },
}

fn persistent_runtime(db: &support::TempDbFile) -> RedDBRuntime {
    RedDBRuntime::with_options(
        RedDBOptions::persistent(db.path())
            .with_durability_mode(DurabilityMode::WalDurableGrouped)
            .with_storage_profile(StorageDeployPreset::PrimaryReplicaProductionHa.selection())
            .expect("primary-replica operational profile"),
    )
    .expect("persistent runtime")
}

fn setup_reservation_schema(rt: &RedDBRuntime) {
    // ADR 0063: claim orders by `unit_id`, served through a compatible index.
    for sql in [
        "CREATE TABLE inventory_units (sku TEXT, unit_id INT PRIMARY KEY, status TEXT, reservation_key TEXT)",
        "CREATE INDEX idx_inventory_units_unit_id ON inventory_units (unit_id)",
        "CREATE TABLE reservation_idempotency (idempotency_key TEXT PRIMARY KEY, reservation_id TEXT, units_claimed INT)",
        "CREATE QUEUE reservation_work",
        "INSERT INTO inventory_units (sku, unit_id, status, reservation_key) VALUES ('sku-1', 1, 'available', ''), ('sku-1', 2, 'available', ''), ('sku-1', 3, 'available', '')",
    ] {
        exec(rt, sql);
    }
}

fn int(record: &reddb::storage::query::UnifiedRecord, column: &str) -> i64 {
    match record.get(column) {
        Some(Value::Integer(v)) => *v,
        Some(Value::UnsignedInteger(v)) => *v as i64,
        other => panic!("expected integer for {column}, got {other:?}"),
    }
}

fn row_count(rt: &RedDBRuntime, sql: &str) -> usize {
    exec(rt, sql).result.records.len()
}

fn existing_reservation(rt: &RedDBRuntime, key: &str) -> Option<(String, i64)> {
    let sql = format!(
        "SELECT reservation_id, units_claimed FROM reservation_idempotency WHERE idempotency_key = '{key}'"
    );
    exec(rt, &sql)
        .result
        .records
        .first()
        .map(|r| (text(r, "reservation_id"), int(r, "units_claimed")))
}

fn units_reserved_for(rt: &RedDBRuntime, key: &str) -> usize {
    row_count(
        rt,
        &format!("SELECT unit_id FROM inventory_units WHERE reservation_key = '{key}'"),
    )
}

fn idempotency_count(rt: &RedDBRuntime, key: &str) -> usize {
    row_count(
        rt,
        &format!(
            "SELECT reservation_id FROM reservation_idempotency WHERE idempotency_key = '{key}'"
        ),
    )
}

fn available_unit_count(rt: &RedDBRuntime) -> usize {
    row_count(
        rt,
        "SELECT unit_id FROM inventory_units WHERE status = 'available'",
    )
}

fn queued_work_count(rt: &RedDBRuntime) -> usize {
    exec(rt, "QUEUE PEEK reservation_work 10")
        .result
        .records
        .len()
}

fn stage_reservation_steps(rt: &RedDBRuntime, key: &str, requested: i64) -> String {
    let reservation_id = format!("resv-{key}");
    exec(rt, "BEGIN");
    let claimed = exec(
        rt,
        &format!(
            "UPDATE inventory_units SET status = 'claimed', reservation_key = '{key}' \
             WHERE sku = 'sku-1' AND status = 'available' \
             CLAIM EXACT {requested} ORDER BY unit_id ASC RETURNING unit_id"
        ),
    );
    assert_eq!(
        claimed.affected_rows, requested as u64,
        "recipe should use CLAIM EXACT so partial reservations are not committed"
    );
    exec(
        rt,
        &format!(
            "INSERT INTO reservation_idempotency (idempotency_key, reservation_id, units_claimed) \
             VALUES ('{key}', '{reservation_id}', {requested})"
        ),
    );
    exec(
        rt,
        &format!(
            "QUEUE PUSH reservation_work {{kind: 'reservation_claimed', reservation_id: '{reservation_id}'}}"
        ),
    );
    reservation_id
}

fn reserve_units(rt: &RedDBRuntime, key: &str, requested: i64) -> ReservationAttempt {
    if let Some((reservation_id, units_claimed)) = existing_reservation(rt, key) {
        return ReservationAttempt::Existing {
            reservation_id,
            units_claimed,
        };
    }
    let reservation_id = stage_reservation_steps(rt, key, requested);
    exec(rt, "COMMIT");
    ReservationAttempt::Created {
        reservation_id,
        units_claimed: requested,
    }
}

fn store_commit_batches(wal_path: &Path) -> Vec<Vec<Vec<u8>>> {
    WalReader::open(wal_path)
        .expect("wal opens")
        .iter()
        .map(|r| r.expect("wal record decodes").1)
        .filter_map(|r| match r {
            WalRecord::TxCommitBatch { actions, .. } => Some(actions),
            _ => None,
        })
        .collect()
}

fn contains_bytes(haystack: &[u8], needle: &str) -> bool {
    haystack
        .windows(needle.len())
        .any(|w| w == needle.as_bytes())
}

fn commit_batch_span_containing(wal_path: &Path, needle: &str) -> (u64, u64) {
    let records: Vec<_> = WalReader::open(wal_path)
        .expect("wal opens")
        .iter()
        .collect::<std::io::Result<Vec<_>>>()
        .expect("wal records decode");
    let index = records
        .iter()
        .position(|(_, r)| matches!(r, WalRecord::TxCommitBatch { actions, .. } if actions.iter().any(|a| contains_bytes(a, needle))))
        .unwrap_or_else(|| panic!("missing commit batch containing {needle}"));
    let end = records
        .get(index + 1)
        .map(|(lsn, _)| *lsn)
        .unwrap_or_else(|| std::fs::metadata(wal_path).expect("wal metadata").len());
    (records[index].0, end)
}

fn batch_entity_payload_contains_text(actions: &[Vec<u8>], needle: &str) -> bool {
    actions.iter().any(|bytes| {
        match StoreWalAction::decode(bytes).expect("store WAL action decodes") {
            StoreWalAction::UpsertEntityRecord { record, .. } => contains_bytes(&record, needle),
            StoreWalAction::BulkUpsertEntityRecords { records, .. } => {
                records.iter().any(|r| contains_bytes(r, needle))
            }
            _ => false,
        }
    })
}

fn batch_mutates_collection(actions: &[Vec<u8>], expected: &str) -> bool {
    actions.iter().any(|bytes| {
        matches!(
            StoreWalAction::decode(bytes).expect("store WAL action decodes"),
            StoreWalAction::UpsertEntityRecord { collection, .. }
                | StoreWalAction::DeleteEntityRecord { collection, .. }
                | StoreWalAction::BulkUpsertEntityRecords { collection, .. }
                | StoreWalAction::RefreshCollection { collection, .. }
                if collection == expected
        )
    })
}

/// Drop the last byte of one WAL record (and any later records) to simulate a torn commit batch.
fn tear_wal_record_at(path: &Path, record_start: u64, record_end: u64) {
    let file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .expect("open wal");
    let len = file.metadata().expect("wal metadata").len();
    assert!(record_end <= len && record_end > reddb_file::WAL_FILE_HEADER_BYTES as u64);
    file.set_len(record_end - 1).expect("truncate wal");
    file.sync_all().expect("sync truncated wal");
    drop(file);

    let mut saw_torn_record = false;
    for item in WalReader::open(path).expect("truncated wal opens").iter() {
        match item {
            Ok((lsn, _)) => assert!(
                lsn < record_start,
                "the selected commit batch remained complete after truncation"
            ),
            Err(error) => {
                assert_eq!(
                    error.kind(),
                    std::io::ErrorKind::UnexpectedEof,
                    "truncated commit batch must decode as an incomplete WAL tail: {error}"
                );
                saw_torn_record = true;
                break;
            }
        }
    }
    assert!(
        saw_torn_record,
        "truncated WAL must expose an incomplete tail"
    );
}

#[test]
fn transactions_doc_includes_canonical_reservation_recipe_without_external_coordinator() {
    assert!(TRANSACTIONS_DOC.contains("## Canonical reservation recipe"));
    assert!(TRANSACTIONS_DOC.contains("idempotency key"));
    assert!(!TRANSACTIONS_DOC.contains("Redis"));
}

#[test]
fn reservation_recipe_claims_units_key_and_queue_work_in_one_transaction() {
    let rt = in_memory_runtime();
    setup_reservation_schema(&rt);
    set_current_connection_id(145601);
    assert_eq!(
        reserve_units(&rt, "reserve-1", 2),
        ReservationAttempt::Created {
            reservation_id: "resv-reserve-1".into(),
            units_claimed: 2
        }
    );
    assert_eq!(
        reserve_units(&rt, "reserve-1", 2),
        ReservationAttempt::Existing {
            reservation_id: "resv-reserve-1".into(),
            units_claimed: 2
        }
    );
    assert_eq!(
        units_reserved_for(&rt, "reserve-1"),
        2,
        "retry must not claim duplicate resource units"
    );
    assert_eq!(
        idempotency_count(&rt, "reserve-1"),
        1,
        "retry must not create a duplicate idempotency outcome"
    );
    assert_eq!(
        queued_work_count(&rt),
        1,
        "retry must not enqueue duplicate downstream work"
    );
    clear_current_connection_id();
}

#[test]
fn reservation_rollback_discards_claim_key_and_queue_work() {
    let rt = in_memory_runtime();
    setup_reservation_schema(&rt);
    set_current_connection_id(145602);
    stage_reservation_steps(&rt, "rollback-key", 1);
    exec(&rt, "ROLLBACK");
    assert_eq!(
        units_reserved_for(&rt, "rollback-key"),
        0,
        "rollback must remove claimed resource state"
    );
    assert_eq!(
        idempotency_count(&rt, "rollback-key"),
        0,
        "rollback must remove the idempotency outcome"
    );
    assert_eq!(
        queued_work_count(&rt),
        0,
        "rollback must remove queued downstream work"
    );
    clear_current_connection_id();
}

#[test]
fn reservation_commit_has_no_wal_prefix_with_claim_without_key_or_work() {
    let db = support::temp_db_file("transactional-reservation-recipe");
    let wal_path = reddb_file::unified_wal_path(db.path());
    let rt = persistent_runtime(&db);
    setup_reservation_schema(&rt);
    let before_batches = store_commit_batches(&wal_path).len();

    set_current_connection_id(145603);
    assert_eq!(
        reserve_units(&rt, "reserve-wal", 1),
        ReservationAttempt::Created {
            reservation_id: "resv-reserve-wal".into(),
            units_claimed: 1
        }
    );
    clear_current_connection_id();

    let batches = store_commit_batches(&wal_path);
    let batch = batches[before_batches..]
        .iter()
        .find(|a| {
            batch_entity_payload_contains_text(a, "reserve-wal")
                && batch_mutates_collection(a, "inventory_units")
        })
        .expect("the reservation transaction must create a durable commit batch");
    for col in [
        "inventory_units",
        "reservation_idempotency",
        "reservation_work",
    ] {
        assert!(
            batch_mutates_collection(batch, col),
            "commit batch must include {col}"
        );
    }
}

#[test]
fn reservation_commit_recovers_all_three_effects_after_reopen() {
    let db = support::temp_db_file("transactional-reservation-recipe-recover");
    {
        let rt = persistent_runtime(&db);
        setup_reservation_schema(&rt);
        set_current_connection_id(145606);
        assert_eq!(
            reserve_units(&rt, "reserve-durable", 2),
            ReservationAttempt::Created {
                reservation_id: "resv-reserve-durable".into(),
                units_claimed: 2
            }
        );
        clear_current_connection_id();
    }
    {
        let rt = persistent_runtime(&db);
        set_current_connection_id(145607);
        assert_eq!(units_reserved_for(&rt, "reserve-durable"), 2);
        assert_eq!(
            existing_reservation(&rt, "reserve-durable"),
            Some(("resv-reserve-durable".into(), 2))
        );
        assert_eq!(queued_work_count(&rt), 1);
        clear_current_connection_id();
    }
}

#[test]
fn torn_reservation_commit_batch_recovers_none_of_the_three_effects() {
    let db = support::temp_db_file("transactional-reservation-recipe-torn");
    let stable_db_image = db.path().with_extension("stable-copy");
    let wal_path = reddb_file::unified_wal_path(db.path());
    {
        let rt = persistent_runtime(&db);
        setup_reservation_schema(&rt);
        rt.checkpoint().expect("checkpoint stable prefix");
    }
    std::fs::copy(db.path(), &stable_db_image).expect("copy stable db image");
    {
        let rt = persistent_runtime(&db);
        set_current_connection_id(145608);
        assert_eq!(
            reserve_units(&rt, "reserve-crash", 2),
            ReservationAttempt::Created {
                reservation_id: "resv-reserve-crash".into(),
                units_claimed: 2
            }
        );
        clear_current_connection_id();
    }
    let (start, end) = commit_batch_span_containing(&wal_path, "reserve-crash");
    std::fs::copy(&stable_db_image, db.path()).expect("restore stable db image");
    let _ = std::fs::remove_file(&stable_db_image);
    tear_wal_record_at(&wal_path, start, end);
    {
        let rt = persistent_runtime(&db);
        set_current_connection_id(145609);
        assert_eq!(units_reserved_for(&rt, "reserve-crash"), 0);
        assert_eq!(available_unit_count(&rt), 3);
        assert_eq!(existing_reservation(&rt, "reserve-crash"), None);
        assert_eq!(queued_work_count(&rt), 0);
        clear_current_connection_id();
    }
}
