use reddb::replication::cdc::ChangeRecord;
use reddb::replication::logical::{
    ApplyMode, ApplyOutcome, LogicalApplyError, LogicalChangeApplier,
};
use reddb::storage::RedDB;

#[allow(dead_code)]
#[path = "../../support/mod.rs"]
mod support;

fn temp_path(prefix: &str) -> support::TempDbFile {
    support::temp_db_file(prefix)
}

fn record(lsn: u64, payload: &[u8]) -> ChangeRecord {
    support::logical_insert_record("users", lsn, 1000 + lsn, payload)
}

#[test]
fn replica_applier_fails_closed_on_lsn_collision_diff_payload() {
    let path = temp_path("divergence");
    let db = RedDB::open(&path).unwrap();
    let applier = LogicalChangeApplier::new(0);

    assert_eq!(
        applier
            .apply(&db, &record(7, b"original"), ApplyMode::Replica)
            .unwrap(),
        ApplyOutcome::Applied
    );
    assert_eq!(applier.last_applied_lsn(), 7);

    let err = applier
        .apply(&db, &record(7, b"forged"), ApplyMode::Replica)
        .expect_err("divergence must fail closed");
    match err {
        LogicalApplyError::Divergence {
            lsn, expected, got, ..
        } => {
            assert_eq!(lsn, 7);
            assert_ne!(expected, got, "hashes must differ");
        }
        other => panic!("expected Divergence, got {other:?}"),
    }

    assert_eq!(
        applier
            .apply(&db, &record(7, b"original"), ApplyMode::Replica)
            .unwrap(),
        ApplyOutcome::Idempotent
    );
}
