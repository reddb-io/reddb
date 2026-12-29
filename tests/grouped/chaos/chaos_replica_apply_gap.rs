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
fn replica_applier_returns_gap_when_record_skips_lsn() {
    let path = temp_path("apply-gap");
    let db = RedDB::open(&path).unwrap();
    let applier = LogicalChangeApplier::new(0);

    assert_eq!(
        applier
            .apply(&db, &record(1, b"a"), ApplyMode::Replica)
            .unwrap(),
        ApplyOutcome::Applied,
    );
    assert_eq!(applier.last_applied_lsn(), 1);

    let err = applier
        .apply(&db, &record(5, b"e"), ApplyMode::Replica)
        .expect_err("gap must fail closed");
    match err {
        LogicalApplyError::Gap { last, next } => {
            assert_eq!(last, 1);
            assert_eq!(next, 5);
        }
        other => panic!("expected Gap, got {other:?}"),
    }

    assert_eq!(
        applier.last_applied_lsn(),
        1,
        "applier must stay at 1 after Gap; advancing would silently swallow corruption"
    );
}
