use crate::runtime_ext::RuntimeTestExt;
#[allow(dead_code)]
#[path = "../../support/mod.rs"]
mod support;

use std::path::Path;

use reddb::application::NativeUseCases;
use reddb::replication::cdc::{ChangeOperation, ChangeRecord};
use reddb::replication::logical::{ApplyMode, LogicalChangeApplier};
use reddb::replication::primary::LogicalWalSpool;
use reddb::replication::ReplicationConfig;
use reddb::storage::RedDB;
use reddb::{RedDBOptions, RedDBRuntime};

fn temp_path(prefix: &str) -> support::TempDbFile {
    support::temp_db_file(prefix)
}

fn read_spool(path: &Path) -> Vec<ChangeRecord> {
    let spool = LogicalWalSpool::open(path).expect("");
    spool
        .read_since(0, usize::MAX)
        .expect("")
        .into_iter()
        .map(|(lsn, bytes)| {
            ChangeRecord::decode(&bytes).unwrap_or_else(|err| panic!("{lsn} {err}"))
        })
        .collect()
}

fn replay(replica: &RedDB, records: impl IntoIterator<Item = ChangeRecord>) {
    let applier = LogicalChangeApplier::new(0);
    for record in records {
        applier
            .apply(replica, &record, ApplyMode::Replica)
            .unwrap_or_else(|err| panic!("{} {err}", record.lsn));
    }
}

fn physical_count(db: &RedDB, collection: &str) -> usize {
    db.store()
        .get_collection(collection)
        .map(|manager| manager.query_all(|_| true).len())
        .unwrap_or(0)
}

#[test]
fn primary_ttl_sweep_replicates_delete_to_replica() {
    let primary_path = temp_path("primary-delete");
    let replica_path = temp_path("replica-delete");

    {
        let primary = RedDBRuntime::with_options(
            RedDBOptions::persistent(&primary_path).with_replication(ReplicationConfig::primary()),
        )
        .expect("");
        primary.exec("CREATE TABLE sessions (id INT, token TEXT)");
        primary.exec("INSERT INTO sessions (id, token, _ttl_ms) VALUES (1, 'a', 1)");

        NativeUseCases::new(&primary)
            .apply_retention_policy()
            .expect("");
        primary.db().flush().expect("");
    }

    let records = read_spool(&primary_path);
    assert!(records.iter().any(|record| {
        record.operation == ChangeOperation::Delete && record.collection == "sessions"
    }));

    let replica = RedDB::open(&replica_path).expect("");
    replay(&replica, records);
    assert_eq!(physical_count(&replica, "sessions"), 0);

    drop(replica);
}

#[test]
fn lagging_replica_filters_expired_row_before_delete_arrives() {
    let primary_path = temp_path("primary-filter");
    let replica_path = temp_path("replica-filter");

    {
        let primary = RedDBRuntime::with_options(
            RedDBOptions::persistent(&primary_path).with_replication(ReplicationConfig::primary()),
        )
        .expect("");
        primary.exec("CREATE TABLE sessions (id INT, token TEXT)");
        primary.exec("INSERT INTO sessions (id, token, _expires_at) VALUES (1, 'a', 1)");
        primary.db().flush().expect("");
    }

    let insert_records = read_spool(&primary_path)
        .into_iter()
        .filter(|record| record.operation == ChangeOperation::Insert)
        .collect::<Vec<_>>();
    assert_eq!(insert_records.len(), 1);

    {
        let replica = RedDB::open_with_options(
            &RedDBOptions::persistent(&replica_path).with_bounded_disk_residency(false),
        )
        .expect("");
        replay(&replica, insert_records);
        replica.flush().expect("");
    }

    let replica = RedDBRuntime::with_options(
        RedDBOptions::persistent(&replica_path)
            .with_replication(ReplicationConfig::replica("http://primary:55055")),
    )
    .expect("");

    let read = replica.exec("SELECT * FROM sessions");
    assert_eq!(read.result.records.len(), 0);
    assert_eq!(physical_count(&replica.db(), "sessions"), 1);
    assert!(NativeUseCases::new(&replica)
        .apply_retention_policy()
        .is_err());

    drop(replica);
}

#[test]
fn replica_hypertable_expiry_sweep_is_read_only_noop() {
    let path = temp_path("hypertable-replica");

    {
        let seed = RedDB::open_with_options(
            &RedDBOptions::persistent(&path).with_bounded_disk_residency(false),
        )
        .expect("");
        seed.flush().expect("");
    }

    let replica = RedDBRuntime::with_options(
        RedDBOptions::persistent(&path)
            .with_replication(ReplicationConfig::replica("http://primary:55055")),
    )
    .expect("");
    let replica_db = replica.db();
    let registry = replica_db.hypertables();
    registry.register(
        reddb::storage::timeseries::HypertableSpec::new("metrics", "ts", 3_600_000_000_000)
            .with_ttl_ns(3_600_000_000_000),
    );
    registry.route("metrics", 0).expect("");

    let sweep =
        replica.exec("SELECT HYPERTABLE_SWEEP_EXPIRED('metrics', 7200000000000) AS dropped");
    assert_eq!(
        sweep.result.records[0].get("dropped"),
        Some(&reddb_types::Value::Integer(0))
    );

    let chunks = replica.exec("SELECT HYPERTABLE_SHOW_CHUNKS('metrics') AS chunks");
    let chunk_count = match chunks.result.records[0].get("chunks") {
        Some(reddb_types::Value::Array(items)) => items.len(),
        other => panic!("{other:?}"),
    };
    assert_eq!(chunk_count, 1);

    drop(replica);
}
