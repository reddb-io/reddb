#[allow(dead_code)]
#[path = "../../support/mod.rs"]
mod support;

use std::collections::BTreeMap;
use std::sync::Arc;

use reddb::application::ExecuteQueryInput;
use reddb::replication::cdc::ChangeRecord;
use reddb::replication::logical::{ApplyMode, LogicalChangeApplier};
use reddb::replication::primary::LogicalWalSpool;
use reddb::replication::ReplicationConfig;
use reddb::storage::{EntityKind, RedDB, UnifiedStore};
use reddb::{RedDBOptions, RedDBRuntime};

fn temp_path(prefix: &str) -> support::TempDbFile {
    support::temp_db_file(prefix)
}

fn exec(query: &RedDBRuntime, sql: &str) {
    query
        .execute(ExecuteQueryInput {
            query: sql.to_string(),
        })
        .unwrap_or_else(|err| panic!("query should succeed: {sql}\nerror: {err:?}"));
}

fn entity_count(replica: &RedDB, collection: &str) -> usize {
    replica
        .store()
        .get_collection(collection)
        .map(|manager| manager.query_all(|_| true).len())
        .unwrap_or(0)
}

fn live_rows(store: &Arc<UnifiedStore>, collection: &str) -> BTreeMap<u64, Vec<(String, String)>> {
    let Some(manager) = store.get_collection(collection) else {
        return BTreeMap::new();
    };
    let mut rows: BTreeMap<u64, Vec<(String, String)>> = BTreeMap::new();
    for entity in manager.query_all(|e| matches!(e.kind, EntityKind::TableRow { .. })) {
        if entity.xmax != 0 {
            continue;
        }
        let Some(row) = entity.data.as_row() else {
            continue;
        };
        let names: Vec<String> = if let Some(schema) = &row.schema {
            schema.as_ref().clone()
        } else if let Some(named) = &row.named {
            named.keys().cloned().collect()
        } else {
            continue;
        };
        let mut fields: Vec<(String, String)> = names
            .into_iter()
            .filter_map(|name| row.get_field(&name).map(|v| (name, format!("{v:?}"))))
            .collect();
        fields.sort();
        let logical = entity.logical_id().raw();
        assert!(
            rows.insert(logical, fields).is_none(),
            "two live versions share logical_id {logical} in '{collection}' — \
             duplicate live row (issue #813 inflation)"
        );
    }
    rows
}

fn drive_primary(
    primary_path: &std::path::Path,
    collection: &str,
    setup: &[&str],
) -> (Vec<ChangeRecord>, BTreeMap<u64, Vec<(String, String)>>) {
    let primary_rt = {
        let opts = RedDBOptions::persistent(&primary_path.to_string_lossy().to_string())
            .with_replication(ReplicationConfig::primary());
        RedDBRuntime::with_options(opts).expect("open primary")
    };
    {
        let query = &primary_rt;
        for sql in setup {
            exec(&query, sql);
        }
    }
    primary_rt.db().flush().expect("flush primary");

    let primary_live = live_rows(&primary_rt.db().store(), collection);

    primary_rt
        .primary_replication()
        .expect("primary")
        .sync_durable_projections()
        .expect("the records reach the file");
    let spool = LogicalWalSpool::open(primary_path).expect("open spool");
    let raw = spool.read_since(0, usize::MAX).expect("read spool");
    drop(primary_rt);

    let records = raw
        .into_iter()
        .map(|(lsn, bytes)| {
            ChangeRecord::decode(&bytes)
                .unwrap_or_else(|err| panic!("decode spool record lsn={lsn}: {err}"))
        })
        .collect();
    (records, primary_live)
}

fn replay_from_zero(replica: &RedDB, records: &[ChangeRecord]) {
    let applier = LogicalChangeApplier::new(0);
    for record in records {
        applier
            .apply(replica, record, ApplyMode::Replica)
            .unwrap_or_else(|err| panic!("apply lsn={} failed: {err}", record.lsn));
    }
}

#[test]
fn repull_from_lsn_zero_does_not_inflate_table_rows() {
    let primary_path = temp_path("primary-rows");
    let replica_path = temp_path("replica-rows");

    let (records, _) = drive_primary(
        &primary_path,
        "accounts",
        &[
            "CREATE TABLE accounts (id INTEGER, name TEXT)",
            "INSERT INTO accounts (id, name) VALUES (1, 'a')",
            "INSERT INTO accounts (id, name) VALUES (2, 'b')",
            "INSERT INTO accounts (id, name) VALUES (3, 'c')",
            "INSERT INTO accounts (id, name) VALUES (4, 'd')",
            "INSERT INTO accounts (id, name) VALUES (5, 'e')",
        ],
    );
    assert!(!records.is_empty(), "primary must spool the inserts");

    let replica = RedDB::open(&replica_path).expect("open replica");

    replay_from_zero(&replica, &records);
    let after_first = entity_count(&replica, "accounts");
    assert_eq!(after_first, 5, "first replay must land exactly 5 rows");

    replay_from_zero(&replica, &records);
    let after_second = entity_count(&replica, "accounts");
    assert_eq!(
        after_second, after_first,
        "re-pull from LSN 0 must converge: expected {after_first} rows, got {after_second}"
    );

    drop(replica);
}

#[test]
fn repeated_repull_from_zero_stays_flat() {
    let primary_path = temp_path("primary-flap");
    let replica_path = temp_path("replica-flap");

    let (records, primary_live) = drive_primary(
        &primary_path,
        "widgets",
        &[
            "CREATE TABLE widgets (id INTEGER, label TEXT)",
            "INSERT INTO widgets (id, label) VALUES (10, 'x')",
            "INSERT INTO widgets (id, label) VALUES (20, 'y')",
            "INSERT INTO widgets (id, label) VALUES (30, 'z')",
        ],
    );

    let replica = RedDB::open(&replica_path).expect("open replica");

    for _ in 0..5 {
        replay_from_zero(&replica, &records);
        assert_eq!(
            live_rows(&replica.store(), "widgets"),
            primary_live,
            "every re-pull must converge to the primary's live row set"
        );
    }

    drop(replica);
}

#[test]
fn repull_with_updates_converges_to_primary_live_set() {
    let primary_path = temp_path("primary-upd");
    let replica_path = temp_path("replica-upd");

    let (records, primary_live) = drive_primary(
        &primary_path,
        "inventory",
        &[
            "CREATE TABLE inventory (id INTEGER, qty INTEGER)",
            "INSERT INTO inventory (id, qty) VALUES (1, 100)",
            "INSERT INTO inventory (id, qty) VALUES (2, 200)",
            "UPDATE inventory SET qty = 999 WHERE id = 1",
            "UPDATE inventory SET qty = 777 WHERE id = 1",
            "UPDATE inventory SET qty = 555 WHERE id = 2",
        ],
    );

    assert_eq!(primary_live.len(), 2, "primary must show two live rows");

    let replica = RedDB::open(&replica_path).expect("open replica");

    replay_from_zero(&replica, &records);
    assert_eq!(
        live_rows(&replica.store(), "inventory"),
        primary_live,
        "after first replay the replica's live rows must equal the primary's \
         (a stale live version would mean the pre-update row was never superseded)"
    );

    replay_from_zero(&replica, &records);
    assert_eq!(
        live_rows(&replica.store(), "inventory"),
        primary_live,
        "re-pull from LSN 0 must remain convergent — no duplicate live rows"
    );

    drop(replica);
}

#[test]
fn claim_update_replay_applies_primary_winner_not_replica_candidate() {
    let primary_path = temp_path("primary-claim");
    let replica_path = temp_path("replica-claim");

    let (records, primary_live) = drive_primary(
        &primary_path,
        "claim_jobs",
        &[
            "CREATE TABLE claim_jobs (id INTEGER, rank INTEGER, status TEXT)",
            "CREATE INDEX idx_claim_jobs_rank ON claim_jobs (rank)",
            "INSERT INTO claim_jobs (id, rank, status) VALUES (1, 10, 'ready')",
            "INSERT INTO claim_jobs (id, rank, status) VALUES (2, 20, 'ready')",
            "UPDATE claim_jobs SET status = 'claimed' WHERE status = 'ready' \
             CLAIM LIMIT 1 ORDER BY rank ASC",
        ],
    );

    let replica = RedDB::open(&replica_path).expect("open replica");
    replay_from_zero(&replica, &records);

    assert_eq!(
        live_rows(&replica.store(), "claim_jobs"),
        primary_live,
        "replica replay must materialize the primary's claimed row instead of re-running candidate selection locally"
    );

    drop(replica);
}
