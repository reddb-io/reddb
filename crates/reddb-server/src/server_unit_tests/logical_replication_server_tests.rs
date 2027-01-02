use std::path::PathBuf;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use reddb_types::Value;

use crate::api::{RedDBError, RedDBResult};
use crate::application::entity::{metadata_from_json, metadata_to_json};
use crate::cluster::op_dedup::{
    compute_request_fingerprint, encode_record, OpDedupRecord, OpOutcomeSummary, OperationId,
};
use crate::cluster::op_dedup_store::OpDedupStoreExt;
use crate::ec::transactions::{set_applied, transaction_row, EcOperation};
use crate::ec::{config::EcFieldConfig, consolidation, RedDBRuntimeEcExt};
use crate::replication::cdc::{
    change_record_from_entity, ChangeOperation as Op, ChangeRecord, RangeAuthority,
};
use crate::replication::logical::{
    ApplyMode as Mode, ApplyOutcome as Out, LogicalApplyError as Lae, LogicalChangeApplier,
};
use crate::replication::ReplicationConfig;
use crate::runtime::RedDBRuntime;
use crate::storage::unified::store::{DeferredStoreWalActions, RowPublication, ROW_VERSION_WALKS};
use crate::storage::{
    EntityData, EntityId, EntityKind, Metadata, RedDB, RowData, UnifiedEntity, UnifiedStore,
};
use crate::RedDBOptions;

fn eid(id: u64) -> EntityId {
    EntityId::new(id)
}

fn ap(lsn: u64) -> LogicalChangeApplier {
    LogicalChangeApplier::new(lsn)
}

fn get_row(st: &UnifiedStore, c: &str, id: u64) -> Option<UnifiedEntity> {
    st.try_get(c, eid(id), usize::MAX).unwrap()
}

fn get_meta(st: &UnifiedStore, c: &str, id: u64) -> Option<Metadata> {
    st.try_get_metadata(c, eid(id), usize::MAX).unwrap()
}

fn row_applied(row: &UnifiedEntity) -> Option<&Value> {
    row.data.as_row().unwrap().get_field("applied")
}

fn walks() -> usize {
    ROW_VERSION_WALKS.with(|w| w.get())
}

fn reset_walks() {
    ROW_VERSION_WALKS.with(|w| w.set(0));
}

fn dev_opts(path: PathBuf) -> RedDBOptions {
    RedDBOptions::persistent(path)
        .with_storage_profile(crate::storage::StorageDeployPreset::PrimaryReplicaDev.selection())
        .unwrap()
        .with_background_work(false)
        .with_replica_loop_enabled(false)
        .with_auto_checkpoint(0)
}

fn row_entity(
    table: &str,
    id: u64,
    lid: u64,
    ts: u64,
    seq: u64,
    cols: &[(&str, Value)],
) -> UnifiedEntity {
    let (ns, vs): (Vec<_>, Vec<_>) = cols
        .iter()
        .map(|(k, v)| ((*k).to_owned(), v.clone()))
        .unzip();
    let mut e = UnifiedEntity::new(
        eid(id),
        EntityKind::TableRow {
            table: Arc::from(table),
            row_id: lid,
        },
        EntityData::Row(RowData::with_names(vs, ns)),
    );
    if lid != id {
        e.set_logical_id(eid(lid));
    }
    (e.created_at, e.updated_at, e.sequence_id) = (ts, ts, seq);
    e
}

fn row_rec(lsn: u64, op: Op, coll: &str, kind: &str, e: &UnifiedEntity, fv: u32) -> ChangeRecord {
    change_record_from_entity(lsn, 100 + lsn, op, coll, kind, e, fv, None)
}

fn fence(range_id: u64, min_term: u64, min_ownership_epoch: u64) -> RangeAuthority {
    RangeAuthority {
        range_id,
        min_term,
        min_ownership_epoch,
    }
}

fn apply_ok(a: &LogicalChangeApplier, db: &RedDB, r: &ChangeRecord) -> Out {
    a.apply(db, r, Mode::Replica).unwrap()
}

fn fail_wal(db: &RedDB) {
    db.store()
        .test_fail_deferred_wal_append
        .store(true, Ordering::Release);
}

fn wal_fail_flag(rt: &RedDBRuntime) -> bool {
    rt.db()
        .store()
        .test_fail_deferred_wal_append
        .load(Ordering::Acquire)
}

fn publish_lsn<'a>(
    st: &'a UnifiedStore,
    lsn: u64,
) -> impl FnMut(DeferredStoreWalActions) -> RedDBResult<()> + 'a {
    move |actions| {
        let ctrl = crate::json!({"last_applied_lsn": lsn});
        st.publish_replica_control_with_wal(&[], &ctrl, actions)
            .map_err(RedDBError::from)
    }
}

fn batch_with_lsn(
    a: &LogicalChangeApplier,
    rt: &RedDBRuntime,
    rs: &[ChangeRecord],
) -> Result<usize, Lae> {
    let db = rt.db();
    let st = db.store();
    let mut p = publish_lsn(&st, rs.last().unwrap().lsn);
    a.apply_replica_batch_with_progress(&db, rs, None, Some(&mut p))
}

fn seed_wallet(rt: &RedDBRuntime) -> EntityId {
    rt.db()
        .row("wallets", vec![("balance", Value::Float(10.0))])
        .save()
        .unwrap()
}

fn ec_pair(rt: &RedDBRuntime, id: EntityId) -> (f64, u64) {
    let s = rt.ec_status("wallets", "balance", id.raw());
    (s.consolidated, s.pending_transactions)
}

fn consolidate_updates(
    st: &UnifiedStore,
    cfg: &EcFieldConfig,
    id: u64,
    lsn: u64,
    meta: Option<crate::json::Value>,
) -> (u64, Vec<ChangeRecord>) {
    let mut ms = Vec::new();
    let fv = st.format_version();
    let res = consolidation::consolidate_with(st, cfg, Some(id), |rows| {
        for (c, row, _) in rows.replacements {
            ms.push(change_record_from_entity(
                lsn,
                100 + lsn,
                Op::Update,
                c,
                "row",
                &row,
                fv,
                meta.clone(),
            ));
        }
        Ok(())
    })
    .unwrap();
    (res.errors, ms)
}

fn assert_refused_wal(rx: &RedDBRuntime, a: &LogicalChangeApplier, prior: u64) {
    assert!(!wal_fail_flag(rx));
    assert_eq!(a.last_applied_lsn(), 1);
    assert_eq!(rx.current_durable_logical_lsn(), prior);
}

fn reopen_rx(opts: &RedDBOptions, rx: RedDBRuntime, cp: bool) -> RedDBRuntime {
    if cp {
        rx.checkpoint().unwrap();
    }
    drop(rx);
    RedDBRuntime::with_options(opts.clone()).unwrap()
}

#[test]
fn failed_same_id_counter_replay_restores_rows_and_progress_after_restart() {
    for (batch, prog) in [(false, false), (true, false), (true, true)] {
        let dir = tempfile::tempdir().unwrap();
        let opts = dev_opts(dir.path().join("receiver.rdb"));
        let cfg = EcFieldConfig::new("wallets", "balance");
        let log = cfg.tx_collection_name();
        let seed = RedDBRuntime::with_options(opts.clone()).unwrap();
        let id = seed_wallet(&seed);
        let tx = seed
            .ec_add("wallets", "balance", id.raw(), 7.0, None)
            .unwrap();
        let st = seed.db().store();
        let before_m = metadata_from_json(&crate::json!({"source":"before"})).unwrap();
        st.set_metadata("wallets", id, before_m).unwrap();
        let after_j = crate::json!({"source":"after"});
        let (errs, ms) = consolidate_updates(&st, &cfg, id.raw(), 2, Some(after_j.clone()));
        assert_eq!((errs, ms.len()), (0, 2));
        let wave = [
            ChangeRecord::for_transaction(2, 102, ms.clone()),
            ChangeRecord::for_transaction(3, 103, ms),
        ];
        seed.checkpoint().unwrap();
        drop((st, seed));
        let ropts = opts.with_replication(ReplicationConfig::replica("127.0.0.1:1"));
        let check = |rt: &RedDBRuntime, ok: bool| {
            assert_eq!(ec_pair(rt, id), if ok { (17.0, 0) } else { (10.0, 1) });
            let st = rt.db().store();
            let (m, meta) = st
                .try_get_with_metadata(&log, eid(tx), usize::MAX)
                .unwrap()
                .unwrap();
            assert_eq!(row_applied(&m), Some(&Value::Boolean(ok)));
            let exp_m = if ok {
                after_j.clone()
            } else {
                crate::json!({})
            };
            assert_eq!(metadata_to_json(&meta.unwrap_or_default()), exp_m);
            let wm = get_meta(&st, "wallets", id.raw()).unwrap();
            let src = if ok { "after" } else { "before" };
            assert_eq!(metadata_to_json(&wm), crate::json!({"source": src}));
        };
        let replay = |rt: &RedDBRuntime, a: &LogicalChangeApplier| {
            if !batch {
                return a.apply(&rt.db(), &wave[0], Mode::Replica).map(|_| ());
            }
            if prog {
                return batch_with_lsn(a, rt, &wave).map(|_| ());
            }
            a.apply_replica_batch_with_progress(&rt.db(), &wave, None, None)
                .map(|_| ())
        };
        let rx = RedDBRuntime::with_options(ropts.clone()).unwrap();
        check(&rx, false);
        let prior = rx.current_durable_logical_lsn();
        let a = ap(1);
        fail_wal(&rx.db());
        replay(&rx, &a).expect_err("refuse");
        assert_refused_wal(&rx, &a, prior);
        check(&rx, false);
        let rx = reopen_rx(&ropts, rx, true);
        check(&rx, false);
        assert_eq!(rx.current_durable_logical_lsn(), prior);
        for _ in 0..2 {
            let a = ap(1);
            replay(&rx, &a).unwrap();
            assert_eq!(a.last_applied_lsn(), if batch { 3 } else { 2 });
            check(&rx, true);
        }
        let rx = reopen_rx(&ropts, rx, false);
        check(&rx, true);
        if prog {
            assert_eq!(rx.current_durable_logical_lsn(), 3);
        }
    }
}

fn check_counter_replay_after_refused_progress(batch_len: usize) {
    let dir = tempfile::tempdir().unwrap();
    let opts = dev_opts(dir.path().join("receiver.rdb"));
    let seed = RedDBRuntime::with_options(opts.clone()).unwrap();
    let id = seed_wallet(&seed);
    let st = seed.db().store();
    let cfg = EcFieldConfig::new("wallets", "balance");
    let log = cfg.tx_collection_name();
    let marker = transaction_row(&st, &log, id.raw(), "balance", 7.0, EcOperation::Add, None);
    let wallet = get_row(&st, "wallets", id.raw()).unwrap();
    let mut applied = marker.clone();
    set_applied(&mut applied, true, true).unwrap();
    let mut rows = RowPublication {
        replacements: vec![(log.clone(), applied, None)],
        ..Default::default()
    };
    consolidation::set_counter_value(&mut rows, &st, &cfg, wallet, 17.0).unwrap();
    let fv = st.format_version();
    let ms = rows
        .replacements
        .iter()
        .map(|(c, r, _)| row_rec(3, Op::Update, c, "row", r, fv))
        .collect();
    let wave = [
        row_rec(2, Op::Insert, &log, "row", &marker, fv),
        ChangeRecord::for_transaction(3, 103, ms),
    ];
    let batch = &wave[..batch_len];
    seed.checkpoint().unwrap();
    drop((st, seed));
    let ropts = opts.with_replication(ReplicationConfig::replica("127.0.0.1:1"));
    let check = |rt: &RedDBRuntime, bal: f64, pend: u64, ok: Option<bool>| {
        assert_eq!(ec_pair(rt, id), (bal, pend));
        let row = get_row(&rt.db().store(), &log, marker.id.raw());
        if let Some(a) = ok {
            assert_eq!(row_applied(&row.unwrap()), Some(&Value::Boolean(a)));
        } else {
            assert!(row.is_none());
        }
    };
    let rx = RedDBRuntime::with_options(ropts.clone()).unwrap();
    check(&rx, 10.0, 0, None);
    let prior = rx.current_durable_logical_lsn();
    for _ in 0..2 {
        let a = ap(1);
        fail_wal(&rx.db());
        batch_with_lsn(&a, &rx, batch).expect_err("refuse");
        assert_refused_wal(&rx, &a, prior);
        check(&rx, 10.0, 0, None);
    }
    let rx = reopen_rx(&ropts, rx, true);
    assert_eq!(rx.current_durable_logical_lsn(), prior);
    check(&rx, 10.0, 0, None);
    let a = ap(1);
    assert_eq!(batch_with_lsn(&a, &rx, batch).unwrap(), batch_len);
    if batch_len == 1 {
        assert_eq!(a.last_applied_lsn(), 2);
        check(&rx, 10.0, 1, Some(false));
        assert_eq!(batch_with_lsn(&a, &rx, &wave[1..]).unwrap(), 1);
    }
    assert_eq!(a.last_applied_lsn(), 3);
    check(&rx, 17.0, 0, Some(true));
    let rx = reopen_rx(&ropts, rx, false);
    assert_eq!(rx.current_durable_logical_lsn(), 3);
    check(&rx, 17.0, 0, Some(true));
}

#[test]
fn failed_mixed_counter_replay_removes_new_marker_before_restart_and_retry() {
    check_counter_replay_after_refused_progress(2);
}

#[test]
fn failed_plain_counter_replay_removes_new_marker_before_restart_and_retry() {
    check_counter_replay_after_refused_progress(1);
}

#[test]
fn replay_of_existing_counter_markers_walks_versions_once_per_collection() {
    let dir = tempfile::tempdir().unwrap();
    let opts = RedDBOptions::persistent(dir.path().join("receiver.rdb"))
        .with_background_work(false)
        .with_auto_checkpoint(0);
    let seed = RedDBRuntime::with_options(opts.clone()).unwrap();
    let id = seed_wallet(&seed);
    let add = || {
        for _ in 0..100 {
            seed.ec_add("wallets", "balance", id.raw(), 1.0, None)
                .unwrap();
        }
    };
    add();
    let c = seed
        .ec_consolidate("wallets", "balance", Some(id.raw()))
        .unwrap();
    assert_eq!(c.transactions_applied, 100);
    add();
    let cfg = EcFieldConfig::new("wallets", "balance");
    let st = seed.db().store();
    let (_, ms) = consolidate_updates(&st, &cfg, id.raw(), 1, None);
    assert_eq!(ms.len(), 101);
    let tx = ChangeRecord::for_transaction(1, 101, ms);
    seed.checkpoint().unwrap();
    drop((st, seed));
    let rx = RedDBRuntime::with_options(opts).unwrap();
    reset_walks();
    apply_ok(&ap(0), &rx.db(), &tx);
    assert!(walks() <= 2);
    assert_eq!(ec_pair(&rx, id), (210.0, 0));
}

#[test]
fn range_batch_atomically_applies_op_dedup_records_and_rejects_tampered_payloads() {
    crate::server_ports::install_server_ports();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("mirror_op_dedup.rdb");
    let auth = fence(4, 2, 3);
    let stamp = |r: ChangeRecord| r.with_range_authority(4, 3).with_term(2);
    let urow = |lsn: u64, id: u64, fv: u32| {
        let cols = [("id", Value::Integer(id as i64))];
        let e = row_entity("users", id, id, 10_000 + lsn, lsn, &cols);
        stamp(row_rec(lsn, Op::Insert, "users", "row", &e, fv))
    };
    let mk_op = |id: &str, lsn: u64, p: &[u8]| OpDedupRecord {
        operation_id: OperationId::new(id, 10_000 + lsn).unwrap(),
        request_fingerprint_blake3: compute_request_fingerprint("users", 4, p),
        outcome: OpOutcomeSummary {
            applied_lsn: lsn,
            ownership_epoch: 3,
            affected_rows: 1,
            result_digest_blake3: *blake3::hash(&lsn.to_le_bytes()).as_bytes(),
        },
    };
    let dedup = |lsn, id, b| {
        stamp(ChangeRecord::for_op_dedup(
            lsn,
            10_000 + lsn,
            "users",
            4,
            id,
            b,
        ))
    };
    let tx = |lsn, ms| stamp(ChangeRecord::for_transaction(lsn, 10_000 + lsn, ms));
    let enc = |o: &OpDedupRecord| encode_record(o).unwrap();
    let has = |db: &RedDB, id| db.store().get("users", eid(id)).is_some();
    let ops = |db: &RedDB| db.store().load_range_op_dedup_table("users", 4).unwrap();
    let clsns = |db: &RedDB| {
        let r = db
            .store()
            .range_cursor_with_committed_lsn("users", 4)
            .unwrap();
        r.map(|(c, cl)| (c.lsn, cl))
    };
    let op1 = mk_op("op-top-level", 2, b"row1");
    let op2 = mk_op("op-tx-envelope", 3, b"row2");
    let op3 = mk_op("op-tampered", 5, b"row3");
    {
        let (db, a) = (RedDB::open(&path).unwrap(), ap(0));
        let fv = db.store().format_version();
        let rb = |rs: &[ChangeRecord]| a.apply_range_batch(&db, rs, &auth);
        let n = rb(&[urow(1, 101, fv), dedup(2, "op-top-level", enc(&op1))]).unwrap();
        assert_eq!((n, a.last_applied_lsn()), (2, 2));
        assert!(has(&db, 101));
        assert_eq!(ops(&db).get("op-top-level"), Some(&op1));
        assert_eq!(
            db.store().stage_range_committed_lsn("users", 4, 2).unwrap(),
            2
        );
        let env = tx(
            3,
            vec![urow(3, 102, fv), dedup(3, "op-tx-envelope", enc(&op2))],
        );
        assert_eq!(rb(&[env]).unwrap(), 1);
        assert_eq!(a.last_applied_lsn(), 3);
        assert!(has(&db, 102));
        assert_eq!(clsns(&db), Some((3, 2)));
        let r3 = urow(4, 103, fv);
        let mut bad = enc(&op3);
        *bad.last_mut().unwrap() ^= 0x01;
        assert!(rb(&[r3.clone(), dedup(5, "op-tampered", bad.clone())]).is_err());
        assert_eq!(a.last_applied_lsn(), 3);
        assert!(!has(&db, 103));
        assert!(rb(&[tx(4, vec![r3, dedup(4, "op-tampered", bad)])]).is_err());
        assert_eq!(a.last_applied_lsn(), 3);
        assert!(!has(&db, 103));
    }
    let db = RedDB::open(&path).unwrap();
    assert!(has(&db, 101) && has(&db, 102) && !has(&db, 103));
    let tbl = ops(&db);
    assert_eq!(tbl.len(), 2);
    assert_eq!(tbl.get("op-top-level"), Some(&op1));
    assert_eq!(tbl.get("op-tx-envelope"), Some(&op2));
    assert_eq!(clsns(&db), Some((3, 2)));
}
