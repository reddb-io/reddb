use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use parking_lot::Mutex;
use reddb_types::Value;

use crate::api::DurabilityMode;
use crate::cluster::live_coordinator::deterministic_sim::{
    ChannelSimController, Decision, Point, ReplaySchedule, Schedule, SimConfig, Step,
};
use crate::storage::unified::store::checkpoint_wal::{
    CheckpointWalBatch, CheckpointWalRow, Unlisted, WalRowReference, WalRowReferences,
};
use crate::storage::unified::store::{
    take_republished_collections, StoreCommitCoordinator, StoreWalAction, UnifiedStore,
    STORE_VERSION_V11,
};
use crate::storage::unified::{EntityData, EntityId, RowData, UnifiedEntity};
use crate::{RedDBOptions, RedDBRuntime};

fn table_row_action(
    collection: &str,
    id: u64,
    val: i64,
    payload_len: usize,
) -> (StoreWalAction, Vec<u8>) {
    let mut entity = UnifiedEntity::table_row(EntityId::new(id), collection, 0, vec![]);
    let tag = "x".repeat(payload_len);
    entity.data = EntityData::Row(RowData::with_names(
        vec![Value::Integer(val), Value::Text(tag.into())],
        vec!["n".into(), "tag".into()],
    ));
    let record = UnifiedStore::serialize_entity_record(&entity, None, STORE_VERSION_V11);
    (
        StoreWalAction::UpsertEntityRecord {
            collection: collection.into(),
            record: record.clone(),
        },
        record,
    )
}

fn zero_window_group_commit() -> crate::api::GroupCommitOptions {
    let mut cfg = crate::api::GroupCommitOptions::default();
    cfg.window_us_override = Some(0);
    cfg
}

struct B33aSparseCheckpointOracle;

impl B33aSparseCheckpointOracle {
    fn check_remembered(
        coordinator: &StoreCommitCoordinator,
        got: Option<WalRowReference>,
        expected_ref: WalRowReference,
        expected_bytes: &[u8],
        stale_bytes: Option<&[u8]>,
        context: &str,
    ) -> Result<(), String> {
        let got =
            got.ok_or_else(|| format!("B-33a oracle [{context}]: missing WAL row reference"))?;
        crate::bail_if!(
            got.generation != expected_ref.generation,
            format!(
                "B-33a oracle [{context}]: stale generation: got gen={} expected gen={}",
                got.generation, expected_ref.generation
            )
        );
        crate::bail_if!(
            got.lane != expected_ref.lane || got.offset != expected_ref.offset,
            format!(
                "B-33a oracle [{context}]: stale replacement: got (lane={}, offset={}) expected (lane={}, offset={})",
                got.lane, got.offset, expected_ref.lane, expected_ref.offset
            )
        );
        let expected_crc = crc32fast::hash(expected_bytes);
        crate::bail_if!(
            got.checksum != expected_crc || got.length as usize != expected_bytes.len(),
            format!(
                "B-33a oracle [{context}]: checksum/length mismatch: got (len={}, crc={:#x}) expected (len={}, crc={:#x})",
                got.length,
                got.checksum,
                expected_bytes.len(),
                expected_crc
            )
        );
        let matches_expected = coordinator
            .checkpoint_row_matches(got, expected_bytes)
            .map_err(|err| format!("B-33a oracle [{context}]: WAL proof I/O error: {err}"))?;
        crate::bail_if!(
            !matches_expected,
            format!(
                "B-33a oracle [{context}]: stored reference does not prove expected durable WAL bytes (gen={}, lane={}, offset={})",
                got.generation, got.lane, got.offset
            )
        );
        let materialized = coordinator.checkpoint_row_bytes(got).map_err(|err| {
            format!("B-33a oracle [{context}]: failed to materialize WAL bytes: {err}")
        })?;
        crate::bail_if!(
            materialized != expected_bytes,
            format!("B-33a oracle [{context}]: materialized bytes differ from expected payload")
        );
        if let Some(stale) = stale_bytes {
            crate::bail_if!(
                stale != expected_bytes
                    && coordinator
                        .checkpoint_row_matches(got, stale)
                        .unwrap_or(false),
                format!("B-33a oracle [{context}]: reference still matches stale bytes!")
            );
        }
        Ok(())
    }

    fn check_no_unintended_republish(
        republished: &[String],
        collection: &str,
        context: &str,
    ) -> Result<(), String> {
        let prefix = format!("{collection}:");
        let hits: Vec<&String> = republished
            .iter()
            .filter(|entry| {
                entry.starts_with(&prefix) || entry.contains("differs from its WAL record")
            })
            .collect();
        crate::bail_if!(
            !hits.is_empty(),
            format!(
                "B-33a oracle [{context}]: unintended full republish / WAL mismatch for {collection}: {hits:?}"
            )
        );
        Ok(())
    }
}

#[derive(Clone, Copy)]
enum BuggyRememberMode {
    ReversedOrdering,
    GlobalCrossLaneClock,
}

struct BuggyWalRowReferences {
    mode: BuggyRememberMode,
    rows: HashMap<(String, EntityId), WalRowReference>,
}

impl BuggyWalRowReferences {
    fn new(mode: BuggyRememberMode) -> Self {
        Self {
            mode,
            rows: HashMap::new(),
        }
    }

    fn get(&self, collection: &str, id: EntityId) -> Option<WalRowReference> {
        self.rows.get(&(collection.to_owned(), id)).copied()
    }

    fn remember(&mut self, batch: CheckpointWalBatch) {
        for row in batch.rows {
            let key = (row.collection.to_string(), row.id);
            if let Some(existing) = self.rows.get(&key) {
                match self.mode {
                    BuggyRememberMode::ReversedOrdering => {
                        let incoming_is_newer = row.reference.generation > existing.generation
                            || (row.reference.generation == existing.generation
                                && row.reference.lane == existing.lane
                                && row.reference.offset > existing.offset);
                        if incoming_is_newer {
                            continue;
                        }
                    }
                    BuggyRememberMode::GlobalCrossLaneClock => {
                        if existing.generation > row.reference.generation
                            || (existing.generation == row.reference.generation
                                && row.reference.offset < existing.offset)
                        {
                            continue;
                        }
                    }
                }
            }
            self.rows.insert(key, row.reference);
        }
    }
}

fn deliver_two_batches_reversed(
    name: &str,
    seed: u64,
    batch_a: CheckpointWalBatch,
    batch_b: CheckpointWalBatch,
    refs: Arc<Mutex<WalRowReferences>>,
    limit: usize,
) -> crate::cluster::live_coordinator::deterministic_sim::SimTrace {
    let cfg = SimConfig::new(name, seed, "deliver_B_then_A").with_deadline(Duration::from_secs(3));
    let mut ctrl = ChannelSimController::new(cfg);
    let actor_a = ctrl.actor(0);
    let actor_b = ctrl.actor(1);
    let refs_a = Arc::clone(&refs);
    let t_a = std::thread::spawn(move || {
        assert_eq!(
            actor_a.arrive(Point::ProofReady).expect(""),
            Decision::Continue
        );
        assert_eq!(
            actor_a.arrive(Point::BeforeRemember).expect(""),
            Decision::Continue
        );
        refs_a.lock().remember(batch_a, limit);
    });
    let refs_b = Arc::clone(&refs);
    let t_b = std::thread::spawn(move || {
        assert_eq!(
            actor_b.arrive(Point::ProofReady).expect(""),
            Decision::Continue
        );
        assert_eq!(
            actor_b.arrive(Point::BeforeRemember).expect(""),
            Decision::Continue
        );
        refs_b.lock().remember(batch_b, limit);
        assert_eq!(
            actor_b.arrive(Point::BeforeVisibility).expect(""),
            Decision::Continue
        );
    });
    ctrl.expect_and_decide(Step::new(0, Point::ProofReady, 0), Decision::Continue)
        .expect("");
    ctrl.wait_for_parked(Step::new(0, Point::BeforeRemember, 0))
        .expect("");
    ctrl.expect_and_decide(Step::new(1, Point::ProofReady, 0), Decision::Continue)
        .expect("");
    ctrl.expect_and_decide(Step::new(1, Point::BeforeRemember, 0), Decision::Continue)
        .expect("");
    ctrl.wait_for_parked(Step::new(1, Point::BeforeVisibility, 0))
        .expect("");
    ctrl.expect_and_decide(Step::new(0, Point::BeforeRemember, 0), Decision::Continue)
        .expect("");
    ctrl.expect_and_decide(Step::new(1, Point::BeforeVisibility, 0), Decision::Continue)
        .expect("");
    t_a.join().expect("");
    t_b.join().expect("");
    ctrl.trace("b33a_reversed_delivery_ok")
}

fn row_field<'a>(
    row: &'a RowData,
    schema: Option<&[String]>,
    name: &str,
    fallback_idx: usize,
) -> Option<&'a Value> {
    row.get_field(name).or_else(|| {
        let pos = schema
            .and_then(|cols| cols.iter().position(|c| c == name))
            .unwrap_or(fallback_idx);
        row.columns.get(pos)
    })
}

fn visible_rows_for_snapshot(
    rt: &RedDBRuntime,
    collection: &str,
    snapshot: &reddb_engine::transaction::Snapshot,
) -> Vec<(EntityId, u64, u64, i64, i64, String, Vec<u8>)> {
    let store = rt.db().store();
    let manager = store.get_collection(collection).expect("");
    let schema = manager.column_schema();
    let schema_slice = schema.as_deref().map(Vec::as_slice);
    let mut entities = Vec::new();
    manager
        .try_for_each_entity(usize::MAX, |entity| {
            if snapshot.sees(entity.xmin, entity.xmax) {
                entities.push(entity.clone());
            }
            true
        })
        .expect("");
    let mut out = Vec::with_capacity(entities.len());
    for entity in entities {
        let row = entity.data.as_row().expect("");
        let id = match row_field(row, schema_slice, "id", 0) {
            Some(Value::Integer(v) | Value::BigInt(v)) => *v,
            other => panic!("{other:?}"),
        };
        let val = match row_field(row, schema_slice, "val", 1) {
            Some(Value::Integer(v) | Value::BigInt(v)) => *v,
            other => panic!("{other:?}"),
        };
        let tag = match row_field(row, schema_slice, "tag", 2) {
            Some(Value::Text(s)) => s.to_string(),
            other => panic!("{other:?}"),
        };
        let metadata = manager.get_metadata(entity.id);
        let bytes = UnifiedStore::serialize_entity_record(
            &entity,
            metadata.as_ref(),
            store.format_version(),
        );
        out.push((entity.id, entity.xmin, entity.xmax, id, val, tag, bytes));
    }
    out.sort_by_key(|entry| (entry.3, entry.0));
    out
}

#[test]
fn m18_b33a_sparse_checkpoint_reversed_refs_generation_cut_lanes_and_snapshot_reopen() {
    std::thread::Builder::new()
        .name("m18-b33a-main".into())
        .stack_size(8 * 1024 * 1024)
        .spawn(|| {
            const LIMIT: usize = 1024 * 1024;
            let row_id = EntityId::new(7);
            {
                let dir = tempfile::tempdir().expect("");
                let coordinator = StoreCommitCoordinator::open(
                    dir.path().join("same_gen.wal"),
                    DurabilityMode::WalDurableGrouped,
                    zero_window_group_commit(),
                )
                .expect("");
                let (action_a, bytes_a) = table_row_action("rows", 7, 10, 24);
                let (action_b, bytes_b) = table_row_action("rows", 7, 20, 40);
                let batch_a = coordinator
                    .append_checkpoint_actions(&[action_a])
                    .expect("");
                let batch_b = coordinator
                    .append_checkpoint_actions(&[action_b])
                    .expect("");
                let ref_a = batch_a.rows[0].reference;
                let ref_b = batch_b.rows[0].reference;
                assert_eq!(ref_a.generation, ref_b.generation);
                assert_eq!(ref_a.lane, ref_b.lane);
                assert!(ref_b.offset > ref_a.offset);
                let refs = Arc::new(Mutex::new(WalRowReferences::default()));
                let trace = deliver_two_batches_reversed(
                    "b33a_same_gen_reversed",
                    3301,
                    batch_a,
                    batch_b,
                    Arc::clone(&refs),
                    LIMIT,
                );
                B33aSparseCheckpointOracle::check_remembered(
                    &coordinator,
                    refs.lock().get("rows", row_id),
                    ref_b,
                    &bytes_b,
                    Some(&bytes_a),
                    "same-gen reversed B then A",
                )
                .expect("");
                let replay = ReplaySchedule::from_trace(&trace);
                for (step, decision) in &trace.decisions {
                    assert_eq!(replay.arrive(*step), *decision);
                }
                replay.verify_complete().expect("");
            }
            {
                let dir = tempfile::tempdir().expect("");
                let coordinator = StoreCommitCoordinator::open(
                    dir.path().join("gen_cut.wal"),
                    DurabilityMode::Strict,
                    zero_window_group_commit(),
                )
                .expect("");
                for pad_id in 100..112u64 {
                    let (pad_act, _) = table_row_action("pad", pad_id, pad_id as i64, 256);
                    coordinator.append_checkpoint_actions(&[pad_act]).expect("");
                }
                let (action_a, bytes_a) = table_row_action("rows", 7, 100, 32);
                let batch_a_rev = coordinator
                    .append_checkpoint_actions(std::slice::from_ref(&action_a))
                    .expect("");
                let ref_a = batch_a_rev.rows[0].reference;
                let batch_a_ord = CheckpointWalBatch {
                    rows: vec![CheckpointWalRow {
                        collection: "rows".into(),
                        id: row_id,
                        reference: ref_a,
                    }],
                    bytes: batch_a_rev.bytes,
                    unlisted: Unlisted::Nothing,
                };
                coordinator.truncate().expect("");
                let (action_b, bytes_b) = table_row_action("rows", 7, 200, 48);
                let batch_b_rev = coordinator
                    .append_checkpoint_actions(&[action_b])
                    .expect("");
                let ref_b = batch_b_rev.rows[0].reference;
                let batch_b_ord = CheckpointWalBatch {
                    rows: vec![CheckpointWalRow {
                        collection: "rows".into(),
                        id: row_id,
                        reference: ref_b,
                    }],
                    bytes: batch_b_rev.bytes,
                    unlisted: Unlisted::Nothing,
                };
                assert!(ref_b.generation > ref_a.generation && ref_b.offset < ref_a.offset);
                assert!(!coordinator
                    .checkpoint_row_matches(ref_a, &bytes_a)
                    .expect(""));
                let refs_rev = Arc::new(Mutex::new(WalRowReferences::default()));
                let _trace = deliver_two_batches_reversed(
                    "b33a_gen_cut_reversed",
                    3302,
                    batch_a_rev,
                    batch_b_rev,
                    Arc::clone(&refs_rev),
                    LIMIT,
                );
                B33aSparseCheckpointOracle::check_remembered(
                    &coordinator,
                    refs_rev.lock().get("rows", row_id),
                    ref_b,
                    &bytes_b,
                    Some(&bytes_a),
                    "gen-cut reversed B(G1,low) then A(G0,high)",
                )
                .expect("");
                let mut refs_ord = WalRowReferences::default();
                refs_ord.remember(batch_a_ord, LIMIT);
                refs_ord.remember(batch_b_ord, LIMIT);
                B33aSparseCheckpointOracle::check_remembered(
                    &coordinator,
                    refs_ord.get("rows", row_id),
                    ref_b,
                    &bytes_b,
                    Some(&bytes_a),
                    "gen-cut ordered A(G0,high) then B(G1,low)",
                )
                .expect("");
            }
            {
                let dir = tempfile::tempdir().expect("");
                let coordinator = StoreCommitCoordinator::open_with_options(
                    dir.path().join("two_lanes.wal"),
                    DurabilityMode::WalDurableGrouped,
                    zero_window_group_commit(),
                    2,
                    None,
                )
                .expect("");
                let mut lane1_id = None;
                for candidate in 1..=64u64 {
                    let (probe_act, _) = table_row_action("rows", candidate, 1, 16);
                    let batch = coordinator
                        .append_checkpoint_actions(&[probe_act])
                        .expect("");
                    if batch.rows[0].reference.lane == 1 {
                        lane1_id = Some(candidate);
                        break;
                    }
                }
                let target_raw = lane1_id.expect("");
                let target_id = EntityId::new(target_raw);
                for pad in 0..10u64 {
                    let (p1, _) = table_row_action("pad_a", 500 + pad, pad as i64, 300);
                    let (p2, _) = table_row_action("pad_b", 600 + pad, pad as i64, 300);
                    coordinator.append_checkpoint_actions(&[p1, p2]).expect("");
                }
                let (pad_other, _) = table_row_action("other", 999, 1, 64);
                let (action_a, bytes_a) = table_row_action("rows", target_raw, 111, 24);
                let batch_a_full = coordinator
                    .append_checkpoint_actions(&[pad_other, action_a])
                    .expect("");
                let ref_a = batch_a_full
                    .rows
                    .iter()
                    .find(|r| r.collection.as_ref() == "rows" && r.id == target_id)
                    .expect("")
                    .reference;
                let (action_b, bytes_b) = table_row_action("rows", target_raw, 222, 36);
                let batch_b = coordinator
                    .append_checkpoint_actions(&[action_b])
                    .expect("");
                let ref_b = batch_b.rows[0].reference;
                assert_eq!(ref_a.generation, ref_b.generation);
                assert_eq!(ref_a.lane, 0);
                assert_eq!(ref_b.lane, 1);
                assert!(ref_b.offset < ref_a.offset);
                let mut refs = WalRowReferences::default();
                refs.remember(batch_a_full, LIMIT);
                refs.remember(batch_b, LIMIT);
                B33aSparseCheckpointOracle::check_remembered(
                    &coordinator,
                    refs.get("rows", target_id),
                    ref_b,
                    &bytes_b,
                    Some(&bytes_a),
                    "cross-lane lane0(high) -> lane1(low) same generation",
                )
                .expect("");
            }
            {
                let dir = tempfile::tempdir().expect("");
                let path = dir.path().join("b33a_snapshot_sparse.rdb");
                let mut options = RedDBOptions::persistent(&path)
                    .with_memory_budget(64 * 1024 * 1024)
                    .with_bounded_disk_residency(true)
                    .with_durability_mode(DurabilityMode::WalDurableGrouped);
                options.group_commit.window_us_override = Some(0);
                let mut rt = RedDBRuntime::with_options(options.clone()).expect("");
                rt.stop_background_tasks_for_test();
                rt.exec("CREATE TABLE b33a_items (id INTEGER PRIMARY KEY, val BIGINT, tag TEXT)");
                for id in 1..=8i64 {
                    rt.exec(&format!(
                        "INSERT INTO b33a_items (id, val, tag) VALUES ({id}, {}, 'v1')",
                        100 + id
                    ));
                }
                rt.checkpoint().expect("");
                let _ = take_republished_collections();
                let (old_snap, old_guard) = rt.snapshot_manager().fresh_retained_snapshot();
                let old_rows_before = visible_rows_for_snapshot(&rt, "b33a_items", &old_snap);
                assert_eq!(old_rows_before.len(), 8);
                let old_row3_before = old_rows_before.iter().find(|r| r.3 == 3).expect("").clone();
                assert_eq!(old_row3_before.4, 103);
                assert_eq!(old_row3_before.5, "v1");
                rt.exec("UPDATE b33a_items SET val = 203, tag = 'v2' WHERE id = 3");
                rt.exec(
                    "INSERT INTO b33a_items (id, val, tag) VALUES (3, 303, 'v3') \
                     ON CONFLICT (id) DO UPDATE SET val = EXCLUDED.val, tag = EXCLUDED.tag",
                );
                for _ in 0..4 {
                    rt.try_reclaim_history_burst_for_test();
                }
                let _ = take_republished_collections();
                rt.checkpoint().expect("");
                B33aSparseCheckpointOracle::check_no_unintended_republish(
                    &take_republished_collections(),
                    "b33a_items",
                    "checkpoint with held old snapshot",
                )
                .expect("");
                let old_rows_after_ckpt = visible_rows_for_snapshot(&rt, "b33a_items", &old_snap);
                assert_eq!(old_rows_after_ckpt.len(), 8);
                let old_row3_after_ckpt = old_rows_after_ckpt.iter().find(|r| r.3 == 3).expect("");
                assert_eq!(
                    (
                        old_row3_after_ckpt.0,
                        old_row3_after_ckpt.1,
                        old_row3_after_ckpt.4,
                        old_row3_after_ckpt.5.as_str(),
                    ),
                    (
                        old_row3_before.0,
                        old_row3_before.1,
                        old_row3_before.4,
                        old_row3_before.5.as_str(),
                    )
                );
                assert!(old_row3_after_ckpt.2 != 0);
                let (live_snap, live_guard) = rt.snapshot_manager().fresh_retained_snapshot();
                let live_rows = visible_rows_for_snapshot(&rt, "b33a_items", &live_snap);
                let live_row3 = live_rows.iter().find(|r| r.3 == 3).expect("");
                assert_eq!(live_row3.4, 303);
                assert_eq!(live_row3.5, "v3");
                assert_ne!(live_row3.0, old_row3_before.0);
                assert!(live_row3.1 > old_row3_before.1);
                drop(live_guard);
                drop(old_guard);
                for _ in 0..8 {
                    rt.try_reclaim_history_burst_for_test();
                }
                assert_eq!(
                    rt.db()
                        .store()
                        .get_collection("b33a_items")
                        .expect("")
                        .count(),
                    8
                );
                rt.exec(
                    "INSERT INTO b33a_items (id, val, tag) VALUES (3, 403, 'v4') \
                     ON CONFLICT (id) DO UPDATE SET val = EXCLUDED.val, tag = EXCLUDED.tag",
                );
                for _ in 0..8 {
                    rt.try_reclaim_history_burst_for_test();
                }
                let _ = take_republished_collections();
                rt.checkpoint().expect("");
                B33aSparseCheckpointOracle::check_no_unintended_republish(
                    &take_republished_collections(),
                    "b33a_items",
                    "post-prune sparse checkpoint",
                )
                .expect("");
                let (pre_reopen_snap, pre_reopen_guard) =
                    rt.snapshot_manager().fresh_retained_snapshot();
                let expected_after_reopen =
                    visible_rows_for_snapshot(&rt, "b33a_items", &pre_reopen_snap);
                drop(pre_reopen_guard);
                drop(rt);
                let mut reopened = RedDBRuntime::with_options(options).expect("");
                reopened.stop_background_tasks_for_test();
                let (reopen_snap, reopen_guard) =
                    reopened.snapshot_manager().fresh_retained_snapshot();
                let reopened_rows =
                    visible_rows_for_snapshot(&reopened, "b33a_items", &reopen_snap);
                drop(reopen_guard);
                assert_eq!(reopened_rows.len(), 8);
                for (got, want) in reopened_rows.iter().zip(expected_after_reopen.iter()) {
                    assert_eq!(
                        (got.0, got.1, got.2, got.3, got.4, got.5.as_str()),
                        (want.0, want.1, want.2, want.3, want.4, want.5.as_str())
                    );
                    assert_eq!(got.6, want.6);
                }
                let row3_sql = reopened.rows("SELECT id, val, tag FROM b33a_items WHERE id = 3");
                assert_eq!(row3_sql.len(), 1);
                assert!(matches!(
                    row3_sql[0].get("val"),
                    Some(Value::Integer(403) | Value::BigInt(403))
                ));
                assert_eq!(row3_sql[0].get("tag"), Some(&Value::Text("v4".into())));
            }
        })
        .expect("")
        .join()
        .expect("");
}

#[test]
fn m18_b33a_negative_control_reversed_ordering_and_cross_lane_clock_trip_oracle() {
    let row_id = EntityId::new(7);
    {
        let dir = tempfile::tempdir().expect("");
        let coordinator = StoreCommitCoordinator::open(
            dir.path().join("neg_same_gen.wal"),
            DurabilityMode::Strict,
            zero_window_group_commit(),
        )
        .expect("");
        let (action_a, bytes_a) = table_row_action("rows", 7, 10, 24);
        let (action_b, bytes_b) = table_row_action("rows", 7, 20, 40);
        let batch_a = coordinator
            .append_checkpoint_actions(&[action_a])
            .expect("");
        let batch_b = coordinator
            .append_checkpoint_actions(&[action_b])
            .expect("");
        let ref_b = batch_b.rows[0].reference;
        let mut buggy = BuggyWalRowReferences::new(BuggyRememberMode::ReversedOrdering);
        buggy.remember(batch_b);
        buggy.remember(batch_a);
        let err = B33aSparseCheckpointOracle::check_remembered(
            &coordinator,
            buggy.get("rows", row_id),
            ref_b,
            &bytes_b,
            Some(&bytes_a),
            "neg: reversed ordering same-gen",
        )
        .expect_err("negative control: reversed ordering MUST trip B-33a oracle");
        assert!(err.contains("stale replacement"));
    }
    {
        let dir = tempfile::tempdir().expect("");
        let coordinator = StoreCommitCoordinator::open(
            dir.path().join("neg_gen_cut.wal"),
            DurabilityMode::Strict,
            zero_window_group_commit(),
        )
        .expect("");
        for pad in 0..8u64 {
            let (p, _) = table_row_action("pad", 200 + pad, pad as i64, 256);
            coordinator.append_checkpoint_actions(&[p]).expect("");
        }
        let (action_a, bytes_a) = table_row_action("rows", 7, 10, 24);
        let batch_a = coordinator
            .append_checkpoint_actions(&[action_a])
            .expect("");
        coordinator.truncate().expect("");
        let (action_b, bytes_b) = table_row_action("rows", 7, 20, 40);
        let batch_b = coordinator
            .append_checkpoint_actions(&[action_b])
            .expect("");
        let ref_b = batch_b.rows[0].reference;
        let mut buggy = BuggyWalRowReferences::new(BuggyRememberMode::ReversedOrdering);
        buggy.remember(batch_b);
        buggy.remember(batch_a);
        let err = B33aSparseCheckpointOracle::check_remembered(
            &coordinator,
            buggy.get("rows", row_id),
            ref_b,
            &bytes_b,
            Some(&bytes_a),
            "neg: reversed ordering gen-cut",
        )
        .expect_err("negative control: stale generation replacement MUST trip oracle");
        assert!(err.contains("stale generation"));
    }
    {
        let dir = tempfile::tempdir().expect("");
        let coordinator = StoreCommitCoordinator::open_with_options(
            dir.path().join("neg_cross_lane.wal"),
            DurabilityMode::WalDurableGrouped,
            zero_window_group_commit(),
            2,
            None,
        )
        .expect("");
        let mut lane1_id = None;
        for candidate in 1..=64u64 {
            let (probe_act, _) = table_row_action("rows", candidate, 1, 16);
            let batch = coordinator
                .append_checkpoint_actions(&[probe_act])
                .expect("");
            if batch.rows[0].reference.lane == 1 {
                lane1_id = Some(candidate);
                break;
            }
        }
        let target_raw = lane1_id.expect("");
        let target_id = EntityId::new(target_raw);
        for pad in 0..8u64 {
            let (p1, _) = table_row_action("pad_a", 700 + pad, pad as i64, 300);
            let (p2, _) = table_row_action("pad_b", 800 + pad, pad as i64, 300);
            coordinator.append_checkpoint_actions(&[p1, p2]).expect("");
        }
        let (pad_other, _) = table_row_action("other", 999, 1, 64);
        let (action_a, bytes_a) = table_row_action("rows", target_raw, 111, 24);
        let batch_a = coordinator
            .append_checkpoint_actions(&[pad_other, action_a])
            .expect("");
        let (action_b, bytes_b) = table_row_action("rows", target_raw, 222, 36);
        let batch_b = coordinator
            .append_checkpoint_actions(&[action_b])
            .expect("");
        let ref_b = batch_b.rows[0].reference;
        let mut buggy = BuggyWalRowReferences::new(BuggyRememberMode::GlobalCrossLaneClock);
        buggy.remember(batch_a);
        buggy.remember(batch_b);
        let err = B33aSparseCheckpointOracle::check_remembered(
            &coordinator,
            buggy.get("rows", target_id),
            ref_b,
            &bytes_b,
            Some(&bytes_a),
            "neg: cross-lane global offset comparison",
        )
        .expect_err("negative control: cross-lane global clock MUST trip B-33a oracle");
        assert!(err.contains("stale replacement"));
    }
}
