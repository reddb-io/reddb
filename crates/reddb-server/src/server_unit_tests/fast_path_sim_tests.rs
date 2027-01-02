use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use reddb_types::Value;

use crate::cluster::live_coordinator::deterministic_sim::{
    ActorHandle, ChannelSimController, Decision, Point, ReplaySchedule, Schedule, SimConfig, Step,
};
use crate::runtime::{RedDBRuntime, RuntimeQueryResult};
use crate::server_ports::RedDBRuntimeServerInternalExt;
use crate::RedDBOptions;

fn vi(n: i64) -> Value {
    Value::Integer(n)
}

fn spawn_big<T: Send + 'static>(
    f: impl FnOnce() -> T + Send + 'static,
) -> std::thread::JoinHandle<T> {
    std::thread::Builder::new()
        .stack_size(8 * 1024 * 1024)
        .spawn(f)
        .unwrap()
}

fn run_big<F: FnOnce() + Send + 'static>(f: F) {
    spawn_big(f).join().unwrap();
}

fn fast_pt(rt: &RedDBRuntime, sql: &str, param: Value) -> RuntimeQueryResult {
    rt.try_fast_param_indexed_lookup(sql, &[param])
        .unwrap()
        .unwrap()
}

fn assert_len(res: &RuntimeQueryResult, n: usize) {
    assert_eq!(res.result.records.len(), n);
}

fn insert_vals(rt: &RedDBRuntime, head: &str, rows: impl IntoIterator<Item = String>) {
    let joined = rows.into_iter().collect::<Vec<_>>().join(", ");
    rt.exec(&format!("INSERT INTO {head} VALUES {joined}"));
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct ReferenceRow {
    id: i64,
    tenant: String,
    balance: i64,
    version: i64,
    rid: u64,
    entity_id: crate::storage::EntityId,
    xmin: u64,
    xmax: u64,
}

fn as_i64(val: Option<&Value>) -> Result<i64, String> {
    match val {
        Some(Value::Integer(v) | Value::BigInt(v)) => Ok(*v),
        other => Err(format!("expected integer value, got {other:?}")),
    }
}

fn as_u64(val: Option<&Value>) -> Result<u64, String> {
    match val {
        Some(Value::UnsignedInteger(v)) => Ok(*v),
        Some(Value::Integer(v) | Value::BigInt(v)) if *v >= 0 => Ok(*v as u64),
        other => Err(format!("expected unsigned integer value, got {other:?}")),
    }
}

fn as_text(val: Option<&Value>) -> Result<String, String> {
    match val {
        Some(Value::Text(s)) => Ok(s.to_string()),
        other => Err(format!("expected text value, got {other:?}")),
    }
}

fn row_field<'a>(
    row: &'a crate::storage::unified::RowData,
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

fn capture_reference_snapshot(rt: &RedDBRuntime, table: &str) -> BTreeMap<i64, ReferenceRow> {
    let (snap, guard) = rt.snapshot_manager().fresh_retained_snapshot();
    let manager = rt.db().store().get_collection(table).unwrap();
    let schema = manager.column_schema();
    let ss = schema.as_deref().map(Vec::as_slice);
    let mut out = BTreeMap::new();
    manager
        .try_for_each_entity(usize::MAX, |entity| {
            if !snap.sees(entity.xmin, entity.xmax) {
                return true;
            }
            let row = entity.data.as_row().unwrap();
            let id = as_i64(row_field(row, ss, "id", 0)).unwrap();
            let prev = out.insert(
                id,
                ReferenceRow {
                    id,
                    tenant: as_text(row_field(row, ss, "tenant", 1)).unwrap(),
                    balance: as_i64(row_field(row, ss, "balance", 2)).unwrap(),
                    version: as_i64(row_field(row, ss, "version", 3)).unwrap(),
                    rid: entity.logical_id().raw(),
                    entity_id: entity.id,
                    xmin: entity.xmin,
                    xmax: entity.xmax,
                },
            );
            assert!(prev.is_none());
            true
        })
        .unwrap();
    drop(guard);
    out
}

struct B34PointLookupOracle;

impl B34PointLookupOracle {
    fn check_lookup(
        key: i64,
        result: &RuntimeQueryResult,
        allowed_snapshots: &[&BTreeMap<i64, ReferenceRow>],
        context: &str,
    ) -> Result<(), String> {
        crate::bail_if!(
            result.engine != "runtime-table",
            format!(
                "B-34 oracle [{context}]: unexpected engine {:?}",
                result.engine
            )
        );
        let expected_cols = ["id", "tenant", "balance", "version"];
        let got_cols: Vec<&str> = result.result.columns.iter().map(String::as_str).collect();
        crate::bail_if!(
            got_cols != expected_cols,
            format!("B-34 oracle [{context}]: column mismatch got={got_cols:?} expected={expected_cols:?}")
        );
        let records = &result.result.records;
        crate::bail_if!(
            records.len() > 1,
            format!(
                "B-34 oracle [{context}]: unique key id={key} returned {} rows",
                records.len()
            )
        );
        let got_row = if let Some(rec) = records.first() {
            Some((
                as_i64(rec.get("id"))?,
                as_text(rec.get("tenant"))?,
                as_i64(rec.get("balance"))?,
                as_i64(rec.get("version"))?,
                as_u64(rec.get("rid"))?,
            ))
        } else {
            None
        };
        let matches_any = allowed_snapshots
            .iter()
            .any(|snap| match (snap.get(&key), &got_row) {
                (None, None) => true,
                (Some(w), Some((id, t, b, v, rid))) => {
                    *id == w.id
                        && *t == w.tenant
                        && *b == w.balance
                        && *v == w.version
                        && *rid == w.rid
                }
                _ => false,
            });
        if !matches_any {
            let expected_views: Vec<Option<&ReferenceRow>> =
                allowed_snapshots.iter().map(|s| s.get(&key)).collect();
            return Err(match &got_row {
                None => format!("B-34 oracle [{context}]: missing committed row id={key} (expected one of {expected_views:?}, got None)"),
                Some(actual) => format!("B-34 oracle [{context}]: row/version mismatch for id={key}: got={actual:?}, expected one of {expected_views:?}"),
            });
        }
        Ok(())
    }
}

const LOOKUP_SQL: &str = "SELECT id, tenant, balance, version FROM b34_accounts WHERE id = $1";

fn seed_b34_runtime(path: &std::path::Path) -> (RedDBRuntime, RedDBOptions) {
    let mut options = RedDBOptions::persistent(path)
        .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped);
    options.group_commit.window_us_override = Some(0);
    let mut rt = RedDBRuntime::with_options(options.clone()).unwrap();
    rt.stop_background_tasks_for_test();
    rt.exec(
        "CREATE TABLE b34_accounts (id BIGINT PRIMARY KEY, tenant TEXT, balance BIGINT, version BIGINT)",
    );
    insert_vals(
        &rt,
        "b34_accounts (id, tenant, balance, version)",
        (1..=16i64).map(|id| format!("({id}, 't{id}', {}, 1)", id * 10)),
    );
    (rt, options)
}

fn check_b34(
    key: i64,
    res: &RuntimeQueryResult,
    snaps: &[&BTreeMap<i64, ReferenceRow>],
    ctx: &str,
) {
    B34PointLookupOracle::check_lookup(key, res, snaps, ctx).unwrap();
}

fn run_steps(ctrl: &mut ChannelSimController, seq: &[(u8, Point, u16, bool)]) {
    for &(a, p, s, do_park) in seq {
        if do_park {
            ctrl.wait_for_parked(Step::new(a, p, s)).unwrap();
        } else {
            ctrl.expect_and_decide(Step::new(a, p, s), Decision::Continue)
                .unwrap();
        }
    }
}

fn sim_setup(
    rt: &Arc<RedDBRuntime>,
    name: &'static str,
    seed: u64,
    tag: &'static str,
    id: i64,
    mut_sql: Option<&'static str>,
) -> (
    ChannelSimController,
    std::thread::JoinHandle<RuntimeQueryResult>,
    std::thread::JoinHandle<()>,
) {
    let ctrl = ChannelSimController::new(
        SimConfig::new(name, seed, tag).with_deadline(Duration::from_secs(5)),
    );
    let (reader_actor, mutator_actor): (ActorHandle, ActorHandle) = (ctrl.actor(0), ctrl.actor(1));
    rt.install_fast_lookup_sim_hook(Some(reader_actor));
    let (rt_r, rt_m) = (Arc::clone(rt), Arc::clone(rt));
    let reader = spawn_big(move || fast_pt(&rt_r, LOOKUP_SQL, vi(id)));
    let mutator = spawn_big(move || {
        assert_eq!(
            mutator_actor.arrive(Point::BeforeCutover).unwrap(),
            Decision::Continue
        );
        rt_m.checkpoint().unwrap();
        if let Some(sql) = mut_sql {
            assert_eq!(
                mutator_actor.arrive(Point::BeforeCutover).unwrap(),
                Decision::Continue
            );
            rt_m.exec(sql);
            rt_m.checkpoint().unwrap();
        }
        assert_eq!(
            mutator_actor.arrive(Point::BeforeVisibility).unwrap(),
            Decision::Continue
        );
    });
    (ctrl, reader, mutator)
}

#[test]
fn m18_b34_lookup_across_checkpoint_resident_miss_update_delete_absent_and_reopen() {
    use Point::*;
    run_big(|| {
        let dir = tempfile::tempdir().unwrap();
        let (rt, options) = seed_b34_runtime(&dir.path().join("m18_b34.rdb"));
        let rt = Arc::new(rt);
        let mgr = rt.db().store().get_collection("b34_accounts").unwrap();
        assert!(!mgr.has_backing());
        let snap_v1 = capture_reference_snapshot(&rt, "b34_accounts");
        check_b34(
            9999,
            &fast_pt(&rt, LOOKUP_SQL, vi(9999)),
            &[&snap_v1],
            "absent key pre-checkpoint",
        );
        {
            let row7_eid = snap_v1[&7].entity_id;
            assert!(mgr.get_with(row7_eid, |_| ()).is_some());
            let (mut ctrl, reader, ckpt) =
                sim_setup(&rt, "b34_candidate_ready_ckpt", 3401, "id=7", 7, None);
            run_steps(
                &mut ctrl,
                &[
                    (0, CandidateReady, 0, true),
                    (1, BeforeCutover, 0, false),
                    (1, BeforeVisibility, 0, true),
                    (1, BeforeVisibility, 0, false),
                ],
            );
            assert!(mgr.has_backing() && mgr.get_with(row7_eid, |_| ()).is_none());
            run_steps(
                &mut ctrl,
                &[
                    (0, CandidateReady, 0, false),
                    (0, ResidentMiss, 0, false),
                    (0, BeforeBackingRetry, 0, false),
                ],
            );
            ckpt.join().unwrap();
            let res = reader.join().unwrap();
            rt.install_fast_lookup_sim_hook(None);
            check_b34(
                7,
                &res,
                &[&snap_v1],
                "Scenario A: CandidateReady -> checkpoint -> ResidentMiss -> BeforeBackingRetry",
            );
            let trace = ctrl.trace("b34_scenario_a_ok");
            let replay = ReplaySchedule::from_trace(&trace);
            for (step, decision) in &trace.decisions {
                assert_eq!(replay.arrive(*step), *decision);
            }
            replay.verify_complete().unwrap();
        }
        {
            rt.exec("INSERT INTO b34_accounts (id, tenant, balance, version) VALUES (17, 't17', 170, 1)");
            let old_eid_17 = capture_reference_snapshot(&rt, "b34_accounts")[&17].entity_id;
            let (mut ctrl, reader, writer) = sim_setup(
                &rt,
                "b34_resident_miss_update",
                3402,
                "id=17:v1->v2",
                17,
                Some("UPDATE b34_accounts SET tenant = 'updated', balance = 999, version = 2 WHERE id = 17"),
            );
            run_steps(
                &mut ctrl,
                &[
                    (0, CandidateReady, 0, true),
                    (1, BeforeCutover, 0, false),
                    (1, BeforeCutover, 1, true),
                ],
            );
            assert!(mgr.get_with(old_eid_17, |_| ()).is_none());
            run_steps(
                &mut ctrl,
                &[
                    (0, CandidateReady, 0, false),
                    (0, ResidentMiss, 0, true),
                    (1, BeforeCutover, 1, false),
                    (1, BeforeVisibility, 0, true),
                    (1, BeforeVisibility, 0, false),
                ],
            );
            writer.join().unwrap();
            let snap_after_upd = capture_reference_snapshot(&rt, "b34_accounts");
            assert_eq!(snap_after_upd[&17].version, 2);
            assert_ne!(snap_after_upd[&17].entity_id, old_eid_17);
            run_steps(
                &mut ctrl,
                &[
                    (0, ResidentMiss, 0, false),
                    (0, BeforeBackingRetry, 0, false),
                    (0, CandidateReady, 1, false),
                    (0, ResidentMiss, 1, false),
                    (0, BeforeBackingRetry, 1, false),
                ],
            );
            let res_upd = reader.join().unwrap();
            rt.install_fast_lookup_sim_hook(None);
            check_b34(
                17,
                &res_upd,
                &[&snap_after_upd],
                "Scenario B: ResidentMiss -> concurrent UPDATE + checkpoint -> retry v2",
            );
        }
        {
            rt.exec("INSERT INTO b34_accounts (id, tenant, balance, version) VALUES (18, 't18', 180, 1)");
            let (mut ctrl, reader, writer) = sim_setup(
                &rt,
                "b34_backing_retry_delete",
                3403,
                "id=18:del",
                18,
                Some("DELETE FROM b34_accounts WHERE id = 18"),
            );
            run_steps(
                &mut ctrl,
                &[
                    (0, CandidateReady, 0, true),
                    (1, BeforeCutover, 0, false),
                    (1, BeforeCutover, 1, true),
                    (0, CandidateReady, 0, false),
                    (0, ResidentMiss, 0, false),
                    (0, BeforeBackingRetry, 0, true),
                    (1, BeforeCutover, 1, false),
                    (1, BeforeVisibility, 0, true),
                    (1, BeforeVisibility, 0, false),
                ],
            );
            writer.join().unwrap();
            let snap_after_del = capture_reference_snapshot(&rt, "b34_accounts");
            assert!(!snap_after_del.contains_key(&18));
            run_steps(&mut ctrl, &[(0, BeforeBackingRetry, 0, false)]);
            let res_del = reader.join().unwrap();
            rt.install_fast_lookup_sim_hook(None);
            check_b34(
                18,
                &res_del,
                &[&snap_after_del],
                "Scenario C: BeforeBackingRetry -> concurrent DELETE + checkpoint",
            );
        }
        let snap_pre = capture_reference_snapshot(&rt, "b34_accounts");
        check_b34(
            9999,
            &fast_pt(&rt, LOOKUP_SQL, vi(9999)),
            &[&snap_pre],
            "absent key post-checkpoint",
        );
        drop((mgr, rt));
        let mut reopened = RedDBRuntime::with_options(options).unwrap();
        reopened.stop_background_tasks_for_test();
        let snap_reopen = capture_reference_snapshot(&reopened, "b34_accounts");
        assert_eq!(snap_reopen.len(), 17);
        assert_eq!(
            (
                snap_reopen[&17].tenant.as_str(),
                snap_reopen[&17].balance,
                snap_reopen[&17].version
            ),
            ("updated", 999, 2)
        );
        assert!(!snap_reopen.contains_key(&18));
        for key in (1..=18i64).chain(std::iter::once(9999i64)) {
            check_b34(
                key,
                &fast_pt(&reopened, LOOKUP_SQL, vi(key)),
                &[&snap_reopen],
                &format!("Scenario E reopen id={key}"),
            );
        }
    });
}

#[test]
fn m18_b34_negative_control_stale_pre_loop_has_backing_and_swapped_row_trip_oracle() {
    use Point::*;
    run_big(|| {
        let dir = tempfile::tempdir().unwrap();
        let (rt, _options) = seed_b34_runtime(&dir.path().join("m18_b34_neg.rdb"));
        let rt = Arc::new(rt);
        let snap_v1 = capture_reference_snapshot(&rt, "b34_accounts");
        let (mut ctrl, reader, ckpt) =
            sim_setup(&rt, "b34_neg_stale_backing", 3409, "id=7:stale", 7, None);
        run_steps(
            &mut ctrl,
            &[
                (0, CandidateReady, 0, true),
                (1, BeforeCutover, 0, false),
                (1, BeforeVisibility, 0, true),
                (1, BeforeVisibility, 0, false),
                (0, CandidateReady, 0, false),
                (0, ResidentMiss, 0, false),
            ],
        );
        ctrl.expect_and_decide(
            Step::new(0, BeforeBackingRetry, 0),
            Decision::StopBeforeNextStage,
        )
        .unwrap();
        ckpt.join().unwrap();
        let buggy_res = reader.join().unwrap();
        rt.install_fast_lookup_sim_hook(None);
        assert_len(&buggy_res, 0);
        let err = B34PointLookupOracle::check_lookup(
            7,
            &buggy_res,
            &[&snap_v1],
            "neg: stale pre-loop has_backing",
        )
        .unwrap_err();
        assert!(err.contains("missing committed row id=7"));
        let row8 = fast_pt(&rt, LOOKUP_SQL, vi(8));
        let swap_err = B34PointLookupOracle::check_lookup(
            7,
            &row8,
            &[&snap_v1],
            "neg: swapped row 8 for key 7",
        )
        .unwrap_err();
        assert!(swap_err.contains("row/version mismatch"));
    });
}
