//! Scalar aggregate pushdown for a complete, clean SQL table image.
use super::*;
use crate::runtime::table_projection::{eligible, may_be_current, Column, Manifest};
use crate::storage::query::batch::BATCH_SIZE;
use crate::storage::unified::SegmentManager;
use reddb_rql::ast::CompareOp;
use std::collections::BTreeMap;

#[derive(Default)]
pub(crate) struct Stats {
    pub plan: &'static str,
    pub reason: &'static str,
    pub columns: BTreeMap<String, (usize, usize)>,
    pub rows: usize,
    pub batches: usize,
    pub skipped: usize,
}

thread_local! {
    static TRACE:std::cell::RefCell<Option<Stats>>=const {std::cell::RefCell::new(None)};
}

pub(crate) fn observe<T>(run: impl FnOnce() -> T) -> (T, Stats) {
    struct Restore(Option<Stats>);
    impl Drop for Restore {
        fn drop(&mut self) {
            TRACE.with(|t| t.replace(self.0.take()));
        }
    }
    let _guard = Restore(TRACE.with(|t| {
        t.replace(Some(Stats {
            plan: "rows",
            reason: "ineligible query or index",
            ..Default::default()
        }))
    }));
    let result = run();
    (result, TRACE.with(|t| t.take().unwrap_or_default()))
}

pub(crate) fn explainable(query: &TableQuery) -> bool {
    let projections = effective_table_projections(query);
    effective_table_group_by_exprs(query).is_empty() && !projections.is_empty()
        && projections.iter().all(|p|matches!(p,Projection::Function(name,_) if matches!(base_function_name(name),"SUM"|"COUNT")))
}

fn integer(v: &Value) -> Option<i64> {
    match v {
        Value::Integer(n) | Value::BigInt(n) if n.unsigned_abs() < (1 << 53) => Some(*n),
        _ => None,
    }
}

/// The one column a filter limits, with the lowest and highest integer it
/// admits. Every bound is below 2^53, or the end of `i64` for an open side.
pub(super) fn bounds(f: &Filter) -> Option<(&FieldRef, i64, i64)> {
    match f {
        Filter::Between { field, low, high } => Some((field, integer(low)?, integer(high)?)),
        Filter::Compare { field, op, value } => {
            let n = integer(value)?;
            let (lo, hi) = match op {
                CompareOp::Eq => (n, n),
                CompareOp::Ge => (n, i64::MAX),
                CompareOp::Gt => (n + 1, i64::MAX),
                CompareOp::Le => (i64::MIN, n),
                CompareOp::Lt => (i64::MIN, n - 1),
                CompareOp::Ne => return None,
            };
            Some((field, lo, hi))
        }
        // `x >= a AND x < b` is one range of one column. When the two sides
        // exclude each other, `lo > hi` and no value matches.
        Filter::And(left, right) => {
            let (field, lo, hi) = bounds(left)?;
            let (other, lo2, hi2) = bounds(right)?;
            (field == other).then_some((field, lo.max(lo2), hi.min(hi2)))
        }
        _ => None,
    }
}

struct Input<'a> {
    column: &'a Column,
    sum: Option<usize>,
    count: Option<usize>,
    range: Option<(i64, i64)>,
}

fn inputs<'a>(
    manifest: &'a Manifest,
    query: &TableQuery,
    filter: Option<&Filter>,
    projections: &[Projection],
    plan: &CompiledAggPlan,
) -> Option<Vec<Input<'a>>> {
    let alias = query.alias.as_deref().unwrap_or(&query.table);
    let resolve = |field: &FieldRef| {
        let FieldRef::TableColumn { table, column } = field else {
            return None;
        };
        if !table.is_empty() && table != alias {
            return None;
        }
        if !matches!(classify_field(field,&query.table,alias),crate::runtime::query_exec::filter_compiled::EntityFieldKind::RowField(ref n) if n==column)
        {
            return None;
        }
        manifest.columns.iter().find(|c| c.name == *column)
    };
    let mut inputs = Vec::new();
    if let Some(f) = filter {
        let (field, lo, hi) = bounds(f)?;
        inputs.push(Input {
            column: resolve(field)?,
            sum: None,
            count: None,
            range: Some((lo, hi)),
        });
    }
    if projections.len() != plan.proj_slots.len() {
        return None;
    }
    for (projection, slot) in projections.iter().zip(&plan.proj_slots) {
        let Projection::Function(name, args) = projection else {
            return None;
        };
        let name = base_function_name(name);
        if name == "COUNT" && projection_is_count_star(args) && matches!(slot, ProjSlot::CountStar)
        {
            continue;
        }
        let (field, _) = projection_simple_field_arg(args)?;
        let column = resolve(&field)?;
        let idx = inputs
            .iter()
            .position(|p| p.column.name == column.name)
            .unwrap_or_else(|| {
                inputs.push(Input {
                    column,
                    sum: None,
                    count: None,
                    range: None,
                });
                inputs.len() - 1
            });
        let input = &mut inputs[idx];
        match (name, slot) {
            ("SUM", ProjSlot::SumCount(i)) if column.exact => input.sum = Some(*i),
            ("COUNT", ProjSlot::CountOnly(i)) => input.count = Some(*i),
            ("SUM", ProjSlot::Shared) if input.sum.is_some() => {}
            ("COUNT", ProjSlot::Shared) if input.count.is_some() => {}
            _ => return None,
        }
    }
    (!inputs.is_empty()).then_some(inputs)
}

pub(super) fn execute(
    db: &RedDB,
    query: &TableQuery,
    manager: &std::sync::Arc<SegmentManager>,
    filter: Option<&Filter>,
    projections: &[Projection],
    plan: &CompiledAggPlan,
) -> RedDBResult<Option<SlottedAggState>> {
    let mut stats = Stats {
        plan: "rows",
        reason: "unavailable",
        ..Default::default()
    };
    let result = attempt(db, query, manager, filter, projections, plan, &mut stats);
    TRACE.with(|t| {
        if t.borrow().is_some() {
            t.replace(Some(stats));
        }
    });
    crate::runtime::query_budget::charge(0)?;
    Ok(result)
}

fn attempt(
    db: &RedDB,
    query: &TableQuery,
    manager: &SegmentManager,
    filter: Option<&Filter>,
    projections: &[Projection],
    plan: &CompiledAggPlan,
    stats: &mut Stats,
) -> Option<SlottedAggState> {
    let rt = db.runtime.get()?.upgrade()?;
    let contract = db.collection_contract(&query.table)?;
    stats.reason = "profile, size or policy";
    if query.as_of.is_some()
        || !eligible(&rt, &contract, manager.count())
        || crate::runtime::impl_core::current_tenant().is_some()
    {
        return None;
    }
    stats.reason = "memory budget";
    let _buffer = rt.try_reserve_query_buffer(
        (256usize * 1024).saturating_add(
            manager
                .count()
                .div_ceil(BATCH_SIZE)
                .saturating_mul(contract.declared_columns.len())
                .saturating_mul(1024),
        ),
    )?;
    stats.reason = "missing or stale generation";
    let store = db.store();
    if !may_be_current(&store, &query.table, manager) {
        return None;
    }
    let manifest = {
        let Some(_publication) = store.lock_for_saved_answer(manager.count()) else {
            stats.reason = "publication lock is busy";
            return None;
        };
        if !store
            .get_collection(&query.table)
            .is_some_and(|m| std::ptr::eq(m.as_ref(), manager))
        {
            return None;
        }
        Manifest::load(db, &contract, manager)?
    };
    stats.reason = "snapshot";
    if crate::runtime::impl_core::capture_current_snapshot().is_some_and(|ctx| {
        ctx.serializable_reader.is_some()
            || ctx.branch.is_some()
            || !ctx.own_xids.is_empty()
            || manifest
                .writers
                .is_some_and(|(lo, hi)| !ctx.manager.snapshot_covers_count(&ctx.snapshot, lo, hi))
    }) {
        return None;
    }
    stats.reason = "unsupported expression or precision";
    let inputs = inputs(&manifest, query, filter, projections, plan)?;
    stats.reason = "invalid frame";
    let mut state = SlottedAggState::new(plan);
    let total_groups = manifest.rows.div_ceil(BATCH_SIZE);
    let morsel_plan = rt
        .auto_tuning_plan()
        .morsel_execution_plan(manifest.rows, rt.hardware_governor().mode());

    if !cfg!(target_family = "wasm") && morsel_plan.workers > 1 && total_groups >= 2 {
        #[cfg(not(target_family = "wasm"))]
        {
            use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

            struct WorkerAccum {
                sums: Vec<i128>,
                sum_agg_counts: Vec<u64>,
                count_only: Vec<u64>,
                count: u64,
                rows: usize,
                batches: usize,
                skipped: usize,
                columns: BTreeMap<String, (usize, usize)>,
            }

            let cancel = crate::runtime::query_budget::QueryCancellationHandle::capture();
            if cancel.check().is_err() {
                return None;
            }
            let active_workers = morsel_plan.workers.min(total_groups).max(1);
            let cursor = AtomicUsize::new(0);
            let failed = AtomicBool::new(false);
            let sum_slots = state.sum_slot_count();
            let sum_count_slots = state.sum_agg_counts.len();
            let count_only_slots = state.count_only.len();

            let worker_results: Vec<Option<WorkerAccum>> = std::thread::scope(|scope| {
                let mut handles = Vec::with_capacity(active_workers);
                for _ in 0..active_workers {
                    let cursor_ref = &cursor;
                    let failed_ref = &failed;
                    let cancel_ref = &cancel;
                    let inputs_ref = &inputs;
                    let manifest_rows = manifest.rows;
                    handles.push(scope.spawn(move || {
                        let mut acc = WorkerAccum {
                            sums: vec![0i128; sum_slots],
                            sum_agg_counts: vec![0u64; sum_count_slots],
                            count_only: vec![0u64; count_only_slots],
                            count: 0,
                            rows: 0,
                            batches: 0,
                            skipped: 0,
                            columns: BTreeMap::new(),
                        };
                        let mut selected = vec![true; BATCH_SIZE];
                        'group: loop {
                            if failed_ref.load(Ordering::Acquire) {
                                return None;
                            }
                            if cancel_ref.is_active() && cancel_ref.check().is_err() {
                                failed_ref.store(true, Ordering::Release);
                                return None;
                            }
                            let group = cursor_ref.fetch_add(1, Ordering::Relaxed);
                            if group >= total_groups {
                                break;
                            }
                            let rows = (manifest_rows - group * BATCH_SIZE).min(BATCH_SIZE);
                            let mask = &mut selected[..rows];
                            mask.fill(true);
                            let mut matched = rows;
                            for input in inputs_ref {
                                let frame = &input.column.frames[group];
                                if let Some((lo, hi)) = input.range {
                                    if frame.nulls == rows || hi < frame.min || lo > frame.max {
                                        acc.skipped += 1;
                                        continue 'group;
                                    }
                                }
                                let Some((values, valid)) = frame.read(db, input.column, rows)
                                else {
                                    failed_ref.store(true, Ordering::Release);
                                    return None;
                                };
                                let io = acc.columns.entry(input.column.name.clone()).or_default();
                                io.0 += frame.pages();
                                io.1 += frame.bytes();
                                if let Some((lo, hi)) = input.range {
                                    matched = 0;
                                    for i in 0..rows {
                                        mask[i] = valid[i] != 0 && (lo..=hi).contains(&values[i]);
                                        matched += usize::from(mask[i]);
                                    }
                                    if matched == 0 {
                                        acc.rows += rows;
                                        acc.batches += 1;
                                        continue 'group;
                                    }
                                }
                                if input.sum.is_some() || input.count.is_some() {
                                    let mut n = 0u64;
                                    let mut sum = 0i128;
                                    for i in 0..rows {
                                        if mask[i] && valid[i] != 0 {
                                            n += 1;
                                            if input.sum.is_some() {
                                                sum += i128::from(values[i]);
                                            }
                                        }
                                    }
                                    if let Some(i) = input.sum {
                                        acc.sums[i] += sum;
                                        acc.sum_agg_counts[i] += n;
                                    }
                                    if let Some(i) = input.count {
                                        acc.count_only[i] += n;
                                    }
                                }
                            }
                            acc.rows += rows;
                            acc.batches += 1;
                            acc.count += matched as u64;
                        }
                        Some(acc)
                    }));
                }
                handles
                    .into_iter()
                    .map(|h| {
                        h.join()
                            .expect("columnar table_scan morsel worker panicked")
                    })
                    .collect()
            });

            if failed.load(Ordering::Acquire) {
                return None;
            }
            let mut total_sums = vec![0i128; sum_slots];
            let mut total_sum_counts = vec![0u64; sum_count_slots];
            for res in worker_results {
                let acc = res?;
                for (dst, src) in total_sums.iter_mut().zip(acc.sums) {
                    *dst += src;
                }
                for (dst, src) in total_sum_counts.iter_mut().zip(acc.sum_agg_counts) {
                    *dst += src;
                }
                for (dst, src) in state.count_only.iter_mut().zip(acc.count_only) {
                    *dst += src;
                }
                state.count += acc.count;
                stats.rows += acc.rows;
                stats.batches += acc.batches;
                stats.skipped += acc.skipped;
                for (col_name, (pages, bytes)) in acc.columns {
                    let io = stats.columns.entry(col_name).or_default();
                    io.0 += pages;
                    io.1 += bytes;
                }
            }
            for (slot, (sum, count)) in total_sums.into_iter().zip(total_sum_counts).enumerate() {
                state.add_sum_int_batch(slot, sum, count);
            }
            stats.plan = "columnar";
            stats.reason = "";
            return Some(state);
        }
    }

    let mut selected = vec![true; BATCH_SIZE];
    'group: for group in 0..total_groups {
        crate::runtime::query_budget::charge(0).ok()?;
        let rows = (manifest.rows - group * BATCH_SIZE).min(BATCH_SIZE);
        let mask = &mut selected[..rows];
        mask.fill(true);
        let mut matched = rows;
        for input in &inputs {
            let frame = &input.column.frames[group];
            if let Some((lo, hi)) = input.range {
                if frame.nulls == rows || hi < frame.min || lo > frame.max {
                    stats.skipped += 1;
                    continue 'group;
                }
            }
            let (values, valid) = frame.read(db, input.column, rows)?;
            let io = stats.columns.entry(input.column.name.clone()).or_default();
            io.0 += frame.pages();
            io.1 += frame.bytes();
            if let Some((lo, hi)) = input.range {
                matched = 0;
                for i in 0..rows {
                    mask[i] = valid[i] != 0 && (lo..=hi).contains(&values[i]);
                    matched += usize::from(mask[i]);
                }
                if matched == 0 {
                    stats.rows += rows;
                    stats.batches += 1;
                    continue 'group;
                }
            }
            if input.sum.is_some() || input.count.is_some() {
                let mut n = 0u64;
                let mut sum = 0i128;
                for i in 0..rows {
                    if mask[i] && valid[i] != 0 {
                        n += 1;
                        if input.sum.is_some() {
                            sum += i128::from(values[i]);
                        }
                    }
                }
                if let Some(i) = input.sum {
                    state.add_sum_int_batch(i, sum, n);
                }
                if let Some(i) = input.count {
                    state.count_only[i] += n;
                }
            }
        }
        stats.rows += rows;
        stats.batches += 1;
        state.count += matched as u64;
    }
    stats.plan = "columnar";
    stats.reason = "";
    Some(state)
}
