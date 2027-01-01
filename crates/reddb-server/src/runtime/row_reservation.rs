use super::{EntityId, OpenXid, RedDBError, RedDBResult, RedDBRuntime};
use crate::storage::query::unified::UnifiedRecord;
use crate::transport::execution_admission::LentSlot;
use parking_lot::{Condvar, Mutex, MutexGuard};
use std::cell::RefCell;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

const PATIENCE: Duration = Duration::from_secs(5);
const EMPTY_HANDED: Duration = Duration::from_secs(1);
const RUNS_EMPTY_HANDED: usize = 3;
const CLEANUP_PATIENCE: Duration = Duration::from_millis(100);
const ROW_LOCKED: &str = "could not obtain row lock";

fn row_locked() -> RedDBError {
    RedDBError::Query(ROW_LOCKED.into())
}

fn patience() -> Duration {
    if super::retention_sweeper::is_cleaning() {
        CLEANUP_PATIENCE
    } else {
        PATIENCE
    }
}

struct WantedRows {
    table: Arc<str>,
    rows: Option<Vec<EntityId>>,
}

#[derive(Default)]
struct Attempt {
    changed: bool,
    undone: usize,
    wanted: Option<WantedRows>,
}

thread_local! {
    static ATTEMPT: RefCell<Option<Attempt>> = const { RefCell::new(None) };
}

pub(crate) fn statement_has_changed() {
    ATTEMPT.with_borrow_mut(|attempt| {
        if let Some(attempt) = attempt.as_mut().filter(|attempt| attempt.undone == 0) {
            attempt.changed = true;
        }
    });
}

pub(super) fn undone_on_error<T>(part: impl FnOnce() -> RedDBResult<T>) -> RedDBResult<T> {
    ATTEMPT.with_borrow_mut(|attempt| {
        if let Some(attempt) = attempt {
            attempt.undone += 1;
        }
    });
    let result = part();
    ATTEMPT.with_borrow_mut(|attempt| {
        if let Some(attempt) = attempt {
            attempt.undone -= 1;
        }
    });
    if result.is_ok() {
        statement_has_changed();
    }
    result
}

fn give_up_for(wanted: impl FnOnce() -> WantedRows) -> bool {
    ATTEMPT.with_borrow_mut(|attempt| match attempt {
        Some(attempt) if !attempt.changed => {
            attempt.wanted = Some(wanted());
            true
        }
        _ => false,
    })
}

pub(super) fn changes_rows(query: &str) -> bool {
    use crate::runtime::within_clause::try_strip_within_prefix;
    let mut query = query;
    while let Ok(Some((_, inner))) = try_strip_within_prefix(query) {
        query = inner;
    }
    let word = reddb_rql::modes::detect::split_command_word(query).0;
    ["UPDATE", "DELETE", "INSERT", "MERGE", "WITH"]
        .iter()
        .any(|known| word.eq_ignore_ascii_case(known))
}

#[derive(Default)]
struct RowReservationState {
    owners: HashMap<(Arc<str>, EntityId), Vec<(Owner, bool)>>,
    table_writers: HashMap<Arc<str>, Vec<Owner>>,
    locking_read_count: usize,
}

impl RowReservationState {
    fn row_is_busy(&self, owner: Owner, row: &(Arc<str>, EntityId), locking_read: bool) -> bool {
        (locking_read || self.locking_read_count > 0)
            && self.owners.get(row).is_some_and(|held| {
                held.iter().any(|(other, locked)| {
                    (locking_read || *locked) && !owner.same_transaction(*other)
                })
            })
            && !(locking_read && self.has_locked(owner, row))
    }
    fn has_locked(&self, owner: Owner, row: &(Arc<str>, EntityId)) -> bool {
        self.owners.get(row).is_some_and(|held| {
            held.iter()
                .any(|(other, locked)| *locked && owner.same_transaction(*other))
        })
    }
    fn locked_rows(&self, owner: Owner, rows: &StatementRows<'_>) -> Vec<(Arc<str>, EntityId)> {
        let in_tables = self
            .owners
            .keys()
            .filter(|(name, _)| rows.transient_tables.contains(name));
        rows.transient
            .iter()
            .chain(in_tables)
            .filter(|row| self.row_is_busy(owner, row, false))
            .cloned()
            .collect()
    }
    fn table_is_locked(&self, owner: Owner, table: &str) -> bool {
        self.locking_read_count > 0
            && self.owners.iter().any(|((name, _), held)| {
                **name == *table
                    && held
                        .iter()
                        .any(|(other, locked)| *locked && !owner.same_transaction(*other))
            })
    }
    fn reserve(&mut self, owner: Owner, row: &(Arc<str>, EntityId), locking_read: bool) {
        let held = self.owners.entry(row.clone()).or_default();
        if !held.contains(&(owner, locking_read)) {
            held.push((owner, locking_read));
            self.locking_read_count += usize::from(locking_read);
        }
    }
}

#[derive(Default)]
pub(super) struct RowReservations {
    state: Mutex<RowReservationState>,
    changed: Condvar,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Owner {
    Transaction { connection: u64, xid: u64 },
    Statement(u64),
}

impl Owner {
    fn statement() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        Self::Statement(NEXT.fetch_add(1, Ordering::Relaxed))
    }
    fn same_transaction(self, other: Self) -> bool {
        matches!(
            (self, other),
            (Self::Transaction { connection: a, .. }, Self::Transaction { connection: b, .. })
                if a == b
        )
    }
}

pub(crate) struct StatementRows<'a> {
    locks: &'a RowReservations,
    owner: Owner,
    transient: Vec<(Arc<str>, EntityId)>,
    transient_tables: Vec<Arc<str>>,
}

pub(crate) struct HeldRow<'a> {
    pub(super) locks: super::delete_publication::DeleteRowLocks,
    pub(super) reservation: StatementRows<'a>,
}

impl Drop for StatementRows<'_> {
    fn drop(&mut self) {
        if !self.transient_tables.is_empty() {
            let mut state = self.locks.state.lock();
            for table in &self.transient_tables {
                if let Some(held) = state.table_writers.get_mut(table) {
                    held.retain(|owner| owner != &self.owner);
                    if held.is_empty() {
                        state.table_writers.remove(table);
                    }
                }
            }
            self.locks.changed.notify_all();
        }
        if !self.transient.is_empty() {
            let mut state = self.locks.state.lock();
            for key in &self.transient {
                let mut removed_locking = 0usize;
                let mut remove_key = false;
                if let Some(held) = state.owners.get_mut(key) {
                    let before = held.len();
                    let locking_count = held
                        .iter()
                        .filter(|(owner, locked)| owner == &self.owner && *locked)
                        .count();
                    held.retain(|(owner, _)| owner != &self.owner);
                    if before != held.len() {
                        removed_locking = locking_count;
                    }
                    remove_key = held.is_empty();
                }
                if removed_locking > 0 {
                    state.locking_read_count =
                        state.locking_read_count.saturating_sub(removed_locking);
                }
                if remove_key {
                    state.owners.remove(key);
                }
            }
            self.locks.changed.notify_all();
        }
    }
}

impl RowReservations {
    fn wait(
        &self,
        state: &mut MutexGuard<'_, RowReservationState>,
        slot: &mut Option<LentSlot>,
        runtime: &RedDBRuntime,
        deadline: Instant,
    ) -> bool {
        if Instant::now() >= deadline {
            return false;
        }
        slot.get_or_insert_with(|| runtime.execution_admission().lend_slot());
        self.changed.wait_until(state, deadline);
        true
    }
    pub(super) fn release(&self, conn: u64, since: u64) {
        let mut state = self.state.lock();
        let mut released = false;
        let mut removed_locking = 0usize;
        state.owners.retain(|_, held| {
            let before = held.len();
            held.retain(|(owner, locked)| {
                let drop_it = matches!(owner, Owner::Transaction {connection,xid} if *connection == conn && *xid >= since);
                if drop_it && *locked {
                    removed_locking += 1;
                }
                !drop_it
            });
            released |= before != held.len();
            !held.is_empty()
        });
        state.locking_read_count = state.locking_read_count.saturating_sub(removed_locking);
        if released {
            self.changed.notify_all();
        }
    }
}

impl RedDBRuntime {
    pub(super) fn transaction_has_reserved_rows(&self) -> bool {
        if self.current_xid().is_none() {
            return false;
        }
        let conn = super::execution_context::current_connection_id();
        let state = self.inner.row_reservations.state.lock();
        state.owners.values().flatten().any(
            |(owner, _)| matches!(owner, Owner::Transaction { connection, .. } if *connection == conn),
        )
    }
    fn row_owner(&self) -> Owner {
        match self.current_xid().map(OpenXid::for_bookkeeping) {
            Some(xid) => Owner::Transaction {
                connection: super::execution_context::current_connection_id(),
                xid,
            },
            None => Owner::statement(),
        }
    }
    pub(super) fn again_after_locked_rows<T>(
        &self,
        query: &str,
        mut run: impl FnMut() -> RedDBResult<T>,
    ) -> RedDBResult<T> {
        struct Running;
        impl Drop for Running {
            fn drop(&mut self) {
                ATTEMPT.take();
            }
        }
        if ATTEMPT.with_borrow(Option::is_some)
            || !changes_rows(query)
            || super::retention_sweeper::is_cleaning()
        {
            return run();
        }
        let mut left = EMPTY_HANDED;
        let mut wanted = Vec::new();
        let mut held: Option<StatementRows<'_>> = None;
        loop {
            ATTEMPT.set(Some(Attempt::default()));
            let running = Running;
            let result = run();
            let more = ATTEMPT.take().and_then(|attempt| attempt.wanted);
            drop(running);
            let gave_up = matches!(&result, Err(RedDBError::Query(text)) if text == ROW_LOCKED);
            let Some(more) = more.filter(|_| gave_up) else {
                return result;
            };
            wanted.push(more);
            if wanted.len() < RUNS_EMPTY_HANDED {
                drop(held.take());
            } else {
                left = Duration::ZERO;
            }
            let rows = self.wait_for_rows(&wanted, &mut left)?;
            drop(held.replace(rows));
        }
    }
    fn wait_for_rows(
        &self,
        wanted: &[WantedRows],
        left: &mut Duration,
    ) -> RedDBResult<StatementRows<'_>> {
        super::lock_order::check_first("a row that somebody has locked");
        let asks = self.row_owner();
        let locks = &self.inner.row_reservations;
        let mut rows = StatementRows {
            locks,
            owner: Owner::statement(),
            transient: Vec::new(),
            transient_tables: Vec::new(),
        };
        for wanted in wanted {
            let table = &wanted.table;
            match &wanted.rows {
                Some(ids) => rows
                    .transient
                    .extend(ids.iter().map(|&id| (table.clone(), id))),
                None => rows.transient_tables.push(table.clone()),
            }
        }
        rows.transient.sort_unstable();
        rows.transient.dedup();
        let mut slot = None;
        let mut state = locks.state.lock();
        let started = Instant::now();
        let empty_until = started + *left;
        let mut deadline = started + PATIENCE;
        let mut locked: Option<Vec<(Arc<str>, EntityId)>> = None;
        loop {
            let now = Instant::now();
            if locked.is_none() {
                *left = empty_until.saturating_duration_since(now);
                let busy = rows
                    .transient
                    .iter()
                    .any(|row| state.row_is_busy(asks, row, false))
                    || rows
                        .transient_tables
                        .iter()
                        .any(|table| state.table_is_locked(asks, table));
                if !busy || left.is_zero() {
                    locked = Some(state.locked_rows(asks, &rows));
                    for row in &rows.transient {
                        state.reserve(rows.owner, row, false);
                    }
                    for table in &rows.transient_tables {
                        let writers = state.table_writers.entry(table.clone()).or_default();
                        writers.push(rows.owner);
                    }
                }
            }
            let mut until = empty_until;
            if let Some(locked) = &mut locked {
                let before = locked.len();
                locked.retain(|row| state.row_is_busy(asks, row, false));
                if locked.is_empty() {
                    break;
                }
                if locked.len() < before {
                    deadline = now + PATIENCE;
                }
                crate::bail_if!(now >= deadline, row_locked());
                until = deadline;
            }
            locks.wait(&mut state, &mut slot, self, until);
        }
        drop(state);
        Ok(rows)
    }
    pub(super) fn reserve_table_bulk_write(&self, table: &str) -> RedDBResult<StatementRows<'_>> {
        debug_assert!(self.current_xid().is_none());
        let owner = Owner::statement();
        let table = Arc::<str>::from(table);
        let locks = &self.inner.row_reservations;
        let mut slot = None;
        let mut state = locks.state.lock();
        let deadline = Instant::now() + patience();
        while state.table_is_locked(owner, &table) {
            let wanted = || WantedRows {
                table: table.clone(),
                rows: None,
            };
            crate::bail_if!(
                give_up_for(wanted) || !locks.wait(&mut state, &mut slot, self, deadline),
                row_locked()
            );
        }
        let writers = state.table_writers.entry(table.clone()).or_default();
        writers.push(owner);
        drop(state);
        Ok(StatementRows {
            locks,
            owner,
            transient: Vec::new(),
            transient_tables: vec![table],
        })
    }
    pub(crate) fn reserve_row(
        &self,
        collection: &str,
        id: EntityId,
    ) -> RedDBResult<StatementRows<'_>> {
        self.reserve_table_rows(collection, vec![id], false, false)
    }
    pub(crate) fn hold_row<'a>(
        &self,
        collection: &str,
        id: EntityId,
        reservation: StatementRows<'a>,
    ) -> RedDBResult<HeldRow<'a>> {
        let locks = super::delete_publication::lock_delete_rows(self, collection, &[id])?;
        Ok(HeldRow { locks, reservation })
    }
    pub(super) fn try_reserve_table_row(
        &self,
        table: &str,
        id: EntityId,
    ) -> Option<StatementRows<'_>> {
        self.try_reserve_table_row_arc(&Arc::<str>::from(table), id)
    }
    pub(super) fn try_reserve_table_row_arc(
        &self,
        table: &Arc<str>,
        id: EntityId,
    ) -> Option<StatementRows<'_>> {
        let owner = self.row_owner();
        let key = (Arc::clone(table), id);
        let locks = &self.inner.row_reservations;
        let mut state = locks.state.lock();
        if state.row_is_busy(owner, &key, false) {
            return None;
        }
        state.reserve(owner, &key, false);
        drop(state);
        Some(StatementRows {
            locks,
            owner,
            transient: if matches!(owner, Owner::Statement(_)) {
                vec![key]
            } else {
                vec![]
            },
            transient_tables: Vec::new(),
        })
    }
    pub(super) fn reserve_table_rows(
        &self,
        table: &str,
        ids: Vec<EntityId>,
        locking_read: bool,
        nowait: bool,
    ) -> RedDBResult<StatementRows<'_>> {
        let owner = self.row_owner();
        let table = Arc::<str>::from(table);
        let keys: Vec<_> = ids.into_iter().map(|id| (table.clone(), id)).collect();
        let locks = &self.inner.row_reservations;
        let mut slot = None;
        let mut state = locks.state.lock();
        let deadline = Instant::now() + patience();
        loop {
            let row_busy = keys
                .iter()
                .any(|row| state.row_is_busy(owner, row, locking_read));
            let table_busy = locking_read
                && state
                    .table_writers
                    .get(&table)
                    .is_some_and(|writers| !writers.is_empty())
                && !keys.iter().all(|row| state.has_locked(owner, row));
            if !row_busy && !table_busy {
                break;
            }
            let wanted = || WantedRows {
                table: table.clone(),
                rows: Some(keys.iter().map(|(_, id)| *id).collect()),
            };
            crate::bail_if!(
                nowait
                    || (!locking_read && give_up_for(wanted))
                    || !locks.wait(&mut state, &mut slot, self, deadline),
                row_locked()
            );
        }
        for row in &keys {
            state.reserve(owner, row, locking_read);
        }
        drop(state);
        Ok(StatementRows {
            locks,
            owner,
            transient: if matches!(owner, Owner::Statement(_)) {
                keys
            } else {
                vec![]
            },
            transient_tables: Vec::new(),
        })
    }
}

impl RedDBRuntime {
    pub(crate) fn select_for_update(
        &self,
        expr: &reddb_rql::ast::QueryExpr,
        relation: Option<&str>,
        nowait: bool,
    ) -> RedDBResult<super::RuntimeQueryResult> {
        use reddb_rql::ast::{Expr, FieldRef, Projection, QueryExpr, SelectItem, TableSource};
        use reddb_types::Value;
        self.check_transaction_write()?;
        let unsupported =
            || RedDBError::query("FOR UPDATE requires SELECT * on one declared table");
        let joined;
        let (query, identity, read_expr) = match (expr, relation) {
            (QueryExpr::Table(query), relation)
                if relation
                    .is_none_or(|name| query.alias.as_deref().unwrap_or(&query.table) == name)
                    && matches!(query.source, None | Some(TableSource::Name(_)))
                    && query.as_of.is_none()
                    && !query.distinct
                    && query.group_by.is_empty()
                    && query.having.is_none()
                    && query.having_expr.is_none()
                    && query.group_by_exprs.is_empty()
                    && matches!(query.select_items.as_slice(), [SelectItem::Wildcard] | [])
                    && matches!(query.columns.as_slice(), [] | [Projection::All]) =>
            {
                (query, "rid".to_owned(), expr)
            }
            (QueryExpr::Join(join), Some(relation))
                if join.group_by.is_empty()
                    && join.having.is_none()
                    && !join.return_items.is_empty()
                    && join
                        .return_items
                        .iter()
                        .all(|item| matches!(item, SelectItem::Expr { .. })) =>
            {
                crate::bail_if!(
                    reddb_rql::sql_lowering::effective_join_projections(join)
                        .iter()
                        .any(|p| {
                            matches!(p, Projection::Window { .. })
                            || reddb_engine::query::runtime::aggregation::has_aggregate_projections(
                                std::slice::from_ref(p),
                            )
                        }),
                    unsupported()
                );
                let query = joined_lock_target(expr, relation)?;
                let mut read = join.clone();
                let identity = format!("__reddb_lock_{}", crate::crypto::uuid::Uuid::new_v4());
                read.return_items.push(SelectItem::Expr {
                    expr: Expr::Column {
                        field: FieldRef::column(relation, "rid"),
                        span: reddb_rql::ast::Span::synthetic(),
                    },
                    alias: Some(identity.clone()),
                });
                joined = QueryExpr::Join(read);
                (query, identity, &joined)
            }
            _ => return Err(unsupported()),
        };
        let contract = self
            .db()
            .collection_contract_arc(&query.table)
            .ok_or_else(unsupported)?;
        let def = contract.table_def.as_ref().ok_or_else(unsupported)?;
        let column = def.columns.first().ok_or_else(unsupported)?;
        let quote = |s: &str| format!("\"{}\"", s.replace('"', "\"\""));
        let table = quote(&query.table);
        let key = quote(&column.name);
        let privilege = reddb_rql::modes::parse_multi(&format!("UPDATE {table} SET {key} = NULL"))
            .map_err(RedDBError::query)?;
        self.check_query_privilege(&privilege)
            .map_err(|err| crate::err!(Query, "permission denied: {err}"))?;
        let identities = |result: &super::RuntimeQueryResult| -> RedDBResult<Vec<EntityId>> {
            result
                .result
                .records
                .iter()
                .map(|row| match row.get(&identity) {
                    Some(Value::UnsignedInteger(id)) => Ok(EntityId::new(*id)),
                    Some(Value::Integer(id)) if *id >= 0 => Ok(EntityId::new(*id as u64)),
                    _ => Err(RedDBError::internal("locking lookup has no row identity")),
                })
                .collect()
        };
        let before = self.execute_query_expr(read_expr.clone())?;
        let mut ids = identities(&before)?;
        ids.sort_unstable();
        ids.dedup();
        drop(before);
        super::lock_order::check_first("a row to lock");
        let _reservation = self.reserve_table_rows(&query.table, ids.clone(), true, nowait)?;
        let mut result = self.execute_query_expr(read_expr.clone())?;
        let mut after = identities(&result)?;
        after.sort_unstable();
        after.dedup();
        crate::bail_if!(
            after != ids,
            RedDBError::query("concurrent row change during locking lookup")
        );
        let columns: Vec<_> = match expr {
            QueryExpr::Join(_) => result
                .result
                .columns
                .iter()
                .filter(|name| **name != identity)
                .cloned()
                .collect(),
            _ => contract
                .declared_columns
                .iter()
                .map(|c| c.name.clone())
                .collect(),
        };
        let schema = Arc::new(
            columns
                .iter()
                .map(|name| Arc::from(name.as_str()))
                .collect(),
        );
        for row in &mut result.result.records {
            let values = columns
                .iter()
                .map(|name| row.get(name).cloned().unwrap_or(Value::Null))
                .collect();
            *row = UnifiedRecord::with_schema(Arc::clone(&schema), values);
        }
        result.result.columns = columns;
        Ok(result)
    }
}

fn joined_lock_target<'a>(
    expr: &'a reddb_rql::ast::QueryExpr,
    name: &str,
) -> RedDBResult<&'a reddb_rql::ast::TableQuery> {
    use reddb_rql::ast::{JoinType, QueryExpr, TableSource};
    let mut inputs = vec![(expr, false)];
    let mut table = None;
    while let Some((input, nullable)) = inputs.pop() {
        match input {
            QueryExpr::Join(join) => {
                let (left, right) = match join.join_type {
                    JoinType::FullOuter => (true, true),
                    JoinType::LeftOuter => (false, true),
                    JoinType::RightOuter => (true, false),
                    _ => (false, false),
                };
                inputs.push((&join.left, nullable || left));
                inputs.push((&join.right, nullable || right));
            }
            QueryExpr::Table(query) if query.alias.as_deref().unwrap_or(&query.table) == name => {
                crate::bail_if!(
                    table.is_some()
                        || nullable
                        || query.as_of.is_some()
                        || !matches!(query.source, None | Some(TableSource::Name(_))),
                    RedDBError::query("FOR UPDATE OF requires one non-nullable base table")
                );
                table = Some(query);
            }
            _ => {}
        }
    }
    table.ok_or_else(|| RedDBError::query("FOR UPDATE OF relation does not exist"))
}
