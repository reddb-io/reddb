//! Transaction-owned row reservations shared by locking reads, updates and deletes.
//!
//! `SELECT … FOR UPDATE` keeps a row until its transaction ends, and only its
//! client can end that. So nobody waits for such a row with a lock in hand that
//! the owner's next statement needs: the owner would stand still until the wait
//! runs out (B-1022). This is the order for every write:
//!
//! 1. The reservation of its rows.
//! 2. The locks of `lock_order.rs`: constraint, topology, row, store.
//!
//! A call that names a row by its id reserves it first
//! ([`RedDBRuntime::reserve_row`]). An `UPDATE` or a `DELETE` knows its rows
//! only after it has looked for them under those locks. When it finds one that
//! is locked, it gives up what it holds, waits for the row, and runs again from
//! the start with the row in hand ([`RedDBRuntime::again_after_locked_rows`]).
//!
//! A waiting statement also lends its execution slot to others
//! ([`RowReservations::wait`]). There are only as many as the machine has work
//! for, and the owner's next statement needs one.
//!
//! It can't start again once it has changed something. Such a statement, and a
//! write inside of a function or a migration, waits where it stands. Whoever
//! changes several rows one after the other reserves all of them before the
//! first change, or undoes them all ([`undone_on_error`]).
use super::{EntityId, OpenXid, RedDBError, RedDBResult, RedDBRuntime};
use crate::transport::execution_admission::LentSlot;
use parking_lot::{Condvar, Mutex, MutexGuard};
use std::cell::RefCell;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// How long a statement waits for locked rows, all its waits together.
const PATIENCE: Duration = Duration::from_secs(5);
/// The same for the server's own cleanup of old rows. It comes again later, and
/// holds locks of the table meanwhile.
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

/// What a statement needs and somebody else has locked.
struct WantedRows {
    table: Arc<str>,
    /// `None`: every row.
    rows: Option<Vec<EntityId>>,
}

/// One run of a statement that can start again.
#[derive(Default)]
struct Attempt {
    /// It has changed something, so it can't.
    changed: bool,
    /// Whether an error takes back what it changes now.
    undone: usize,
    wanted: Option<WantedRows>,
}

thread_local! {
    static ATTEMPT: RefCell<Option<Attempt>> = const { RefCell::new(None) };
}

/// The running statement has changed something that stays after an error.
pub(crate) fn statement_has_changed() {
    ATTEMPT.with_borrow_mut(|attempt| {
        if let Some(attempt) = attempt.as_mut().filter(|attempt| attempt.undone == 0) {
            attempt.changed = true;
        }
    });
}

/// Runs a part of a statement whose changes the caller takes back if it fails.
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

/// Whether the statement gives up now to wait for `wanted` with empty hands.
fn give_up_for(wanted: impl FnOnce() -> WantedRows) -> bool {
    ATTEMPT.with_borrow_mut(|attempt| match attempt {
        Some(attempt) if !attempt.changed => {
            attempt.wanted = Some(wanted());
            true
        }
        _ => false,
    })
}

/// Whether `query` is a statement that changes rows. A `WITHIN` prefix or a
/// comment may come first.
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
    /// Bulk autocommit writers (`> 256` rows) register a single table-level
    /// entry instead of inserting tens of thousands of per-row `Vec` entries.
    table_writers: HashMap<Arc<str>, Vec<Owner>>,
    locking_read_count: usize,
}

impl RowReservationState {
    /// Whether somebody else has the row: for a write, with `FOR UPDATE`; for
    /// a locking read, in any way.
    fn row_is_busy(&self, owner: Owner, row: &(Arc<str>, EntityId), locking_read: bool) -> bool {
        (locking_read || self.locking_read_count > 0)
            && self.owners.get(row).is_some_and(|held| {
                held.iter().any(|(other, locked)| {
                    (locking_read || *locked) && !owner.same_transaction(*other)
                })
            })
    }

    /// Whether somebody else has any row of `table` with `FOR UPDATE`.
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

/// What one statement has reserved. The rows of a transaction stay reserved
/// until that ends, so they are not listed.
pub(crate) struct StatementRows<'a> {
    locks: &'a RowReservations,
    owner: Owner,
    transient: Vec<(Arc<str>, EntityId)>,
    transient_tables: Vec<Arc<str>>,
}

/// One row, held by a call that names it by its id. As long as it is, nobody
/// else changes the row, so the version the call reads is the one it changes.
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
    /// Waits for a change of the reservations, and returns `false` when the
    /// time is over. `slot` starts empty and stays for the whole wait.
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
    /// Whether this connection's open transaction has rows reserved. Other
    /// statements can be waiting for them until it ends.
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

    /// Runs the statement `query`, and again each time it has found a row that
    /// somebody has locked, after a wait for that row. The attempt before has
    /// changed nothing and holds nothing any more.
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
        // A statement inside of another one gives up together with that one.
        // The server's cleanup gives its limits to one run only.
        if ATTEMPT.with_borrow(Option::is_some)
            || !changes_rows(query)
            || super::retention_sweeper::is_cleaning()
        {
            return run();
        }
        let mut left = PATIENCE;
        let mut wanted = Vec::new();
        let mut held = None;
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
            // It doesn't keep the rows of the last wait during the next one:
            // the owner of the next row can be waiting for them.
            drop(held.take());
            wanted.push(more);
            held = Some(self.wait_for_rows(&wanted, &mut left)?);
        }
    }

    /// Waits until nobody has locked one of the rows and keeps them for the
    /// running statement. Other writes can still change them.
    fn wait_for_rows(
        &self,
        wanted: &[WantedRows],
        left: &mut Duration,
    ) -> RedDBResult<StatementRows<'_>> {
        super::lock_order::check_first("a row that somebody has locked");
        let asks = self.row_owner();
        let mut transient = Vec::new();
        let mut transient_tables = Vec::new();
        for WantedRows { table, rows } in wanted {
            match rows {
                Some(rows) => transient.extend(rows.iter().map(|&id| (table.clone(), id))),
                None => transient_tables.push(table.clone()),
            }
        }
        let locks = &self.inner.row_reservations;
        let owner = Owner::statement();
        let mut slot = None;
        let mut state = locks.state.lock();
        let deadline = Instant::now() + *left;
        loop {
            let rows = transient
                .iter()
                .any(|row| state.row_is_busy(asks, row, false));
            let tables = transient_tables
                .iter()
                .any(|table| state.table_is_locked(asks, table));
            if !rows && !tables {
                break;
            }
            if !locks.wait(&mut state, &mut slot, self, deadline) {
                return Err(row_locked());
            }
        }
        *left = deadline.saturating_duration_since(Instant::now());
        for row in &transient {
            state.reserve(owner, row, false);
        }
        for table in &transient_tables {
            let writers = state.table_writers.entry(table.clone()).or_default();
            writers.push(owner);
        }
        drop(state);
        Ok(StatementRows {
            locks,
            owner,
            transient,
            transient_tables,
        })
    }

    /// Table-level non-locking writer reservation for bulk autocommit deletes
    /// (`> 256` rows): avoids 20,000 per-row `HashMap` + `Vec` allocations while
    /// preserving full mutual exclusion with `SELECT FOR UPDATE` / `NOWAIT`.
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
            if give_up_for(wanted) || !locks.wait(&mut state, &mut slot, self, deadline) {
                return Err(row_locked());
            }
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

    /// Reserves the row `id` of `collection` the way an `UPDATE` or a `DELETE`
    /// does. For a call that names the row, before it takes any lock.
    pub(crate) fn reserve_row(
        &self,
        collection: &str,
        id: EntityId,
    ) -> RedDBResult<StatementRows<'_>> {
        self.reserve_table_rows(collection, vec![id], false, false)
    }

    /// Holds a row that the caller has reserved. The caller has the topology
    /// too and no snapshot yet: the one it takes now shows what the last holder
    /// has written.
    pub(crate) fn hold_row<'a>(
        &self,
        collection: &str,
        id: EntityId,
        reservation: StatementRows<'a>,
    ) -> RedDBResult<HeldRow<'a>> {
        let locks = super::delete_publication::lock_delete_rows(self, collection, &[id])?;
        Ok(HeldRow { locks, reservation })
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
                    .is_some_and(|writers| !writers.is_empty());
            if !row_busy && !table_busy {
                break;
            }
            let wanted = || WantedRows {
                table: table.clone(),
                rows: Some(keys.iter().map(|(_, id)| *id).collect()),
            };
            if nowait
                || (!locking_read && give_up_for(wanted))
                || !locks.wait(&mut state, &mut slot, self, deadline)
            {
                return Err(row_locked());
            }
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
    /// Reserve the projected row identities, then read again under the reservation.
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
            || RedDBError::Query("FOR UPDATE requires SELECT * on one declared table".into());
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
                if reddb_rql::sql_lowering::effective_join_projections(join)
                    .iter()
                    .any(|p| {
                        matches!(p, Projection::Window { .. })
                            || reddb_engine::query::runtime::aggregation::has_aggregate_projections(
                                std::slice::from_ref(p),
                            )
                    })
                {
                    return Err(unsupported());
                }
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
        // It must not read the column, which can be masked or denied.
        let privilege = reddb_rql::modes::parse_multi(&format!("UPDATE {table} SET {key} = NULL"))
            .map_err(|err| RedDBError::Query(err.to_string()))?;
        self.check_query_privilege(&privilege)
            .map_err(|err| RedDBError::Query(format!("permission denied: {err}")))?;
        let identities = |result: &super::RuntimeQueryResult| -> RedDBResult<Vec<EntityId>> {
            result
                .result
                .records
                .iter()
                .map(|row| match row.get(&identity) {
                    Some(Value::UnsignedInteger(id)) => Ok(EntityId::new(*id)),
                    Some(Value::Integer(id)) if *id >= 0 => Ok(EntityId::new(*id as u64)),
                    _ => Err(RedDBError::Internal(
                        "locking lookup has no row identity".into(),
                    )),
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
        if after != ids {
            return Err(RedDBError::Query(
                "concurrent row change during locking lookup".into(),
            ));
        }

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
            *row = crate::storage::query::unified::UnifiedRecord::with_schema(
                Arc::clone(&schema),
                values,
            );
        }
        result.result.columns = columns;
        Ok(result)
    }
}

/// Only a non-nullable base table can be reserved by FOR UPDATE OF.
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
                if table.is_some()
                    || nullable
                    || query.as_of.is_some()
                    || !matches!(query.source, None | Some(TableSource::Name(_)))
                {
                    return Err(RedDBError::Query(
                        "FOR UPDATE OF requires one non-nullable base table".into(),
                    ));
                }
                table = Some(query);
            }
            _ => {}
        }
    }
    table.ok_or_else(|| RedDBError::Query("FOR UPDATE OF relation does not exist".into()))
}
