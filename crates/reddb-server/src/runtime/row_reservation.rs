//! Transaction-owned row reservations shared by locking reads, updates and deletes.
use super::{EntityId, OpenXid, RedDBError, RedDBResult, RedDBRuntime};
use parking_lot::{Condvar, Mutex};
use std::collections::HashMap;
use std::time::{Duration, Instant};

#[derive(Default)]
struct RowReservationState {
    owners: HashMap<(std::sync::Arc<str>, EntityId), Vec<(Owner, bool)>>,
    /// Bulk autocommit writers (`> 256` rows) register a single table-level
    /// entry instead of inserting tens of thousands of per-row `Vec` entries.
    table_writers: HashMap<std::sync::Arc<str>, Vec<Owner>>,
    locking_read_count: usize,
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

pub(super) struct StatementRows<'a> {
    locks: &'a RowReservations,
    owner: Owner,
    transient: Vec<(std::sync::Arc<str>, EntityId)>,
    transient_table: Option<std::sync::Arc<str>>,
}

/// One row, held by a call that names it by its id. As long as it is, nobody
/// else changes the row, so the version the call reads is the one it changes.
pub(crate) struct HeldRow<'a> {
    pub(super) locks: super::delete_publication::DeleteRowLocks,
    pub(super) reservation: StatementRows<'a>,
}

impl Drop for StatementRows<'_> {
    fn drop(&mut self) {
        if let Some(table) = self.transient_table.take() {
            let mut state = self.locks.state.lock();
            if let Some(held) = state.table_writers.get_mut(&table) {
                held.retain(|owner| owner != &self.owner);
                if held.is_empty() {
                    state.table_writers.remove(&table);
                }
            }
            self.locks.changed.notify_all();
            return;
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

    /// Table-level non-locking writer reservation for bulk autocommit deletes
    /// (`> 256` rows): avoids 20,000 per-row `HashMap` + `Vec` allocations while
    /// preserving full mutual exclusion with `SELECT FOR UPDATE` / `NOWAIT`.
    pub(super) fn reserve_table_bulk_write(&self, table: &str) -> RedDBResult<StatementRows<'_>> {
        use std::sync::atomic::{AtomicU64, Ordering};
        static NEXT: AtomicU64 = AtomicU64::new(1);
        debug_assert!(self.current_xid().is_none());
        let owner = Owner::Statement(NEXT.fetch_add(1, Ordering::Relaxed));
        let table = std::sync::Arc::<str>::from(table);
        let locks = &self.inner.row_reservations;
        let mut state = locks.state.lock();
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let busy = state.locking_read_count > 0
                && state
                    .owners
                    .iter()
                    .any(|((t, _), held)| *t == table && held.iter().any(|(_, locked)| *locked));
            if !busy {
                break;
            }
            if Instant::now() >= deadline {
                return Err(RedDBError::Query("could not obtain row lock".into()));
            }
            locks.changed.wait_until(&mut state, deadline);
        }
        state
            .table_writers
            .entry(table.clone())
            .or_default()
            .push(owner);
        Ok(StatementRows {
            locks,
            owner,
            transient: Vec::new(),
            transient_table: Some(table),
        })
    }

    /// Holds the row `id` of `collection` the way an `UPDATE` or a `DELETE`
    /// does. The caller has the topology already and no snapshot yet: the one
    /// it takes now shows what the last holder has written.
    pub(crate) fn hold_row(&self, collection: &str, id: EntityId) -> RedDBResult<HeldRow<'_>> {
        let locks = super::delete_publication::lock_delete_rows(self, collection, &[id])?;
        let reservation = self.reserve_table_rows(collection, vec![id], false, false)?;
        Ok(HeldRow { locks, reservation })
    }

    pub(super) fn reserve_table_rows(
        &self,
        table: &str,
        ids: Vec<EntityId>,
        locking_read: bool,
        nowait: bool,
    ) -> RedDBResult<StatementRows<'_>> {
        use std::sync::atomic::{AtomicU64, Ordering};
        static NEXT: AtomicU64 = AtomicU64::new(1);
        let owner = match self.current_xid().map(OpenXid::for_bookkeeping) {
            Some(xid) => Owner::Transaction {
                connection: super::execution_context::current_connection_id(),
                xid,
            },
            None => Owner::Statement(NEXT.fetch_add(1, Ordering::Relaxed)),
        };
        let table = std::sync::Arc::<str>::from(table);
        let keys: Vec<_> = ids.into_iter().map(|id| (table.clone(), id)).collect();
        let locks = &self.inner.row_reservations;
        let mut state = locks.state.lock();
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let row_busy = keys.iter().filter_map(|key| state.owners.get(key)).flatten().any(|(other,locked)| {
                (locking_read || *locked) && !matches!((owner,*other),(Owner::Transaction {connection:a,..},Owner::Transaction {connection:b,..}) if a==b)
            });
            let table_busy = locking_read
                && state
                    .table_writers
                    .get(&table)
                    .is_some_and(|writers| !writers.is_empty());
            if !row_busy && !table_busy {
                break;
            }
            if nowait || Instant::now() >= deadline {
                return Err(RedDBError::Query("could not obtain row lock".into()));
            }
            locks.changed.wait_until(&mut state, deadline);
        }
        for key in &keys {
            let held = state.owners.entry(key.clone()).or_default();
            if !held.contains(&(owner, locking_read)) {
                held.push((owner, locking_read));
                if locking_read {
                    state.locking_read_count += 1;
                }
            }
        }
        Ok(StatementRows {
            locks,
            owner,
            transient: if matches!(owner, Owner::Statement(_)) {
                keys
            } else {
                vec![]
            },
            transient_table: None,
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
        let schema = std::sync::Arc::new(
            columns
                .iter()
                .map(|name| std::sync::Arc::from(name.as_str()))
                .collect(),
        );
        for row in &mut result.result.records {
            let values = columns
                .iter()
                .map(|name| row.get(name).cloned().unwrap_or(Value::Null))
                .collect();
            *row = crate::storage::query::unified::UnifiedRecord::with_schema(
                std::sync::Arc::clone(&schema),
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
