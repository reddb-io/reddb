//! Transaction-owned row reservations shared by locking reads, updates and deletes.
use super::{EntityId, RedDBError, RedDBResult, RedDBRuntime};
use parking_lot::{Condvar, Mutex};
use std::collections::HashMap;
use std::time::{Duration, Instant};

#[derive(Default)]
pub(super) struct RowReservations {
    owners: Mutex<HashMap<(std::sync::Arc<str>, EntityId), Vec<(Owner, bool)>>>,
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
}

impl Drop for StatementRows<'_> {
    fn drop(&mut self) {
        if !self.transient.is_empty() {
            let mut owners = self.locks.owners.lock();
            for key in &self.transient {
                if let Some(held) = owners.get_mut(key) {
                    held.retain(|(owner, _)| owner != &self.owner);
                    if held.is_empty() {
                        owners.remove(key);
                    }
                }
            }
            self.locks.changed.notify_all();
        }
    }
}

impl RowReservations {
    pub(super) fn release(&self, conn: u64, since: u64) {
        let mut owners = self.owners.lock();
        let mut released = false;
        owners.retain(|_,held| {
            let before = held.len();
            held.retain(|(owner,_)| !matches!(owner, Owner::Transaction {connection,xid} if *connection == conn && *xid >= since));
            released |= before != held.len();
            !held.is_empty()
        });
        if released {
            self.changed.notify_all();
        }
    }
}

impl RedDBRuntime {
    pub(super) fn reserve_table_rows(
        &self,
        table: &str,
        ids: Vec<EntityId>,
        locking_read: bool,
        nowait: bool,
    ) -> RedDBResult<StatementRows<'_>> {
        use std::sync::atomic::{AtomicU64, Ordering};
        static NEXT: AtomicU64 = AtomicU64::new(1);
        let owner = match self.current_xid() {
            Some(xid) => Owner::Transaction {
                connection: super::execution_context::current_connection_id(),
                xid,
            },
            None => Owner::Statement(NEXT.fetch_add(1, Ordering::Relaxed)),
        };
        let table = std::sync::Arc::<str>::from(table);
        let keys: Vec<_> = ids.into_iter().map(|id| (table.clone(), id)).collect();
        let locks = &self.inner.row_reservations;
        let mut owners = locks.owners.lock();
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let busy = keys.iter().filter_map(|key| owners.get(key)).flatten().any(|(other,locked)| {
                (locking_read || *locked) && !matches!((owner,*other),(Owner::Transaction {connection:a,..},Owner::Transaction {connection:b,..}) if a==b)
            });
            if !busy {
                break;
            }
            if nowait || Instant::now() >= deadline {
                return Err(RedDBError::Query("could not obtain row lock".into()));
            }
            locks.changed.wait_until(&mut owners, deadline);
        }
        for key in &keys {
            let held = owners.entry(key.clone()).or_default();
            if !held.contains(&(owner, locking_read)) {
                held.push((owner, locking_read));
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
        let privilege = reddb_rql::modes::parse_multi(&format!("UPDATE {table} SET {key} = {key}"))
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
