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
    /// Lock a single primary-key lookup using its logical identity across MVCC versions.
    pub(crate) fn select_for_update(
        &self,
        expr: &reddb_rql::ast::QueryExpr,
        nowait: bool,
    ) -> RedDBResult<super::RuntimeQueryResult> {
        use reddb_rql::ast::{CompareOp, FieldRef, Filter, Projection, QueryExpr};
        use reddb_types::Value;
        let unsupported = || {
            RedDBError::Query(
                "FOR UPDATE requires a primary-key equality lookup on one table".into(),
            )
        };
        let QueryExpr::Table(query) = expr else {
            return Err(unsupported());
        };
        fn primary_predicate(filter: &Filter, key: &str) -> bool {
            use reddb_rql::ast::Expr;
            match filter {
                Filter::Compare {
                    field: FieldRef::TableColumn { column, .. },
                    op: CompareOp::Eq,
                    ..
                } => column == key,
                Filter::CompareExpr {
                    lhs:
                        Expr::Column {
                            field: FieldRef::TableColumn { column, .. },
                            ..
                        },
                    op: CompareOp::Eq,
                    rhs: Expr::Literal { .. },
                } => column == key,
                Filter::And(a, b) => primary_predicate(a, key) || primary_predicate(b, key),
                _ => false,
            }
        }
        let contract = self
            .db()
            .collection_contract_arc(&query.table)
            .ok_or_else(unsupported)?;
        let def = contract.table_def.as_ref().ok_or_else(unsupported)?;
        let [column] = def.primary_key.as_slice() else {
            return Err(unsupported());
        };
        if !query
            .filter
            .as_ref()
            .is_some_and(|filter| primary_predicate(filter, column))
            || query.as_of.is_some()
            || query.distinct
            || !query.group_by.is_empty()
            || query.columns.iter().any(|p| {
                !matches!(
                    p,
                    Projection::All
                        | Projection::Column(_)
                        | Projection::Field(_, _)
                        | Projection::Alias(_, _)
                )
            })
        {
            return Err(unsupported());
        }
        let quote = |s: &str| format!("\"{}\"", s.replace('"', "\"\""));
        let table = quote(&query.table);
        let key = quote(column);
        let privilege = reddb_rql::modes::parse_multi(&format!("UPDATE {table} SET {key} = {key}"))
            .map_err(|err| RedDBError::Query(err.to_string()))?;
        self.check_query_privilege(&privilege)
            .map_err(|err| RedDBError::Query(format!("permission denied: {err}")))?;
        let mut identity = query.clone();
        identity.select_items.clear();
        identity.columns = vec![Projection::Column("rid".into())];
        let lookup = || -> RedDBResult<Option<EntityId>> {
            let found = self.execute_query_expr(QueryExpr::Table(identity.clone()))?;
            let Some(row) = found.result.records.first() else {
                return Ok(None);
            };
            let id = match row.get("rid") {
                Some(Value::UnsignedInteger(id)) => Some(*id),
                Some(Value::Integer(id)) => u64::try_from(*id).ok(),
                _ => None,
            }
            .ok_or_else(|| RedDBError::Internal("locking lookup has no row identity".into()))?;
            Ok(Some(EntityId::new(id)))
        };
        let id = lookup()?;
        let _reservation =
            self.reserve_table_rows(&query.table, id.into_iter().collect(), true, nowait)?;
        let result = self.execute_query_expr(expr.clone())?;
        if lookup()? != id || result.result.records.is_empty() != id.is_none() {
            return Err(RedDBError::Query(
                "concurrent row change during locking lookup".into(),
            ));
        }
        Ok(result)
    }
}
