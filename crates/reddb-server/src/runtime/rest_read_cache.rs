//! Reuse native table results only after the statement's live IAM, column and
//! RLS checks. The REST reader executes synchronously on the request thread.
use super::execution_context::{
    current_auth_identity, current_auth_principal, current_connection_id,
    current_snapshot_requires_index_fallback, current_tenant,
};
use super::{RedDBRuntime, RuntimeQueryResult, RuntimeResultCacheEntry};
use crate::RedDBResult;
use reddb_rql::ast::{Expr, FieldRef, Filter, TableQuery};
use reddb_types::encoding::base64::Base64;
use sha2::{Digest, Sha256};
use std::cell::{Cell, RefCell};
use std::time::Instant;

#[derive(Clone, Copy, Default)]
struct Counts {
    reads: usize,
    hits: usize,
    lookups: usize,
}
thread_local! {
    static COUNTS: Cell<Option<Counts>> = const { Cell::new(None) };
    static STATEMENT: RefCell<Option<Statement>> = const { RefCell::new(None) };
}

pub(crate) struct RestReads(Option<Counts>);
pub(crate) struct StatementGuard(Option<Statement>);
struct Statement {
    name: String,
    sql: String,
    epoch: u64,
    revision: u64,
}

impl RestReads {
    pub(crate) fn enter() -> Self {
        Self(COUNTS.replace(Some(Counts::default())))
    }

    pub(crate) fn status(&self) -> &'static str {
        let counts = COUNTS.get().expect("REST read scope is installed");
        match (counts.hits, counts.lookups) {
            (_, 0) => "bypass",
            (0, _) => "miss",
            (hits, _) if hits == counts.reads => "hit",
            _ => "partial",
        }
    }

    pub(crate) fn statement(rt: &RedDBRuntime, name: &str, sql: &str) -> Option<StatementGuard> {
        let mut counts = COUNTS.get()?;
        counts.reads += 1;
        COUNTS.set(Some(counts));
        let contract = rt.db().collection_contract_arc(name)?;
        if contract.declared_model != crate::catalog::CollectionModel::TABLE
            || contract.default_ttl_ms.is_some()
            || contract.retention_duration_ms.is_some()
            || rt.inner.views.read().contains_key(name)
            || rt.inner.foreign_tables.is_foreign_table(name)
            || rt.inner.query_audit.has_rules()
            || rt.has_subquery_policies()
            || rt.resource_limits().read_execution_limits_enabled()
            || !rt.result_cache_safe(current_connection_id())
        {
            return None;
        }
        // Capture before the statement acquires its MVCC snapshot. The native
        // put verifies both the data epoch and the cache revision under lock.
        let (epoch, revision) = rt.result_cache_snapshot();
        let epoch = epoch.filter(|epoch| *epoch != 0)?;
        let entry = Statement {
            name: name.into(),
            sql: sql.into(),
            epoch,
            revision,
        };
        Some(StatementGuard(STATEMENT.replace(Some(entry))))
    }
}

impl Drop for RestReads {
    fn drop(&mut self) {
        COUNTS.set(self.0);
    }
}
impl Drop for StatementGuard {
    fn drop(&mut self) {
        STATEMENT.replace(self.0.take());
    }
}

// Only ordinary columns, bound scalar comparisons, and the engine's tenant
// predicate have stable values between requests. Other policies execute live.
fn column(field: &FieldRef, name: &str) -> bool {
    matches!(field, FieldRef::TableColumn { table, column } if (table.is_empty() || table == name) && !column.is_empty() &&
        column.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_'))
}
fn stable_filter(filter: &Filter, name: &str) -> bool {
    fn operand(expr: &Expr, table: &str) -> bool {
        match expr {
            Expr::Column { field, .. } => column(field, table),
            Expr::Literal { .. } => true,
            Expr::FunctionCall { name, args, .. } => {
                name.eq_ignore_ascii_case("CURRENT_TENANT") && args.is_empty()
            }
            _ => false,
        }
    }
    match filter {
        Filter::And(a, b) | Filter::Or(a, b) => stable_filter(a, name) && stable_filter(b, name),
        Filter::Compare { field, .. } | Filter::In { field, .. } | Filter::IsNull(field) => {
            column(field, name)
        }
        Filter::CompareExpr { lhs, rhs, .. } => operand(lhs, name) && operand(rhs, name),
        _ => false,
    }
}

pub(super) fn authorized(
    rt: &RedDBRuntime,
    table: TableQuery,
    sql: &str,
    execute: impl FnOnce(TableQuery) -> RedDBResult<RuntimeQueryResult>,
) -> RedDBResult<RuntimeQueryResult> {
    let ticket = STATEMENT.with_borrow(|s| {
        let s = s.as_ref()?;
        if s.name != table.table || s.sql != sql || current_snapshot_requires_index_fallback() {
            return None;
        }
        let filter = reddb_rql::sql_lowering::effective_table_filter(&table);
        if filter
            .as_ref()
            .is_some_and(|f| !stable_filter(f, &table.table))
        {
            return None;
        }
        // Original SQL fixes fields, ordering and page size. The bound filter
        // includes the actual values and the exact RLS predicate just applied.
        let identity = (
            current_auth_principal()?,
            current_auth_identity()?,
            current_tenant(),
        );
        let digest = Sha256::digest(format!("{:?}", (identity, sql, filter)).as_bytes());
        Some((
            format!("\0rest-table-v1:{}", Base64::UrlSafeNoPad.encode(digest)),
            s.epoch,
            s.revision,
        ))
    });
    let Some((key, epoch, revision)) = ticket else {
        return execute(table);
    };
    // A newer entry can appear after this reader acquired its snapshot.
    let hit = rt
        .get_result_cache_entry(&key, Some(epoch))
        .filter(|_| rt.db().store().result_cache_epoch() == Some(epoch));
    let mut counts = COUNTS.get().expect("REST statement has a request");
    counts.lookups += 1;
    counts.hits += usize::from(hit.is_some());
    COUNTS.set(Some(counts));
    if let Some(hit) = hit {
        return Ok(hit);
    }
    let name = table.table.clone();
    let result = execute(table)?;
    if result.result.retained_memory_bytes() <= super::result_cache_runtime::FIRST_READ_L2_BYTES_MAX
        && result.result.pre_serialized_json.is_none()
    {
        rt.put_result_cache_entry(
            &key,
            RuntimeResultCacheEntry {
                result: result.clone(),
                cached_at: Instant::now(),
                scopes: [name].into(),
                range: None,
                data_epoch: epoch,
                l2_ready: std::sync::OnceLock::from(()),
            },
            Some(epoch),
            revision,
        );
    }
    Ok(result)
}
