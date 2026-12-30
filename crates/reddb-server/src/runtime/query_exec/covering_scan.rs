//! Index-only (covering) scans over published paged B-tree indexes.
//!
//! Serves narrow `OrderedEnd` top-K queries and range/prefix-equality scans
//! directly from decoded canonical ordered B-tree index leaf keys with zero
//! primary-table heap lookups for clean published base rows, while verifying
//! MVCC visibility against the live segment ONLY for dirty `overlay.touched`
//! `EntityId`s.
//!
//! ## Safety Contract (Fail-Closed)
//!
//! Falls back to the regular `ordered_end` / table scan executor whenever any
//! of the following holds:
//! - Active concurrent transactions, `AS OF` time travel, branch view, or
//!   serializable isolation (`SSI`).
//! - Dynamic column masking active for this caller on the table.
//! - RLS policy referencing an unindexed column or non-plain `CompareExpr`.
//! - Collection is not a standard `TABLE`, or has retention/TTL/moderation/
//!   hypertable/cluster-scatter/auto-timestamps constraints.
//! - Any projected, filtered, or `ORDER BY` column is unindexed, a reserved
//!   envelope column (`rid`, `rtenant`, ...), a dotted path, or has a
//!   non-lossless declared type (`Float`, `Uuid`, `AssetCode`, `Decimal`, ...).
//! - Any oversized/unrepresentable key (`SCAN_REQUIRED`) or mixed non-NULL
//!   type family exists in the index.
//!
//! ## Extension Point: Non-Key `INCLUDE (...)` Columns
//!
//! When `CREATE INDEX ... ON tbl (k1, k2) INCLUDE (c1, c2)` is wired into DDL
//! and `BtreeProjection`, `CoveringScanOutput::index_columns` simply appends
//! the decoded `INCLUDE` leaf-value columns after the key columns. Projection
//! mapping and residual evaluation in this module require zero structural
//! changes.

use crate::catalog::CollectionModel;
use crate::physical::CollectionContract;
use crate::runtime::authz::policy_columns::collect_filter_columns;
use crate::runtime::index_store::IndexStore;
use crate::runtime::join_filter::evaluate_runtime_filter_result_with_db;
use crate::runtime::masking::active_table_has_masking;
use crate::storage::query::is_universal_entity_source;
use crate::storage::query::planner::index_only::{
    is_lossless_covering_data_type, is_reserved_envelope_column, CoveringOrderClause,
    CoveringScanRequest,
};
use crate::storage::query::unified::UnifiedRecord;
use crate::storage::RedDB;
use crate::RedDBResult;
use reddb_engine::query::runtime::ordering::compare_runtime_optional_values_directed;
use reddb_rql::ast::{FieldRef, Filter, Projection, TableQuery};
use reddb_rql::sql_lowering::effective_table_projections;
use reddb_types::knowledge::resolve_type_name;
use reddb_types::DataType;
use std::collections::BTreeSet;
use std::sync::Arc;

/// Explicit recursion depth cap for untrusted AST filter inspection.
const COVERING_FILTER_MAX_DEPTH: usize = 64;

#[cfg(test)]
std::thread_local! {
    /// Statements answered via the index-only covering scan path on this thread.
    pub(super) static COVERING_READS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// Rows decoded directly from B-tree index keys on this thread.
    pub(super) static COVERING_ROWS_DECODED: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// Dirty overlay EntityIds reconciled against the heap on this thread.
    pub(super) static COVERING_DIRTY_RECONCILED: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// Attempt to execute `query` via a lossless index-only scan over a published
/// paged B-tree index. Returns `Ok(None)` to fall back cleanly to the regular
/// heap-backed executor.
pub(super) fn try_read(
    db: &RedDB,
    query: &TableQuery,
    indexes: &IndexStore,
) -> RedDBResult<Option<Vec<UnifiedRecord>>> {
    let table_name = query.table.as_str();
    let table_alias = query.alias.as_deref().unwrap_or(table_name);

    if !query_shape_eligible(db, query, table_name) {
        return Ok(None);
    }

    let Some(contract) = db.collection_contract_arc(table_name) else {
        return Ok(None);
    };
    if !contract_eligible(&contract) {
        return Ok(None);
    }

    let effective_projections = effective_table_projections(query);
    let Some(projections) =
        extract_covering_projections(&effective_projections, table_name, table_alias)
    else {
        return Ok(None);
    };

    let Some(order_clauses) =
        extract_covering_order_by(query, &projections, table_name, table_alias)
    else {
        return Ok(None);
    };

    let filter = super::super::bound_table_filter(db, query);
    if super::super::extract_point_entity_id(&filter).is_some()
        || super::super::helpers::extract_entity_ids_in_from_filter(&filter).is_some()
    {
        return Ok(None);
    }
    if let Some(ref f) = filter {
        if !filter_is_covering_safe(f, table_name, table_alias, 0) {
            return Ok(None);
        }
    }

    let mut filter_col_set = BTreeSet::new();
    if let Some(ref f) = filter {
        collect_filter_columns(f, table_name, query.alias.as_deref(), &mut filter_col_set);
    }
    let filter_columns: Vec<String> = filter_col_set.into_iter().collect();
    let projected_columns: Vec<String> = projections.iter().map(|(src, _)| src.clone()).collect();
    let order_columns: Vec<String> = order_clauses
        .iter()
        .map(|clause| clause.column.to_string())
        .collect();

    if !all_required_columns_lossless(
        &contract,
        &projected_columns,
        &filter_columns,
        &order_columns,
    ) {
        return Ok(None);
    }

    let offset = match query.offset {
        Some(raw) => match usize::try_from(raw) {
            Ok(v) => v,
            Err(_) => return Ok(None),
        },
        None => 0,
    };
    let limit = match query.limit {
        Some(0) => return Ok(None),
        Some(raw) => match usize::try_from(raw) {
            Ok(v) => {
                if offset.checked_add(v).is_none() {
                    return Ok(None);
                }
                Some(v)
            }
            Err(_) => return Ok(None),
        },
        None => None,
    };
    let request = CoveringScanRequest {
        table: table_name,
        projected_columns: &projected_columns,
        filter_columns: &filter_columns,
        order_columns: &order_columns,
        filter: filter.as_ref(),
        order_by: &order_clauses,
        offset,
        limit,
    };

    let Some(mut output) =
        indexes.try_covering_btree_scan(db, &request, |index_schema, values| {
            let Some(ref active_filter) = filter else {
                return Ok(true);
            };
            let scratch = UnifiedRecord::with_schema(Arc::clone(index_schema), values.to_vec());
            evaluate_runtime_filter_result_with_db(
                Some(db),
                &scratch,
                active_filter,
                Some(table_name),
                Some(table_alias),
            )
        })?
    else {
        return Ok(None);
    };

    if !output.order_satisfied && !order_clauses.is_empty() {
        let mut order_slots = Vec::with_capacity(order_clauses.len());
        for clause in &order_clauses {
            let Some(slot) = output
                .index_columns
                .iter()
                .position(|col| col == clause.column)
            else {
                return Ok(None);
            };
            order_slots.push((slot, clause.ascending, clause.nulls_first));
        }
        output.rows.sort_unstable_by(|left, right| {
            for &(slot, ascending, nulls_first) in &order_slots {
                let ord = compare_runtime_optional_values_directed(
                    &|_| None,
                    left.values.get(slot),
                    right.values.get(slot),
                    ascending,
                    nulls_first,
                );
                if ord != std::cmp::Ordering::Equal {
                    return ord;
                }
            }
            left.entity_id.cmp(&right.entity_id)
        });
        if offset >= output.rows.len() {
            output.rows.clear();
        } else {
            if offset > 0 {
                output.rows.drain(..offset);
            }
            if let Some(lim) = limit {
                output.rows.truncate(lim);
            }
        }
    }

    let mut proj_slots = Vec::with_capacity(projections.len());
    for (src, _) in &projections {
        let Some(slot) = output.index_columns.iter().position(|col| col == src) else {
            return Ok(None);
        };
        proj_slots.push(slot);
    }
    let output_schema: Arc<Vec<Arc<str>>> = Arc::new(
        projections
            .iter()
            .map(|(_, out)| Arc::from(out.as_str()))
            .collect(),
    );

    let mut records = Vec::with_capacity(output.rows.len());
    for row in output.rows {
        let mut projected_values = Vec::with_capacity(proj_slots.len());
        for &slot in &proj_slots {
            projected_values.push(row.values[slot].clone());
        }
        records.push(UnifiedRecord::with_schema(
            Arc::clone(&output_schema),
            projected_values,
        ));
    }

    if super::super::expression_residual::index_trace_enabled() {
        eprintln!(
            "covering_btree_scan table={table_name} index={} rows={} dirty_reconciled={}",
            output.index_name,
            records.len(),
            output.dirty_reconciled
        );
    }

    #[cfg(test)]
    {
        COVERING_READS.with(|c| c.set(c.get() + 1));
        COVERING_ROWS_DECODED.with(|c| c.set(c.get() + records.len() as u64));
        COVERING_DIRTY_RECONCILED.with(|c| c.set(c.get() + output.dirty_reconciled));
    }

    Ok(Some(records))
}

fn query_shape_eligible(db: &RedDB, query: &TableQuery, table_name: &str) -> bool {
    !query.distinct
        && query.distinct_on.is_empty()
        && query.grouping_sets.is_empty()
        && query.as_of.is_none()
        && query.expand.is_none()
        && query.sessionize.is_none()
        && query.having.is_none()
        && query.having_expr.is_none()
        && query.group_by.is_empty()
        && query.group_by_exprs.is_empty()
        && matches!(
            query.source,
            None | Some(reddb_rql::ast::TableSource::Name(_))
        )
        && !is_universal_entity_source(table_name)
        && !super::super::table::cluster_scatter_read_scoped(table_name)
        && !active_table_has_masking(table_name)
        && db.hypertables().get(table_name).is_none()
}

fn contract_eligible(contract: &CollectionContract) -> bool {
    if contract.declared_model != CollectionModel::TABLE
        || contract.retention_duration_ms.is_some()
        || contract.retention_column.is_some()
        || contract.default_ttl_ms.is_some()
        || contract
            .ai_policy
            .as_ref()
            .is_some_and(|policy| policy.moderate.is_some())
    {
        return false;
    }
    // A `body JSON` column triggers document-body field shadowing in
    // `index_field_value_from`; fail closed so plain tables keep exact semantics.
    let has_json_body_column = contract.declared_columns.iter().any(|col| {
        col.name == "body" && matches!(resolve_type_name(&col.data_type), Some(DataType::Json))
    });
    !has_json_body_column
}

fn extract_covering_projections(
    projections: &[Projection],
    table_name: &str,
    table_alias: &str,
) -> Option<Vec<(String, String)>> {
    if projections.is_empty() {
        return None;
    }
    let mut out = Vec::with_capacity(projections.len());
    for projection in projections {
        match projection {
            Projection::Column(column)
                if !column.starts_with("LIT:")
                    && column != "*"
                    && !column.contains('.')
                    && !is_reserved_envelope_column(column) =>
            {
                out.push((column.clone(), column.clone()));
            }
            Projection::Alias(column, alias)
                if !column.starts_with("LIT:")
                    && column != "*"
                    && !column.contains('.')
                    && !is_reserved_envelope_column(column) =>
            {
                out.push((column.clone(), alias.clone()));
            }
            Projection::Field(
                FieldRef::TableColumn {
                    table: qualifier,
                    column,
                },
                alias,
            ) if (qualifier.is_empty() || qualifier == table_name || qualifier == table_alias)
                && column != "*"
                && !column.contains('.')
                && !is_reserved_envelope_column(column) =>
            {
                let output_name = alias.clone().unwrap_or_else(|| column.clone());
                out.push((column.clone(), output_name));
            }
            _ => return None,
        }
    }
    Some(out)
}

fn extract_covering_order_by<'a>(
    query: &'a TableQuery,
    projections: &[(String, String)],
    table_name: &str,
    table_alias: &str,
) -> Option<Vec<CoveringOrderClause<'a>>> {
    let mut out = Vec::with_capacity(query.order_by.len());
    for clause in &query.order_by {
        if clause.expr.is_some() {
            return None;
        }
        let FieldRef::TableColumn {
            table: qualifier,
            column,
        } = &clause.field
        else {
            return None;
        };
        if !(qualifier.is_empty() || qualifier == table_name || qualifier == table_alias)
            || column.contains('.')
            || is_reserved_envelope_column(column)
        {
            return None;
        }
        // `SELECT a AS b ... ORDER BY b` sorts by the output alias `b`.
        let shadowed_by_alias = projections
            .iter()
            .any(|(src, out_name)| out_name == column && src != column);
        if shadowed_by_alias {
            return None;
        }
        out.push(CoveringOrderClause {
            column: column.as_str(),
            ascending: clause.ascending,
            nulls_first: clause.nulls_first,
        });
    }
    Some(out)
}

fn field_is_covering_safe(field: &FieldRef, table_name: &str, table_alias: &str) -> bool {
    match field {
        FieldRef::TableColumn {
            table: qualifier,
            column,
        } => {
            (qualifier.is_empty() || qualifier == table_name || qualifier == table_alias)
                && !column.contains('.')
                && !is_reserved_envelope_column(column)
        }
        _ => false,
    }
}

fn filter_is_covering_safe(
    filter: &Filter,
    table_name: &str,
    table_alias: &str,
    depth: usize,
) -> bool {
    if depth >= COVERING_FILTER_MAX_DEPTH {
        return false;
    }
    match filter {
        Filter::And(left, right) | Filter::Or(left, right) => {
            filter_is_covering_safe(left, table_name, table_alias, depth + 1)
                && filter_is_covering_safe(right, table_name, table_alias, depth + 1)
        }
        Filter::Not(inner) => filter_is_covering_safe(inner, table_name, table_alias, depth + 1),
        Filter::Compare { field, .. }
        | Filter::In { field, .. }
        | Filter::Between { field, .. }
        | Filter::IsNull(field)
        | Filter::IsNotNull(field)
        | Filter::Like { field, .. }
        | Filter::StartsWith { field, .. }
        | Filter::EndsWith { field, .. }
        | Filter::Contains { field, .. } => field_is_covering_safe(field, table_name, table_alias),
        Filter::CompareFields { left, right, .. } => {
            field_is_covering_safe(left, table_name, table_alias)
                && field_is_covering_safe(right, table_name, table_alias)
        }
        Filter::CompareExpr { .. } => false,
    }
}

fn all_required_columns_lossless(
    contract: &CollectionContract,
    projected: &[String],
    filtered: &[String],
    ordered: &[String],
) -> bool {
    projected
        .iter()
        .chain(filtered.iter())
        .chain(ordered.iter())
        .all(|col| {
            if is_reserved_envelope_column(col) {
                return false;
            }
            // Auto-managed timestamp columns fall back to entity headers when
            // omitted from row storage; fail closed when `timestamps_enabled`.
            if contract.timestamps_enabled && matches!(col.as_str(), "created_at" | "updated_at") {
                return false;
            }
            contract
                .declared_columns
                .iter()
                .find(|declared| declared.name == *col)
                .and_then(|declared| resolve_type_name(&declared.data_type))
                .is_some_and(is_lossless_covering_data_type)
        })
}

#[cfg(test)]
mod tests {
    use super::{COVERING_DIRTY_RECONCILED, COVERING_READS, COVERING_ROWS_DECODED};
    use crate::auth::store::AuthStore;
    use crate::auth::{AuthConfig, Role, UserId};
    use crate::runtime::execution_context::{
        clear_current_auth_identity, clear_current_connection_id, set_anonymous_request,
        set_current_auth_principal, set_current_connection_id,
    };
    use crate::storage::{EntityId, StoreError};
    use crate::{RedDBOptions, RedDBRuntime};
    use reddb_engine::storage::collection_read::{CollectionCursor, CollectionRead, EncodedRecord};
    use reddb_types::Value;
    use std::cell::Cell;
    use std::path::PathBuf;
    use std::sync::Arc;

    thread_local! {
        static HEAP_POINT_FETCHES: Cell<usize> = const { Cell::new(0) };
        static HEAP_SCANS_FORBIDDEN: Cell<bool> = const { Cell::new(true) };
    }

    struct CountingBacking(Arc<dyn CollectionRead + Send + Sync>);

    impl CollectionRead for CountingBacking {
        fn sealed_primary_image(&self) -> Option<(u32, [u8; 32])> {
            self.0.sealed_primary_image()
        }

        fn as_paged_source(&self) -> Option<&dyn std::any::Any> {
            self.0.as_paged_source()
        }

        fn get_record(
            &self,
            id: EntityId,
            limit: usize,
        ) -> Result<Option<EncodedRecord>, StoreError> {
            HEAP_POINT_FETCHES.with(|c| c.set(c.get() + 1));
            self.0.get_record(id, limit)
        }

        fn cursor(&self) -> Result<Box<dyn CollectionCursor + '_>, StoreError> {
            if HEAP_SCANS_FORBIDDEN.with(Cell::get) {
                return Err(StoreError::Serialization(
                    "unexpected primary-table scan during covering query".into(),
                ));
            }
            self.0.cursor()
        }

        fn owned_cursor(&self) -> Result<Box<dyn CollectionCursor>, StoreError> {
            if HEAP_SCANS_FORBIDDEN.with(Cell::get) {
                return Err(StoreError::Serialization(
                    "unexpected primary-table owned scan during covering query".into(),
                ));
            }
            self.0.owned_cursor()
        }
    }

    struct AuthGuard;
    impl Drop for AuthGuard {
        fn drop(&mut self) {
            clear_current_auth_identity();
            set_anonymous_request(false);
        }
    }

    struct ConnGuard;
    impl Drop for ConnGuard {
        fn drop(&mut self) {
            clear_current_connection_id();
        }
    }

    fn as_user<F, R>(username: &str, role: Role, f: F) -> R
    where
        F: FnOnce() -> R,
    {
        let _guard = AuthGuard;
        set_anonymous_request(false);
        set_current_auth_principal(UserId::platform(username), role);
        f()
    }

    fn open_persistent(path: PathBuf) -> RedDBRuntime {
        let mut runtime =
            RedDBRuntime::with_options(RedDBOptions::persistent(path)).expect("open runtime");
        runtime.stop_background_tasks_for_test();
        run(&runtime, "SET CONFIG runtime.result_cache.enabled = false");
        runtime
    }

    fn run(runtime: &RedDBRuntime, sql: &str) {
        if let Err(err) = runtime.execute_query(sql) {
            panic!("{sql}: {err}");
        }
    }

    fn install_zero_heap_guard(runtime: &RedDBRuntime, table: &str) {
        let store = runtime.db().store();
        let manager = store
            .get_collection(table)
            .expect("invariant: table collection exists");
        let root = manager
            .backing_root_page()
            .expect("invariant: table is checkpointed");
        let count = manager
            .backing_count_at_root(root)
            .expect("invariant: backing count matches root");
        let inner = manager
            .backing_source()
            .expect("invariant: backing source installed");
        manager.install_backing(
            Arc::new(CountingBacking(inner)),
            root,
            store.format_version(),
            16 * 1024 * 1024,
            count,
        );
    }

    fn query_tuples(runtime: &RedDBRuntime, sql: &str, cols: &[&str]) -> Vec<Vec<Option<Value>>> {
        let res = runtime
            .execute_query(sql)
            .unwrap_or_else(|err| panic!("{sql}: {err}"));
        res.result
            .records
            .iter()
            .map(|rec| cols.iter().map(|c| rec.get(c).cloned()).collect())
            .collect()
    }

    fn query_full_scan_reference(
        runtime: &RedDBRuntime,
        sql: &str,
        cols: &[&str],
    ) -> Vec<Vec<Option<Value>>> {
        let prev_forbid = HEAP_SCANS_FORBIDDEN.with(|f| f.replace(false));
        super::super::tests::OFF.with(|off| off.set(true));
        let expected = query_tuples(runtime, sql, cols);
        super::super::tests::OFF.with(|off| off.set(false));
        HEAP_SCANS_FORBIDDEN.with(|f| f.set(prev_forbid));
        expected
    }

    fn build_large_payload_threads_fixture(
        dir: &tempfile::TempDir,
        row_count: i64,
    ) -> (PathBuf, RedDBRuntime) {
        let path = dir.path().join("threads_covering.rdb");
        let runtime = open_persistent(path.clone());
        run(
            &runtime,
            "CREATE TABLE threads (
                id INTEGER,
                project_id TEXT,
                archived BOOLEAN,
                updated_at INTEGER,
                title TEXT,
                payload_json TEXT
            )",
        );
        run(
            &runtime,
            "CREATE INDEX idx_threads_updated_id ON threads (updated_at, id) USING BTREE",
        );
        run(
            &runtime,
            "CREATE INDEX idx_threads_active_page ON threads (project_id, archived, updated_at, id, title) USING BTREE",
        );
        run(
            &runtime,
            "CREATE INDEX idx_threads_updated_only ON threads (updated_at) USING BTREE",
        );

        let large_payload = format!(r#"{{"blob":"{}"}}"#, "x".repeat(8 * 1024));
        for id in 1..=row_count {
            let project = if id % 3 == 0 { "proj-a" } else { "proj-b" };
            let archived = id % 5 == 0;
            let updated_at = 1_700_000_000 + (id * 7919) % 10_000;
            let title = format!("thread-{id:04}");
            runtime
                .execute_query_with_params(
                    "INSERT INTO threads (id, project_id, archived, updated_at, title, payload_json)
                     VALUES ($1, $2, $3, $4, $5, $6)",
                    &[
                        Value::Integer(id),
                        Value::text(project),
                        Value::Boolean(archived),
                        Value::Integer(updated_at),
                        Value::text(title),
                        Value::text(large_payload.clone()),
                    ],
                )
                .expect("insert thread row");
        }
        runtime.flush().expect("checkpoint threads");
        drop(runtime);

        let reopened = open_persistent(path.clone());
        (path, reopened)
    }

    #[test]
    fn covering_range_respects_the_current_materialization_limit() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (_path, runtime) = build_large_payload_threads_fixture(&dir, 16);
        let sql = "SELECT id FROM threads WHERE updated_at >= 1700000000";

        // A covering scan buffers results. When the ceiling drops below the
        // range size, fall back to the ordinary scan without losing rows.
        for (limit, expected_hits) in [(16, 1), (1, 0)] {
            run(
                &runtime,
                &format!("SET CONFIG stream.executor.max_materialized_rows = {limit}"),
            );
            let before = COVERING_READS.with(Cell::get);
            let rows = query_tuples(&runtime, sql, &["id"]);
            assert_eq!(COVERING_READS.with(Cell::get) - before, expected_hits);
            let mut ids: Vec<_> = rows
                .into_iter()
                .map(|row| match row[0] {
                    Some(Value::Integer(id)) => id,
                    _ => panic!("unexpected id: {row:?}"),
                })
                .collect();
            ids.sort_unstable();
            assert_eq!(ids, (1..=16).collect::<Vec<_>>());
        }
    }

    #[test]
    fn clean_covering_ordered_end_and_range_scans_perform_zero_heap_fetches() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (_path, runtime) = build_large_payload_threads_fixture(&dir, 400);
        install_zero_heap_guard(&runtime, "threads");

        let cases: &[(&str, &[&str])] = &[
            // Composite OrderedEnd DESC LIMIT 50 (zero heap reads)
            (
                "SELECT id, updated_at FROM threads ORDER BY updated_at DESC LIMIT 50",
                &["id", "updated_at"],
            ),
            // Composite OrderedEnd ASC with OFFSET + LIMIT
            (
                "SELECT id, updated_at FROM threads ORDER BY updated_at ASC LIMIT 25 OFFSET 15",
                &["id", "updated_at"],
            ),
            // T3 Code `listActiveThreadPage` composite prefix + boolean + DESC LIMIT 50
            (
                "SELECT id, title, updated_at FROM threads WHERE project_id = 'proj-a' AND archived = false ORDER BY updated_at DESC LIMIT 50",
                &["id", "title", "updated_at"],
            ),
            // Keyset cursor pagination on composite index
            (
                "SELECT id, updated_at FROM threads WHERE updated_at < 1700005000 ORDER BY updated_at DESC LIMIT 30",
                &["id", "updated_at"],
            ),
            // Single-column covering OrderedEnd
            (
                "SELECT updated_at FROM threads ORDER BY updated_at DESC LIMIT 50",
                &["updated_at"],
            ),
            // Range covering scan without ORDER BY
            (
                "SELECT id, updated_at FROM threads WHERE updated_at >= 1700002000 AND updated_at <= 1700004000",
                &["id", "updated_at"],
            ),
            // Range covering scan with covered residual filter and column aliases
            (
                "SELECT id AS thread_id, updated_at AS ts FROM threads WHERE updated_at >= 1700001000 AND updated_at <= 1700006000 AND id <> 42 ORDER BY updated_at DESC LIMIT 20",
                &["thread_id", "ts"],
            ),
            // Prefix equality covering scan with non-aligned ORDER BY on covered column
            (
                "SELECT id, title, updated_at FROM threads WHERE project_id = 'proj-a' AND archived = false ORDER BY id DESC LIMIT 15",
                &["id", "title", "updated_at"],
            ),
        ];

        for &(sql, cols) in cases {
            HEAP_SCANS_FORBIDDEN.with(|f| f.set(true));
            HEAP_POINT_FETCHES.with(|c| c.set(0));
            let reads_before = COVERING_READS.with(Cell::get);
            let decoded_before = COVERING_ROWS_DECODED.with(Cell::get);
            let dirty_before = COVERING_DIRTY_RECONCILED.with(Cell::get);

            let actual = query_tuples(&runtime, sql, cols);
            let heap_fetches = HEAP_POINT_FETCHES.with(Cell::get);
            let covering_hits = COVERING_READS.with(Cell::get) - reads_before;
            let dirty_checks = COVERING_DIRTY_RECONCILED.with(Cell::get) - dirty_before;
            let decoded_rows = COVERING_ROWS_DECODED.with(Cell::get) - decoded_before;

            assert_eq!(
                covering_hits, 1,
                "expected covering scan hit for query: {sql}"
            );
            assert_eq!(
                heap_fetches, 0,
                "clean covering scan must perform ZERO primary-table heap lookups: {sql}"
            );
            assert_eq!(
                dirty_checks, 0,
                "clean checkpointed table must reconcile 0 dirty overlay rows: {sql}"
            );
            assert_eq!(decoded_rows as usize, actual.len(), "{sql}");

            let mut expected = query_full_scan_reference(&runtime, sql, cols);
            let mut actual_cmp = actual.clone();
            if !sql.contains("ORDER BY") {
                expected.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
                actual_cmp.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
            }
            assert_eq!(actual_cmp, expected, "exact parity failed for: {sql}");
        }
    }

    #[test]
    fn adversarial_mvcc_uncommitted_rolled_back_and_post_checkpoint_mutations() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (_path, runtime) = build_large_payload_threads_fixture(&dir, 300);

        let sql_top = "SELECT id, updated_at FROM threads ORDER BY updated_at DESC LIMIT 20";
        let sql_range =
            "SELECT id, updated_at FROM threads WHERE updated_at >= 1700008000 AND updated_at <= 1700050000 ORDER BY updated_at DESC";
        let assert_exact = |label: &str| {
            for sql in [sql_top, sql_range] {
                let actual = query_tuples(&runtime, sql, &["id", "updated_at"]);
                let expected = query_full_scan_reference(&runtime, sql, &["id", "updated_at"]);
                assert_eq!(actual, expected, "{label}: {sql}");
            }
        };

        // 1. Committed post-checkpoint INSERT, UPDATE, and DELETE:
        //    only the dirty overlay IDs are reconciled; clean base entries
        //    still incur zero cold heap fetches.
        install_zero_heap_guard(&runtime, "threads");
        HEAP_SCANS_FORBIDDEN.with(|f| f.set(false));
        run(
            &runtime,
            "INSERT INTO threads (id, project_id, archived, updated_at, title, payload_json)
             VALUES (9001, 'proj-a', false, 1700020000, 'new-hot', '{}')",
        );
        run(
            &runtime,
            "UPDATE threads SET updated_at = 1700025000 WHERE id = 5",
        );
        run(&runtime, "DELETE FROM threads WHERE id = 10");

        HEAP_SCANS_FORBIDDEN.with(|f| f.set(true));
        HEAP_POINT_FETCHES.with(|c| c.set(0));
        let hits_before = COVERING_READS.with(Cell::get);
        let dirty_before = COVERING_DIRTY_RECONCILED.with(Cell::get);
        let top_after_dml = query_tuples(&runtime, sql_top, &["id", "updated_at"]);
        assert_eq!(
            COVERING_READS.with(Cell::get) - hits_before,
            1,
            "post-checkpoint dirty overlay should still serve via PartialCover"
        );
        assert!(
            COVERING_DIRTY_RECONCILED.with(Cell::get) > dirty_before,
            "dirty overlay rows must be verified against live segment"
        );
        assert!(
            HEAP_POINT_FETCHES.with(Cell::get) <= 4,
            "only dirty overlay IDs (never the 297 clean base rows) may touch backing"
        );
        assert_eq!(
            top_after_dml[0],
            vec![Some(Value::Integer(5)), Some(Value::Integer(1700025000))]
        );
        assert_eq!(
            top_after_dml[1],
            vec![Some(Value::Integer(9001)), Some(Value::Integer(1700020000))]
        );
        HEAP_SCANS_FORBIDDEN.with(|f| f.set(false));
        assert_exact("committed post-checkpoint DML");

        // 2. Uncommitted INSERT & uncommitted DELETE across two connections:
        //    covering scan must fail closed while any tx is active.
        let _conn_guard = ConnGuard;
        set_current_connection_id(101);
        run(&runtime, "BEGIN");
        run(
            &runtime,
            "INSERT INTO threads (id, project_id, archived, updated_at, title, payload_json)
             VALUES (9002, 'proj-a', false, 1700040000, 'uncommitted', '{}')",
        );
        run(&runtime, "DELETE FROM threads WHERE id = 9001");

        let hits_in_tx = COVERING_READS.with(Cell::get);
        let own_view = query_tuples(&runtime, sql_top, &["id", "updated_at"]);
        assert_eq!(
            COVERING_READS.with(Cell::get),
            hits_in_tx,
            "must fail closed while transaction is active"
        );
        assert_eq!(own_view[0][0], Some(Value::Integer(9002)));
        assert!(!own_view.iter().any(|r| r[0] == Some(Value::Integer(9001))));
        assert_exact("own uncommitted tx view");

        // Other connection must NOT see uncommitted insert or uncommitted delete.
        set_current_connection_id(202);
        let other_view = query_tuples(&runtime, sql_top, &["id", "updated_at"]);
        assert!(!other_view
            .iter()
            .any(|r| r[0] == Some(Value::Integer(9002))));
        assert!(other_view
            .iter()
            .any(|r| r[0] == Some(Value::Integer(9001))));
        assert_exact("other connection during active tx");

        // Rollback tx 101: uncommitted insert disappears and uncommitted delete revives.
        set_current_connection_id(101);
        run(&runtime, "ROLLBACK");
        clear_current_connection_id();
        assert_exact("after rollback of insert + delete");

        // 3. Rolled-back UPDATE: old value must remain visible, aborted new value hidden.
        set_current_connection_id(103);
        run(&runtime, "BEGIN");
        run(
            &runtime,
            "UPDATE threads SET updated_at = 1700045000 WHERE id = 7",
        );
        run(&runtime, "ROLLBACK");
        clear_current_connection_id();
        let after_rb_update = query_tuples(&runtime, sql_top, &["id", "updated_at"]);
        assert!(
            !after_rb_update
                .iter()
                .any(|r| r[1] == Some(Value::Integer(1700045000))),
            "aborted update timestamp must never surface"
        );
        assert_exact("after rolled-back update");
    }

    #[test]
    fn adversarial_as_of_time_travel_bypasses_covering_scan() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (_path, runtime) = build_large_payload_threads_fixture(&dir, 120);
        runtime
            .vcs_set_versioned("threads", true)
            .expect("enable versioning");

        let before_xid = runtime.current_snapshot().xid;
        let expected_before = query_tuples(
            &runtime,
            "SELECT id, updated_at FROM threads ORDER BY updated_at DESC LIMIT 10",
            &["id", "updated_at"],
        );

        run(
            &runtime,
            "UPDATE threads SET updated_at = 1700099999 WHERE id = 1",
        );
        runtime.flush().expect("checkpoint after update");

        let as_of_sql = format!(
            "SELECT id, updated_at FROM threads AS OF SNAPSHOT {before_xid} ORDER BY updated_at DESC LIMIT 10"
        );
        let hits_before = COVERING_READS.with(Cell::get);
        let historical = query_tuples(&runtime, &as_of_sql, &["id", "updated_at"]);
        assert_eq!(
            COVERING_READS.with(Cell::get),
            hits_before,
            "AS OF time travel must never use current-state covering index"
        );
        assert_eq!(historical, expected_before);
    }

    #[test]
    fn adversarial_rls_and_column_masking_enforce_exact_policies() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("rls_masking_covering.rdb");
        let runtime = open_persistent(path);
        let auth = Arc::new(AuthStore::new(AuthConfig::default()));
        auth.bootstrap("admin", "admin-pw").expect("bootstrap");
        auth.set_enforcement_mode(crate::auth::enforcement_mode::PolicyEnforcementMode::LegacyRbac);
        auth.create_user("reader", "reader-pw", Role::Read)
            .expect("create reader");
        runtime.set_auth_store(Arc::clone(&auth));

        as_user("admin", Role::Admin, || {
            // Table A: RLS policy on unindexed `owner` column (no masking).
            run(
                &runtime,
                "CREATE TABLE rls_unindexed (
                    id INTEGER,
                    owner TEXT,
                    updated_at INTEGER,
                    payload TEXT
                )",
            );
            run(
                &runtime,
                "CREATE INDEX idx_rls_u_updated_id ON rls_unindexed (updated_at, id) USING BTREE",
            );

            // Table B: RLS policy on indexed `owner` column (no masking).
            run(
                &runtime,
                "CREATE TABLE rls_indexed (
                    id INTEGER,
                    owner TEXT,
                    updated_at INTEGER,
                    payload TEXT
                )",
            );
            run(
                &runtime,
                "CREATE INDEX idx_rls_i_owner_updated_id ON rls_indexed (owner, updated_at, id) USING BTREE",
            );

            // Table C: dynamic PII column masking (no RLS).
            run(
                &runtime,
                "CREATE TABLE masked_tbl (
                    id INTEGER,
                    email TEXT MASKED WITH EMAIL,
                    payload TEXT
                )",
            );
            run(
                &runtime,
                "CREATE INDEX idx_masked_email_id ON masked_tbl (email, id) USING BTREE",
            );

            for id in 1..=60_i64 {
                let owner = if id % 2 == 0 { "alice" } else { "bob" };
                let email = format!("user{id}@example.com");
                let pad = "p".repeat(1024);
                run(
                    &runtime,
                    &format!(
                        "INSERT INTO rls_unindexed (id, owner, updated_at, payload)
                         VALUES ({id}, '{owner}', {}, '{pad}')",
                        1_000 + id,
                    ),
                );
                run(
                    &runtime,
                    &format!(
                        "INSERT INTO rls_indexed (id, owner, updated_at, payload)
                         VALUES ({id}, '{owner}', {}, '{pad}')",
                        1_000 + id,
                    ),
                );
                run(
                    &runtime,
                    &format!(
                        "INSERT INTO masked_tbl (id, email, payload)
                         VALUES ({id}, '{email}', '{pad}')",
                    ),
                );
            }
            run(
                &runtime,
                "CREATE POLICY alice_u ON rls_unindexed USING (owner = 'alice')",
            );
            run(
                &runtime,
                "ALTER TABLE rls_unindexed ENABLE ROW LEVEL SECURITY",
            );
            run(
                &runtime,
                "CREATE POLICY alice_i ON rls_indexed USING (owner = 'alice')",
            );
            run(
                &runtime,
                "ALTER TABLE rls_indexed ENABLE ROW LEVEL SECURITY",
            );
            runtime.flush().expect("checkpoint rls + masking tables");
            runtime
                .flush()
                .expect("publish secondary btree indexes for rls + masking tables");
        });

        install_zero_heap_guard(&runtime, "rls_indexed");

        as_user("reader", Role::Read, || {
            // 1. Unindexed RLS column -> must fail closed to heap and hide Bob's rows.
            let unindexed_sql =
                "SELECT id, updated_at FROM rls_unindexed ORDER BY updated_at DESC LIMIT 10";
            let hits_before = COVERING_READS.with(Cell::get);
            let rows = query_tuples(&runtime, unindexed_sql, &["id", "updated_at"]);
            assert_eq!(
                COVERING_READS.with(Cell::get),
                hits_before,
                "unindexed RLS column must fail closed"
            );
            let expected =
                query_full_scan_reference(&runtime, unindexed_sql, &["id", "updated_at"]);
            assert_eq!(rows, expected);
            assert_eq!(rows.len(), 10);
            for row in &rows {
                let Some(Value::Integer(id)) = row[0] else {
                    panic!("expected integer id, got {:?}", row[0]);
                };
                assert_eq!(id % 2, 0, "RLS must hide bob's rows: id={id}");
            }

            // 2. Indexed RLS column -> serves ONLY Alice's rows directly from index
            //    with zero primary-table heap lookups.
            let indexed_sql =
                "SELECT id, updated_at FROM rls_indexed ORDER BY updated_at DESC LIMIT 10";
            HEAP_SCANS_FORBIDDEN.with(|f| f.set(true));
            HEAP_POINT_FETCHES.with(|c| c.set(0));
            let hits_before = COVERING_READS.with(Cell::get);
            let covered_rows = query_tuples(&runtime, indexed_sql, &["id", "updated_at"]);
            assert_eq!(
                COVERING_READS.with(Cell::get) - hits_before,
                1,
                "indexed RLS policy column should serve via covering index"
            );
            assert_eq!(
                HEAP_POINT_FETCHES.with(Cell::get),
                0,
                "indexed RLS covering scan must perform zero heap lookups"
            );
            let expected_covered =
                query_full_scan_reference(&runtime, indexed_sql, &["id", "updated_at"]);
            assert_eq!(covered_rows, expected_covered);
            assert_eq!(covered_rows.len(), 10);
            for row in &covered_rows {
                let Some(Value::Integer(id)) = row[0] else {
                    panic!("expected integer id, got {:?}", row[0]);
                };
                assert_eq!(id % 2, 0, "indexed RLS must hide bob's rows: id={id}");
            }

            // 3. Masked column -> must fail closed for non-admin and mask emails.
            let masked_sql = "SELECT id, email FROM masked_tbl ORDER BY email ASC LIMIT 5";
            let hits_before = COVERING_READS.with(Cell::get);
            let masked_rows = query_tuples(&runtime, masked_sql, &["id", "email"]);
            assert_eq!(
                COVERING_READS.with(Cell::get),
                hits_before,
                "masked table must fail closed for non-admin"
            );
            let expected_masked = query_full_scan_reference(&runtime, masked_sql, &["id", "email"]);
            assert_eq!(masked_rows, expected_masked);
            for row in &masked_rows {
                let Some(Value::Text(ref email)) = row[1] else {
                    panic!("expected masked text email, got {:?}", row[1]);
                };
                assert!(
                    !email.starts_with("user"),
                    "email must be masked for reader: {email}"
                );
            }
        });
    }

    #[test]
    fn adversarial_oversized_text_nulls_duplicates_and_floats() {
        // 1. Oversized text (> 1016 bytes -> SCAN_REQUIRED marker): must fail closed
        //    and return the full untruncated 2,000-byte string.
        {
            let dir = tempfile::tempdir().expect("tempdir");
            let runtime = open_persistent(dir.path().join("oversized.rdb"));
            run(&runtime, "CREATE TABLE notes (id INTEGER, label TEXT)");
            run(
                &runtime,
                "CREATE INDEX idx_notes_label_id ON notes (label, id) USING BTREE",
            );
            for id in 1..=50_i64 {
                run(
                    &runtime,
                    &format!("INSERT INTO notes (id, label) VALUES ({id}, 'short-{id:03}')"),
                );
            }
            let huge = "z".repeat(2_000);
            runtime
                .execute_query_with_params(
                    "INSERT INTO notes (id, label) VALUES ($1, $2)",
                    &[Value::Integer(999), Value::text(huge.clone())],
                )
                .expect("insert oversized key");
            runtime.flush().expect("checkpoint oversized");

            let sql = "SELECT id, label FROM notes ORDER BY label DESC LIMIT 5";
            let hits_before = COVERING_READS.with(Cell::get);
            let rows = query_tuples(&runtime, sql, &["id", "label"]);
            assert_eq!(
                COVERING_READS.with(Cell::get),
                hits_before,
                "SCAN_REQUIRED oversized key must fail closed"
            );
            assert_eq!(rows[0][0], Some(Value::Integer(999)));
            assert_eq!(rows[0][1], Some(Value::text(huge)));
        }

        // 2. NULLs (NULLS FIRST / NULLS LAST / IS NULL / IS NOT NULL) and
        //    duplicate keys splitting LIMIT + OFFSET boundaries.
        {
            let dir = tempfile::tempdir().expect("tempdir");
            let path = dir.path().join("nulls_dups.rdb");
            let runtime = open_persistent(path.clone());
            run(
                &runtime,
                "CREATE TABLE items (id INTEGER, rank INTEGER, payload TEXT)",
            );
            run(
                &runtime,
                "CREATE INDEX idx_items_rank_id ON items (rank, id) USING BTREE",
            );
            // Insert ties where user IDs decrease while physical EntityIds increase.
            run(
                &runtime,
                "INSERT INTO items (id, rank, payload) VALUES
                 (99, 50, 'a'), (2, 50, 'b'), (77, 50, 'c'), (10, NULL, 'n1'), (3, NULL, 'n2')",
            );
            for id in 100..220_i64 {
                let rank = if id % 15 == 0 {
                    "NULL".to_string()
                } else {
                    ((id - 100) / 4).to_string()
                };
                run(
                    &runtime,
                    &format!("INSERT INTO items (id, rank, payload) VALUES ({id}, {rank}, 'pad')"),
                );
            }
            runtime.flush().expect("checkpoint nulls_dups");
            drop(runtime);

            let reopened = open_persistent(path);
            install_zero_heap_guard(&reopened, "items");
            for sql in [
                "SELECT id, rank FROM items ORDER BY rank DESC LIMIT 12",
                "SELECT id, rank FROM items ORDER BY rank DESC NULLS LAST LIMIT 5",
                "SELECT id, rank FROM items ORDER BY rank DESC NULLS LAST LIMIT 2 OFFSET 1",
                "SELECT id, rank FROM items ORDER BY rank ASC NULLS FIRST LIMIT 12",
                "SELECT id, rank FROM items ORDER BY rank ASC NULLS LAST LIMIT 12 OFFSET 3",
                "SELECT id, rank FROM items WHERE rank IS NULL",
                "SELECT id, rank FROM items WHERE rank IS NOT NULL ORDER BY rank DESC LIMIT 6",
                "SELECT id, rank FROM items WHERE rank = 50 ORDER BY rank DESC LIMIT 2 OFFSET 1",
            ] {
                HEAP_SCANS_FORBIDDEN.with(|f| f.set(true));
                HEAP_POINT_FETCHES.with(|c| c.set(0));
                let hits_before = COVERING_READS.with(Cell::get);
                let actual = query_tuples(&reopened, sql, &["id", "rank"]);
                assert_eq!(COVERING_READS.with(Cell::get) - hits_before, 1, "{sql}");
                assert_eq!(HEAP_POINT_FETCHES.with(Cell::get), 0, "{sql}");

                let mut expected = query_full_scan_reference(&reopened, sql, &["id", "rank"]);
                let mut actual_cmp = actual;
                if !sql.contains("ORDER BY") {
                    expected.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
                    actual_cmp.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
                }
                assert_eq!(actual_cmp, expected, "exact parity failed for: {sql}");
            }
        }

        // 3. Float column (-0.0, 0.0, 1.5): must fail closed cleanly and return exact SQL.
        {
            let dir = tempfile::tempdir().expect("tempdir");
            let runtime = open_persistent(dir.path().join("floats.rdb"));
            run(&runtime, "CREATE TABLE metrics (id INTEGER, score FLOAT)");
            run(
                &runtime,
                "CREATE INDEX idx_metrics_score_id ON metrics (score, id) USING BTREE",
            );
            run(
                &runtime,
                "INSERT INTO metrics (id, score) VALUES (1, -0.0), (2, 0.0), (3, 1.5), (4, -2.5)",
            );
            runtime.flush().expect("checkpoint floats");

            let sql = "SELECT id, score FROM metrics ORDER BY score DESC LIMIT 4";
            let hits_before = COVERING_READS.with(Cell::get);
            let actual = query_tuples(&runtime, sql, &["id", "score"]);
            assert_eq!(
                COVERING_READS.with(Cell::get),
                hits_before,
                "float index must fail closed"
            );
            let expected = query_full_scan_reference(&runtime, sql, &["id", "score"]);
            assert_eq!(actual, expected);
        }
    }
}
