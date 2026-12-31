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

const COVERING_FILTER_MAX_DEPTH: usize = 64;

#[cfg(test)]
std::thread_local! {
    pub(super) static COVERING_READS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    pub(super) static COVERING_ROWS_DECODED: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    pub(super) static COVERING_DIRTY_RECONCILED: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    pub(super) static COVERING_POSTINGS_VISITED: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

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
    if !all_required_columns_lossless(&contract, &projected_columns, &[], &order_columns) {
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
    let Some(mut output) = indexes.try_covering_btree_scan(
        db,
        &request,
        |index_schema, values, residual_filter| {
            let Some(active_filter) = residual_filter else {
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
        },
    )?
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
            "covering_btree_scan table={table_name} index={} rows={} dirty_reconciled={} postings={}",
            output.index_name,
            records.len(),
            output.dirty_reconciled,
            output.postings_visited
        );
    }
    #[cfg(test)]
    {
        COVERING_READS.with(|c| c.set(c.get() + 1));
        COVERING_ROWS_DECODED.with(|c| c.set(c.get() + records.len() as u64));
        COVERING_DIRTY_RECONCILED.with(|c| c.set(c.get() + output.dirty_reconciled));
        COVERING_POSTINGS_VISITED.with(|c| c.set(c.get() + output.postings_visited));
    }
    Ok(Some(records))
}

fn query_shape_eligible(db: &RedDB, query: &TableQuery, table_name: &str) -> bool {
    !query.distinct
        && query.distinct_on.is_empty()
        && query.grouping_sets.is_empty()
        && query.as_of.is_none()
        && !query.has_expansion()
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
            crate::bail_if!(
                HEAP_SCANS_FORBIDDEN.with(Cell::get),
                StoreError::Serialization(
                    "unexpected primary-table scan during covering query".into(),
                )
            );
            self.0.cursor()
        }
        fn owned_cursor(&self) -> Result<Box<dyn CollectionCursor>, StoreError> {
            crate::bail_if!(
                HEAP_SCANS_FORBIDDEN.with(Cell::get),
                StoreError::Serialization(
                    "unexpected primary-table owned scan during covering query".into(),
                )
            );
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
        let mut runtime = RedDBRuntime::with_options(RedDBOptions::persistent(path)).expect("");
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
        let manager = store.get_collection(table).expect("");
        let root = manager.backing_root_page().expect("");
        let count = manager.backing_count_at_root(root).expect("");
        let inner = manager.backing_source().expect("");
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
            runtime.exec_params(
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
            );
        }
        runtime.flush().expect("");
        drop(runtime);
        let reopened = open_persistent(path.clone());
        (path, reopened)
    }
    #[test]
    fn covering_range_respects_the_current_materialization_limit() {
        let dir = tempfile::tempdir().expect("");
        let (_path, runtime) = build_large_payload_threads_fixture(&dir, 16);
        let sql = "SELECT id FROM threads WHERE updated_at >= 1700000000";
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
                    _ => panic!("{row:?}"),
                })
                .collect();
            ids.sort_unstable();
            assert_eq!(ids, (1..=16).collect::<Vec<_>>());
        }
    }
    #[test]
    fn clean_covering_ordered_end_and_range_scans_perform_zero_heap_fetches() {
        let dir = tempfile::tempdir().expect("");
        let (_path, runtime) = build_large_payload_threads_fixture(&dir, 400);
        install_zero_heap_guard(&runtime, "threads");
        let cases: &[(&str, &[&str])] = &[
            (
                "SELECT id, updated_at FROM threads ORDER BY updated_at DESC LIMIT 50",
                &["id", "updated_at"],
            ),
            (
                "SELECT id, updated_at FROM threads ORDER BY updated_at ASC LIMIT 25 OFFSET 15",
                &["id", "updated_at"],
            ),
            (
                "SELECT id, title, updated_at FROM threads WHERE project_id = 'proj-a' AND archived = false ORDER BY updated_at DESC LIMIT 50",
                &["id", "title", "updated_at"],
            ),
            (
                "SELECT id, updated_at FROM threads WHERE updated_at < 1700005000 ORDER BY updated_at DESC LIMIT 30",
                &["id", "updated_at"],
            ),
            (
                "SELECT updated_at FROM threads ORDER BY updated_at DESC LIMIT 50",
                &["updated_at"],
            ),
            (
                "SELECT id, updated_at FROM threads WHERE updated_at >= 1700002000 AND updated_at <= 1700004000",
                &["id", "updated_at"],
            ),
            (
                "SELECT id AS thread_id, updated_at AS ts FROM threads WHERE updated_at >= 1700001000 AND updated_at <= 1700006000 AND id <> 42 ORDER BY updated_at DESC LIMIT 20",
                &["thread_id", "ts"],
            ),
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
            assert_eq!(covering_hits, 1);
            assert_eq!(heap_fetches, 0);
            assert_eq!(dirty_checks, 0);
            assert_eq!(decoded_rows as usize, actual.len());
            let mut expected = query_full_scan_reference(&runtime, sql, cols);
            let mut actual_cmp = actual.clone();
            if !sql.contains("ORDER BY") {
                expected.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
                actual_cmp.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
            }
            assert_eq!(actual_cmp, expected);
        }
    }
    #[test]
    fn adversarial_mvcc_uncommitted_rolled_back_and_post_checkpoint_mutations() {
        let dir = tempfile::tempdir().expect("");
        let (_path, runtime) = build_large_payload_threads_fixture(&dir, 300);
        let sql_top = "SELECT id, updated_at FROM threads ORDER BY updated_at DESC LIMIT 20";
        let sql_range =
            "SELECT id, updated_at FROM threads WHERE updated_at >= 1700008000 AND updated_at <= 1700050000 ORDER BY updated_at DESC";
        let assert_exact = |label: &str| {
            for sql in [sql_top, sql_range] {
                let actual = query_tuples(&runtime, sql, &["id", "updated_at"]);
                let expected = query_full_scan_reference(&runtime, sql, &["id", "updated_at"]);
                assert_eq!(actual, expected);
            }
        };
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
        assert_eq!(COVERING_READS.with(Cell::get) - hits_before, 1);
        assert!(COVERING_DIRTY_RECONCILED.with(Cell::get) > dirty_before);
        assert!(HEAP_POINT_FETCHES.with(Cell::get) <= 4);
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
        assert_eq!(COVERING_READS.with(Cell::get), hits_in_tx);
        assert_eq!(own_view[0][0], Some(Value::Integer(9002)));
        assert!(!own_view.iter().any(|r| r[0] == Some(Value::Integer(9001))));
        assert_exact("own uncommitted tx view");
        set_current_connection_id(202);
        let other_view = query_tuples(&runtime, sql_top, &["id", "updated_at"]);
        assert!(!other_view
            .iter()
            .any(|r| r[0] == Some(Value::Integer(9002))));
        assert!(other_view
            .iter()
            .any(|r| r[0] == Some(Value::Integer(9001))));
        assert_exact("other connection during active tx");
        set_current_connection_id(101);
        run(&runtime, "ROLLBACK");
        clear_current_connection_id();
        assert_exact("after rollback of insert + delete");
        set_current_connection_id(103);
        run(&runtime, "BEGIN");
        run(
            &runtime,
            "UPDATE threads SET updated_at = 1700045000 WHERE id = 7",
        );
        run(&runtime, "ROLLBACK");
        clear_current_connection_id();
        let after_rb_update = query_tuples(&runtime, sql_top, &["id", "updated_at"]);
        assert!(!after_rb_update
            .iter()
            .any(|r| r[1] == Some(Value::Integer(1700045000))));
        assert_exact("after rolled-back update");
    }
    #[test]
    fn adversarial_as_of_time_travel_bypasses_covering_scan() {
        let dir = tempfile::tempdir().expect("");
        let (_path, runtime) = build_large_payload_threads_fixture(&dir, 120);
        runtime.vcs_set_versioned("threads", true).expect("");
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
        runtime.flush().expect("");
        let as_of_sql = format!(
            "SELECT id, updated_at FROM threads AS OF SNAPSHOT {before_xid} ORDER BY updated_at DESC LIMIT 10"
        );
        let hits_before = COVERING_READS.with(Cell::get);
        let historical = query_tuples(&runtime, &as_of_sql, &["id", "updated_at"]);
        assert_eq!(COVERING_READS.with(Cell::get), hits_before);
        assert_eq!(historical, expected_before);
    }
    #[test]
    fn adversarial_rls_and_column_masking_enforce_exact_policies() {
        let dir = tempfile::tempdir().expect("");
        let path = dir.path().join("rls_masking_covering.rdb");
        let runtime = open_persistent(path);
        let auth = Arc::new(AuthStore::new(AuthConfig::default()));
        auth.bootstrap("admin", "admin-pw").expect("");
        auth.set_enforcement_mode(crate::auth::enforcement_mode::PolicyEnforcementMode::LegacyRbac);
        auth.create_user("reader", "reader-pw", Role::Read)
            .expect("");
        runtime.set_auth_store(Arc::clone(&auth));
        as_user("admin", Role::Admin, || {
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
            runtime.flush().expect("");
            runtime.flush().expect("");
        });
        install_zero_heap_guard(&runtime, "rls_indexed");
        as_user("reader", Role::Read, || {
            let unindexed_sql =
                "SELECT id, updated_at FROM rls_unindexed ORDER BY updated_at DESC LIMIT 10";
            let hits_before = COVERING_READS.with(Cell::get);
            let rows = query_tuples(&runtime, unindexed_sql, &["id", "updated_at"]);
            assert_eq!(COVERING_READS.with(Cell::get), hits_before);
            let expected =
                query_full_scan_reference(&runtime, unindexed_sql, &["id", "updated_at"]);
            assert_eq!(rows, expected);
            assert_eq!(rows.len(), 10);
            for row in &rows {
                let Some(Value::Integer(id)) = row[0] else {
                    panic!("{:?}", row[0]);
                };
                assert_eq!(id % 2, 0);
            }
            let indexed_sql =
                "SELECT id, updated_at FROM rls_indexed ORDER BY updated_at DESC LIMIT 10";
            HEAP_SCANS_FORBIDDEN.with(|f| f.set(true));
            HEAP_POINT_FETCHES.with(|c| c.set(0));
            let hits_before = COVERING_READS.with(Cell::get);
            let covered_rows = query_tuples(&runtime, indexed_sql, &["id", "updated_at"]);
            assert_eq!(COVERING_READS.with(Cell::get) - hits_before, 1);
            assert_eq!(HEAP_POINT_FETCHES.with(Cell::get), 0);
            let expected_covered =
                query_full_scan_reference(&runtime, indexed_sql, &["id", "updated_at"]);
            assert_eq!(covered_rows, expected_covered);
            assert_eq!(covered_rows.len(), 10);
            for row in &covered_rows {
                let Some(Value::Integer(id)) = row[0] else {
                    panic!("{:?}", row[0]);
                };
                assert_eq!(id % 2, 0);
            }
            let masked_sql = "SELECT id, email FROM masked_tbl ORDER BY email ASC LIMIT 5";
            let hits_before = COVERING_READS.with(Cell::get);
            let masked_rows = query_tuples(&runtime, masked_sql, &["id", "email"]);
            assert_eq!(COVERING_READS.with(Cell::get), hits_before);
            let expected_masked = query_full_scan_reference(&runtime, masked_sql, &["id", "email"]);
            assert_eq!(masked_rows, expected_masked);
            for row in &masked_rows {
                let Some(Value::Text(ref email)) = row[1] else {
                    panic!("{:?}", row[1]);
                };
                assert!(!email.starts_with("user"));
            }
        });
    }
    #[test]
    fn adversarial_oversized_text_nulls_duplicates_and_floats() {
        {
            let dir = tempfile::tempdir().expect("");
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
            runtime.exec_params(
                "INSERT INTO notes (id, label) VALUES ($1, $2)",
                &[Value::Integer(999), Value::text(huge.clone())],
            );
            runtime.flush().expect("");
            let sql = "SELECT id, label FROM notes ORDER BY label DESC LIMIT 5";
            let hits_before = COVERING_READS.with(Cell::get);
            let rows = query_tuples(&runtime, sql, &["id", "label"]);
            assert_eq!(COVERING_READS.with(Cell::get), hits_before);
            assert_eq!(rows[0][0], Some(Value::Integer(999)));
            assert_eq!(rows[0][1], Some(Value::text(huge)));
        }
        {
            let dir = tempfile::tempdir().expect("");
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
            runtime.flush().expect("");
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
                assert_eq!(COVERING_READS.with(Cell::get) - hits_before, 1);
                assert_eq!(HEAP_POINT_FETCHES.with(Cell::get), 0);
                let mut expected = query_full_scan_reference(&reopened, sql, &["id", "rank"]);
                let mut actual_cmp = actual;
                if !sql.contains("ORDER BY") {
                    expected.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
                    actual_cmp.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
                }
                assert_eq!(actual_cmp, expected);
            }
        }
        {
            let dir = tempfile::tempdir().expect("");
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
            runtime.flush().expect("");
            let sql = "SELECT id, score FROM metrics ORDER BY score DESC LIMIT 4";
            let hits_before = COVERING_READS.with(Cell::get);
            let actual = query_tuples(&runtime, sql, &["id", "score"]);
            assert_eq!(COVERING_READS.with(Cell::get), hits_before);
            let expected = query_full_scan_reference(&runtime, sql, &["id", "score"]);
            assert_eq!(actual, expected);
        }
    }

    #[test]
    fn partial_covering_index_serves_implied_query_with_zero_heap_fetches_and_guards_non_implied() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("partial_threads_covering.rdb");
        let runtime = open_persistent(path.clone());
        run(
            &runtime,
            "CREATE TABLE threads (
                id INTEGER,
                deleted_at INTEGER,
                archived_at INTEGER,
                updated_at INTEGER,
                title TEXT,
                payload_json TEXT
            )",
        );
        // Predicate columns (deleted_at, archived_at) are NOT stored in the index key!
        run(
            &runtime,
            "CREATE INDEX idx_active_threads ON threads (updated_at, id, title)
             WHERE deleted_at IS NULL AND archived_at IS NULL",
        );
        let payload = format!(r#"{{"blob":"{}"}}"#, "x".repeat(4 * 1024));
        for id in 1..=200_i64 {
            let deleted_at = if id % 4 == 0 {
                Value::Integer(1_700_000_000 + id)
            } else {
                Value::Null
            };
            let archived_at = if id % 5 == 0 {
                Value::Integer(1_700_010_000 + id)
            } else {
                Value::Null
            };
            let updated_at = 1_700_000_000 + (id * 7919) % 10_000;
            let title = format!("thread-{id:04}");
            runtime.exec_params(
                "INSERT INTO threads (id, deleted_at, archived_at, updated_at, title, payload_json)
                 VALUES ($1, $2, $3, $4, $5, $6)",
                &[
                    Value::Integer(id),
                    deleted_at,
                    archived_at,
                    Value::Integer(updated_at),
                    Value::text(title),
                    Value::text(payload.clone()),
                ],
            );
        }
        runtime.flush().expect("flush before reopen");
        drop(runtime);

        let reopened = open_persistent(path.clone());
        install_zero_heap_guard(&reopened, "threads");

        // Implied queries MUST use the partial covering index with ZERO heap fetches!
        let implied_cases: &[(&str, &[&str])] = &[
            (
                "SELECT id, title FROM threads WHERE deleted_at IS NULL AND archived_at IS NULL ORDER BY updated_at DESC LIMIT 50",
                &["id", "title"],
            ),
            (
                "SELECT id, title FROM threads WHERE archived_at IS NULL AND deleted_at IS NULL AND updated_at >= 1700003000 ORDER BY updated_at DESC LIMIT 25",
                &["id", "title"],
            ),
            (
                "SELECT id, title FROM threads WHERE deleted_at IS NULL AND archived_at IS NULL AND updated_at >= 1700001000 AND updated_at <= 1700006000",
                &["id", "title"],
            ),
        ];
        for &(sql, cols) in implied_cases {
            HEAP_SCANS_FORBIDDEN.with(|f| f.set(true));
            HEAP_POINT_FETCHES.with(|c| c.set(0));
            let reads_before = COVERING_READS.with(Cell::get);
            let actual = query_tuples(&reopened, sql, cols);
            assert_eq!(
                COVERING_READS.with(Cell::get) - reads_before,
                1,
                "expected partial covering scan hit for: {sql}"
            );
            assert_eq!(
                HEAP_POINT_FETCHES.with(Cell::get),
                0,
                "expected zero heap point fetches for: {sql}"
            );
            let mut expected = query_full_scan_reference(&reopened, sql, cols);
            let mut actual_cmp = actual;
            if !sql.contains("ORDER BY") {
                expected.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
                actual_cmp.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
            }
            assert_eq!(actual_cmp, expected, "parity mismatch for: {sql}");
        }

        // Non-implied queries MUST NOT use the partial index and MUST return ALL matching rows!
        HEAP_SCANS_FORBIDDEN.with(|f| f.set(false));
        let non_implied_cases: &[(&str, &[&str])] = &[
            (
                "SELECT id, title FROM threads ORDER BY updated_at DESC LIMIT 50",
                &["id", "title"],
            ),
            (
                "SELECT id, title FROM threads WHERE deleted_at IS NOT NULL ORDER BY updated_at DESC LIMIT 50",
                &["id", "title"],
            ),
            (
                "SELECT id, title FROM threads WHERE deleted_at IS NULL ORDER BY updated_at DESC LIMIT 50",
                &["id", "title"],
            ),
            (
                "SELECT id, title FROM threads WHERE archived_at IS NULL ORDER BY updated_at DESC LIMIT 50",
                &["id", "title"],
            ),
        ];
        for &(sql, cols) in non_implied_cases {
            let reads_before = COVERING_READS.with(Cell::get);
            let actual = query_tuples(&reopened, sql, cols);
            assert_eq!(
                COVERING_READS.with(Cell::get) - reads_before,
                0,
                "partial covering index MUST NOT be used for non-implied query: {sql}"
            );
            let expected = query_full_scan_reference(&reopened, sql, cols);
            assert_eq!(actual, expected, "dropped rows detected for: {sql}");
        }

        // Live post-checkpoint DML transitions (T->F and F->T updating ONLY predicate columns!).
        run(
            &reopened,
            "UPDATE threads SET deleted_at = 1799999999 WHERE id = 1",
        );
        run(
            &reopened,
            "UPDATE threads SET deleted_at = NULL WHERE id = 4",
        );
        run(
            &reopened,
            "INSERT INTO threads (id, deleted_at, archived_at, updated_at, title, payload_json)
             VALUES (901, NULL, NULL, 1700099999, 'hot-active', '{}'),
                    (902, 1700099999, NULL, 1700099998, 'hot-deleted', '{}')",
        );
        run(&reopened, "DELETE FROM threads WHERE id = 2");

        let hero_sql = "SELECT id, title FROM threads WHERE deleted_at IS NULL AND archived_at IS NULL ORDER BY updated_at DESC LIMIT 50";
        let actual_after_dml = query_tuples(&reopened, hero_sql, &["id", "title"]);
        let expected_after_dml = query_full_scan_reference(&reopened, hero_sql, &["id", "title"]);
        assert_eq!(actual_after_dml, expected_after_dml);
        assert_eq!(
            actual_after_dml[0],
            vec![Some(Value::Integer(901)), Some(Value::text("hot-active"))]
        );
        assert!(!actual_after_dml
            .iter()
            .any(|r| r[0] == Some(Value::Integer(902))));
        assert!(!actual_after_dml
            .iter()
            .any(|r| r[0] == Some(Value::Integer(1))));
        assert!(!actual_after_dml
            .iter()
            .any(|r| r[0] == Some(Value::Integer(2))));

        // Flush + reopen again and confirm zero heap fetches after DML!
        reopened.flush().expect("flush after dml");
        drop(reopened);
        let reopened2 = open_persistent(path);
        install_zero_heap_guard(&reopened2, "threads");
        HEAP_SCANS_FORBIDDEN.with(|f| f.set(true));
        HEAP_POINT_FETCHES.with(|c| c.set(0));
        let reads_before = COVERING_READS.with(Cell::get);
        let actual_final = query_tuples(&reopened2, hero_sql, &["id", "title"]);
        assert_eq!(COVERING_READS.with(Cell::get) - reads_before, 1);
        assert_eq!(HEAP_POINT_FETCHES.with(Cell::get), 0);
        let expected_final = query_full_scan_reference(&reopened2, hero_sql, &["id", "title"]);
        assert_eq!(actual_final, expected_final);
    }

    #[test]
    fn readonly_tx_and_isolated_writers_covering_scan_mvcc_invariants() {
        let _conn_guard = ConnGuard;
        let dir = tempfile::tempdir().expect("invariant: tempdir must succeed");
        let path = dir.path().join("readonly_covering_mvcc.rdb");
        let runtime = open_persistent(path);
        run(
            &runtime,
            "CREATE TABLE target (id INTEGER, rank INTEGER, grp INTEGER, payload TEXT)",
        );
        run(
            &runtime,
            "CREATE INDEX idx_target_rank_id ON target (rank, id) USING BTREE",
        );
        run(
            &runtime,
            "CREATE INDEX idx_target_grp_rank ON target (grp, rank) USING BTREE",
        );
        run(
            &runtime,
            "CREATE INDEX idx_target_grp ON target (grp) USING BTREE",
        );
        run(&runtime, "CREATE TABLE other (id INTEGER, val TEXT)");
        let pad = "x".repeat(512);
        for id in 1..=60_i64 {
            run(
                &runtime,
                &format!(
                    "INSERT INTO target (id, rank, grp, payload) VALUES ({id}, {}, {}, '{pad}')",
                    1_000 + id,
                    id % 5,
                ),
            );
        }
        run(&runtime, "INSERT INTO other (id, val) VALUES (1, 'init')");
        runtime
            .flush()
            .expect("invariant: initial flush must succeed");
        runtime
            .flush()
            .expect("invariant: second flush must succeed");

        let scan_sql = "SELECT id, rank FROM target ORDER BY rank DESC LIMIT 10";
        let agg_sql =
            "SELECT grp, COUNT(*), SUM(rank) FROM target GROUP BY grp ORDER BY grp ASC LIMIT 2";
        let count_eq_sql = "SELECT COUNT(*) FROM target WHERE grp = 1";
        let subtree_sql =
            "SELECT SUM(rank) FROM target WHERE grp = 1 AND rank BETWEEN 1000 AND 1060";
        let baseline_scan = query_full_scan_reference(&runtime, scan_sql, &["id", "rank"]);
        let baseline_agg =
            query_full_scan_reference(&runtime, agg_sql, &["grp", "COUNT(*)", "SUM(rank)"]);
        let baseline_count = query_full_scan_reference(&runtime, count_eq_sql, &["COUNT(*)"]);
        let baseline_subtree = query_full_scan_reference(&runtime, subtree_sql, &["SUM(rank)"]);

        // Install the zero-heap guard first (it bumps backing_revision), then warm
        // equality proof certification while heap scans are still permitted.
        install_zero_heap_guard(&runtime, "target");
        HEAP_SCANS_FORBIDDEN.with(|f| f.set(false));
        assert_eq!(
            query_tuples(&runtime, count_eq_sql, &["COUNT(*)"]),
            baseline_count
        );

        // 1. BEGIN READ ONLY on conn A hits covering_btree_scan (zero heap fetches)
        //    and covering aggregates, AND does not block autocommit covering scan on conn B.
        set_current_connection_id(93_001);
        run(&runtime, "BEGIN READ ONLY");
        HEAP_SCANS_FORBIDDEN.with(|f| f.set(true));
        HEAP_POINT_FETCHES.with(|c| c.set(0));
        let hits_before = COVERING_READS.with(Cell::get);
        let ro_rows = query_tuples(&runtime, scan_sql, &["id", "rank"]);
        assert_eq!(COVERING_READS.with(Cell::get) - hits_before, 1);
        assert_eq!(HEAP_POINT_FETCHES.with(Cell::get), 0);
        assert_eq!(ro_rows, baseline_scan);
        crate::runtime::paged_btree_index::reset_test_covering_btree_agg_trace();
        assert_eq!(
            query_tuples(&runtime, agg_sql, &["grp", "COUNT(*)", "SUM(rank)"]),
            baseline_agg
        );
        assert_eq!(
            query_tuples(&runtime, count_eq_sql, &["COUNT(*)"]),
            baseline_count
        );
        assert_eq!(
            crate::runtime::paged_btree_index::test_covering_btree_agg_trace().0,
            2,
            "invariant: both covering ordered agg and covering eq count must hit in BEGIN READ ONLY"
        );
        assert_eq!(HEAP_POINT_FETCHES.with(Cell::get), 0);
        HEAP_SCANS_FORBIDDEN.with(|f| f.set(false));
        assert_eq!(
            query_tuples(&runtime, subtree_sql, &["SUM(rank)"]),
            baseline_subtree
        );
        HEAP_SCANS_FORBIDDEN.with(|f| f.set(true));

        set_current_connection_id(93_002);
        HEAP_POINT_FETCHES.with(|c| c.set(0));
        let hits_before = COVERING_READS.with(Cell::get);
        let auto_rows = query_tuples(&runtime, scan_sql, &["id", "rank"]);
        assert_eq!(COVERING_READS.with(Cell::get) - hits_before, 1);
        assert_eq!(HEAP_POINT_FETCHES.with(Cell::get), 0);
        assert_eq!(auto_rows, baseline_scan);

        // 2. Active write tx on unrelated `other` does NOT disable covering_btree_scan on `target`.
        set_current_connection_id(93_003);
        run(&runtime, "BEGIN");
        run(&runtime, "UPDATE other SET val = 'dirty' WHERE id = 1");

        set_current_connection_id(93_002);
        HEAP_POINT_FETCHES.with(|c| c.set(0));
        let hits_before = COVERING_READS.with(Cell::get);
        assert_eq!(
            query_tuples(&runtime, scan_sql, &["id", "rank"]),
            baseline_scan
        );
        assert_eq!(COVERING_READS.with(Cell::get) - hits_before, 1);
        assert_eq!(HEAP_POINT_FETCHES.with(Cell::get), 0);

        set_current_connection_id(93_001);
        HEAP_POINT_FETCHES.with(|c| c.set(0));
        let hits_before = COVERING_READS.with(Cell::get);
        assert_eq!(
            query_tuples(&runtime, scan_sql, &["id", "rank"]),
            baseline_scan
        );
        assert_eq!(COVERING_READS.with(Cell::get) - hits_before, 1);
        assert_eq!(HEAP_POINT_FETCHES.with(Cell::get), 0);

        set_current_connection_id(93_003);
        run(&runtime, "ROLLBACK");

        // 3. Committed DELETE + autocommit INSERT + CHECKPOINT on `target` after conn A's
        //    BEGIN READ ONLY opened MUST force fallback and preserve exact SI (zero phantoms,
        //    zero lost rows) across covering scan AND covering aggregates.
        HEAP_SCANS_FORBIDDEN.with(|f| f.set(false));
        set_current_connection_id(93_002);
        run(&runtime, "DELETE FROM target WHERE id = 60");
        run(
            &runtime,
            &format!("INSERT INTO target (id, rank, grp, payload) VALUES (999, 9999, 1, '{pad}')"),
        );
        runtime
            .flush()
            .expect("invariant: flush after mutations must succeed");

        set_current_connection_id(93_001);
        let hits_before = COVERING_READS.with(Cell::get);
        let si_scan = query_tuples(&runtime, scan_sql, &["id", "rank"]);
        assert_eq!(COVERING_READS.with(Cell::get), hits_before);
        assert_eq!(si_scan, baseline_scan);
        assert_eq!(
            query_tuples(&runtime, agg_sql, &["grp", "COUNT(*)", "SUM(rank)"]),
            baseline_agg
        );
        assert_eq!(
            query_tuples(&runtime, count_eq_sql, &["COUNT(*)"]),
            baseline_count
        );
        assert_eq!(
            query_tuples(&runtime, subtree_sql, &["SUM(rank)"]),
            baseline_subtree
        );
        run(&runtime, "COMMIT");

        // 3b. Pure autocommit INSERT + CHECKPOINT alone (no UPDATE/DELETE) after BEGIN READ ONLY
        //     must STILL force fallback so zero phantom rows leak from published B-tree!
        let post_delete_scan = query_full_scan_reference(&runtime, scan_sql, &["id", "rank"]);
        let post_delete_subtree = query_full_scan_reference(&runtime, subtree_sql, &["SUM(rank)"]);
        set_current_connection_id(93_001);
        run(&runtime, "BEGIN READ ONLY");
        set_current_connection_id(93_002);
        run(
            &runtime,
            &format!(
                "INSERT INTO target (id, rank, grp, payload) VALUES (1000, 10050, 1, '{pad}')"
            ),
        );
        runtime
            .flush()
            .expect("invariant: flush after autocommit insert must succeed");
        set_current_connection_id(93_001);
        let hits_before = COVERING_READS.with(Cell::get);
        assert_eq!(
            query_tuples(&runtime, scan_sql, &["id", "rank"]),
            post_delete_scan
        );
        assert_eq!(COVERING_READS.with(Cell::get), hits_before);
        assert_eq!(
            query_tuples(&runtime, subtree_sql, &["SUM(rank)"]),
            post_delete_subtree
        );
        run(&runtime, "COMMIT");

        // 4. Caller's own write to `target` (including rolled-back savepoint) falls back cleanly.
        let before_own = query_full_scan_reference(&runtime, scan_sql, &["id", "rank"]);
        set_current_connection_id(93_004);
        run(&runtime, "BEGIN");
        let hits_before = COVERING_READS.with(Cell::get);
        assert_eq!(
            query_tuples(&runtime, scan_sql, &["id", "rank"]),
            before_own
        );
        assert_eq!(COVERING_READS.with(Cell::get) - hits_before, 1);

        run(&runtime, "SAVEPOINT sp_w");
        run(
            &runtime,
            &format!(
                "INSERT INTO target (id, rank, grp, payload) VALUES (2000, 20000, 1, '{pad}')"
            ),
        );
        let hits_before = COVERING_READS.with(Cell::get);
        let own_rows = query_tuples(&runtime, scan_sql, &["id", "rank"]);
        assert_eq!(COVERING_READS.with(Cell::get), hits_before);
        assert_eq!(own_rows[0][0], Some(Value::Integer(2000)));
        run(&runtime, "ROLLBACK TO SAVEPOINT sp_w");
        let hits_before = COVERING_READS.with(Cell::get);
        let after_sp_rows = query_tuples(&runtime, scan_sql, &["id", "rank"]);
        assert_eq!(COVERING_READS.with(Cell::get), hits_before);
        assert_eq!(after_sp_rows, before_own);
        run(&runtime, "ROLLBACK");

        // 5. SERIALIZABLE (both RW and READ ONLY) stays excluded from covering_btree_scan.
        for begin_sql in [
            "BEGIN ISOLATION LEVEL SERIALIZABLE",
            "BEGIN READ ONLY ISOLATION LEVEL SERIALIZABLE",
        ] {
            set_current_connection_id(93_005);
            run(&runtime, begin_sql);
            let hits_before = COVERING_READS.with(Cell::get);
            let ssi_rows = query_tuples(&runtime, scan_sql, &["id", "rank"]);
            assert_eq!(COVERING_READS.with(Cell::get), hits_before);
            assert_eq!(ssi_rows, before_own);
            run(&runtime, "COMMIT");
        }
    }

    #[test]
    fn concurrent_writers_and_checkpoint_preserve_si_under_readonly_covering_scan() {
        use std::sync::atomic::{AtomicBool, Ordering};
        let dir = tempfile::tempdir().expect("invariant: tempdir must succeed");
        let runtime = open_persistent(dir.path().join("conc_covering_si.rdb"));
        run(
            &runtime,
            "CREATE TABLE items (id INTEGER, rank INTEGER, payload TEXT)",
        );
        run(
            &runtime,
            "CREATE INDEX idx_items_rank_id ON items (rank, id) USING BTREE",
        );
        for id in 1..=40_i64 {
            run(
                &runtime,
                &format!("INSERT INTO items (id, rank, payload) VALUES ({id}, {id}, 'pad')"),
            );
        }
        runtime.flush().expect("invariant: flush must succeed");
        let stop = Arc::new(AtomicBool::new(false));
        let writer_rt = runtime.clone();
        let writer_stop = Arc::clone(&stop);
        let writer = std::thread::Builder::new()
            .stack_size(8 * 1024 * 1024)
            .spawn(move || {
                let _guard = ConnGuard;
                set_current_connection_id(94_000);
                let mut next_id = 100_i64;
                while !writer_stop.load(Ordering::Relaxed) {
                    let target = (next_id % 40) + 1;
                    run(
                        &writer_rt,
                        &format!("UPDATE items SET rank = {} WHERE id = {target}", next_id),
                    );
                    run(
                        &writer_rt,
                        &format!(
                            "INSERT INTO items (id, rank, payload) VALUES ({next_id}, {next_id}, 'pad')"
                        ),
                    );
                    if next_id % 8 == 0 {
                        let _ = writer_rt.flush();
                    }
                    next_id += 1;
                }
            })
            .expect("invariant: writer spawn must succeed");
        let readers: Vec<_> = (0..2_u64)
            .map(|idx| {
                let r_rt = runtime.clone();
                std::thread::Builder::new()
                    .stack_size(8 * 1024 * 1024)
                    .spawn(move || {
                        let _guard = ConnGuard;
                        set_current_connection_id(94_100 + idx);
                        let sql = "SELECT id, rank FROM items ORDER BY rank DESC LIMIT 10";
                        for _ in 0..40 {
                            run(&r_rt, "BEGIN READ ONLY");
                            let first = query_tuples(&r_rt, sql, &["id", "rank"]);
                            std::thread::yield_now();
                            let second = query_tuples(&r_rt, sql, &["id", "rank"]);
                            run(&r_rt, "COMMIT");
                            assert_eq!(
                                first, second,
                                "covering scan broke Snapshot Isolation inside BEGIN READ ONLY"
                            );
                        }
                    })
                    .expect("invariant: reader spawn must succeed")
            })
            .collect();
        for handle in readers {
            handle.join().expect("invariant: reader must not panic");
        }
        stop.store(true, Ordering::Relaxed);
        writer.join().expect("invariant: writer must not panic");
    }

    #[test]
    fn covering_in_unordered_single_dup_null_empty_and_over_cap_fallback() {
        use super::COVERING_POSTINGS_VISITED;
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("in_unordered.rdb");
        let runtime = open_persistent(path.clone());
        run(
            &runtime,
            "CREATE TABLE entries (id INTEGER, bucket INTEGER, label TEXT, payload TEXT)",
        );
        run(
            &runtime,
            "CREATE INDEX idx_entries_bucket_id_label ON entries (bucket, id, label) USING BTREE",
        );
        for id in 1..=600_i64 {
            let bucket = if id % 40 == 0 {
                "NULL".to_string()
            } else {
                (id % 100).to_string()
            };
            run(
                &runtime,
                &format!(
                    "INSERT INTO entries (id, bucket, label, payload) VALUES ({id}, {bucket}, 'lbl-{id:04}', 'big-payload-{id}')"
                ),
            );
        }
        runtime.flush().expect("flush");
        drop(runtime);
        let runtime = open_persistent(path);
        install_zero_heap_guard(&runtime, "entries");

        // 1. Multi-value IN unordered (with LIMIT/OFFSET, single-element IN, duplicates, OR chain).
        let covering_cases: &[(&str, &[&str], bool)] = &[
            (
                "SELECT id, bucket, label FROM entries WHERE bucket IN (5, 17, 42)",
                &["id", "bucket", "label"],
                false,
            ),
            (
                "SELECT id, bucket FROM entries WHERE bucket IN (5, 17, 42) LIMIT 7 OFFSET 3",
                &["id", "bucket"],
                true,
            ),
            (
                "SELECT id, bucket, label FROM entries WHERE bucket IN (17)",
                &["id", "bucket", "label"],
                false,
            ),
            (
                "SELECT id, bucket FROM entries WHERE bucket IN (42, 5, 42, 17, 5, 17)",
                &["id", "bucket"],
                false,
            ),
            (
                "SELECT id, bucket, label FROM entries WHERE bucket = 5 OR bucket = 17 OR bucket = 42",
                &["id", "bucket", "label"],
                false,
            ),
        ];
        for &(sql, cols, has_limit) in covering_cases {
            HEAP_SCANS_FORBIDDEN.with(|f| f.set(true));
            HEAP_POINT_FETCHES.with(|c| c.set(0));
            let hits_before = COVERING_READS.with(Cell::get);
            let postings_before = COVERING_POSTINGS_VISITED.with(Cell::get);
            let actual = query_tuples(&runtime, sql, cols);
            let hits = COVERING_READS.with(Cell::get) - hits_before;
            let postings = COVERING_POSTINGS_VISITED.with(Cell::get) - postings_before;
            assert_eq!(hits, 1, "expected covering scan for: {sql}");
            assert_eq!(HEAP_POINT_FETCHES.with(Cell::get), 0, "{sql}");
            assert!(
                postings <= 30,
                "expected O(matching) postings visited, got {postings} for: {sql}"
            );
            let mut expected = query_full_scan_reference(&runtime, sql, cols);
            if has_limit {
                assert_eq!(actual.len(), expected.len(), "{sql}");
                let all_matching = query_full_scan_reference(
                    &runtime,
                    "SELECT id, bucket FROM entries WHERE bucket IN (5, 17, 42)",
                    cols,
                );
                for row in &actual {
                    assert!(all_matching.contains(row), "unexpected row {row:?}");
                }
            } else {
                let mut actual_cmp = actual;
                actual_cmp.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
                expected.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
                assert_eq!(actual_cmp, expected, "{sql}");
            }
        }

        // 2. NULL in IN and > 64 distinct values fall back cleanly with exact parity.
        HEAP_SCANS_FORBIDDEN.with(|f| f.set(false));
        let over_64_list = (1..=65)
            .map(|n| n.to_string())
            .collect::<Vec<_>>()
            .join(", ");
        let over_64_sql =
            format!("SELECT id, bucket FROM entries WHERE bucket IN ({over_64_list})");
        for fallback_sql in [
            "SELECT id, bucket FROM entries WHERE bucket IN (5, NULL)",
            over_64_sql.as_str(),
        ] {
            let hits_before = COVERING_READS.with(Cell::get);
            let mut actual = query_tuples(&runtime, fallback_sql, &["id", "bucket"]);
            assert_eq!(
                COVERING_READS.with(Cell::get) - hits_before,
                0,
                "expected covering fallback for: {fallback_sql}"
            );
            let mut expected = query_full_scan_reference(&runtime, fallback_sql, &["id", "bucket"]);
            actual.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
            expected.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
            assert_eq!(actual, expected, "{fallback_sql}");
        }

        // 3. Empty Filter::In fails closed without returning false rows.
        let mut empty_query = reddb_rql::ast::TableQuery::new("entries");
        empty_query.columns = vec![
            reddb_rql::ast::Projection::Column("id".to_string()),
            reddb_rql::ast::Projection::Column("bucket".to_string()),
        ];
        empty_query.filter = Some(reddb_rql::ast::Filter::In {
            field: reddb_rql::ast::FieldRef::TableColumn {
                table: String::new(),
                column: "bucket".to_string(),
            },
            values: Vec::new(),
        });
        let hits_before = COVERING_READS.with(Cell::get);
        let empty_out = super::try_read(&runtime.db(), &empty_query, runtime.index_store_ref())
            .expect("empty IN try_read");
        assert!(empty_out.is_none());
        assert_eq!(COVERING_READS.with(Cell::get) - hits_before, 0);
    }

    #[test]
    fn covering_in_ordered_on_in_column_visits_only_matching_probes() {
        use super::COVERING_POSTINGS_VISITED;
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("in_order_on_bucket.rdb");
        let runtime = open_persistent(path.clone());
        run(
            &runtime,
            "CREATE TABLE items (id INTEGER, bucket INTEGER, rank INTEGER, payload TEXT)",
        );
        run(
            &runtime,
            "CREATE INDEX idx_items_bucket_rank_id ON items (bucket, rank, id) USING BTREE",
        );
        for id in 1..=1_000_i64 {
            let bucket = id % 100;
            let rank = (id * 37) % 1_000;
            run(
                &runtime,
                &format!(
                    "INSERT INTO items (id, bucket, rank, payload) VALUES ({id}, {bucket}, {rank}, 'payload-{id}')"
                ),
            );
        }
        runtime.flush().expect("flush");
        drop(runtime);
        let runtime = open_persistent(path);
        install_zero_heap_guard(&runtime, "items");

        let cases: &[(&str, u64)] = &[
            (
                "SELECT id, bucket, rank FROM items WHERE bucket IN (70, 10, 40) ORDER BY bucket ASC LIMIT 12",
                // Only probe bucket=10 (10 rows) + probe bucket=40 (10 rows) = 20 postings; bucket=70 not touched.
                25,
            ),
            (
                "SELECT id, bucket, rank FROM items WHERE bucket IN (70, 10, 40) ORDER BY bucket DESC LIMIT 8",
                // Only probe bucket=70 (10 rows) = 10 postings; bucket=40 and bucket=10 not touched.
                15,
            ),
            (
                "SELECT id, bucket, rank FROM items WHERE bucket IN (70, 10, 40) ORDER BY bucket DESC, rank DESC LIMIT 12 OFFSET 5",
                // Probe bucket=70 (10 rows) + probe bucket=40 (10 rows) = 20 postings.
                25,
            ),
            (
                "SELECT id, bucket, rank FROM items WHERE bucket = 70 OR bucket = 10 OR bucket = 40 ORDER BY bucket ASC, id DESC LIMIT 15",
                25,
            ),
        ];
        for &(sql, max_postings) in cases {
            HEAP_SCANS_FORBIDDEN.with(|f| f.set(true));
            HEAP_POINT_FETCHES.with(|c| c.set(0));
            let hits_before = COVERING_READS.with(Cell::get);
            let postings_before = COVERING_POSTINGS_VISITED.with(Cell::get);
            let actual = query_tuples(&runtime, sql, &["id", "bucket", "rank"]);
            let hits = COVERING_READS.with(Cell::get) - hits_before;
            let postings = COVERING_POSTINGS_VISITED.with(Cell::get) - postings_before;
            assert_eq!(hits, 1, "expected covering OrderedPrefixProbes for: {sql}");
            assert_eq!(HEAP_POINT_FETCHES.with(Cell::get), 0, "{sql}");
            assert!(
                postings <= max_postings,
                "expected <= {max_postings} postings visited (not 1000 full index), got {postings} for: {sql}"
            );
            let expected = query_full_scan_reference(&runtime, sql, &["id", "bucket", "rank"]);
            assert_eq!(actual, expected, "{sql}");
        }
    }

    #[test]
    fn covering_in_kway_merge_trailing_order_ties_nulls_and_overlay_dml() {
        use super::COVERING_POSTINGS_VISITED;
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("in_kway_merge.rdb");
        let runtime = open_persistent(path.clone());
        run(
            &runtime,
            "CREATE TABLE threads (
                id INTEGER,
                project_id TEXT,
                updated_at INTEGER,
                title TEXT,
                payload_json TEXT
            )",
        );
        run(
            &runtime,
            "CREATE INDEX idx_threads_proj_upd_id_title ON threads (project_id, updated_at, id, title) USING BTREE",
        );
        let projects = [
            "proj-a", "proj-b", "proj-c", "proj-d", "proj-e", "proj-f", "proj-g", "proj-h",
        ];
        for id in 1..=800_i64 {
            let project = projects[(id as usize) % projects.len()];
            // Deliberately create cross-project ties on updated_at and NULLs on some projects.
            let updated_sql = if id % 47 == 0 && (project == "proj-a" || project == "proj-c") {
                "NULL".to_string()
            } else {
                (1_700_000_000 + ((id * 17) % 60)).to_string()
            };
            run(
                &runtime,
                &format!(
                    "INSERT INTO threads (id, project_id, updated_at, title, payload_json)
                     VALUES ({id}, '{project}', {updated_sql}, 'title-{id:04}', 'payload-{id}')"
                ),
            );
        }
        runtime.flush().expect("flush");
        drop(runtime);
        let runtime = open_persistent(path);
        install_zero_heap_guard(&runtime, "threads");

        let cols = &["id", "project_id", "updated_at", "title"];
        let queries = [
            "SELECT id, project_id, updated_at, title FROM threads WHERE project_id IN ('proj-a', 'proj-b', 'proj-c') ORDER BY updated_at DESC LIMIT 20",
            "SELECT id, project_id, updated_at, title FROM threads WHERE project_id IN ('proj-a', 'proj-b', 'proj-c') ORDER BY updated_at DESC LIMIT 15 OFFSET 7",
            "SELECT id, project_id, updated_at, title FROM threads WHERE project_id IN ('proj-a', 'proj-b', 'proj-c') ORDER BY updated_at ASC LIMIT 20 OFFSET 5",
            // Cross-project secondary ORDER BY tie-breaking at boundary.
            "SELECT id, project_id, updated_at, title FROM threads WHERE project_id IN ('proj-a', 'proj-b', 'proj-c') ORDER BY updated_at DESC, id ASC LIMIT 18 OFFSET 4",
            "SELECT id, project_id, updated_at, title FROM threads WHERE project_id IN ('proj-a', 'proj-b', 'proj-c') ORDER BY updated_at ASC, title DESC LIMIT 18 OFFSET 3",
            // NULLS FIRST and NULLS LAST in both directions.
            "SELECT id, project_id, updated_at, title FROM threads WHERE project_id IN ('proj-a', 'proj-b', 'proj-c') ORDER BY updated_at DESC NULLS LAST LIMIT 20",
            "SELECT id, project_id, updated_at, title FROM threads WHERE project_id IN ('proj-a', 'proj-b', 'proj-c') ORDER BY updated_at DESC NULLS FIRST LIMIT 20",
            "SELECT id, project_id, updated_at, title FROM threads WHERE project_id IN ('proj-a', 'proj-b', 'proj-c') ORDER BY updated_at ASC NULLS FIRST LIMIT 20",
            "SELECT id, project_id, updated_at, title FROM threads WHERE project_id IN ('proj-a', 'proj-b', 'proj-c') ORDER BY updated_at ASC NULLS LAST LIMIT 20",
            // Trailing range after IN prefix.
            "SELECT id, project_id, updated_at, title FROM threads WHERE project_id IN ('proj-a', 'proj-b', 'proj-c') AND updated_at >= 1700000020 AND updated_at <= 1700000045 ORDER BY updated_at DESC, id ASC LIMIT 15",
            // Same-column OR equality disjunction parity.
            "SELECT id, project_id, updated_at, title FROM threads WHERE (project_id = 'proj-a' OR project_id = 'proj-b' OR project_id = 'proj-c') ORDER BY updated_at DESC, id ASC LIMIT 15",
        ];
        for sql in queries {
            HEAP_SCANS_FORBIDDEN.with(|f| f.set(true));
            HEAP_POINT_FETCHES.with(|c| c.set(0));
            let hits_before = COVERING_READS.with(Cell::get);
            let postings_before = COVERING_POSTINGS_VISITED.with(Cell::get);
            let actual = query_tuples(&runtime, sql, cols);
            let hits = COVERING_READS.with(Cell::get) - hits_before;
            let postings = COVERING_POSTINGS_VISITED.with(Cell::get) - postings_before;
            assert_eq!(hits, 1, "expected covering K-way merge for: {sql}");
            assert_eq!(HEAP_POINT_FETCHES.with(Cell::get), 0, "{sql}");
            assert!(
                postings < 250,
                "expected bounded K-way merge postings (not 800 full index), got {postings} for: {sql}"
            );
            let expected = query_full_scan_reference(&runtime, sql, cols);
            assert_eq!(actual, expected, "{sql}");
        }

        // Mixed published + uncheckpointed overlay DML (insert, update across projects, update to NULL, delete).
        HEAP_SCANS_FORBIDDEN.with(|f| f.set(false));
        run(
            &runtime,
            "INSERT INTO threads (id, project_id, updated_at, title, payload_json)
             VALUES (9001, 'proj-b', 1700009999, 'hot-insert-b', '{}'),
                    (9002, 'proj-a', 1700009999, 'hot-insert-a-tie', '{}'),
                    (9003, 'proj-c', NULL, 'hot-null-c', '{}')",
        );
        // Move a row from proj-d (outside IN) into proj-a (inside IN) with a high updated_at.
        run(
            &runtime,
            "UPDATE threads SET project_id = 'proj-a', updated_at = 1700009998 WHERE id = 3",
        );
        // Move a row from proj-a to proj-b (both inside IN).
        run(
            &runtime,
            "UPDATE threads SET project_id = 'proj-b', updated_at = 1700009997 WHERE id = 8",
        );
        // Delete a row in proj-c.
        run(&runtime, "DELETE FROM threads WHERE id = 2");

        for sql in queries {
            HEAP_SCANS_FORBIDDEN.with(|f| f.set(true));
            let hits_before = COVERING_READS.with(Cell::get);
            let dirty_before = COVERING_DIRTY_RECONCILED.with(Cell::get);
            let actual = query_tuples(&runtime, sql, cols);
            assert_eq!(
                COVERING_READS.with(Cell::get) - hits_before,
                1,
                "expected covering K-way merge with overlay for: {sql}"
            );
            assert!(
                COVERING_DIRTY_RECONCILED.with(Cell::get) > dirty_before,
                "expected dirty overlay reconciliation for: {sql}"
            );
            let expected = query_full_scan_reference(&runtime, sql, cols);
            assert_eq!(actual, expected, "overlay DML parity: {sql}");
        }
    }

    #[test]
    fn covering_prefix_eq_plus_second_col_in_and_ordered_end_non_covered_parity() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("prefix_eq_in_and_oe.rdb");
        let runtime = open_persistent(path.clone());
        run(
            &runtime,
            "CREATE TABLE jobs (
                id INTEGER,
                a INTEGER,
                b TEXT,
                c INTEGER,
                payload TEXT
            )",
        );
        run(
            &runtime,
            "CREATE INDEX idx_jobs_a_b_c_id ON jobs (a, b, c, id) USING BTREE",
        );
        let b_vals = ["w", "x", "y", "z"];
        for id in 1..=600_i64 {
            let a = id % 4;
            let b = b_vals[((id / 4) as usize) % b_vals.len()];
            let c = (id * 29) % 120;
            run(
                &runtime,
                &format!(
                    "INSERT INTO jobs (id, a, b, c, payload) VALUES ({id}, {a}, '{b}', {c}, 'payload-blob-{id}')"
                ),
            );
        }
        runtime.flush().expect("flush");
        drop(runtime);
        let runtime = open_persistent(path);
        install_zero_heap_guard(&runtime, "jobs");

        // 1. Covering scan: prefix '=' + second-col IN + trailing ORDER BY (+ 2-col Cartesian IN).
        let covering_queries = [
            "SELECT id, a, b, c FROM jobs WHERE a = 1 AND b IN ('x', 'y') ORDER BY c DESC LIMIT 15",
            "SELECT id, a, b, c FROM jobs WHERE a = 1 AND b IN ('x', 'y') ORDER BY c ASC LIMIT 12 OFFSET 4",
            "SELECT id, a, b, c FROM jobs WHERE a = 1 AND b IN ('x', 'y') ORDER BY c DESC, id ASC LIMIT 15 OFFSET 2",
            "SELECT id, a, b, c FROM jobs WHERE a = 1 AND (b = 'x' OR b = 'y') ORDER BY c DESC LIMIT 15",
            "SELECT id, a, b, c FROM jobs WHERE a IN (1, 2) AND b IN ('x', 'y') ORDER BY c DESC, id ASC LIMIT 20",
        ];
        for sql in covering_queries {
            HEAP_SCANS_FORBIDDEN.with(|f| f.set(true));
            HEAP_POINT_FETCHES.with(|c| c.set(0));
            let hits_before = COVERING_READS.with(Cell::get);
            let actual = query_tuples(&runtime, sql, &["id", "a", "b", "c"]);
            assert_eq!(COVERING_READS.with(Cell::get) - hits_before, 1, "{sql}");
            assert_eq!(HEAP_POINT_FETCHES.with(Cell::get), 0, "{sql}");
            let expected = query_full_scan_reference(&runtime, sql, &["id", "a", "b", "c"]);
            assert_eq!(actual, expected, "{sql}");
        }

        // 2. Non-covered payload column -> Covering scan declines, OrderedEnd multi-prefix fires!
        let ordered_end_queries = [
            "SELECT id, a, b, c, payload FROM jobs WHERE a = 1 AND b IN ('x', 'y') ORDER BY c DESC LIMIT 15",
            "SELECT id, a, b, c, payload FROM jobs WHERE a = 1 AND b IN ('x', 'y') ORDER BY c ASC LIMIT 12 OFFSET 4",
            "SELECT id, a, b, c, payload FROM jobs WHERE a = 1 AND b IN ('x', 'y') ORDER BY c DESC, id ASC LIMIT 15 OFFSET 2",
            "SELECT id, a, b, c, payload FROM jobs WHERE a = 1 AND (b = 'x' OR b = 'y') ORDER BY c DESC LIMIT 15",
            "SELECT id, a, b, c, payload FROM jobs WHERE a IN (1, 2) AND b IN ('x', 'y') ORDER BY c DESC LIMIT 20",
        ];
        for sql in ordered_end_queries {
            HEAP_SCANS_FORBIDDEN.with(|f| f.set(true));
            HEAP_POINT_FETCHES.with(|c| c.set(0));
            let cov_before = COVERING_READS.with(Cell::get);
            let oe_before = super::super::tests::READS.with(Cell::get);
            let actual = query_tuples(&runtime, sql, &["id", "a", "b", "c", "payload"]);
            assert_eq!(
                COVERING_READS.with(Cell::get) - cov_before,
                0,
                "non-covered query must not use covering scan: {sql}"
            );
            assert_eq!(
                super::super::tests::READS.with(Cell::get) - oe_before,
                1,
                "expected multi-prefix OrderedEnd to fire: {sql}"
            );
            // Must fetch O(top + ties) heap rows, far less than all 600 table rows.
            assert!(
                HEAP_POINT_FETCHES.with(Cell::get) < 120,
                "OrderedEnd fetched too many heap rows ({}) for: {sql}",
                HEAP_POINT_FETCHES.with(Cell::get)
            );
            let expected =
                query_full_scan_reference(&runtime, sql, &["id", "a", "b", "c", "payload"]);
            assert_eq!(actual, expected, "{sql}");
        }
    }

    #[test]
    fn covering_in_and_or_mixed_numeric_text_family_fails_closed_safely() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("mixed_family.rdb");
        let runtime = open_persistent(path.clone());
        run(
            &runtime,
            "CREATE TABLE mixed_entries (id INTEGER, bucket INTEGER, val INTEGER)",
        );
        run(
            &runtime,
            "CREATE INDEX idx_mixed_entries ON mixed_entries (bucket, val, id) USING BTREE",
        );
        for id in 1..=80_i64 {
            run(
                &runtime,
                &format!(
                    "INSERT INTO mixed_entries (id, bucket, val) VALUES ({id}, {}, {})",
                    id % 5,
                    id * 10
                ),
            );
        }
        runtime.flush().expect("flush");
        drop(runtime);
        let runtime = open_persistent(path);

        // Numeric/text mixed literal OR/IN disjunction fails closed on covering scan and matches ground truth.
        for sql in [
            "SELECT id, bucket, val FROM mixed_entries WHERE bucket = 1 OR bucket = 'not-a-number' ORDER BY val DESC LIMIT 10",
            "SELECT id, bucket, val FROM mixed_entries WHERE bucket IN (1, 'not-a-number') ORDER BY val DESC LIMIT 10",
            "SELECT id, bucket, val FROM mixed_entries WHERE bucket IN (1, 'not-a-number')",
        ] {
            let hits_before = COVERING_READS.with(Cell::get);
            let mut actual = query_tuples(&runtime, sql, &["id", "bucket", "val"]);
            if !sql.contains("ORDER BY") {
                assert_eq!(
                    COVERING_READS.with(Cell::get) - hits_before,
                    0,
                    "unordered mixed numeric/text IN must not take covering scan: {sql}"
                );
            }
            let mut expected = query_full_scan_reference(&runtime, sql, &["id", "bucket", "val"]);
            if !sql.contains("ORDER BY") {
                actual.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
                expected.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
            }
            assert_eq!(actual, expected, "{sql}");
        }
    }

    #[test]
    fn partial_covering_and_ordered_end_serve_multiprobe_in_with_stripped_predicates() {
        use super::COVERING_POSTINGS_VISITED;
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("partial_in_multiprobe.rdb");
        let runtime = open_persistent(path.clone());
        run(
            &runtime,
            "CREATE TABLE threads (
                id INTEGER,
                project_id TEXT,
                deleted_at INTEGER,
                updated_at INTEGER,
                title TEXT,
                payload_json TEXT
            )",
        );
        // Partial covering index excludes deleted_at from the key while filtering active rows.
        run(
            &runtime,
            "CREATE INDEX idx_active_proj_upd ON threads (project_id, updated_at, id, title)
             WHERE deleted_at IS NULL",
        );
        let projects = ["proj-a", "proj-b", "proj-c", "proj-d", "proj-e", "proj-f"];
        for id in 1..=600_i64 {
            let project = projects[(id as usize) % projects.len()];
            let deleted_sql = if id % 3 == 0 {
                (1_700_000_000 + id).to_string()
            } else {
                "NULL".to_string()
            };
            let updated_at = 1_700_000_000 + ((id * 19) % 80);
            run(
                &runtime,
                &format!(
                    "INSERT INTO threads (id, project_id, deleted_at, updated_at, title, payload_json)
                     VALUES ({id}, '{project}', {deleted_sql}, {updated_at}, 'title-{id:04}', 'payload-{id}')"
                ),
            );
        }
        runtime.flush().expect("flush");
        drop(runtime);
        let runtime = open_persistent(path);
        install_zero_heap_guard(&runtime, "threads");

        // 1. Implied partial covering K-way merge over IN (...): zero heap fetches!
        for sql in [
            "SELECT id, project_id, updated_at, title FROM threads WHERE deleted_at IS NULL AND project_id IN ('proj-a', 'proj-b', 'proj-c') ORDER BY updated_at DESC, id ASC LIMIT 20 OFFSET 4",
            "SELECT id, project_id, updated_at, title FROM threads WHERE deleted_at IS NULL AND project_id IN ('proj-a', 'proj-b', 'proj-c') ORDER BY updated_at ASC LIMIT 15",
            "SELECT id, project_id, updated_at, title FROM threads WHERE deleted_at IS NULL AND project_id IN ('proj-a', 'proj-b', 'proj-c') ORDER BY project_id DESC LIMIT 12",
        ] {
            HEAP_SCANS_FORBIDDEN.with(|f| f.set(true));
            HEAP_POINT_FETCHES.with(|c| c.set(0));
            let hits_before = COVERING_READS.with(Cell::get);
            let postings_before = COVERING_POSTINGS_VISITED.with(Cell::get);
            let actual =
                query_tuples(&runtime, sql, &["id", "project_id", "updated_at", "title"]);
            assert_eq!(COVERING_READS.with(Cell::get) - hits_before, 1, "{sql}");
            assert_eq!(HEAP_POINT_FETCHES.with(Cell::get), 0, "{sql}");
            assert!(
                COVERING_POSTINGS_VISITED.with(Cell::get) - postings_before < 200,
                "expected bounded postings for partial multi-probe: {sql}"
            );
            let expected = query_full_scan_reference(
                &runtime,
                sql,
                &["id", "project_id", "updated_at", "title"],
            );
            assert_eq!(actual, expected, "{sql}");
        }

        // 2. Non-covered payload column -> partial multi-prefix OrderedEnd fires!
        let oe_sql = "SELECT id, project_id, updated_at, payload_json FROM threads \
                      WHERE deleted_at IS NULL AND project_id IN ('proj-a', 'proj-b', 'proj-c') \
                      ORDER BY updated_at DESC, id ASC LIMIT 15";
        HEAP_SCANS_FORBIDDEN.with(|f| f.set(true));
        HEAP_POINT_FETCHES.with(|c| c.set(0));
        let cov_before = COVERING_READS.with(Cell::get);
        let oe_before = super::super::tests::READS.with(Cell::get);
        let actual_oe = query_tuples(
            &runtime,
            oe_sql,
            &["id", "project_id", "updated_at", "payload_json"],
        );
        assert_eq!(COVERING_READS.with(Cell::get) - cov_before, 0);
        assert_eq!(super::super::tests::READS.with(Cell::get) - oe_before, 1);
        assert!(HEAP_POINT_FETCHES.with(Cell::get) < 120);
        let expected_oe = query_full_scan_reference(
            &runtime,
            oe_sql,
            &["id", "project_id", "updated_at", "payload_json"],
        );
        assert_eq!(actual_oe, expected_oe);

        // 3. Non-implied query MUST NOT use the partial index and MUST return deleted rows too!
        HEAP_SCANS_FORBIDDEN.with(|f| f.set(false));
        let non_implied = "SELECT id, project_id, updated_at, title FROM threads \
                           WHERE project_id IN ('proj-a', 'proj-b', 'proj-c') \
                           ORDER BY updated_at DESC, id ASC LIMIT 20";
        let hits_before = COVERING_READS.with(Cell::get);
        let oe_before = super::super::tests::READS.with(Cell::get);
        let actual_all = query_tuples(
            &runtime,
            non_implied,
            &["id", "project_id", "updated_at", "title"],
        );
        assert_eq!(COVERING_READS.with(Cell::get) - hits_before, 0);
        assert_eq!(super::super::tests::READS.with(Cell::get) - oe_before, 0);
        let expected_all = query_full_scan_reference(
            &runtime,
            non_implied,
            &["id", "project_id", "updated_at", "title"],
        );
        assert_eq!(actual_all, expected_all);
    }
}
