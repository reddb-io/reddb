use std::cell::RefCell;
use std::collections::BTreeSet;

use reddb_engine::query::runtime::field_resolution::legacy_runtime_system_alias;
use reddb_engine::storage::error::StoreError;
use reddb_engine::storage::metadata_codec::SealedTimeFilter;
use reddb_rql::ast::{
    Expr, FieldRef, Filter, Projection, SelectItem, TableQuery, TableSource, DOCUMENT_FIELD_EXPR,
    EXISTS_EXPR,
};
use reddb_rql::sql_lowering::{
    effective_table_filter, effective_table_group_by_exprs, effective_table_having_filter,
    effective_table_projections,
};

use crate::runtime::impl_core::SnapshotContext;
use crate::storage::query::is_universal_entity_source as is_universal_query_source;
use crate::storage::unified::manager::SegmentScanStats;
use crate::storage::unified::segment::ZoneColPred;
use crate::storage::unified::SegmentManager;
use crate::storage::{EntityId, RedDB, UnifiedEntity};
use crate::RedDBResult;

#[derive(Clone)]
struct ActiveProjectedDecode {
    table: String,
    columns: Vec<String>,
}

thread_local! {
    static ACTIVE_PROJECTED_DECODE: RefCell<Option<ActiveProjectedDecode>> =
        const { RefCell::new(None) };
}

#[cfg(test)]
thread_local! {
    static FORCE_FULL_DECODE_FOR_TEST: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

pub(super) struct ProjectedDecodeScopeGuard {
    previous: Option<ActiveProjectedDecode>,
}

impl Drop for ProjectedDecodeScopeGuard {
    fn drop(&mut self) {
        let previous = self.previous.take();
        ACTIVE_PROJECTED_DECODE.with(|slot| {
            *slot.borrow_mut() = previous;
        });
    }
}

pub(super) fn enter_query_scope(db: &RedDB, query: &TableQuery) -> ProjectedDecodeScopeGuard {
    #[cfg(test)]
    if FORCE_FULL_DECODE_FOR_TEST.with(std::cell::Cell::get) {
        return push_scope(None);
    }
    let next = db
        .store()
        .get_collection(&query.table)
        .filter(|manager| manager.has_backing())
        .and_then(|manager| {
            let columns = compute_required_columns(db, query)?;
            Some(ActiveProjectedDecode {
                table: manager.collection().to_owned(),
                columns,
            })
        });
    push_scope(next)
}

fn push_scope(next: Option<ActiveProjectedDecode>) -> ProjectedDecodeScopeGuard {
    let previous =
        ACTIVE_PROJECTED_DECODE.with(|slot| std::mem::replace(&mut *slot.borrow_mut(), next));
    ProjectedDecodeScopeGuard { previous }
}

pub(crate) fn active_columns_for_collection(collection: &str) -> Option<Vec<String>> {
    ACTIVE_PROJECTED_DECODE.with(|slot| {
        let guard = slot.borrow();
        let active = guard.as_ref()?;
        if active.table == collection && !active.columns.is_empty() {
            Some(active.columns.clone())
        } else {
            None
        }
    })
}

fn active_columns_for_manager(manager: &SegmentManager) -> Option<Vec<String>> {
    if !manager.has_backing() {
        return None;
    }
    active_columns_for_collection(manager.collection())
}

#[inline(always)]
pub(super) fn visit_index_candidates(
    manager: &SegmentManager,
    ids: &[EntityId],
    mut visit: impl FnMut(usize, &UnifiedEntity) -> bool,
) -> RedDBResult<()> {
    visit_index_candidates_dyn(manager, ids, &mut visit)
}

fn visit_index_candidates_dyn(
    manager: &SegmentManager,
    ids: &[EntityId],
    visit: &mut dyn FnMut(usize, &UnifiedEntity) -> bool,
) -> RedDBResult<()> {
    if let Some(columns) = active_columns_for_manager(manager) {
        let needed: Vec<&str> = columns.iter().map(String::as_str).collect();
        if ids.is_sorted() {
            manager.try_for_each_sorted_id_projected(ids, usize::MAX, &needed, visit)?;
        } else {
            manager.try_for_each_id_projected(ids, usize::MAX, &needed, visit)?;
        }
        return Ok(());
    }
    if ids.is_sorted() {
        manager.try_for_each_sorted_id(ids, usize::MAX, visit)?;
    } else {
        manager.try_for_each_id(ids, usize::MAX, visit)?;
    }
    Ok(())
}

#[inline(always)]
pub(super) fn try_scan_for_each_zoned_with_stats(
    manager: &SegmentManager,
    snapshot: Option<&SnapshotContext>,
    zone_preds: &[(&str, ZoneColPred<'_>)],
    time_filter: Option<SealedTimeFilter<'_>>,
    limit_bytes: usize,
    mut visit: impl FnMut(&UnifiedEntity) -> bool,
) -> Result<SegmentScanStats, StoreError> {
    try_scan_for_each_zoned_with_stats_dyn(
        manager,
        snapshot,
        zone_preds,
        time_filter,
        limit_bytes,
        &mut visit,
    )
}

fn try_scan_for_each_zoned_with_stats_dyn(
    manager: &SegmentManager,
    snapshot: Option<&SnapshotContext>,
    zone_preds: &[(&str, ZoneColPred<'_>)],
    time_filter: Option<SealedTimeFilter<'_>>,
    limit_bytes: usize,
    visit: &mut dyn FnMut(&UnifiedEntity) -> bool,
) -> Result<SegmentScanStats, StoreError> {
    if time_filter.is_none() {
        if let Some(columns) = active_columns_for_manager(manager) {
            let needed: Vec<&str> = columns.iter().map(String::as_str).collect();
            manager.try_scan_for_each_projected(snapshot, limit_bytes, &needed, visit)?;
            return Ok(SegmentScanStats {
                segments_total: 1,
                segments_scanned: 1,
                segments_pruned: 0,
            });
        }
    }
    manager.try_scan_for_each_zoned_with_stats(
        snapshot,
        zone_preds,
        time_filter,
        limit_bytes,
        visit,
    )
}

#[inline(always)]
pub(in crate::runtime) fn try_scan_for_each_in_time_range(
    manager: &SegmentManager,
    snapshot: Option<&SnapshotContext>,
    limit_bytes: usize,
    time_filter: Option<SealedTimeFilter<'_>>,
    mut visit: impl FnMut(&UnifiedEntity) -> bool,
) -> Result<(), StoreError> {
    try_scan_for_each_in_time_range_dyn(manager, snapshot, limit_bytes, time_filter, &mut visit)
}

fn try_scan_for_each_in_time_range_dyn(
    manager: &SegmentManager,
    snapshot: Option<&SnapshotContext>,
    limit_bytes: usize,
    time_filter: Option<SealedTimeFilter<'_>>,
    visit: &mut dyn FnMut(&UnifiedEntity) -> bool,
) -> Result<(), StoreError> {
    if time_filter.is_none() {
        if let Some(columns) = active_columns_for_manager(manager) {
            let needed: Vec<&str> = columns.iter().map(String::as_str).collect();
            return manager.try_scan_for_each_projected(snapshot, limit_bytes, &needed, visit);
        }
    }
    manager.try_scan_for_each_in_time_range(snapshot, limit_bytes, time_filter, visit)
}

pub(super) fn compute_required_columns(db: &RedDB, query: &TableQuery) -> Option<Vec<String>> {
    if !query_eligible_for_projected_decode(db, query) {
        return None;
    }
    let table_name = query.table.as_str();
    let table_alias = query.alias.as_deref();
    let projections = effective_table_projections(query);
    if projections.is_empty() || super::runtime_projections_use_document_path(&projections, query) {
        return None;
    }
    let mut columns = BTreeSet::new();
    if !collect_query_clause_columns(
        db,
        query,
        &projections,
        table_name,
        table_alias,
        &mut columns,
    ) {
        return None;
    }
    add_contract_and_envelope_columns(db, table_name, &mut columns);
    Some(columns.into_iter().collect())
}

fn query_eligible_for_projected_decode(db: &RedDB, query: &TableQuery) -> bool {
    if is_universal_query_source(&query.table)
        || !matches!(query.source, None | Some(TableSource::Name(_)))
        || query.has_expansion()
        || query.sessionize.is_some()
        || super::cluster_scatter_read_scoped(&query.table)
        || crate::runtime::function_budget::stored_function_active()
    {
        return false;
    }
    if let Some(contract) = db.collection_contract_arc(&query.table) {
        if !contract.declared_model.is_table() {
            return false;
        }
    }
    if let Some(plan) = crate::runtime::masking::active_plan_for_table(&query.table) {
        if plan.holds_documents() {
            return false;
        }
    }
    true
}

fn collect_query_clause_columns(
    db: &RedDB,
    query: &TableQuery,
    projections: &[Projection],
    table_name: &str,
    table_alias: Option<&str>,
    columns: &mut BTreeSet<String>,
) -> bool {
    for item in &query.select_items {
        match item {
            SelectItem::Wildcard => return false,
            SelectItem::Expr { expr, .. } => {
                if !collect_safe_expr(expr, table_name, table_alias, columns) {
                    return false;
                }
            }
        }
    }
    for projection in projections {
        if !collect_safe_projection(projection, table_name, table_alias, columns) {
            return false;
        }
    }
    let bound_filter = super::super::bound_table_filter(db, query);
    if let Some(ref filter) = bound_filter {
        if super::runtime_filter_uses_document_path(filter, query)
            || !collect_safe_filter(filter, table_name, table_alias, columns)
        {
            return false;
        }
    }
    if let Some(ref filter) = effective_table_filter(query) {
        if super::runtime_filter_uses_document_path(filter, query)
            || !collect_safe_filter(filter, table_name, table_alias, columns)
        {
            return false;
        }
    }
    if let Some(policy) = crate::runtime::masking::active_row_policy_for_table(table_name) {
        if super::runtime_filter_uses_document_path(&policy, query)
            || !collect_safe_filter(&policy, table_name, table_alias, columns)
        {
            return false;
        }
    }
    if let Some(ref where_expr) = query.where_expr {
        if !collect_safe_expr(where_expr, table_name, table_alias, columns) {
            return false;
        }
    }
    for order in &query.order_by {
        if let Some(ref expr) = order.expr {
            if !collect_safe_expr(expr, table_name, table_alias, columns) {
                return false;
            }
        } else if !collect_safe_field_ref(&order.field, table_name, table_alias, columns) {
            return false;
        }
    }
    for expr in effective_table_group_by_exprs(query) {
        if !collect_safe_expr(&expr, table_name, table_alias, columns) {
            return false;
        }
    }
    for expr in query
        .distinct_on
        .iter()
        .chain(query.grouping_sets.iter().flatten())
    {
        if !collect_safe_expr(expr, table_name, table_alias, columns) {
            return false;
        }
    }
    if let Some(ref having) = effective_table_having_filter(query) {
        if !collect_safe_filter(having, table_name, table_alias, columns) {
            return false;
        }
    }
    true
}

fn add_contract_and_envelope_columns(db: &RedDB, table_name: &str, columns: &mut BTreeSet<String>) {
    if let Some(contract) = db.collection_contract_arc(table_name) {
        if let Some(ref col) = contract.retention_column {
            columns.insert(col.clone());
        }
        if contract.retention_duration_ms.is_some() {
            if let Some(col) = crate::runtime::retention_filter::resolve_timestamp_column(&contract)
            {
                columns.insert(col);
            }
        }
        loop {
            let before = columns.len();
            let mut extra_deps = Vec::new();
            for declared in &contract.declared_columns {
                if let Some(ref generated) = declared.generated {
                    if columns
                        .iter()
                        .any(|col| col.eq_ignore_ascii_case(&declared.name))
                    {
                        extra_deps.extend(generated.dependencies().iter().cloned());
                    }
                }
            }
            columns.extend(extra_deps);
            if columns.len() == before {
                break;
            }
        }
    }
    let fallback_columns: Vec<_> = columns
        .iter()
        .filter_map(|name| {
            legacy_runtime_system_alias(name).or(match name.as_str() {
                "rcreated_at" => Some("created_at"),
                "rupdated_at" => Some("updated_at"),
                "rcollection" => Some("collection"),
                "rkind" => Some("kind"),
                _ => None,
            })
        })
        .collect();
    columns.extend(fallback_columns.into_iter().map(str::to_owned));
    columns.insert("tenant_id".to_string());
    columns.insert("tenant".to_string());
    if let Some(schema) = db
        .store()
        .get_collection(table_name)
        .and_then(|manager| manager.column_schema())
    {
        let mut canonical_extras = Vec::new();
        for stored_name in schema.iter() {
            if columns
                .iter()
                .any(|col| col != stored_name && col.eq_ignore_ascii_case(stored_name))
            {
                canonical_extras.push(stored_name.clone());
            }
        }
        columns.extend(canonical_extras);
    }
}

fn collect_safe_projection(
    projection: &Projection,
    table_name: &str,
    table_alias: Option<&str>,
    columns: &mut BTreeSet<String>,
) -> bool {
    match projection {
        Projection::All | Projection::Window { .. } => false,
        Projection::Column(col) | Projection::Alias(col, _) => {
            if col == "*" || col.ends_with(".*") {
                return false;
            }
            if col.starts_with("LIT:") {
                return true;
            }
            if let Some((head, tail)) = col.split_once('.') {
                if tail == "*" || tail.contains('.') {
                    return false;
                }
                if head.eq_ignore_ascii_case(table_name)
                    || table_alias.is_some_and(|alias| head.eq_ignore_ascii_case(alias))
                {
                    columns.insert(tail.to_owned());
                    return true;
                }
                return false;
            }
            columns.insert(col.clone());
            true
        }
        Projection::Field(field, _) => {
            collect_safe_field_ref(field, table_name, table_alias, columns)
        }
        Projection::Expression(filter, _) => {
            collect_safe_filter(filter, table_name, table_alias, columns)
        }
        Projection::Function(name, args) => {
            let bare = name.split_once(':').map_or(name.as_str(), |(f, _)| f);
            if bare == EXISTS_EXPR
                || bare == DOCUMENT_FIELD_EXPR
                || bare.eq_ignore_ascii_case("EXISTS")
            {
                return false;
            }
            args.iter()
                .all(|arg| collect_safe_projection(arg, table_name, table_alias, columns))
        }
    }
}

fn collect_safe_filter(
    filter: &Filter,
    table_name: &str,
    table_alias: Option<&str>,
    columns: &mut BTreeSet<String>,
) -> bool {
    match filter {
        Filter::Compare { field, .. }
        | Filter::IsNull(field)
        | Filter::IsNotNull(field)
        | Filter::In { field, .. }
        | Filter::Between { field, .. }
        | Filter::Like { field, .. }
        | Filter::StartsWith { field, .. }
        | Filter::EndsWith { field, .. }
        | Filter::Contains { field, .. } => {
            collect_safe_field_ref(field, table_name, table_alias, columns)
        }
        Filter::CompareFields { left, right, .. } => {
            collect_safe_field_ref(left, table_name, table_alias, columns)
                && collect_safe_field_ref(right, table_name, table_alias, columns)
        }
        Filter::CompareExpr { lhs, rhs, .. } => {
            collect_safe_expr(lhs, table_name, table_alias, columns)
                && collect_safe_expr(rhs, table_name, table_alias, columns)
        }
        Filter::And(left, right) | Filter::Or(left, right) => {
            collect_safe_filter(left, table_name, table_alias, columns)
                && collect_safe_filter(right, table_name, table_alias, columns)
        }
        Filter::Not(inner) => collect_safe_filter(inner, table_name, table_alias, columns),
    }
}

fn collect_safe_expr(
    expr: &Expr,
    table_name: &str,
    table_alias: Option<&str>,
    columns: &mut BTreeSet<String>,
) -> bool {
    match expr {
        Expr::Literal { .. } | Expr::Parameter { .. } => true,
        Expr::Column { field, .. } => {
            collect_safe_field_ref(field, table_name, table_alias, columns)
        }
        Expr::UnaryOp { operand, .. }
        | Expr::Cast { inner: operand, .. }
        | Expr::IsNull { operand, .. } => {
            collect_safe_expr(operand, table_name, table_alias, columns)
        }
        Expr::BinaryOp { lhs, rhs, .. } => {
            collect_safe_expr(lhs, table_name, table_alias, columns)
                && collect_safe_expr(rhs, table_name, table_alias, columns)
        }
        Expr::FunctionCall { name, args, .. } => {
            if name == EXISTS_EXPR
                || name == DOCUMENT_FIELD_EXPR
                || name.eq_ignore_ascii_case("EXISTS")
            {
                return false;
            }
            args.iter()
                .all(|arg| collect_safe_expr(arg, table_name, table_alias, columns))
        }
        Expr::Case {
            branches, else_, ..
        } => {
            branches.iter().all(|(cond, val)| {
                collect_safe_expr(cond, table_name, table_alias, columns)
                    && collect_safe_expr(val, table_name, table_alias, columns)
            }) && else_
                .as_deref()
                .is_none_or(|e| collect_safe_expr(e, table_name, table_alias, columns))
        }
        Expr::InList { target, values, .. } => {
            collect_safe_expr(target, table_name, table_alias, columns)
                && values
                    .iter()
                    .all(|v| collect_safe_expr(v, table_name, table_alias, columns))
        }
        Expr::Between {
            target, low, high, ..
        } => {
            collect_safe_expr(target, table_name, table_alias, columns)
                && collect_safe_expr(low, table_name, table_alias, columns)
                && collect_safe_expr(high, table_name, table_alias, columns)
        }
        Expr::Subquery { .. } | Expr::WindowFunctionCall { .. } => false,
    }
}

fn collect_safe_field_ref(
    field: &FieldRef,
    table_name: &str,
    table_alias: Option<&str>,
    columns: &mut BTreeSet<String>,
) -> bool {
    match field {
        FieldRef::TableColumn { table, column } => {
            if column == "*" || column.contains('.') {
                return false;
            }
            if table.is_empty()
                || table.eq_ignore_ascii_case(table_name)
                || table_alias.is_some_and(|alias| table.eq_ignore_ascii_case(alias))
            {
                columns.insert(column.clone());
                true
            } else {
                false
            }
        }
        FieldRef::NodeProperty { .. } | FieldRef::EdgeProperty { .. } | FieldRef::NodeId { .. } => {
            false
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::store::AuthStore;
    use crate::auth::{AuthConfig, Role, UserId};
    use crate::runtime::execution_context::{
        clear_current_auth_identity, set_anonymous_request, set_current_auth_principal,
    };
    use crate::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
    use crate::{RedDBOptions, RedDBRuntime};
    use reddb_rql::ast::QueryExpr;
    use reddb_types::Value;
    use std::sync::Arc;
    use std::time::Instant;
    fn without_projected_decode<R>(f: impl FnOnce() -> R) -> R {
        struct Reset(bool);
        impl Drop for Reset {
            fn drop(&mut self) {
                FORCE_FULL_DECODE_FOR_TEST.with(|flag| flag.set(self.0));
            }
        }
        let previous = FORCE_FULL_DECODE_FOR_TEST.with(|flag| flag.replace(true));
        let _reset = Reset(previous);
        f()
    }
    fn parse_table_query(sql: &str) -> TableQuery {
        let parsed = reddb_rql::parser::parse(sql).expect("").query;
        match parsed {
            QueryExpr::Table(query) => query,
            other => panic!("{other:?}"),
        }
    }
    fn exec(runtime: &RedDBRuntime, sql: &str) {
        runtime
            .execute_query(sql)
            .unwrap_or_else(|err| panic!("{sql} {err}"));
    }
    fn extract_column(
        result: &crate::runtime::RuntimeQueryResult,
        column: &str,
    ) -> Vec<Option<Value>> {
        result
            .result
            .records
            .iter()
            .map(|row| row.get(column).cloned())
            .collect()
    }
    #[test]
    fn projected_decode_preserves_legacy_order_by_inputs() {
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("");
        exec(
            &runtime,
            r#"CREATE TABLE evolving (seq INTEGER, "kind" TEXT, payload TEXT)"#,
        );
        exec(&runtime, "ALTER TABLE evolving ADD COLUMN red_kind TEXT");
        let query = parse_table_query(
            "SELECT seq AS n FROM evolving WHERE seq > 0 ORDER BY red_kind LIMIT 1",
        );
        let cols = compute_required_columns(&runtime.db(), &query).expect("");
        for required in ["seq", "red_kind", "kind"] {
            assert!(cols.iter().any(|c| c == required));
        }
        assert!(!cols.iter().any(|c| c == "payload"));
    }
    #[test]
    fn required_columns_covers_select_where_order_by_and_rejects_unsafe_shapes() {
        let runtime = RedDBRuntime::with_options(RedDBOptions::in_memory()).expect("");
        exec(
            &runtime,
            "CREATE TABLE msgs (message_id TEXT, thread_id TEXT, seq INTEGER, status TEXT, payload_json TEXT)",
        );
        exec(&runtime, "CREATE DOCUMENT docs");
        let db = runtime.db();
        let narrow = parse_table_query(
            "SELECT message_id FROM msgs WHERE thread_id = 't-1' AND status IS NOT NULL ORDER BY seq DESC",
        );
        let cols = compute_required_columns(&db, &narrow).expect("");
        assert!(cols.iter().any(|c| c == "message_id"));
        assert!(cols.iter().any(|c| c == "thread_id"));
        assert!(cols.iter().any(|c| c == "status"));
        assert!(cols.iter().any(|c| c == "seq"));
        assert!(!cols.iter().any(|c| c == "payload_json"));
        let star = parse_table_query("SELECT * FROM msgs WHERE thread_id = 't-1'");
        assert!(compute_required_columns(&db, &star).is_none());
        let doc_query = parse_table_query("SELECT title FROM docs WHERE status = 'ok'");
        assert!(compute_required_columns(&db, &doc_query).is_none());
        let exists_query = parse_table_query(
            "SELECT message_id FROM msgs WHERE EXISTS (SELECT 1 FROM msgs WHERE seq > 10)",
        );
        assert!(compute_required_columns(&db, &exists_query).is_none());
    }
    fn seed_paged_wide_messages(path: &std::path::Path) -> RedDBRuntime {
        let open = || {
            RedDBRuntime::with_options(
                RedDBOptions::persistent(path).with_bounded_disk_residency(true),
            )
            .expect("")
        };
        let payload =
            "{\"role\":\"assistant\",\"content\":\"0123456789abcdef_payload_chunk\"}".repeat(140);
        assert!(payload.len() >= 8192);
        {
            let seed = open();
            exec(
                &seed,
                "CREATE TABLE orchestration_v2_projection_messages (\
                    message_id TEXT, \
                    thread_id TEXT, \
                    seq INTEGER, \
                    status TEXT, \
                    payload_json TEXT\
                )",
            );
            exec(
                &seed,
                "CREATE INDEX idx_msgs_thread ON orchestration_v2_projection_messages (thread_id) USING HASH",
            );
            for batch in 0..50usize {
                let mut values = Vec::with_capacity(100);
                for offset in 0..100usize {
                    let row_idx = batch * 100 + offset;
                    let thread = if row_idx % 5 == 0 {
                        "thread-hot"
                    } else {
                        "thread-cold"
                    };
                    let status = if row_idx % 10 == 0 { "NULL" } else { "'ready'" };
                    values.push(format!(
                        "('msg-{row_idx:06}', '{thread}', {row_idx}, {status}, '{payload}')"
                    ));
                }
                exec(
                    &seed,
                    &format!(
                        "INSERT INTO orchestration_v2_projection_messages \
                         (message_id, thread_id, seq, status, payload_json) VALUES {}",
                        values.join(", ")
                    ),
                );
            }
            seed.checkpoint().expect("");
        }
        let runtime = open();
        exec(&runtime, "SET CONFIG runtime.result_cache.enabled = false");
        assert!(runtime
            .db()
            .store()
            .get_collection("orchestration_v2_projection_messages")
            .expect("")
            .has_backing());
        runtime
    }
    fn verify_mvcc_uncommitted_parity(runtime: &RedDBRuntime) {
        let run_conn = |conn_id: u64, sql: &str| {
            set_current_connection_id(91_000 + conn_id);
            let res = runtime.execute_query(sql);
            clear_current_connection_id();
            res.unwrap_or_else(|e| panic!("{conn_id} {sql} {e}"))
        };
        run_conn(1, "BEGIN");
        run_conn(
            1,
            "UPDATE orchestration_v2_projection_messages SET message_id = 'msg-updated-0' WHERE seq = 0",
        );
        run_conn(
            1,
            "DELETE FROM orchestration_v2_projection_messages WHERE seq = 5",
        );
        let mvcc_sql = "SELECT message_id FROM orchestration_v2_projection_messages \
             WHERE thread_id = 'thread-hot' AND seq <= 15 ORDER BY seq ASC";
        let conn1_proj = run_conn(1, mvcc_sql);
        let conn1_full = without_projected_decode(|| run_conn(1, mvcc_sql));
        assert_eq!(
            extract_column(&conn1_proj, "message_id"),
            extract_column(&conn1_full, "message_id")
        );
        assert_eq!(
            extract_column(&conn1_proj, "message_id"),
            vec![
                Some(Value::text("msg-updated-0")),
                Some(Value::text("msg-000010")),
                Some(Value::text("msg-000015")),
            ]
        );
        let conn2_proj = run_conn(2, mvcc_sql);
        let conn2_full = without_projected_decode(|| run_conn(2, mvcc_sql));
        assert_eq!(
            extract_column(&conn2_proj, "message_id"),
            extract_column(&conn2_full, "message_id")
        );
        assert_eq!(
            extract_column(&conn2_proj, "message_id"),
            vec![
                Some(Value::text("msg-000000")),
                Some(Value::text("msg-000005")),
                Some(Value::text("msg-000010")),
                Some(Value::text("msg-000015")),
            ]
        );
        run_conn(1, "ROLLBACK");
        let after_rollback = run_conn(1, mvcc_sql);
        assert_eq!(
            extract_column(&after_rollback, "message_id"),
            extract_column(&conn2_full, "message_id")
        );
    }
    #[test]
    fn paged_narrow_select_matches_full_decode_and_skips_zstd_decompression() {
        let dir = tempfile::tempdir().expect("");
        let path = dir.path().join("projected_messages.rdb");
        let runtime = seed_paged_wide_messages(&path);
        let queries = [
            "SELECT message_id FROM orchestration_v2_projection_messages WHERE thread_id = 'thread-hot'",
            "SELECT message_id FROM orchestration_v2_projection_messages WHERE thread_id = 'thread-hot' AND status IS NOT NULL ORDER BY seq DESC",
            "SELECT message_id FROM orchestration_v2_projection_messages WHERE thread_id = 'thread-hot' AND status IS NULL ORDER BY seq ASC",
            "SELECT message_id FROM orchestration_v2_projection_messages WHERE seq >= 4900 ORDER BY seq DESC",
        ];
        for sql in queries {
            let projected = runtime
                .execute_query(sql)
                .unwrap_or_else(|e| panic!("{sql} {e}"));
            let full = without_projected_decode(|| {
                runtime
                    .execute_query(sql)
                    .unwrap_or_else(|e| panic!("{sql} {e}"))
            });
            assert_eq!(
                extract_column(&projected, "message_id"),
                extract_column(&full, "message_id")
            );
            assert!(!projected.result.records.is_empty());
        }
        let narrow_sql =
            "SELECT message_id FROM orchestration_v2_projection_messages WHERE thread_id = 'thread-hot'";
        let wide_sql =
            "SELECT message_id, payload_json FROM orchestration_v2_projection_messages WHERE thread_id = 'thread-hot'";
        let t_narrow_start = Instant::now();
        let (narrow_res, narrow_alloc) =
            crate::storage::no_malloc_hot_paths::measure_allocations(|| {
                runtime.execute_query(narrow_sql)
            });
        let narrow_ms = t_narrow_start.elapsed().as_secs_f64() * 1000.0;
        let narrow_res = narrow_res.expect("");
        let t_wide_start = Instant::now();
        let (wide_res, wide_alloc) =
            crate::storage::no_malloc_hot_paths::measure_allocations(|| {
                runtime.execute_query(wide_sql)
            });
        let wide_ms = t_wide_start.elapsed().as_secs_f64() * 1000.0;
        let wide_res = wide_res.expect("");
        assert_eq!(narrow_res.result.records.len(), 1000);
        assert_eq!(
            extract_column(&narrow_res, "message_id"),
            extract_column(&wide_res, "message_id")
        );
        eprintln!(
            "projected_decode 5k-row (1k hot hits, 8.5 KiB Zstd payload): narrow={narrow_ms:.2}ms ({} B alloc) vs wide={wide_ms:.2}ms ({} B alloc)",
            narrow_alloc.allocated_bytes, wide_alloc.allocated_bytes
        );
        assert!(narrow_alloc.allocated_bytes * 2 < wide_alloc.allocated_bytes);
        verify_mvcc_uncommitted_parity(&runtime);
    }
    #[test]
    fn paged_projected_decode_preserves_rls_and_column_masking() {
        let dir = tempfile::tempdir().expect("");
        let path = dir.path().join("projected_rls_masking.rdb");
        let auth = Arc::new(AuthStore::new(AuthConfig::default()));
        auth.bootstrap("admin", "admin-pw").expect("");
        auth.set_enforcement_mode(crate::auth::enforcement_mode::PolicyEnforcementMode::LegacyRbac);
        auth.create_user("analyst", "analyst-pw", Role::Read)
            .expect("");
        let as_role = |username: &str, role: Role, f: &dyn Fn()| {
            struct Guard;
            impl Drop for Guard {
                fn drop(&mut self) {
                    clear_current_auth_identity();
                    set_anonymous_request(false);
                }
            }
            let _guard = Guard;
            set_anonymous_request(false);
            set_current_auth_principal(UserId::platform(username), role);
            f();
        };
        let open_with_auth = || {
            let rt = RedDBRuntime::with_options(
                RedDBOptions::persistent(&path).with_bounded_disk_residency(true),
            )
            .expect("");
            rt.set_auth_store(Arc::clone(&auth));
            rt
        };
        let wide_payload = "{\"secret\":\"not_selected_payload\"}".repeat(300);
        {
            let seed = open_with_auth();
            as_role("admin", Role::Admin, &|| {
                exec(
                    &seed,
                    "CREATE TABLE sec_msgs (\
                        id INT PRIMARY KEY, \
                        thread_id TEXT, \
                        owner TEXT, \
                        email TEXT MASKED WITH EMAIL, \
                        payload_json TEXT\
                    )",
                );
                exec(
                    &seed,
                    "CREATE INDEX idx_sec_thread ON sec_msgs (thread_id) USING HASH",
                );
                exec(
                    &seed,
                    &format!(
                        "INSERT INTO sec_msgs (id, thread_id, owner, email, payload_json) VALUES \
                         (1, 't-1', 'analyst', 'alice@example.com', '{wide_payload}'), \
                         (2, 't-1', 'boss', 'boss@example.com', '{wide_payload}'), \
                         (3, 't-1', 'analyst', 'boss@example.com', '{wide_payload}')"
                    ),
                );
                exec(&seed, "ALTER TABLE sec_msgs ENABLE ROW LEVEL SECURITY");
                exec(
                    &seed,
                    "CREATE POLICY own_rows ON sec_msgs USING (owner = 'analyst' AND email <> 'boss@example.com')",
                );
            });
            seed.checkpoint().expect("");
        }
        let runtime = open_with_auth();
        as_role("admin", Role::Admin, &|| {
            exec(&runtime, "SET CONFIG runtime.result_cache.enabled = false");
        });
        assert!(runtime
            .db()
            .store()
            .get_collection("sec_msgs")
            .expect("")
            .has_backing());
        as_role("analyst", Role::Read, &|| {
            let sql = "SELECT id, email FROM sec_msgs WHERE thread_id = 't-1'";
            let projected = runtime.exec(sql);
            let full = without_projected_decode(|| runtime.exec(sql));
            assert_eq!(projected.result.records.len(), 1);
            assert_eq!(
                extract_column(&projected, "id"),
                extract_column(&full, "id")
            );
            assert_eq!(
                extract_column(&projected, "email"),
                extract_column(&full, "email")
            );
            assert_ne!(
                projected.result.records[0].get("email"),
                Some(&Value::text("alice@example.com"))
            );
        });
    }
    #[test]
    fn optimizer_index_hint_preserves_projected_decode_and_fast_point_lookup_projects_wide_rows() {
        let dir = tempfile::tempdir().expect("invariant: tempdir");
        let path = dir.path().join("hint_and_fast_proj.rdb");
        let wide_payload = "{\"chunk\":\"0123456789abcdef\"}".repeat(4_096);
        {
            let seed = RedDBRuntime::with_options(
                RedDBOptions::persistent(&path).with_bounded_disk_residency(true),
            )
            .expect("invariant: open seed runtime");
            exec(
                &seed,
                "CREATE TABLE wide_threads (\
                    id TEXT PRIMARY KEY, \
                    group_id TEXT, \
                    title TEXT, \
                    payload_json TEXT\
                )",
            );
            exec(
                &seed,
                "CREATE INDEX idx_wt_group ON wide_threads (group_id) USING HASH",
            );
            for idx in 0..16 {
                seed.execute_query_with_params(
                    "INSERT INTO wide_threads (id, group_id, title, payload_json) VALUES ($1, $2, $3, $4)",
                    &[
                        Value::text(format!("thread-{idx:02}")),
                        Value::text(if idx < 12 { "hot-group" } else { "small-group" }),
                        Value::text(format!("Title {idx}")),
                        Value::text(wide_payload.clone()),
                    ],
                )
                .expect("invariant: insert wide thread");
            }
            seed.checkpoint()
                .expect("invariant: checkpoint wide_threads");
        }
        let runtime = RedDBRuntime::with_options(
            RedDBOptions::persistent(&path).with_bounded_disk_residency(true),
        )
        .expect("invariant: reopen runtime");
        exec(&runtime, "SET CONFIG runtime.result_cache.enabled = false");
        let parsed = reddb_rql::modes::parse_multi(
            "SELECT id, title FROM wide_threads WHERE group_id = 'hot-group'",
        )
        .expect("invariant: parse sql");
        let planned = crate::storage::query::planner::QueryPlanner::new()
            .plan(parsed)
            .optimized;
        let reddb_rql::ast::QueryExpr::Table(mut planned_tq) = planned else {
            panic!("expected TableQuery");
        };
        assert!(
            planned_tq
                .expand
                .as_ref()
                .is_some_and(|expand| expand.index_hint.is_some() && !expand.has_expansion()),
            "planner attaches index_hint without expansion"
        );
        let db = runtime.db();
        let cols = compute_required_columns(&db, &planned_tq)
            .expect("index_hint alone must remain eligible for projected decode");
        assert!(cols.iter().any(|c| c == "id"));
        assert!(cols.iter().any(|c| c == "title"));
        assert!(cols.iter().any(|c| c == "group_id"));
        assert!(!cols.iter().any(|c| c == "payload_json"));
        planned_tq.expand.as_mut().expect("expand").graph = true;
        assert!(
            compute_required_columns(&db, &planned_tq).is_none(),
            "graph expansion must opt out of projected decode"
        );
        planned_tq.expand.as_mut().expect("expand").graph = false;
        planned_tq.expand.as_mut().expect("expand").cross_refs = true;
        assert!(
            compute_required_columns(&db, &planned_tq).is_none(),
            "cross_refs expansion must opt out of projected decode"
        );
        let pk_sql = "SELECT id, title FROM wide_threads WHERE id = $1";
        let pk_proj = runtime
            .execute_query_with_params(pk_sql, &[Value::text("thread-05")])
            .expect("invariant: narrow pk lookup");
        let pk_full = runtime
            .execute_query_with_params(
                "SELECT id, title, payload_json FROM wide_threads WHERE id = $1",
                &[Value::text("thread-05")],
            )
            .expect("invariant: full pk lookup");
        assert_eq!(pk_proj.result.records.len(), 1);
        assert_eq!(
            pk_proj.result.records[0].get("title"),
            Some(&Value::text("Title 5"))
        );
        assert_eq!(
            pk_full.result.records[0].get("payload_json"),
            Some(&Value::text(wide_payload))
        );
        let fk_sql = "SELECT id, title FROM wide_threads WHERE group_id = $1";
        let fk_proj = runtime
            .execute_query_with_params(fk_sql, &[Value::text("hot-group")])
            .expect("invariant: narrow multi-row fk lookup");
        let fk_full = without_projected_decode(|| {
            runtime
                .execute_query_with_params(fk_sql, &[Value::text("hot-group")])
                .expect("invariant: full fk lookup")
        });
        assert_eq!(fk_proj.result.records.len(), 12);
        let mut proj_titles: Vec<_> = fk_proj
            .result
            .records
            .iter()
            .map(|r| (r.get("id").cloned(), r.get("title").cloned()))
            .collect();
        let mut full_titles: Vec<_> = fk_full
            .result
            .records
            .iter()
            .map(|r| (r.get("id").cloned(), r.get("title").cloned()))
            .collect();
        proj_titles.sort_by_key(|pair| format!("{pair:?}"));
        full_titles.sort_by_key(|pair| format!("{pair:?}"));
        assert_eq!(proj_titles, full_titles);
        for limit in [1usize, 3] {
            let lim_sql =
                format!("SELECT id, title FROM wide_threads WHERE group_id = $1 LIMIT {limit}");
            let lim_res = runtime
                .execute_query_with_params(&lim_sql, &[Value::text("hot-group")])
                .expect("invariant: bounded limit fk lookup");
            assert_eq!(lim_res.result.records.len(), limit);
            for rec in &lim_res.result.records {
                let pair = (rec.get("id").cloned(), rec.get("title").cloned());
                assert!(
                    full_titles.contains(&pair),
                    "returned row {pair:?} must belong to hot-group"
                );
            }
        }
    }
    #[test]
    fn unfiltered_scan_and_top_k_use_projected_decode_and_skip_unselected_payloads() {
        let dir = tempfile::tempdir().expect("invariant: tempdir");
        let path = dir.path().join("projected_unfiltered_topk.rdb");
        let runtime = seed_paged_wide_messages(&path);

        let queries = [
            "SELECT message_id FROM orchestration_v2_projection_messages LIMIT 50 OFFSET 10",
            "SELECT message_id FROM orchestration_v2_projection_messages ORDER BY seq DESC LIMIT 20",
            "SELECT message_id, status FROM orchestration_v2_projection_messages ORDER BY seq ASC LIMIT 15 OFFSET 5",
            "SELECT message_id AS mid FROM orchestration_v2_projection_messages ORDER BY seq DESC LIMIT 10",
        ];
        for sql in queries {
            let projected = runtime
                .execute_query(sql)
                .unwrap_or_else(|e| panic!("{sql} {e}"));
            let full = without_projected_decode(|| {
                runtime
                    .execute_query(sql)
                    .unwrap_or_else(|e| panic!("{sql} {e}"))
            });
            let col = if sql.contains("AS mid") {
                "mid"
            } else {
                "message_id"
            };
            assert_eq!(extract_column(&projected, col), extract_column(&full, col));
            assert!(!projected.result.records.is_empty());
        }

        let narrow_topk_sql =
            "SELECT message_id FROM orchestration_v2_projection_messages ORDER BY seq DESC LIMIT 20";
        let wide_topk_sql = "SELECT message_id, payload_json FROM orchestration_v2_projection_messages ORDER BY seq DESC LIMIT 20";
        let (narrow_topk, narrow_topk_alloc) =
            crate::storage::no_malloc_hot_paths::measure_allocations(|| {
                runtime.execute_query(narrow_topk_sql)
            });
        let narrow_topk = narrow_topk.expect("invariant: narrow top-k succeeds");
        let (wide_topk, wide_topk_alloc) =
            crate::storage::no_malloc_hot_paths::measure_allocations(|| {
                runtime.execute_query(wide_topk_sql)
            });
        let wide_topk = wide_topk.expect("invariant: wide top-k succeeds");
        assert_eq!(narrow_topk.result.records.len(), 20);
        assert_eq!(
            extract_column(&narrow_topk, "message_id"),
            extract_column(&wide_topk, "message_id")
        );
        assert!(
            narrow_topk_alloc.allocated_bytes * 2 < wide_topk_alloc.allocated_bytes,
            "narrow top-k ({}) should allocate much less than wide top-k ({})",
            narrow_topk_alloc.allocated_bytes,
            wide_topk_alloc.allocated_bytes
        );

        let narrow_scan_sql =
            "SELECT message_id FROM orchestration_v2_projection_messages LIMIT 250";
        let wide_scan_sql =
            "SELECT message_id, payload_json FROM orchestration_v2_projection_messages LIMIT 250";
        let (narrow_scan, narrow_scan_alloc) =
            crate::storage::no_malloc_hot_paths::measure_allocations(|| {
                runtime.execute_query(narrow_scan_sql)
            });
        let narrow_scan = narrow_scan.expect("invariant: narrow unfiltered scan succeeds");
        let (wide_scan, wide_scan_alloc) =
            crate::storage::no_malloc_hot_paths::measure_allocations(|| {
                runtime.execute_query(wide_scan_sql)
            });
        let wide_scan = wide_scan.expect("invariant: wide unfiltered scan succeeds");
        assert_eq!(narrow_scan.result.records.len(), 250);
        assert_eq!(
            extract_column(&narrow_scan, "message_id"),
            extract_column(&wide_scan, "message_id")
        );
        assert!(
            narrow_scan_alloc.allocated_bytes * 2 < wide_scan_alloc.allocated_bytes,
            "narrow unfiltered scan ({}) should allocate much less than wide scan ({})",
            narrow_scan_alloc.allocated_bytes,
            wide_scan_alloc.allocated_bytes
        );
    }
    #[test]
    fn unfiltered_projected_decode_preserves_rls_and_masking() {
        let dir = tempfile::tempdir().expect("invariant: tempdir");
        let path = dir.path().join("projected_unfiltered_rls_masking.rdb");
        let auth = Arc::new(AuthStore::new(AuthConfig::default()));
        auth.bootstrap("admin", "admin-pw")
            .expect("invariant: bootstrap admin");
        auth.set_enforcement_mode(crate::auth::enforcement_mode::PolicyEnforcementMode::LegacyRbac);
        auth.create_user("analyst", "analyst-pw", Role::Read)
            .expect("invariant: create analyst");
        let as_role = |username: &str, role: Role, f: &dyn Fn()| {
            struct Guard;
            impl Drop for Guard {
                fn drop(&mut self) {
                    clear_current_auth_identity();
                    set_anonymous_request(false);
                }
            }
            let _guard = Guard;
            set_anonymous_request(false);
            set_current_auth_principal(UserId::platform(username), role);
            f();
        };
        let open_with_auth = || {
            let rt = RedDBRuntime::with_options(
                RedDBOptions::persistent(&path).with_bounded_disk_residency(true),
            )
            .expect("invariant: open runtime");
            rt.set_auth_store(Arc::clone(&auth));
            rt
        };
        let wide_payload = "{\"secret\":\"unselected_blob\"}".repeat(300);
        {
            let seed = open_with_auth();
            as_role("admin", Role::Admin, &|| {
                exec(
                    &seed,
                    "CREATE TABLE sec_unfiltered (\
                        id INT PRIMARY KEY, \
                        owner TEXT, \
                        email TEXT MASKED WITH EMAIL, \
                        payload_json TEXT\
                    )",
                );
                exec(
                    &seed,
                    &format!(
                        "INSERT INTO sec_unfiltered (id, owner, email, payload_json) VALUES \
                         (1, 'analyst', 'alice@example.com', '{wide_payload}'), \
                         (2, 'boss', 'boss@example.com', '{wide_payload}'), \
                         (3, 'analyst', 'carol@example.com', '{wide_payload}'), \
                         (4, 'analyst', 'boss@example.com', '{wide_payload}')"
                    ),
                );
                exec(
                    &seed,
                    "ALTER TABLE sec_unfiltered ENABLE ROW LEVEL SECURITY",
                );
                exec(
                    &seed,
                    "CREATE POLICY own_rows ON sec_unfiltered USING (owner = 'analyst' AND email <> 'boss@example.com')",
                );
            });
            seed.checkpoint().expect("invariant: checkpoint");
        }
        let runtime = open_with_auth();
        as_role("admin", Role::Admin, &|| {
            exec(&runtime, "SET CONFIG runtime.result_cache.enabled = false");
        });
        as_role("analyst", Role::Read, &|| {
            for sql in [
                "SELECT id, email FROM sec_unfiltered ORDER BY id ASC",
                "SELECT id, email FROM sec_unfiltered ORDER BY id DESC LIMIT 1",
                "SELECT id, email FROM sec_unfiltered LIMIT 10",
            ] {
                let projected = runtime.exec(sql);
                let full = without_projected_decode(|| runtime.exec(sql));
                assert_eq!(
                    extract_column(&projected, "id"),
                    extract_column(&full, "id"),
                    "id mismatch for {sql}"
                );
                assert_eq!(
                    extract_column(&projected, "email"),
                    extract_column(&full, "email"),
                    "email mismatch for {sql}"
                );
                assert!(!projected.result.records.is_empty());
                for rec in &projected.result.records {
                    assert_ne!(rec.get("email"), Some(&Value::text("alice@example.com")));
                    assert_ne!(rec.get("email"), Some(&Value::text("carol@example.com")));
                }
            }
        });
    }
}
