//! DML UPDATE analysis helpers (column-reference detection, ordering, dedupe,
//! CDC item kind) extracted from `impl_dml`.
//!
//! Behaviour-preserving move (issue #1633); `pub(super)` visibility keeps the
//! sibling `impl_dml` call sites unchanged.

use super::record_search::runtime_any_record_from_entity_ref;
use super::*;
use reddb_rql::ast::Expr;

pub(super) fn expr_references_update_column(
    expr: &Expr,
    table_name: &str,
    target_column: &str,
) -> bool {
    match expr {
        Expr::Literal { .. } | Expr::Parameter { .. } | Expr::Subquery { .. } => false,
        Expr::Column { field, .. } => {
            field_ref_matches_update_column(field, table_name, target_column)
        }
        Expr::BinaryOp { lhs, rhs, .. } => {
            expr_references_update_column(lhs, table_name, target_column)
                || expr_references_update_column(rhs, table_name, target_column)
        }
        Expr::UnaryOp { operand, .. } | Expr::Cast { inner: operand, .. } => {
            expr_references_update_column(operand, table_name, target_column)
        }
        Expr::FunctionCall { args, .. } => args
            .iter()
            .any(|arg| expr_references_update_column(arg, table_name, target_column)),
        Expr::Case {
            branches, else_, ..
        } => {
            branches.iter().any(|(cond, value)| {
                expr_references_update_column(cond, table_name, target_column)
                    || expr_references_update_column(value, table_name, target_column)
            }) || else_
                .as_deref()
                .is_some_and(|expr| expr_references_update_column(expr, table_name, target_column))
        }
        Expr::IsNull { operand, .. } => {
            expr_references_update_column(operand, table_name, target_column)
        }
        Expr::InList { target, values, .. } => {
            expr_references_update_column(target, table_name, target_column)
                || values
                    .iter()
                    .any(|value| expr_references_update_column(value, table_name, target_column))
        }
        Expr::Between {
            target, low, high, ..
        } => {
            expr_references_update_column(target, table_name, target_column)
                || expr_references_update_column(low, table_name, target_column)
                || expr_references_update_column(high, table_name, target_column)
        }
        Expr::WindowFunctionCall { args, window, .. } => {
            args.iter()
                .any(|arg| expr_references_update_column(arg, table_name, target_column))
                || window
                    .partition_by
                    .iter()
                    .any(|e| expr_references_update_column(e, table_name, target_column))
                || window
                    .order_by
                    .iter()
                    .any(|o| expr_references_update_column(&o.expr, table_name, target_column))
        }
    }
}

pub(super) fn field_ref_matches_update_column(
    field: &FieldRef,
    table_name: &str,
    target_column: &str,
) -> bool {
    match field {
        FieldRef::TableColumn { table, column } => {
            column.eq_ignore_ascii_case(target_column)
                && (table.is_empty() || table.eq_ignore_ascii_case(table_name))
        }
        FieldRef::NodeProperty { .. } | FieldRef::EdgeProperty { .. } | FieldRef::NodeId { .. } => {
            false
        }
    }
}

/// Reads the rows an UPDATE changes, each in its latest committed version.
///
/// A compound assignment (`n = n + 1`) folds the pre-image value into the
/// written row, so the pre-image MUST be the LATEST COMMITTED version, read
/// while the per-row RMW locks are held: every earlier same-row writer has
/// already committed. Two failure modes must both be avoided:
///   * `get_table_row_by_logical_id` returns whichever physical version
///     currently carries `xmax == 0`, which under concurrent same-row
///     writes can be another transaction's still-uncommitted version —
///     folding a later-aborted write into committed state (dirty read).
///   * the pinned *statement* snapshot was captured before this statement
///     acquired the RMW lock, so it can miss a value a peer committed in
///     the meantime — every concurrent increment then reads the same stale
///     pre-image and overwrites its predecessor (lost update).
///
/// A snapshot taken under the locks, paired with this connection's own
/// in-flight xids, threads both: it sees the freshest committed version (no
/// lost update) and this transaction's own writes, while hiding every other
/// transaction's uncommitted version (no dirty read).
///
/// Every row this statement changed holds an xid until the statement ends, so
/// a snapshot costs as much as the rows changed so far. One snapshot therefore
/// serves all rows whose version nobody has replaced; no later snapshot could
/// choose another one for them. Any other row gets a snapshot of its own,
/// because a transaction can have committed since.
pub(super) struct UpdatePreImages<'a> {
    runtime: &'a RedDBRuntime,
    table: &'a str,
    store: Arc<crate::storage::unified::UnifiedStore>,
    shared: Option<crate::runtime::table_row_mvcc_resolver::TableRowMvccReadResolver>,
}

#[cfg(test)]
thread_local! {
    /// Snapshots this thread took to read the rows of its UPDATEs.
    static PRE_IMAGE_SNAPSHOTS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

impl<'a> UpdatePreImages<'a> {
    /// The caller holds the RMW locks of every row it will read.
    pub(super) fn under_row_locks(runtime: &'a RedDBRuntime, table: &'a str) -> RedDBResult<Self> {
        Ok(Self {
            runtime,
            table,
            store: runtime.inner.db.snapshot().store(),
            shared: Self::latest_committed(runtime)?,
        })
    }

    /// `None` without a statement snapshot.
    fn latest_committed(
        runtime: &RedDBRuntime,
    ) -> RedDBResult<Option<crate::runtime::table_row_mvcc_resolver::TableRowMvccReadResolver>>
    {
        let Some(base) = crate::runtime::impl_core::capture_current_snapshot() else {
            return Ok(None);
        };
        #[cfg(test)]
        PRE_IMAGE_SNAPSHOTS.with(|count| count.set(count.get() + 1));
        let snapshot = base.manager.fresh_read_snapshot();
        let ctx = crate::runtime::impl_core::SnapshotContext {
            branch: runtime.vcs_branch_read_view(&snapshot, None)?,
            snapshot,
            manager: Arc::clone(&base.manager),
            own_xids: base.own_xids.clone(),
            requires_index_fallback: true,
            hidden_writers_only: false,
            serializable_reader: base.serializable_reader,
        };
        Ok(Some(
            crate::runtime::table_row_mvcc_resolver::TableRowMvccReadResolver::captured(Some(ctx)),
        ))
    }

    /// `selected` is the physical version that the statement chose as its target.
    pub(super) fn read(
        &self,
        logical_id: EntityId,
        selected: EntityId,
    ) -> RedDBResult<Option<UnifiedEntity>> {
        if let Some(shared) = &self.shared {
            let seen = shared.try_resolve_version(&self.store, self.table, selected, logical_id)?;
            if let Some(entity) = seen {
                if entity.xmax == 0 && entity.branch_version().is_none() {
                    return Ok(Some(entity));
                }
            }
            if let Some(fresh) = Self::latest_committed(self.runtime)? {
                if let Some(entity) =
                    fresh.try_resolve_version(&self.store, self.table, selected, logical_id)?
                {
                    return Ok(Some(entity));
                }
            }
        } else if let Some(entity) = self
            .store
            .try_get_table_row_by_logical_id(self.table, logical_id)?
        {
            return Ok(Some(entity));
        }
        // Not a row: a node or an edge. In a graph that keeps old versions each
        // change stores one under a new number, and `logical_id` stays the
        // number of the first, which is closed.
        Ok(self
            .store
            .try_get(self.table, selected, usize::MAX)?
            .filter(|entity| !matches!(entity.kind, EntityKind::TableRow { .. })))
    }
}

/// The rows that the running statement of a transaction can see. An `UPDATE`
/// that computes its values chooses its rows with a newer snapshot, to work on
/// the last committed version. A row that nobody had stored when the
/// transaction took its own snapshot stays as it is (B-1043).
pub(super) struct RowsOfTransaction<'a> {
    table: &'a str,
    store: Arc<crate::storage::unified::UnifiedStore>,
    seen: crate::runtime::table_row_mvcc_resolver::TableRowMvccReadResolver,
}

impl<'a> RowsOfTransaction<'a> {
    /// `None` outside of a transaction, and in one that works on a branch.
    pub(super) fn of(runtime: &RedDBRuntime, table: &'a str) -> Option<Self> {
        runtime.current_xid()?;
        let mut context = crate::runtime::impl_core::capture_current_snapshot()
            .filter(|context| context.branch.is_none())?;
        // The UPDATE itself notes what it reads.
        context.serializable_reader = None;
        Some(Self {
            table,
            store: runtime.inner.db.snapshot().store(),
            seen: crate::runtime::table_row_mvcc_resolver::TableRowMvccReadResolver::captured(
                Some(context),
            ),
        })
    }

    /// Whether the row of `version`, its last committed one, was not there yet.
    pub(super) fn came_later(&self, version: &UnifiedEntity) -> RedDBResult<bool> {
        if self.seen.resolve_candidate(version).is_some() {
            return Ok(false);
        }
        // Somebody has changed the row since then, or stored it. The first
        // version of a row has the number of the row. It is only removed when
        // no open transaction is older than its successor.
        let row = version.logical_id();
        let Some(mut first) = self.store.try_get(self.table, row, usize::MAX)? else {
            return Ok(false);
        };
        first.set_xmax(0);
        if self.seen.resolve_candidate(&first).is_some() {
            return Ok(false);
        }
        // A short UPDATE can have written over the first version.
        Ok(self
            .seen
            .try_resolve_logical_id(&self.store, self.table, row)?
            .is_none())
    }
}

pub(super) fn update_cdc_item_kind(
    runtime: &RedDBRuntime,
    collection: &str,
    entity: &UnifiedEntity,
) -> &'static str {
    match &entity.data {
        EntityData::Node(_) => return "node",
        EntityData::Edge(_) => return "edge",
        _ => {}
    }

    match runtime
        .db()
        .collection_contract_arc(collection)
        .map(|contract| contract.declared_model)
    {
        Some(crate::catalog::CollectionModel::Document) => "document",
        Some(crate::catalog::CollectionModel::KV)
        | Some(crate::catalog::CollectionModel::VAULT) => "kv",
        _ => "row",
    }
}

/// Keep the top `k` items under `cmp` without a full sort when it pays off.
/// Output is **bit-identical** to `items.sort_by(cmp); items.truncate(k)` for
/// any input: the small-`n` branch is exactly that stable sort, and the
/// quickselect branch appends the original index as the final tie-break so the
/// unstable partition/sort reproduces the stable sort's first `k` elements,
/// preserving `cmp`'s own tie-breaks and NaN/None handling. Mirrors
/// `join_filter::ordering::top_k_records_by_order_by_with_db`.
fn partial_top_k<T: Clone>(items: &mut Vec<T>, k: usize, cmp: impl Fn(&T, &T) -> Ordering) {
    let n = items.len();
    if k == 0 {
        items.clear();
        return;
    }
    if n <= k.saturating_mul(2) {
        items.sort_by(|a, b| cmp(a, b));
        items.truncate(k);
        return;
    }
    let mut idxs: Vec<usize> = (0..n).collect();
    idxs.select_nth_unstable_by(k - 1, |&a, &b| {
        cmp(&items[a], &items[b]).then_with(|| a.cmp(&b))
    });
    idxs.truncate(k);
    idxs.sort_by(|&a, &b| cmp(&items[a], &items[b]).then_with(|| a.cmp(&b)));
    let orig = std::mem::take(items);
    *items = idxs.into_iter().map(|i| orig[i].clone()).collect();
}

pub(super) fn ordered_update_target_ids(
    manager: &Arc<crate::storage::SegmentManager>,
    stored: &super::record_search::StoredRows,
    entity_ids: &[EntityId],
    order_by: &[OrderByClause],
    limit: Option<usize>,
) -> RedDBResult<Vec<EntityId>> {
    #[derive(Clone)]
    struct Target {
        id: EntityId,
        logical_id: EntityId,
        key_offset: usize,
    }
    let key_count = entity_ids
        .len()
        .checked_mul(order_by.len())
        .ok_or_else(|| {
            RedDBError::Query("UPDATE ordering key count exceeds addressable memory".into())
        })?;
    let mut keys = Vec::with_capacity(key_count);
    let mut targets = Vec::with_capacity(entity_ids.len());
    let mut budget_failure = None;
    // A virtual column was replaced by its expression.
    let computes = order_by.iter().any(|clause| clause.expr.is_some());
    manager.try_for_each_id(entity_ids, usize::MAX, |_, entity| {
        if let Err(error) = super::query_budget::charge(1) {
            budget_failure = Some(error);
            return false;
        }
        // Borrowed resident visitors retain the compact positional row. Restore
        // names on one temporary row, as the previous owned batch read did.
        let mut restored;
        let entity = match &entity.data {
            EntityData::Row(row) if row.named.is_none() && row.schema.is_none() => {
                restored = entity.clone();
                manager.restore_owned_row_schemas(std::iter::once(&mut restored));
                &restored
            }
            _ => entity,
        };
        let row = stored.read(entity);
        let entity = row.as_ref();
        targets.push(Target {
            id: entity.id,
            logical_id: entity.logical_id(),
            key_offset: keys.len(),
        });
        let record = computes
            .then(|| runtime_any_record_from_entity_ref(entity))
            .flatten();
        keys.extend(order_by.iter().map(|clause| match &clause.expr {
            Some(expr) => {
                super::expr_eval::evaluate_runtime_expr(expr, record.as_ref()?, None, None)
            }
            None => update_order_value(entity, &clause.field),
        }));
        true
    })?;
    if let Some(error) = budget_failure {
        return Err(error);
    }
    // Sorting itself cannot return an error from its comparator. Check both
    // sides so cancellation that arrives while extracting or ordering keys is
    // still observed before the caller begins durable publication.
    super::query_budget::charge(0)?;
    let compare = |left: &Target, right: &Target| {
        for (position, clause) in order_by.iter().enumerate() {
            let ordering = compare_update_order_values(
                keys[left.key_offset + position].as_ref(),
                keys[right.key_offset + position].as_ref(),
                clause.ascending,
                clause.nulls_first,
            );
            if ordering != Ordering::Equal {
                return ordering;
            }
        }
        left.logical_id.cmp(&right.logical_id)
    };
    match limit {
        Some(limit) => partial_top_k(&mut targets, limit, compare),
        None => targets.sort_by(compare),
    }
    super::query_budget::charge(0)?;
    Ok(targets.into_iter().map(|target| target.id).collect())
}

pub(super) fn compare_update_order_values(
    left: Option<&Value>,
    right: Option<&Value>,
    ascending: bool,
    nulls_first: bool,
) -> Ordering {
    match (left, right) {
        (None, None) => Ordering::Equal,
        (None, Some(_)) => {
            if nulls_first {
                Ordering::Less
            } else {
                Ordering::Greater
            }
        }
        (Some(_), None) => {
            if nulls_first {
                Ordering::Greater
            } else {
                Ordering::Less
            }
        }
        (Some(Value::Null), Some(Value::Null)) => Ordering::Equal,
        (Some(Value::Null), Some(_)) => {
            if nulls_first {
                Ordering::Less
            } else {
                Ordering::Greater
            }
        }
        (Some(_), Some(Value::Null)) => {
            if nulls_first {
                Ordering::Greater
            } else {
                Ordering::Less
            }
        }
        (Some(left), Some(right)) => {
            let ord = super::join_filter::runtime_sort_cmp(left, right).unwrap_or_else(|| {
                crate::storage::query::value_compare::total_compare_values(left, right)
            });
            if ascending {
                ord
            } else {
                ord.reverse()
            }
        }
    }
}

pub(super) fn update_order_value(entity: &UnifiedEntity, field: &FieldRef) -> Option<Value> {
    let FieldRef::TableColumn { table, column } = field else {
        return None;
    };
    if !table.is_empty() {
        return None;
    }
    if column.eq_ignore_ascii_case("rid") {
        return Some(Value::UnsignedInteger(entity.logical_id().raw()));
    }
    match &entity.data {
        // After the single-source binary-body cutover (ADR 0063) a DOCUMENT's
        // top-level fields live only inside the binary `body` container, not as
        // promoted row fields, so a direct `get_field` misses them and the
        // claim/UPDATE `ORDER BY <body-field>` would silently fall back to
        // insertion order. Mirror the filter read-seam: when the field isn't a
        // direct row field, offset-read it from the binary body.
        EntityData::Row(row) => {
            row.get_field(column)
                .cloned()
                .or_else(|| match row.get_field("body") {
                    Some(Value::Json(bytes)) => {
                        crate::document_body::read_body_field(bytes, column)
                    }
                    _ => None,
                })
        }
        EntityData::Node(_) | EntityData::Edge(_) => runtime_any_record_from_entity_ref(entity)
            .and_then(|record| record.get(column).cloned()),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn counters(rows: usize) -> RedDBRuntime {
        let runtime = RedDBRuntime::with_options(
            RedDBOptions::in_memory().with_memory_budget(128 * 1024 * 1024),
        )
        .expect("runtime");
        runtime
            .execute_query("CREATE TABLE counters (id INTEGER, n INTEGER)")
            .expect("table");
        let values: Vec<_> = (0..rows).map(|id| format!("({id}, 0)")).collect();
        runtime
            .execute_query(&format!(
                "INSERT INTO counters (id, n) VALUES {}",
                values.join(",")
            ))
            .expect("rows");
        runtime
    }

    fn values(runtime: &RedDBRuntime) -> Vec<i64> {
        runtime
            .execute_query("SELECT n FROM counters ORDER BY id")
            .expect("read")
            .result
            .records
            .iter()
            .map(|row| match row.get("n") {
                Some(Value::Integer(n)) => *n,
                other => panic!("unexpected value {other:?}"),
            })
            .collect()
    }

    #[test]
    fn an_update_of_many_rows_takes_one_snapshot_to_read_them() {
        let runtime = counters(400);
        for round in 1..=2 {
            let before = PRE_IMAGE_SNAPSHOTS.with(std::cell::Cell::get);
            let update = runtime
                .execute_query("UPDATE counters SET n = n + 1")
                .expect("update");
            assert_eq!(update.affected_rows, 400);
            assert_eq!(
                PRE_IMAGE_SNAPSHOTS.with(std::cell::Cell::get) - before,
                1,
                "round {round}"
            );
            assert_eq!(values(&runtime), vec![round; 400]);
        }
    }

    #[test]
    fn an_update_in_a_transaction_reads_its_own_rows_after_a_savepoint() {
        use crate::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
        let runtime = counters(50);
        set_current_connection_id(875_301);
        for sql in [
            "BEGIN",
            "UPDATE counters SET n = n + 1",
            "SAVEPOINT kept",
            "UPDATE counters SET n = n + 10",
            "ROLLBACK TO SAVEPOINT kept",
            "UPDATE counters SET n = n + 100 WHERE id < 25",
            "SAVEPOINT released",
            "UPDATE counters SET n = n + 1000",
            "RELEASE SAVEPOINT released",
            "UPDATE counters SET n = n + 10000",
        ] {
            runtime.execute_query(sql).expect(sql);
        }
        let expected: Vec<i64> = (0..50)
            .map(|id| if id < 25 { 11_101 } else { 11_001 })
            .collect();
        assert_eq!(values(&runtime), expected);
        runtime.execute_query("COMMIT").expect("commit");
        clear_current_connection_id();
        assert_eq!(values(&runtime), expected);
    }

    #[test]
    fn writers_of_the_same_rows_lose_no_update() {
        const ROWS: usize = 60;
        for writers in [2_u64, 8] {
            const STATEMENTS: usize = 20;
            let runtime = counters(ROWS);
            let threads: Vec<_> = (0..writers)
                .map(|writer| {
                    let runtime = runtime.clone();
                    std::thread::spawn(move || {
                        use crate::runtime::mvcc::{
                            clear_current_connection_id, set_current_connection_id,
                        };
                        set_current_connection_id(875_400 + writer);
                        let mut committed = Vec::with_capacity(STATEMENTS);
                        for statement in 0..STATEMENTS {
                            // Every other one commits later than it writes.
                            let transaction = statement % 2 == 0;
                            let run = |sql: &str| runtime.execute_query(sql);
                            if transaction {
                                run("BEGIN").expect("begin");
                            }
                            let mut result =
                                run("UPDATE counters SET n = n + 1").map(|r| r.affected_rows);
                            if transaction {
                                std::thread::yield_now();
                                let end = if result.is_ok() { "COMMIT" } else { "ROLLBACK" };
                                let closed = run(end);
                                result = result.and_then(|rows| closed.map(|_| rows));
                            }
                            match result {
                                Ok(rows) => committed.push((writer, statement, rows)),
                                Err(error) => assert!(
                                    error.to_string().contains("conflict"),
                                    "unexpected error: {error}"
                                ),
                            }
                        }
                        clear_current_connection_id();
                        committed
                    })
                })
                .collect();
            let committed: Vec<_> = threads
                .into_iter()
                .flat_map(|thread| thread.join().expect("writer"))
                .collect();
            let done = committed.len() as i64;
            assert!(done > 0, "no statement of {writers} writers succeeded");
            let actual = values(&runtime);
            for (writer, statement, rows) in committed {
                assert_eq!(
                    rows, ROWS as u64,
                    "{writers} writers, writer {writer}, statement {statement}, \
                     {done} commits, counters {actual:?}"
                );
            }
            assert_eq!(actual, vec![done; ROWS], "{writers} writers");
        }
    }

    #[test]
    fn an_update_reads_what_a_transaction_committed_after_its_first_snapshot() {
        use crate::runtime::mvcc::{clear_current_connection_id, set_current_connection_id};
        use std::sync::{mpsc, Mutex};
        use std::time::Duration;

        let runtime = counters(20);
        let (written, wait_written) = mpsc::channel();
        let (commit, wait_commit) = mpsc::channel::<()>();
        let (committed, wait_committed) = mpsc::channel();
        let peer = runtime.clone();
        let writer = std::thread::spawn(move || {
            set_current_connection_id(875_300);
            peer.execute_query("BEGIN").expect("begin");
            peer.execute_query("UPDATE counters SET n = 7 WHERE id = 11")
                .expect("peer update");
            written.send(()).expect("written");
            wait_commit
                .recv_timeout(Duration::from_secs(60))
                .expect("the statement reached its rows");
            peer.execute_query("COMMIT").expect("commit");
            clear_current_connection_id();
            committed.send(()).expect("committed");
        });
        wait_written
            .recv_timeout(Duration::from_secs(60))
            .expect("peer wrote");
        let gate = Mutex::new(Some((commit, wait_committed)));
        runtime
            .index_store_ref()
            .set_mutation_test_hook(Some(Arc::new(move |table, phase| {
                if table == "counters"
                    && phase
                        == crate::runtime::index_store::MutationTestPhase::DmlPostImageCandidate
                {
                    if let Some((commit, committed)) = gate.lock().expect("gate").take() {
                        commit.send(()).expect("ask for the commit");
                        committed
                            .recv_timeout(Duration::from_secs(30))
                            .expect("the peer committed");
                    }
                }
            })));
        let update = runtime
            .execute_query("UPDATE counters SET n = n + 1")
            .expect("update");
        runtime.index_store_ref().set_mutation_test_hook(None);
        writer.join().expect("writer");
        assert_eq!(update.affected_rows, 20);
        let mut expected = vec![1; 20];
        expected[11] = 8;
        assert_eq!(values(&runtime), expected);
    }

    #[test]
    fn an_update_of_replaced_rows_needs_no_hints() {
        let walks = || crate::storage::unified::store::ROW_VERSION_WALKS.get();
        let directory = tempfile::tempdir().expect("temporary database");
        let runtime =
            RedDBRuntime::with_options(RedDBOptions::persistent(directory.path().join("data.rdb")))
                .expect("runtime");
        let run = |sql: &str| runtime.execute_query(sql).expect(sql);
        run("CREATE TABLE counters (id INTEGER PRIMARY KEY, n INTEGER)");
        let values: Vec<_> = (0..200).map(|id| format!("({id}, 0)")).collect();
        run(&format!(
            "INSERT INTO counters (id, n) VALUES {}",
            values.join(",")
        ));
        run("UPDATE counters SET n = n + 1");
        for on_disk in [false, true] {
            if on_disk {
                runtime.checkpoint().expect("checkpoint");
            }
            let manager = runtime
                .db()
                .store()
                .get_collection("counters")
                .expect("table");
            let before = walks();
            for id in [3, 77, 199] {
                manager.forget_live_row_versions();
                let sql = format!("UPDATE counters SET n = n + 1 WHERE id = {id}");
                assert_eq!(run(&sql).affected_rows, 1, "on disk: {on_disk}");
            }
            manager.forget_live_row_versions();
            assert_eq!(run("UPDATE counters SET n = n + 1").affected_rows, 200);
            assert_eq!(walks(), before, "on disk: {on_disk}");
            let changed = if on_disk { 5 } else { 3 };
            let others = if on_disk { 3 } else { 2 };
            let sql = format!("SELECT id FROM counters WHERE n = {changed}");
            assert_eq!(run(&sql).result.records.len(), 3);
            let sql = format!("SELECT id FROM counters WHERE n = {others}");
            assert_eq!(run(&sql).result.records.len(), 197);
        }
    }

    #[test]
    fn ordered_targets_restore_missing_positional_names_before_extracting_keys() {
        let manager = Arc::new(crate::storage::SegmentManager::new("ordered_rows"));
        manager.set_column_schema_if_empty(vec!["id".into(), "payload".into()]);
        for (physical, value) in [(1, 2), (2, 1), (3, 0)] {
            let row = UnifiedEntity::table_row(
                EntityId::new(physical),
                "ordered_rows",
                physical,
                vec![Value::Integer(value), Value::text("kept")],
            );
            manager.insert(row).expect("positional row");
            assert!(manager
                .get_with(EntityId::new(physical), |entity| {
                    let row = entity.data.as_row().expect("row");
                    row.named.is_none() && row.schema.is_none()
                })
                .expect("raw positional fixture"));
        }
        let runtime = crate::RedDBRuntime::in_memory().expect("runtime");
        let stored = crate::runtime::record_search::StoredRows::of(&runtime.db(), "ordered_rows");
        let ids = [EntityId::new(1), EntityId::new(2), EntityId::new(3)];
        for (direction, expected) in [("ASC", [3, 2]), ("DESC", [1, 2])] {
            let sql = format!("UPDATE ordered_rows SET id = id ORDER BY id {direction} LIMIT 2");
            let QueryExpr::Update(query) = reddb_rql::parse(&sql).expect("ordered update").query
            else {
                panic!("expected UPDATE");
            };
            for limit in [1, 2] {
                let selected = ordered_update_target_ids(
                    &manager,
                    &stored,
                    &ids,
                    &query.order_by,
                    Some(limit),
                )
                .expect("extract positional keys");
                assert_eq!(
                    selected,
                    expected[..limit]
                        .iter()
                        .copied()
                        .map(EntityId::new)
                        .collect::<Vec<_>>()
                );
            }
        }
    }
}

pub(super) fn dedupe_update_columns(mut columns: Vec<String>) -> Vec<String> {
    if columns.is_empty() {
        return columns;
    }

    let mut unique = Vec::with_capacity(columns.len());
    for column in columns.drain(..) {
        if !unique
            .iter()
            .any(|existing: &String| existing.eq_ignore_ascii_case(&column))
        {
            unique.push(column);
        }
    }
    unique
}
