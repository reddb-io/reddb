use super::*;
use crate::runtime::query_exec::table::ordered_range::{dense_candidates, integer};
use crate::runtime::{execution_context, masking, materialization_limit, query_budget};
use crate::storage::query::planner::index_only::is_reserved_envelope_column;
use crate::storage::unified::hash_index::bounded_integer_range_size;
use reddb_engine::catalog::ContractOrigin;

struct Page {
    runtime_id: u64,
    epoch: u64,
    sql: Arc<str>,
    table: String,
    schema: Arc<Vec<String>>,
    key: usize,
    exclusive: bool,
    count: usize,
    output: Vec<FastTableOutColumn>,
    columns: Arc<[Arc<str>]>,
}

impl RedDBRuntime {
    #[doc(hidden)]
    pub fn resolve_prepared_fast_page_token(
        &self,
        sql: &str,
        epoch: u64,
    ) -> Option<Arc<dyn std::any::Any + Send + Sync>> {
        if epoch != self.ddl_epoch() {
            return None;
        }
        Some(Arc::new(Page::compile(self, sql, epoch)?))
    }

    #[doc(hidden)]
    pub fn try_execute_prepared_fast_page_token(
        &self,
        token: &(dyn std::any::Any + Send + Sync),
        param: &Value,
    ) -> Option<RedDBResult<(Arc<[Arc<str>]>, Vec<Vec<Value>>)>> {
        use crate::telemetry::slow_query_logger::QueryKind;
        let page = token.downcast_ref::<Page>()?;
        let started = std::time::Instant::now();
        self.inner.node_load_telemetry.query_start();
        let outcome = match self.fast_indexed_read_preflight() {
            None => None,
            Some(Err(err)) => Some(Err(err)),
            Some(Ok(())) => page
                .read(self, param)
                .transpose()
                .map(|result| result.map(|rows| (Arc::clone(&page.columns), rows))),
        };
        let Some(result) = outcome else {
            self.inner.node_load_telemetry.query_finish();
            return None;
        };
        let kind = if result.is_ok() {
            QueryKind::Select
        } else {
            QueryKind::Internal
        };
        self.finish_query_telemetry(&page.sql, started, kind, result.is_err());
        Some(result)
    }
}

impl Page {
    fn compile(rt: &RedDBRuntime, sql: &str, epoch: u64) -> Option<Self> {
        if !sql
            .as_bytes()
            .windows(5)
            .any(|s| s.eq_ignore_ascii_case(b"ORDER"))
        {
            return None;
        }
        let QueryExpr::Table(query) = reddb_rql::modes::parse_multi(sql).ok()? else {
            return None;
        };
        if has_common_unsupported_select_clauses(&query)
            || is_universal_query_source(&query.table)
            || query.offset.is_some()
            || !query.select_items.iter().all(|item| {
                matches!(
                    item,
                    SelectItem::Expr {
                        expr: Expr::Column { .. },
                        alias: None
                    }
                )
            })
        {
            return None;
        }
        let count = bounded_integer_range_size(&(1..=i64::try_from(query.limit?).ok()?))?;
        let Expr::BinaryOp {
            op: op @ (BinOp::Ge | BinOp::Gt),
            lhs,
            rhs,
            ..
        } = query.where_expr.as_ref()?
        else {
            return None;
        };
        let Expr::Column {
            field: FieldRef::TableColumn { table, column },
            ..
        } = lhs.as_ref()
        else {
            return None;
        };
        let [order] = query.order_by.as_slice() else {
            return None;
        };
        let local = |t: &str| t.is_empty() || t == query.table || query.alias.as_deref() == Some(t);
        if !matches!(rhs.as_ref(), Expr::Parameter { index: 0, .. })
            || !local(table)
            || is_reserved_envelope_column(column)
            || !order.ascending
            || order.expr.is_some()
            || !matches!(&order.field, FieldRef::TableColumn { table, column: key } if local(table) && key == column)
            || rt.is_fast_select_table_blocked(&query.table, true)
        {
            return None;
        }
        let db = rt.db();
        let contract = db.collection_contract_arc(&query.table)?;
        if contract.declared_model != CollectionModel::TABLE
            || contract.version != 1
            || contract.origin != ContractOrigin::Explicit
            || contract.table_def.as_ref()?.primary_key.as_slice() != [column.as_str()]
            || !matches!(
                resolve_declared_col_type(&contract, column),
                Some(DataType::Integer | DataType::BigInt)
            )
            || contract.retention_duration_ms.is_some()
            || contract
                .declared_columns
                .iter()
                .any(|c| c.generated.is_some() || c.data_type.eq_ignore_ascii_case("secret"))
            || db.hypertables().get(&query.table).is_some()
        {
            return None;
        }
        let manager = db.store().get_collection(&query.table)?;
        let schema = declared_or_manager_schema(&manager, &contract);
        let key = schema.iter().position(|name| name == column)?;
        let projections = effective_table_projections(&query);
        if !projections
            .iter()
            .all(|p| matches!(p, Projection::Column(_) | Projection::Field(_, None)))
        {
            return None;
        }
        let (columns, output, _, _, _, _) =
            compile_fast_table_projections(&projections, &schema, local)?;
        if columns.iter().any(|name| is_reserved_envelope_column(name)) {
            return None;
        }
        Some(Self {
            runtime_id: rt.runtime_cache_id(),
            epoch,
            sql: Arc::from(sql),
            table: query.table,
            schema,
            key,
            exclusive: *op == BinOp::Gt,
            count,
            output,
            columns: columns.into_iter().map(Arc::from).collect(),
        })
    }

    fn read(&self, rt: &RedDBRuntime, param: &Value) -> RedDBResult<Option<Vec<Vec<Value>>>> {
        let Some(first) = integer(param).and_then(|n| n.checked_add(i64::from(self.exclusive)))
        else {
            return Ok(None);
        };
        #[cfg(not(target_family = "wasm"))]
        if rt.cluster_coordinator().is_some() {
            return Ok(None);
        }
        let table = &self.table;
        if rt.runtime_cache_id() != self.runtime_id
            || rt.ddl_epoch() != self.epoch
            || rt
                .inner
                .transaction_state
                .in_transaction(current_connection_id())
            || execution_context::capture_current_snapshot().is_some()
            || rt.resource_limits().max_result_bytes.is_some_and(|n| n > 0)
            || rt.is_fast_read_blocked(table)
            || masking::any_active_masking()
        {
            return Ok(None);
        }
        let db = rt.db();
        if self.count > materialization_limit::max_materialized_rows(&db)? {
            return Ok(None);
        }
        let Some(manager) = db.store().get_collection(table) else {
            return Ok(None);
        };
        let snapshots = rt.snapshot_manager();
        let indexes = rt.index_store_ref();
        let clean = || {
            indexes.collection_indexes_queryable(table)
                && !indexes.indexed_mutation_active_for(table)
                && !indexes.has_pending_insert_publications(table)
                && !snapshots.has_active_real_writers_of(table)
        };
        let generation = indexes.indexed_mutation_generation_for(table);
        if !clean() || !table_schema_matches(&manager, &self.schema) {
            return Ok(None);
        }
        let key = &self.schema[self.key];
        let Some(ids) = dense_candidates(indexes, table, key, first, self.count)? else {
            return Ok(None);
        };
        if ids.len() != self.count {
            return Ok(None);
        }
        let mut rows = vec![Vec::new(); self.count];
        let mut seen = std::collections::HashSet::with_capacity(self.count);
        let mut project = |entity: &UnifiedEntity| -> Option<()> {
            if !FastReadTxnState::Autocommit.entity_visible(&snapshots, entity)?
                || !seen.insert(entity.logical_id())
            {
                return None;
            }
            let row = entity.data.as_row()?;
            let id = integer(row_col_val(row, &self.schema, self.key)?)?;
            let slot = rows.get_mut(usize::try_from(id.checked_sub(first)?).ok()?)?;
            if !slot.is_empty() {
                return None;
            }
            *slot = project_fast_table_values(
                entity,
                row,
                &self.schema,
                &self.output,
                false,
                self.output.len(),
            )?;
            Some(())
        };
        let mut needed = Vec::new();
        if manager.has_backing() {
            needed.push(key.as_str());
            for &field in &self.output {
                if let FastTableOutColumn::RowCol(i) = field {
                    needed.push(&self.schema[i]);
                }
            }
        }
        let visit = |_, entity: &UnifiedEntity| project(entity).is_some();
        if ids.is_sorted() {
            manager.try_for_each_sorted_id_projected(&ids, usize::MAX, &needed, visit)?;
        } else {
            manager.try_for_each_id_projected(&ids, usize::MAX, &needed, visit)?;
        }
        query_budget::charge(0)?;
        if rows.iter().any(Vec::is_empty)
            || !clean()
            || indexes.indexed_mutation_generation_for(table) != generation
            || rt.ddl_epoch() != self.epoch
            || rt.ensure_integrity_tombstones_loaded()?
        {
            return Ok(None);
        }
        Ok(Some(rows))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use Value::{Integer, Null};

    const SQL: &str = "SELECT label, id FROM page_items WHERE id >= $1 ORDER BY id LIMIT 3";

    fn seed(rt: &RedDBRuntime) {
        rt.exec("CREATE TABLE page_items (id INTEGER PRIMARY KEY, label TEXT, other INTEGER)");
        rt.exec("INSERT INTO page_items (id, label, other) VALUES (1, 'c', 9), (-1, 'a', 7), (0, NULL, 8), (4, 'e', 6)");
    }

    fn verify_page(rt: &RedDBRuntime) {
        let token = rt
            .resolve_prepared_fast_page_token(SQL, rt.ddl_epoch())
            .unwrap();
        let read = |param| rt.try_execute_prepared_fast_page_token(token.as_ref(), &param);
        let (cols, rows) = read(Integer(-1)).unwrap().unwrap();
        assert_eq!(
            cols.iter().map(AsRef::as_ref).collect::<Vec<&str>>(),
            ["label", "id"]
        );
        assert_eq!(
            rows,
            [
                vec![Value::text("a"), Integer(-1)],
                vec![Null, Integer(0)],
                vec![Value::text("c"), Integer(1)],
            ]
        );
        assert!(read(Integer(0)).is_none());
        assert!(read(Null).is_none());
        assert!(read(Integer(i64::MAX)).is_none());
        let exclusive = rt
            .resolve_prepared_fast_page_token(
                "SELECT label FROM page_items WHERE id > $1 ORDER BY id LIMIT 2",
                rt.ddl_epoch(),
            )
            .unwrap();
        let (_, labels) = rt
            .try_execute_prepared_fast_page_token(exclusive.as_ref(), &Integer(-1))
            .unwrap()
            .unwrap();
        assert_eq!(labels, [vec![Null], vec![Value::text("c")]]);
        assert!(rt
            .try_execute_prepared_fast_page_token(exclusive.as_ref(), &Integer(i64::MAX))
            .is_none());
    }

    #[test]
    fn prepared_page_is_dense_and_ordered_after_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let opts = RedDBOptions::persistent(dir.path().join("page.rdb"))
            .with_memory_budget(64 * 1024 * 1024)
            .with_bounded_disk_residency(true)
            .with_auto_checkpoint(0);
        {
            let rt = RedDBRuntime::with_options(opts.clone()).unwrap();
            seed(&rt);
            verify_page(&rt);
            rt.checkpoint().unwrap();
        }
        let rt = RedDBRuntime::with_options(opts).unwrap();
        verify_page(&rt);
    }

    #[test]
    fn prepared_page_rejects_uncertain_visibility_and_changed_shape() {
        let rt = RedDBRuntime::mem();
        seed(&rt);
        verify_page(&rt);
        for sql in [
            "SELECT id FROM page_items WHERE id >= $1 ORDER BY id DESC LIMIT 3",
            "SELECT id FROM page_items WHERE id >= $1 ORDER BY other LIMIT 3",
            "SELECT other AS id FROM page_items WHERE id >= $1 ORDER BY id LIMIT 3",
            "SELECT id FROM page_items WHERE id >= $1 AND other = 8 ORDER BY id LIMIT 3",
            "SELECT id FROM page_items WHERE id >= $1 ORDER BY id LIMIT 3 OFFSET 1",
            "SELECT id FROM page_items WHERE id >= $1 ORDER BY id LIMIT 129",
        ] {
            assert!(
                rt.resolve_prepared_fast_page_token(sql, rt.ddl_epoch())
                    .is_none(),
                "{sql}"
            );
        }
        let token = rt
            .resolve_prepared_fast_page_token(SQL, rt.ddl_epoch())
            .unwrap();
        let read = || rt.try_execute_prepared_fast_page_token(token.as_ref(), &Integer(-1));
        rt.exec("BEGIN READ ONLY");
        assert!(read().is_none());
        rt.exec("ROLLBACK");
        rt.exec("BEGIN");
        rt.exec("DELETE FROM page_items WHERE id = 0");
        assert!(read().is_none());
        rt.exec("ROLLBACK");
        assert_eq!(
            rt.exec_params(SQL, &[Integer(-1)]).result.records[1].get("id"),
            Some(&Integer(0))
        );
        rt.exec("DROP TABLE page_items");
        seed(&rt);
        assert!(read().is_none());
        let fresh = rt
            .resolve_prepared_fast_page_token(SQL, rt.ddl_epoch())
            .unwrap();
        rt.record_integrity_tombstone("page_items", 0, u64::MAX)
            .unwrap();
        assert!(rt
            .try_execute_prepared_fast_page_token(fresh.as_ref(), &Integer(-1))
            .is_none());
    }

    #[test]
    fn prepared_page_rejects_universal_sources_and_records_query_telemetry() {
        let rt = RedDBRuntime::mem();
        seed(&rt);
        rt.exec("CREATE TABLE mixed (id INTEGER PRIMARY KEY, label TEXT)");
        rt.exec("INSERT INTO mixed (id, label) VALUES (1, 'm1'), (2, 'm2')");
        for source in ["any", "_any", "mixed", "entity", "universal", "all", "*"] {
            let universal_sql =
                format!("SELECT id FROM {source} WHERE id >= $1 ORDER BY id LIMIT 2");
            assert!(
                rt.resolve_prepared_fast_page_token(&universal_sql, rt.ddl_epoch())
                    .is_none(),
                "universal source {source} must not use single-table prepared page"
            );
        }
        let registry = crate::runtime::query_request::PreparedRegistry::new();
        let prepared = registry.prepare(&rt, SQL).unwrap();
        let token = rt
            .resolve_prepared_fast_page_token(SQL, rt.ddl_epoch())
            .unwrap();

        let before_dense = rt.query_latency_rollup().count;
        let dense = rt
            .try_execute_prepared_fast_page_token(token.as_ref(), &Integer(-1))
            .unwrap()
            .unwrap();
        assert_eq!(dense.1.len(), 3);
        assert_eq!(rt.query_latency_rollup().count, before_dense + 1);

        let before_fallback = rt.query_latency_rollup().count;
        assert!(rt
            .try_execute_prepared_fast_page_token(token.as_ref(), &Integer(0))
            .is_none());
        assert_eq!(rt.query_latency_rollup().count, before_fallback);
        let fallback = rt
            .execute_prepared_direct(&registry, prepared.id, &[Integer(0)])
            .unwrap();
        assert_eq!(fallback.result.records.len(), 3);
        assert_eq!(rt.query_latency_rollup().count, before_fallback + 1);
    }
}
