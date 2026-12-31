use super::*;
use crate::runtime::query_exec::table::ordered_range::{dense_candidates, integer};
use crate::runtime::{execution_context, masking, materialization_limit, query_budget};
use crate::storage::query::planner::index_only::is_reserved_envelope_column;
use crate::storage::unified::hash_index::{bounded_integer_range_size, HashCandidates};
use reddb_engine::catalog::ContractOrigin;

const PAGE_MAX_IDS: usize = 128;

struct Page {
    runtime_id: u64,
    epoch: u64,
    sql: Arc<str>,
    table: String,
    schema: Arc<Vec<String>>,
    schema_epoch: u64,
    key: usize,
    exclusive: bool,
    count: usize,
    col_indices: Vec<usize>,
    columns: Arc<[Arc<str>]>,
    needed_columns: Vec<String>,
    manager: Arc<SegmentManager>,
    hash_index: Arc<ShardedHashIndex>,
    hash_index_gen: u64,
    collection_mutation: Arc<CollectionMutationState>,
    unscoped_mutation: Arc<CollectionMutationState>,
}

impl RedDBRuntime {
    #[doc(hidden)]
    pub const PREPARED_PAGE_MAX_IDS: usize = PAGE_MAX_IDS;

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
        let page = token.downcast_ref::<Page>()?;
        let mut rows = vec![Vec::new(); page.count];
        match self.try_visit_prepared_fast_page_token::<()>(token, param, |slot, _, vals| {
            rows[slot] = vals.iter().map(|v| (*v).clone()).collect();
            Ok(())
        })? {
            Ok(Ok(_)) => Some(Ok((Arc::clone(&page.columns), rows))),
            Ok(Err(err)) => Some(Err(err)),
            Err(()) => unreachable!(),
        }
    }

    #[doc(hidden)]
    pub fn try_visit_prepared_fast_page_token<E>(
        &self,
        token: &(dyn std::any::Any + Send + Sync),
        param: &Value,
        mut on_row: impl FnMut(usize, &[Arc<str>], &[&Value]) -> Result<(), E>,
    ) -> Option<Result<RedDBResult<usize>, E>> {
        use crate::telemetry::slow_query_logger::QueryKind;
        let page = token.downcast_ref::<Page>()?;
        let started = std::time::Instant::now();
        self.inner.node_load_telemetry.query_start();
        let outcome = match self.fast_indexed_read_preflight() {
            None => None,
            Some(Err(err)) => Some(Ok(Err(err))),
            Some(Ok(())) => match page.visit(self, param, &mut on_row) {
                Ok(Some(Ok(count))) => Some(Ok(Ok(count))),
                Ok(Some(Err(err))) => Some(Err(err)),
                Ok(None) => None,
                Err(err) => Some(Ok(Err(err))),
            },
        };
        let Some(result) = outcome else {
            self.inner.node_load_telemetry.query_finish();
            return None;
        };
        let failed = matches!(&result, Err(_) | Ok(Err(_)));
        let kind = if failed {
            QueryKind::Internal
        } else {
            QueryKind::Select
        };
        self.finish_query_telemetry(&page.sql, started, kind, failed);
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
        if count > PAGE_MAX_IDS {
            return None;
        }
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
        let schema_epoch = manager.column_schema_epoch();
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
        let col_indices: Vec<usize> = output
            .iter()
            .map(|field| match *field {
                FastTableOutColumn::RowCol(i) => Some(i),
                FastTableOutColumn::Rid => None,
            })
            .collect::<Option<_>>()?;
        let indexes = rt.index_store_ref();
        let index = indexes
            .unique_indexes(&query.table)
            .into_iter()
            .find(|idx| idx.columns.as_slice() == [column.as_str()] && !idx.is_partial())?;
        if indexes.has_paged_btree_for_columns(&query.table, &index.columns) {
            return None;
        }
        let hash_index_name = index.hash_lookup_name();
        let hash_index_gen = indexes.hash.topology_generation();
        let hash_index = indexes
            .hash
            .index_handle(&query.table, hash_index_name.as_ref())?;
        let (collection_mutation, unscoped_mutation) =
            indexes.collection_mutation_handles(&query.table);
        let mut needed_columns = Vec::with_capacity(col_indices.len() + 1);
        needed_columns.push(schema[key].clone());
        for &i in &col_indices {
            if !needed_columns.iter().any(|existing| existing == &schema[i]) {
                needed_columns.push(schema[i].clone());
            }
        }
        Some(Self {
            runtime_id: rt.runtime_cache_id(),
            epoch,
            sql: Arc::from(sql),
            table: query.table,
            schema,
            schema_epoch,
            key,
            exclusive: *op == BinOp::Gt,
            count,
            col_indices,
            columns: columns.into_iter().map(Arc::from).collect(),
            needed_columns,
            manager,
            hash_index,
            hash_index_gen,
            collection_mutation,
            unscoped_mutation,
        })
    }

    fn visit<E>(
        &self,
        rt: &RedDBRuntime,
        param: &Value,
        on_row: &mut impl FnMut(usize, &[Arc<str>], &[&Value]) -> Result<(), E>,
    ) -> RedDBResult<Option<Result<usize, E>>> {
        let Some(first) = integer(param).and_then(|n| n.checked_add(i64::from(self.exclusive)))
        else {
            return Ok(None);
        };
        let Some(last) = first.checked_add(self.count as i64 - 1) else {
            return Ok(None);
        };
        #[cfg(all(feature = "server", not(target_family = "wasm")))]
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
        if self.count > materialization_limit::max_materialized_rows(&rt.db())? {
            return Ok(None);
        }
        let snapshots = rt.snapshot_manager();
        let indexes = rt.index_store_ref();
        let cur_gen = || {
            self.collection_mutation
                .generation()
                .wrapping_add(self.unscoped_mutation.generation())
        };
        let clean = || {
            indexes.collection_indexes_queryable(table)
                && !self.collection_mutation.is_active()
                && !self.unscoped_mutation.is_active()
                && !self.collection_mutation.has_pending_inserts()
                && !snapshots.has_active_real_writers_of(table)
        };
        let generation = cur_gen();
        if !clean()
            || (self.manager.column_schema_epoch() != self.schema_epoch
                && !table_schema_matches(&self.manager, &self.schema))
        {
            return Ok(None);
        }
        let mut stack_ids = [EntityId::new(0); PAGE_MAX_IDS];
        let mut owned_ids: Option<HashCandidates> = None;
        if indexes.hash.topology_generation() == self.hash_index_gen {
            query_budget::charge(self.count as u64)?;
            let mut resident_complete = true;
            for (slot_idx, key_val) in (first..=last).enumerate() {
                let bytes = key_val.to_le_bytes();
                let mut found = None;
                let fast = self.hash_index.lookup_resident_with(&bytes, |slice| {
                    if slice.len() == 1 {
                        found = Some(slice[0]);
                    }
                });
                if fast.is_none() {
                    resident_complete = false;
                    break;
                }
                let Some(id) = found else {
                    return Ok(None);
                };
                stack_ids[slot_idx] = id;
            }
            if !resident_complete {
                let Some(ids) = self
                    .hash_index
                    .lookup_paged_integer_range(first..=last)
                    .map_err(|error| RedDBError::Internal(error.to_string()))?
                else {
                    return Ok(None);
                };
                if ids.len() != self.count {
                    return Ok(None);
                }
                owned_ids = Some(ids);
            }
        } else {
            let key = &self.schema[self.key];
            let Some(ids) = dense_candidates(indexes, table, key, first, self.count)? else {
                return Ok(None);
            };
            if ids.len() != self.count {
                return Ok(None);
            }
            owned_ids = Some(ids);
        }
        let ids: &[EntityId] = match owned_ids.as_deref() {
            Some(ids) => ids,
            None => &stack_ids[..self.count],
        };
        let mut needed_stack = [""; 17];
        let mut needed_owned = Vec::new();
        let needed_refs: &[&str] = if self.needed_columns.len() <= needed_stack.len() {
            for (dst, src) in needed_stack.iter_mut().zip(self.needed_columns.iter()) {
                *dst = src.as_str();
            }
            &needed_stack[..self.needed_columns.len()]
        } else {
            needed_owned.extend(self.needed_columns.iter().map(String::as_str));
            &needed_owned
        };
        let mut filled = [0u64; 2];
        let mut filled_count = 0usize;
        let mut abort = false;
        let mut callback_err: Option<E> = None;
        let width = self.col_indices.len();
        self.manager
            .try_visit_ids_projected(ids, usize::MAX, needed_refs, |_, entity_opt| {
                let Some(entity) = entity_opt else {
                    abort = true;
                    return Ok(false);
                };
                if !FastReadTxnState::Autocommit
                    .entity_visible(&snapshots, &entity)
                    .unwrap_or(false)
                {
                    abort = true;
                    return Ok(false);
                }
                let Some(row) = entity.data.as_row() else {
                    abort = true;
                    return Ok(false);
                };
                let Some(id) = row_col_val(row, &self.schema, self.key).and_then(integer) else {
                    abort = true;
                    return Ok(false);
                };
                let Some(slot) = id
                    .checked_sub(first)
                    .and_then(|d| usize::try_from(d).ok())
                    .filter(|&s| s < self.count)
                else {
                    abort = true;
                    return Ok(false);
                };
                let word = slot / 64;
                let mask = 1u64 << (slot % 64);
                if filled[word] & mask != 0 {
                    abort = true;
                    return Ok(false);
                }
                filled[word] |= mask;
                filled_count += 1;
                if width <= 16 {
                    let mut refs = [&Value::Null; 16];
                    for (dst, &ci) in refs.iter_mut().zip(self.col_indices.iter()) {
                        let Some(val) = row_col_val(row, &self.schema, ci) else {
                            abort = true;
                            return Ok(false);
                        };
                        *dst = val;
                    }
                    if let Err(err) = on_row(slot, &self.columns, &refs[..width]) {
                        callback_err = Some(err);
                        return Ok(false);
                    }
                } else {
                    let mut refs = Vec::with_capacity(width);
                    for &ci in &self.col_indices {
                        let Some(val) = row_col_val(row, &self.schema, ci) else {
                            abort = true;
                            return Ok(false);
                        };
                        refs.push(val);
                    }
                    if let Err(err) = on_row(slot, &self.columns, &refs) {
                        callback_err = Some(err);
                        return Ok(false);
                    }
                }
                Ok(true)
            })?;
        if let Some(err) = callback_err {
            return Ok(Some(Err(err)));
        }
        query_budget::charge(0)?;
        if abort
            || filled_count != self.count
            || !clean()
            || cur_gen() != generation
            || rt.ddl_epoch() != self.epoch
            || rt.ensure_integrity_tombstones_loaded()?
        {
            return Ok(None);
        }
        Ok(Some(Ok(self.count)))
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
