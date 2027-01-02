use super::*;

impl LiveClusterCoordinator {
    pub(super) fn range_trace_enabled() -> bool {
        crate::server::query_envelope::current_query_request_options()
            .is_some_and(|opts| opts.range_trace)
    }
    pub(super) fn logical_partition_id_for_range(
        &self,
        coll_id: &CollectionId,
        range_id: u64,
    ) -> Option<String> {
        if let Some(pid) = self
            .catalog
            .read()
            .range(coll_id, RangeId::new(range_id))
            .and_then(|r| r.logical_partition_id().map(ToOwned::to_owned))
        {
            return Some(pid);
        }
        self.partition_catalog
            .read()
            .collection_ranges(coll_id.as_str())
            .and_then(|ranges| {
                ranges
                    .iter()
                    .find(|r| r.range_id == range_id)
                    .and_then(|r| {
                        r.logical_partition_id
                            .as_ref()
                            .map(|id| id.as_str().to_owned())
                    })
            })
    }
    pub(super) fn emit_single_range_trace(
        &self,
        coll_id: &CollectionId,
        range_id: u64,
        owner_id: String,
        ownership_epoch: u64,
        kind: crate::cluster::range_trace::RangeTouchKind,
    ) {
        if !Self::range_trace_enabled() {
            return;
        }
        let mut trace = crate::cluster::range_trace::QueryRangeTrace::new();
        trace.record(crate::cluster::range_trace::RangeTouch {
            collection: coll_id.as_str().to_owned(),
            logical_partition_id: self.logical_partition_id_for_range(coll_id, range_id),
            range_id,
            owner_id,
            ownership_epoch,
            kind,
        });
        crate::server::query_envelope::record_query_range_trace(trace);
    }
    pub(super) fn emit_multi_range_trace(
        &self,
        coll_id: &CollectionId,
        entries: &[(u64, String, u64)],
        kind: crate::cluster::range_trace::RangeTouchKind,
    ) {
        if !Self::range_trace_enabled() {
            return;
        }
        let mut trace = crate::cluster::range_trace::QueryRangeTrace::new();
        for (range_id, owner_id, ownership_epoch) in entries {
            trace.record(crate::cluster::range_trace::RangeTouch {
                collection: coll_id.as_str().to_owned(),
                logical_partition_id: self.logical_partition_id_for_range(coll_id, *range_id),
                range_id: *range_id,
                owner_id: owner_id.clone(),
                ownership_epoch: *ownership_epoch,
                kind,
            });
        }
        crate::server::query_envelope::record_query_range_trace(trace);
    }
    pub(super) fn ordered_partition_spec_for(
        &self,
        collection: &str,
    ) -> Option<crate::cluster::partitioning::PartitionSpec> {
        let spec = self
            .partition_catalog
            .read()
            .collection_spec(collection)?
            .clone();
        Self::is_ordered_partition_spec(&spec).then_some(spec)
    }
    pub(super) fn collection_uses_ordered_partition_routing(&self, collection: &str) -> bool {
        self.ordered_partition_spec_for(collection).is_some()
    }
    pub(super) fn project_missing_partition_columns(
        &self,
        collection: &str,
        shard_source: &str,
        shard_hidden: Option<&str>,
        tq: &mut TableQuery,
    ) -> (Vec<(String, String)>, Vec<String>) {
        let Some(spec) = self.ordered_partition_spec_for(collection) else {
            return (Vec::new(), Vec::new());
        };
        let mut aliases = Vec::new();
        let mut added = Vec::new();
        for pcol in spec.partition_columns() {
            if pcol.eq_ignore_ascii_case(shard_source) {
                if let Some(h) = shard_hidden {
                    aliases.push((pcol.to_owned(), h.to_owned()));
                }
                continue;
            }
            if let Some(hidden_col) = project_shard_field(tq, pcol) {
                aliases.push((pcol.to_owned(), hidden_col.clone()));
                added.push(hidden_col);
            }
        }
        (aliases, added)
    }
    pub(super) fn plan_pruned_scatter_targets(
        &self,
        coll_id: &CollectionId,
        parsed_tq: Option<&TableQuery>,
    ) -> Option<PrunedScatterDecision> {
        use crate::cluster::partitioning::ScatterPredicate;
        use crate::cluster::range_trace::RangeTouchKind;
        let pc = self.partition_catalog.read();
        let spec = pc.collection_spec(coll_id.as_str())?;
        let predicate = match parsed_tq {
            Some(tq) => table_query_to_scatter_predicate(tq, spec),
            None => ScatterPredicate::Unbounded,
        };
        let plan = pc.plan_pruned_scatter(coll_id.as_str(), &predicate).ok()?;
        let is_pruned = !plan.is_full_scatter;
        let is_point_like = is_pruned
            && plan.targets.len() == 1
            && !plan.trace.is_empty()
            && plan
                .trace
                .iter()
                .all(|t| t.kind == RangeTouchKind::PointRead);
        Some(PrunedScatterDecision {
            target_range_ids: plan.target_range_ids.into_iter().collect(),
            is_pruned,
            is_point_like,
        })
    }
    pub(super) fn refine_statement_for_partition_catalog(
        &self,
        classified: ClusterStatement,
        parsed_expr: Option<&QueryExpr>,
    ) -> ClusterStatement {
        let Some(expr) = parsed_expr else {
            return classified;
        };
        match expr {
            QueryExpr::Insert(ins) => {
                let Some(spec) = self.ordered_partition_spec_for(&ins.table) else {
                    return classified;
                };
                if ins.source.is_some() {
                    return classified;
                }
                let rows: Vec<Vec<Value>> = if !ins.values.is_empty() {
                    ins.values.clone()
                } else {
                    ins.value_exprs
                        .iter()
                        .map(|row| {
                            row.iter()
                                .map(|e| match e {
                                    Expr::Literal { value, .. } => value.clone(),
                                    _ => Value::Null,
                                })
                                .collect()
                        })
                        .collect()
                };
                if rows.is_empty() {
                    return classified;
                }
                let now_ns = i64::try_from(
                    SystemTime::now()
                        .duration_since(UNIX_EPOCH)
                        .unwrap_or_default()
                        .as_nanos(),
                )
                .unwrap_or(i64::MAX);
                let pcols: Vec<String> = spec
                    .partition_columns()
                    .into_iter()
                    .map(ToOwned::to_owned)
                    .collect();
                let mut shard_keys = Vec::with_capacity(rows.len());
                let pc = self.partition_catalog.read();
                for row in &rows {
                    let mut raw_values: BTreeMap<String, Option<Value>> = BTreeMap::new();
                    let mut pk_values: BTreeMap<
                        String,
                        Option<crate::cluster::partitioning::PartitionKeyValue>,
                    > = BTreeMap::new();
                    for pcol in &pcols {
                        let val_opt = if !ins.columns.is_empty() {
                            ins.columns
                                .iter()
                                .position(|c| c.eq_ignore_ascii_case(pcol))
                                .and_then(|idx| row.get(idx))
                                .cloned()
                        } else if pcols.len() == 1 {
                            row.first().cloned()
                        } else {
                            None
                        };
                        match val_opt {
                            Some(Value::Null) => {
                                raw_values.insert(pcol.clone(), None);
                                pk_values.insert(pcol.clone(), None);
                            }
                            Some(v) => {
                                let pk = value_to_partition_key_value_for_column(&spec, pcol, &v);
                                raw_values.insert(pcol.clone(), Some(v));
                                pk_values.insert(pcol.clone(), pk);
                            }
                            None => {}
                        }
                    }
                    if let Err(err) = pc.route_collection_write(&ins.table, &pk_values, now_ns) {
                        return ClusterStatement::Unsupported(err.to_string());
                    }
                    let Some(key_bytes) =
                        encode_partition_routing_key_for_values(&spec, &raw_values)
                    else {
                        return ClusterStatement::Unsupported(format!(
                            "unable to encode partition routing key for `{}`",
                            ins.table
                        ));
                    };
                    shard_keys.push(key_bytes);
                }
                if shard_keys.len() == 1 {
                    if let Some(first_key) = shard_keys.first().cloned() {
                        return ClusterStatement::SingleKeyOp {
                            collection: ins.table.clone(),
                            shard_key: first_key,
                            is_write: true,
                        };
                    }
                }
                ClusterStatement::MultiRowInsert {
                    collection: ins.table.clone(),
                    entity_type: ins.entity_type,
                    columns: ins.columns.clone(),
                    rows,
                    shard_keys,
                }
            }
            QueryExpr::Table(tq) => {
                if matches!(
                    classified,
                    ClusterStatement::LocalOnly
                        | ClusterStatement::ClusterBroadcastSelect
                        | ClusterStatement::Unsupported(_)
                ) {
                    return classified;
                }
                let Some(spec) = self.ordered_partition_spec_for(&tq.table) else {
                    return classified;
                };
                if let Some(eq_values) = extract_all_partition_eq_values(
                    tq.where_expr.as_ref(),
                    tq.filter.as_ref(),
                    &spec,
                ) {
                    if let Some(key_bytes) =
                        encode_partition_routing_key_for_values(&spec, &eq_values)
                    {
                        if let Ok(coll_id) = CollectionId::new(&tq.table) {
                            if self
                                .catalog
                                .read()
                                .route_shard_key(&coll_id, &key_bytes)
                                .is_some()
                            {
                                return ClusterStatement::SingleKeyOp {
                                    collection: tq.table.clone(),
                                    shard_key: key_bytes,
                                    is_write: false,
                                };
                            }
                        }
                    }
                }
                let is_count_star = is_count_star_query(tq);
                let has_filter = tq.where_expr.is_some() || tq.filter.is_some();
                ClusterStatement::ScatterRead {
                    collection: tq.table.clone(),
                    is_count_star,
                    has_filter,
                    limit: tq.limit,
                }
            }
            QueryExpr::Update(upd) => {
                let Some(spec) = self.ordered_partition_spec_for(&upd.table) else {
                    return classified;
                };
                if !matches!(classified, ClusterStatement::SingleKeyOp { .. }) {
                    return classified;
                }
                if let Some(eq_values) = extract_all_partition_eq_values(
                    upd.where_expr.as_ref(),
                    upd.filter.as_ref(),
                    &spec,
                ) {
                    if let Some(key_bytes) =
                        encode_partition_routing_key_for_values(&spec, &eq_values)
                    {
                        return ClusterStatement::SingleKeyOp {
                            collection: upd.table.clone(),
                            shard_key: key_bytes,
                            is_write: true,
                        };
                    }
                }
                classify_scatter_update(upd, &self.shard_column_for(&upd.table))
            }
            QueryExpr::Delete(del) => {
                let Some(spec) = self.ordered_partition_spec_for(&del.table) else {
                    return classified;
                };
                if !matches!(classified, ClusterStatement::SingleKeyOp { .. }) {
                    return classified;
                }
                if let Some(eq_values) = extract_all_partition_eq_values(
                    del.where_expr.as_ref(),
                    del.filter.as_ref(),
                    &spec,
                ) {
                    if let Some(key_bytes) =
                        encode_partition_routing_key_for_values(&spec, &eq_values)
                    {
                        return ClusterStatement::SingleKeyOp {
                            collection: del.table.clone(),
                            shard_key: key_bytes,
                            is_write: true,
                        };
                    }
                }
                classify_scatter_delete(del)
            }
            _ => classified,
        }
    }
    pub(super) fn encode_record_partition_routing_key(
        spec: &crate::cluster::partitioning::PartitionSpec,
        rec: &UnifiedRecord,
        aliases: &[(String, String)],
    ) -> Option<Vec<u8>> {
        let mut vals: BTreeMap<String, Option<Value>> = BTreeMap::new();
        for pcol in spec.partition_columns() {
            let alias = aliases
                .iter()
                .find(|(c, _)| c.eq_ignore_ascii_case(pcol))
                .map(|(_, a)| a.as_str());
            let found = alias
                .and_then(|a| rec.get(a))
                .or_else(|| record_get_ci(rec, pcol))?;
            if matches!(found, Value::Null) {
                vals.insert(pcol.to_owned(), None);
            } else {
                vals.insert(pcol.to_owned(), Some(found.clone()));
            }
        }
        encode_partition_routing_key_for_values(spec, &vals)
    }
    pub(super) fn encode_entity_partition_routing_key(
        spec: &crate::cluster::partitioning::PartitionSpec,
        entity: &crate::storage::UnifiedEntity,
    ) -> Option<Vec<u8>> {
        let mut vals: BTreeMap<String, Option<Value>> = BTreeMap::new();
        for pcol in spec.partition_columns() {
            let found = match &entity.data {
                crate::storage::EntityData::Row(row) => row
                    .named
                    .as_ref()
                    .and_then(|named| {
                        named
                            .iter()
                            .find(|(k, _)| k.eq_ignore_ascii_case(pcol))
                            .map(|(_, v)| v.clone())
                    })
                    .or_else(|| {
                        row.schema.as_ref().and_then(|schema| {
                            schema
                                .iter()
                                .position(|n| n.eq_ignore_ascii_case(pcol))
                                .and_then(|idx| row.columns.get(idx))
                                .cloned()
                        })
                    }),
                crate::storage::EntityData::TimeSeries(point) => {
                    if pcol.eq_ignore_ascii_case("metric") {
                        Some(Value::text(point.metric.clone()))
                    } else if pcol.eq_ignore_ascii_case("timestamp") {
                        Some(Value::UnsignedInteger(point.timestamp_ns))
                    } else if let Some((_, tag)) = point
                        .tags
                        .iter()
                        .find(|(k, _)| k.eq_ignore_ascii_case(pcol))
                    {
                        Some(Value::text(tag.clone()))
                    } else {
                        point
                            .fields
                            .iter()
                            .find(|(k, _)| k.eq_ignore_ascii_case(pcol))
                            .map(|(_, v)| v.clone())
                    }
                }
                _ => None,
            }?;
            if matches!(found, Value::Null) {
                vals.insert(pcol.to_owned(), None);
            } else {
                vals.insert(pcol.to_owned(), Some(found));
            }
        }
        encode_partition_routing_key_for_values(spec, &vals)
    }
}

pub(super) enum ClusterStatement {
    LocalOnly,
    TxnEnd {
        is_commit: bool,
    },
    ClusterBroadcastSelect,
    Ddl {
        collection: String,
        shard_column: String,
        time_bucket_ns: Option<u64>,
        is_create: bool,
        strict_peers: bool,
    },
    SingleKeyOp {
        collection: String,
        shard_key: Vec<u8>,
        is_write: bool,
    },
    MultiRowInsert {
        collection: String,
        entity_type: InsertEntityType,
        columns: Vec<String>,
        rows: Vec<Vec<Value>>,
        shard_keys: Vec<Vec<u8>>,
    },
    ScatterRead {
        collection: String,
        is_count_star: bool,
        has_filter: bool,
        limit: Option<u64>,
    },
    ScatterWrite {
        collection: String,
        is_delete: bool,
    },
    VectorSearch {
        collection: String,
        k: usize,
        is_hybrid: bool,
    },
    DistributedJoin {
        tables: Vec<String>,
    },
    Explain {
        analyze: bool,
        inner_sql: String,
    },
    Unsupported(String),
}

pub(super) fn strip_explain_analyze_prefix_ci(sql: &str) -> Option<&str> {
    let trimmed = sql.trim_start();
    let head = trimmed.get(..7)?;
    if !head.eq_ignore_ascii_case("EXPLAIN") {
        return None;
    }
    let after_explain = &trimmed[7..];
    if after_explain
        .chars()
        .next()
        .is_none_or(|ch| !ch.is_ascii_whitespace())
    {
        return None;
    }
    let rest = after_explain.trim_start();
    let analyze_head = rest.get(..7)?;
    if !analyze_head.eq_ignore_ascii_case("ANALYZE") {
        return None;
    }
    let after_analyze = &rest[7..];
    if after_analyze
        .chars()
        .next()
        .is_none_or(|ch| !ch.is_ascii_whitespace())
    {
        return None;
    }
    let inner = after_analyze.trim_start();
    (!inner.is_empty()).then_some(inner)
}

fn bind_parsed_expr_with_params(
    expr: QueryExpr,
    vectors: &reddb_rql::parser::VectorBindings,
    params: &[Value],
) -> Option<QueryExpr> {
    if let QueryExpr::Explain(explain) = expr {
        let bound_inner = bind_parsed_expr_with_params(*explain.inner, vectors, params)?;
        return Some(QueryExpr::Explain(reddb_rql::ast::ExplainQuery {
            inner: Box::new(bound_inner),
        }));
    }
    if !vectors.searches().is_empty() {
        crate::storage::query::user_params::bind_with_vectors(&expr, vectors, params).ok()
    } else if params.is_empty() {
        Some(expr)
    } else {
        Some(crate::storage::query::user_params::bind(&expr, params).unwrap_or(expr))
    }
}

impl ClusterStatement {
    pub(super) fn rows_of(&self) -> Option<&str> {
        match self {
            Self::SingleKeyOp { collection, .. }
            | Self::MultiRowInsert { collection, .. }
            | Self::ScatterRead { collection, .. }
            | Self::ScatterWrite { collection, .. }
            | Self::VectorSearch { collection, .. } => Some(collection),
            _ => None,
        }
    }
}

pub(super) fn classify_cluster_query_with_expr<F, B>(
    runtime: &RedDBRuntime,
    sql: &str,
    params: &[Value],
    preparsed_expr: Option<&QueryExpr>,
    shard_col_lookup: F,
    time_bucket_lookup: B,
) -> (ClusterStatement, Option<QueryExpr>)
where
    F: Fn(&str) -> String,
    B: Fn(&str) -> Option<u64>,
{
    if preparsed_expr.is_none() {
        if let Some(inner_sql) = strip_explain_analyze_prefix_ci(sql) {
            let Ok((inner_expr, vectors)) = reddb_rql::modes::parse_multi_for_binding(inner_sql)
            else {
                return (ClusterStatement::LocalOnly, None);
            };
            let Some(bound_inner) = bind_parsed_expr_with_params(inner_expr, &vectors, params)
            else {
                return (ClusterStatement::LocalOnly, None);
            };
            let resolved_inner = runtime.resolve_keyword_columns(bound_inner);
            let wrapped = QueryExpr::Explain(reddb_rql::ast::ExplainQuery {
                inner: Box::new(resolved_inner),
            });
            return (
                ClusterStatement::Explain {
                    analyze: true,
                    inner_sql: inner_sql.to_owned(),
                },
                Some(wrapped),
            );
        }
        if let Some(fast) = runtime.try_classify_cluster_fast_key(sql, params, &shard_col_lookup) {
            match fast {
                crate::runtime::ClusterFastKey::TableValue {
                    table,
                    value,
                    is_write,
                } if !is_system_collection(&table) => {
                    let shard_key =
                        value_to_shard_key_bytes_bucketed(&value, time_bucket_lookup(&table));
                    return (
                        ClusterStatement::SingleKeyOp {
                            collection: table,
                            shard_key,
                            is_write,
                        },
                        None,
                    );
                }
                crate::runtime::ClusterFastKey::KvKey {
                    collection,
                    key,
                    is_write,
                } if !is_system_collection(&collection) => {
                    return (
                        ClusterStatement::SingleKeyOp {
                            collection,
                            shard_key: key.into_bytes(),
                            is_write,
                        },
                        None,
                    );
                }
                _ => {}
            }
        }
    }
    let bound_expr = if let Some(expr) = preparsed_expr {
        expr.clone()
    } else {
        let Ok((expr, vectors)) = reddb_rql::modes::parse_multi_for_binding(sql) else {
            return (ClusterStatement::LocalOnly, None);
        };
        let Some(bound) = bind_parsed_expr_with_params(expr, &vectors, params) else {
            return (ClusterStatement::LocalOnly, None);
        };
        bound
    };
    let bound_expr = runtime.resolve_keyword_columns(bound_expr);
    let classified = match &bound_expr {
        QueryExpr::TransactionControl(ctrl) => match ctrl {
            reddb_rql::ast::TxnControl::Commit => ClusterStatement::TxnEnd { is_commit: true },
            reddb_rql::ast::TxnControl::Rollback => ClusterStatement::TxnEnd { is_commit: false },
            reddb_rql::ast::TxnControl::Begin(_)
            | reddb_rql::ast::TxnControl::BeginReadOnly(_)
            | reddb_rql::ast::TxnControl::Savepoint(_)
            | reddb_rql::ast::TxnControl::ReleaseSavepoint(_)
            | reddb_rql::ast::TxnControl::RollbackToSavepoint(_) => ClusterStatement::LocalOnly,
        },
        QueryExpr::CreateTable(ct) => {
            if is_system_collection(&ct.name) {
                ClusterStatement::LocalOnly
            } else {
                use crate::catalog::CollectionModel;
                let shard_col = match ct.collection_model {
                    CollectionModel::KV | CollectionModel::CONFIG => Some("key".into()),
                    CollectionModel::GRAPH => Some("label".into()),
                    CollectionModel::Document => Some(DOCUMENT_SHARD_COLUMN.into()),
                    _ => ct.partition_by.as_ref().map(|p| p.column.clone()),
                }
                .or_else(|| {
                    ct.columns
                        .iter()
                        .find(|c| c.primary_key)
                        .map(|c| c.name.clone())
                })
                .or_else(|| {
                    ct.unique_constraints
                        .iter()
                        .find(|u| u.primary_key)
                        .and_then(|u| u.columns.first().cloned())
                })
                .or_else(|| ct.columns.first().map(|c| c.name.clone()))
                .unwrap_or_else(|| "id".to_string());
                ClusterStatement::Ddl {
                    collection: ct.name.clone(),
                    shard_column: shard_col,
                    time_bucket_ns: None,
                    is_create: true,
                    strict_peers: false,
                }
            }
        }
        QueryExpr::CreateTimeSeries(ts) => {
            if is_system_collection(&ts.name) {
                ClusterStatement::LocalOnly
            } else if let Some(ht) = &ts.hypertable {
                let (shard_col, time_bucket_ns) = match &ht.space_column {
                    Some(space_col) => (space_col.clone(), None),
                    None => (ht.time_column.clone(), Some(ht.chunk_interval_ns)),
                };
                ClusterStatement::Ddl {
                    collection: ts.name.clone(),
                    shard_column: shard_col,
                    time_bucket_ns,
                    is_create: true,
                    strict_peers: false,
                }
            } else {
                let shard_col = ts
                    .session_key
                    .clone()
                    .unwrap_or_else(|| "metric".to_string());
                ClusterStatement::Ddl {
                    collection: ts.name.clone(),
                    shard_column: shard_col,
                    time_bucket_ns: None,
                    is_create: true,
                    strict_peers: false,
                }
            }
        }
        QueryExpr::DropTimeSeries(dt) => {
            if is_system_collection(&dt.name) {
                ClusterStatement::LocalOnly
            } else {
                ClusterStatement::Ddl {
                    collection: dt.name.clone(),
                    shard_column: String::new(),
                    time_bucket_ns: None,
                    is_create: false,
                    strict_peers: true,
                }
            }
        }
        QueryExpr::DropTable(dt) => {
            if is_system_collection(&dt.name) {
                ClusterStatement::LocalOnly
            } else {
                ClusterStatement::Ddl {
                    collection: dt.name.clone(),
                    shard_column: String::new(),
                    time_bucket_ns: None,
                    is_create: false,
                    strict_peers: true,
                }
            }
        }
        QueryExpr::CreateVector(cv) => {
            if is_system_collection(&cv.name) {
                ClusterStatement::LocalOnly
            } else {
                ClusterStatement::Ddl {
                    collection: cv.name.clone(),
                    shard_column: "content".into(),
                    time_bucket_ns: None,
                    is_create: true,
                    strict_peers: false,
                }
            }
        }
        QueryExpr::CreateCollection(cc) => {
            if is_system_collection(&cc.name) {
                ClusterStatement::LocalOnly
            } else {
                ClusterStatement::Ddl {
                    collection: cc.name.clone(),
                    shard_column: match cc.kind.as_str() {
                        "config" | "kv" => "key",
                        "queue" => "queue",
                        "graph" => "label",
                        "document" => DOCUMENT_SHARD_COLUMN,
                        "vector.turbo" => "content",
                        _ => "id",
                    }
                    .into(),
                    time_bucket_ns: None,
                    is_create: true,
                    strict_peers: false,
                }
            }
        }
        QueryExpr::CreateIndex(ci) => {
            if is_system_collection(&ci.table) {
                ClusterStatement::LocalOnly
            } else {
                ClusterStatement::Ddl {
                    collection: ci.table.clone(),
                    shard_column: String::new(),
                    time_bucket_ns: None,
                    is_create: false,
                    strict_peers: true,
                }
            }
        }
        QueryExpr::DropIndex(di) => {
            if is_system_collection(&di.table) {
                ClusterStatement::LocalOnly
            } else {
                ClusterStatement::Ddl {
                    collection: di.table.clone(),
                    shard_column: String::new(),
                    time_bucket_ns: None,
                    is_create: false,
                    strict_peers: true,
                }
            }
        }
        QueryExpr::DropGraph(d) => {
            if is_system_collection(&d.name) {
                ClusterStatement::LocalOnly
            } else {
                ClusterStatement::Ddl {
                    collection: d.name.clone(),
                    shard_column: String::new(),
                    time_bucket_ns: None,
                    is_create: false,
                    strict_peers: true,
                }
            }
        }
        QueryExpr::DropVector(d) => {
            if is_system_collection(&d.name) {
                ClusterStatement::LocalOnly
            } else {
                ClusterStatement::Ddl {
                    collection: d.name.clone(),
                    shard_column: String::new(),
                    time_bucket_ns: None,
                    is_create: false,
                    strict_peers: true,
                }
            }
        }
        QueryExpr::DropDocument(d) => {
            if is_system_collection(&d.name) {
                ClusterStatement::LocalOnly
            } else {
                ClusterStatement::Ddl {
                    collection: d.name.clone(),
                    shard_column: String::new(),
                    time_bucket_ns: None,
                    is_create: false,
                    strict_peers: true,
                }
            }
        }
        QueryExpr::DropKv(d) => {
            if is_system_collection(&d.name) {
                ClusterStatement::LocalOnly
            } else {
                ClusterStatement::Ddl {
                    collection: d.name.clone(),
                    shard_column: String::new(),
                    time_bucket_ns: None,
                    is_create: false,
                    strict_peers: true,
                }
            }
        }
        QueryExpr::DropCollection(d) => {
            if is_system_collection(&d.name) {
                ClusterStatement::LocalOnly
            } else {
                ClusterStatement::Ddl {
                    collection: d.name.clone(),
                    shard_column: String::new(),
                    time_bucket_ns: None,
                    is_create: false,
                    strict_peers: true,
                }
            }
        }
        QueryExpr::AlterTable(a) => {
            if is_system_collection(&a.name) {
                ClusterStatement::LocalOnly
            } else {
                ClusterStatement::Ddl {
                    collection: a.name.clone(),
                    shard_column: String::new(),
                    time_bucket_ns: None,
                    is_create: false,
                    strict_peers: true,
                }
            }
        }
        QueryExpr::CreateMetric(_)
        | QueryExpr::AlterMetric(_)
        | QueryExpr::CreateSlo(_)
        | QueryExpr::CreateSchema(_)
        | QueryExpr::DropSchema(_)
        | QueryExpr::CreateView(_)
        | QueryExpr::DropView(_)
        | QueryExpr::RefreshMaterializedView(_)
        | QueryExpr::CreatePolicy(_)
        | QueryExpr::DropPolicy(_) => ClusterStatement::Ddl {
            collection: String::new(),
            shard_column: String::new(),
            time_bucket_ns: None,
            is_create: false,
            strict_peers: true,
        },
        QueryExpr::Insert(ins) => {
            classify_insert(runtime, ins.clone(), &shard_col_lookup, &time_bucket_lookup)
        }
        QueryExpr::Update(upd) => {
            if is_system_collection(&upd.table) {
                ClusterStatement::LocalOnly
            } else {
                let shard_col = shard_col_lookup(&upd.table);
                let bucket = time_bucket_lookup(&upd.table);
                if update_modifies_shard_column(upd, &shard_col) {
                    ClusterStatement::Unsupported(format!(
                        "unsupported distributed UPDATE on `{}`: modifying shard key column is not supported across sharded ranges",
                        upd.table
                    ))
                } else if upd.source.is_none() {
                    if let Some(key) = extract_equality_key_from_where(
                        upd.where_expr.as_ref(),
                        upd.filter.as_ref(),
                        &shard_col,
                        bucket,
                    ) {
                        ClusterStatement::SingleKeyOp {
                            collection: upd.table.clone(),
                            shard_key: key,
                            is_write: true,
                        }
                    } else {
                        classify_scatter_update(upd, &shard_col)
                    }
                } else {
                    classify_scatter_update(upd, &shard_col)
                }
            }
        }
        QueryExpr::Delete(del) => {
            if is_system_collection(&del.table) {
                ClusterStatement::LocalOnly
            } else {
                let shard_col = shard_col_lookup(&del.table);
                let bucket = time_bucket_lookup(&del.table);
                if del.source.is_none() {
                    if let Some(key) = extract_equality_key_from_where(
                        del.where_expr.as_ref(),
                        del.filter.as_ref(),
                        &shard_col,
                        bucket,
                    ) {
                        ClusterStatement::SingleKeyOp {
                            collection: del.table.clone(),
                            shard_key: key,
                            is_write: true,
                        }
                    } else {
                        classify_scatter_delete(del)
                    }
                } else {
                    classify_scatter_delete(del)
                }
            }
        }
        QueryExpr::Table(tq) => {
            classify_table_read(tq.clone(), &shard_col_lookup, &time_bucket_lookup)
        }
        QueryExpr::KvCommand(kv) => match kv {
            KvCommand::Put {
                collection, key, ..
            }
            | KvCommand::Incr {
                collection, key, ..
            }
            | KvCommand::Cas {
                collection, key, ..
            }
            | KvCommand::Delete {
                collection, key, ..
            }
            | KvCommand::Rotate {
                collection, key, ..
            }
            | KvCommand::Purge { collection, key } => {
                if is_system_collection(collection)
                    || crate::runtime::impl_kv::is_red_config_name(collection)
                {
                    ClusterStatement::LocalOnly
                } else {
                    ClusterStatement::SingleKeyOp {
                        collection: collection.clone(),
                        shard_key: key.as_bytes().to_vec(),
                        is_write: true,
                    }
                }
            }
            KvCommand::Get {
                collection, key, ..
            }
            | KvCommand::Reveal {
                collection, key, ..
            }
            | KvCommand::History { collection, key } => {
                if is_system_collection(collection)
                    || crate::runtime::impl_kv::is_red_config_name(collection)
                {
                    ClusterStatement::LocalOnly
                } else {
                    ClusterStatement::SingleKeyOp {
                        collection: collection.clone(),
                        shard_key: key.as_bytes().to_vec(),
                        is_write: false,
                    }
                }
            }
            KvCommand::InvalidateTags { collection, .. } => {
                if is_system_collection(collection)
                    || crate::runtime::impl_kv::is_red_config_name(collection)
                {
                    ClusterStatement::LocalOnly
                } else {
                    ClusterStatement::Unsupported(format!(
                        "unsupported distributed KV INVALIDATE TAGS on `{collection}` across sharded ranges"
                    ))
                }
            }
            KvCommand::List { .. } | KvCommand::Watch { .. } => ClusterStatement::LocalOnly,
        },
        QueryExpr::ConfigCommand(cfg) => {
            use reddb_rql::ast::ConfigCommand;
            match cfg {
                ConfigCommand::Put {
                    collection, key, ..
                }
                | ConfigCommand::Rotate {
                    collection, key, ..
                }
                | ConfigCommand::Delete { collection, key } => {
                    if is_system_collection(collection) {
                        ClusterStatement::LocalOnly
                    } else {
                        ClusterStatement::SingleKeyOp {
                            collection: collection.clone(),
                            shard_key: key.as_bytes().to_vec(),
                            is_write: true,
                        }
                    }
                }
                ConfigCommand::Get { collection, key }
                | ConfigCommand::Resolve { collection, key }
                | ConfigCommand::History { collection, key } => {
                    if is_system_collection(collection) {
                        ClusterStatement::LocalOnly
                    } else {
                        ClusterStatement::SingleKeyOp {
                            collection: collection.clone(),
                            shard_key: key.as_bytes().to_vec(),
                            is_write: false,
                        }
                    }
                }
                ConfigCommand::List { .. }
                | ConfigCommand::Watch { .. }
                | ConfigCommand::InvalidVolatileOperation { .. } => ClusterStatement::LocalOnly,
            }
        }
        QueryExpr::CreateQueue(q) => {
            if is_system_collection(&q.name) {
                ClusterStatement::LocalOnly
            } else {
                ClusterStatement::Ddl {
                    collection: q.name.clone(),
                    shard_column: "queue".into(),
                    time_bucket_ns: None,
                    is_create: true,
                    strict_peers: false,
                }
            }
        }
        QueryExpr::AlterQueue(q) => {
            if is_system_collection(&q.name) {
                ClusterStatement::LocalOnly
            } else {
                ClusterStatement::Ddl {
                    collection: q.name.clone(),
                    shard_column: String::new(),
                    time_bucket_ns: None,
                    is_create: false,
                    strict_peers: true,
                }
            }
        }
        QueryExpr::DropQueue(q) => {
            if is_system_collection(&q.name) {
                ClusterStatement::LocalOnly
            } else {
                ClusterStatement::Ddl {
                    collection: q.name.clone(),
                    shard_column: String::new(),
                    time_bucket_ns: None,
                    is_create: false,
                    strict_peers: true,
                }
            }
        }
        QueryExpr::QueueCommand(q) => {
            use reddb_rql::ast::QueueCommand;
            match q {
                QueueCommand::GroupCreate { queue, .. } => {
                    if is_system_collection(queue) {
                        ClusterStatement::LocalOnly
                    } else {
                        ClusterStatement::Ddl {
                            collection: queue.clone(),
                            shard_column: String::new(),
                            time_bucket_ns: None,
                            is_create: false,
                            strict_peers: true,
                        }
                    }
                }
                QueueCommand::Push { queue, .. }
                | QueueCommand::PushBatch { queue, .. }
                | QueueCommand::Pop { queue, .. }
                | QueueCommand::Purge { queue }
                | QueueCommand::GroupSeek { queue, .. }
                | QueueCommand::GroupRead { queue, .. }
                | QueueCommand::Claim { queue, .. }
                | QueueCommand::Ack { queue, .. }
                | QueueCommand::AckBatch { queue, .. }
                | QueueCommand::Extend { queue, .. }
                | QueueCommand::Nack { queue, .. } => {
                    if is_system_collection(queue) {
                        ClusterStatement::LocalOnly
                    } else {
                        ClusterStatement::SingleKeyOp {
                            collection: queue.clone(),
                            shard_key: queue.as_bytes().to_vec(),
                            is_write: true,
                        }
                    }
                }
                QueueCommand::Peek { queue, .. }
                | QueueCommand::Len { queue }
                | QueueCommand::Pending { queue, .. } => {
                    if is_system_collection(queue) {
                        ClusterStatement::LocalOnly
                    } else {
                        ClusterStatement::SingleKeyOp {
                            collection: queue.clone(),
                            shard_key: queue.as_bytes().to_vec(),
                            is_write: false,
                        }
                    }
                }
                QueueCommand::Move {
                    source,
                    destination,
                    ..
                } => {
                    if is_system_collection(source) && is_system_collection(destination) {
                        ClusterStatement::LocalOnly
                    } else if source == destination {
                        ClusterStatement::SingleKeyOp {
                            collection: source.clone(),
                            shard_key: source.as_bytes().to_vec(),
                            is_write: true,
                        }
                    } else {
                        ClusterStatement::Unsupported(format!(
                            "unsupported cross-queue MOVE `{source}` -> `{destination}` across sharded ranges"
                        ))
                    }
                }
            }
        }
        QueryExpr::CreateStream(s) => {
            if is_system_collection(&s.name) {
                ClusterStatement::LocalOnly
            } else {
                ClusterStatement::Ddl {
                    collection: s.name.clone(),
                    shard_column: "stream".into(),
                    time_bucket_ns: None,
                    is_create: true,
                    strict_peers: false,
                }
            }
        }
        QueryExpr::AlterStream(s) => {
            if is_system_collection(&s.name) {
                ClusterStatement::LocalOnly
            } else {
                ClusterStatement::Ddl {
                    collection: s.name.clone(),
                    shard_column: String::new(),
                    time_bucket_ns: None,
                    is_create: false,
                    strict_peers: true,
                }
            }
        }
        QueryExpr::DropStream(s) => {
            if is_system_collection(&s.name) {
                ClusterStatement::LocalOnly
            } else {
                ClusterStatement::Ddl {
                    collection: s.name.clone(),
                    shard_column: String::new(),
                    time_bucket_ns: None,
                    is_create: false,
                    strict_peers: true,
                }
            }
        }
        QueryExpr::StreamCommand(cmd) => {
            use reddb_rql::ast::StreamCommand;
            match cmd {
                StreamCommand::GroupCreate { stream, .. }
                | StreamCommand::GroupDrop { stream, .. } => {
                    if is_system_collection(stream) {
                        ClusterStatement::LocalOnly
                    } else {
                        ClusterStatement::Ddl {
                            collection: stream.clone(),
                            shard_column: String::new(),
                            time_bucket_ns: None,
                            is_create: false,
                            strict_peers: true,
                        }
                    }
                }
                StreamCommand::Append { stream, .. }
                | StreamCommand::AppendBatch { stream, .. }
                | StreamCommand::CommitOffset { stream, .. }
                | StreamCommand::Seek { stream, .. }
                | StreamCommand::Trim { stream, .. }
                | StreamCommand::Read {
                    stream,
                    auto_commit: true,
                    ..
                } => {
                    if is_system_collection(stream) {
                        ClusterStatement::LocalOnly
                    } else {
                        ClusterStatement::SingleKeyOp {
                            collection: stream.clone(),
                            shard_key: stream.as_bytes().to_vec(),
                            is_write: true,
                        }
                    }
                }
                StreamCommand::Read {
                    stream,
                    auto_commit: false,
                    ..
                }
                | StreamCommand::GetOffset { stream, .. }
                | StreamCommand::Len { stream, .. } => {
                    if is_system_collection(stream) {
                        ClusterStatement::LocalOnly
                    } else {
                        ClusterStatement::SingleKeyOp {
                            collection: stream.clone(),
                            shard_key: stream.as_bytes().to_vec(),
                            is_write: false,
                        }
                    }
                }
            }
        }
        QueryExpr::QueueSelect(q) => {
            if is_system_collection(&q.queue) {
                ClusterStatement::LocalOnly
            } else {
                ClusterStatement::SingleKeyOp {
                    collection: q.queue.clone(),
                    shard_key: q.queue.as_bytes().to_vec(),
                    is_write: false,
                }
            }
        }
        QueryExpr::ProbabilisticCommand(p) => {
            use crate::runtime::SKETCHES_STATE_COLLECTION;
            use reddb_rql::ast::ProbabilisticCommand;
            match p {
                ProbabilisticCommand::CreateHll { name, .. }
                | ProbabilisticCommand::CreateSketch { name, .. }
                | ProbabilisticCommand::CreateFilter { name, .. }
                | ProbabilisticCommand::DropHll { name, .. }
                | ProbabilisticCommand::DropSketch { name, .. }
                | ProbabilisticCommand::DropFilter { name, .. }
                | ProbabilisticCommand::HllAdd { name, .. }
                | ProbabilisticCommand::SketchAdd { name, .. }
                | ProbabilisticCommand::FilterAdd { name, .. }
                | ProbabilisticCommand::FilterDelete { name, .. } => {
                    if is_system_collection(name) {
                        ClusterStatement::LocalOnly
                    } else {
                        ClusterStatement::SingleKeyOp {
                            collection: SKETCHES_STATE_COLLECTION.to_string(),
                            shard_key: name.as_bytes().to_vec(),
                            is_write: true,
                        }
                    }
                }
                ProbabilisticCommand::HllCount { names } => {
                    if names.len() == 1 && !is_system_collection(&names[0]) {
                        ClusterStatement::SingleKeyOp {
                            collection: SKETCHES_STATE_COLLECTION.to_string(),
                            shard_key: names[0].as_bytes().to_vec(),
                            is_write: false,
                        }
                    } else {
                        ClusterStatement::LocalOnly
                    }
                }
                ProbabilisticCommand::HllInfo { name }
                | ProbabilisticCommand::SketchCount { name, .. }
                | ProbabilisticCommand::SketchInfo { name }
                | ProbabilisticCommand::FilterCheck { name, .. }
                | ProbabilisticCommand::FilterCount { name }
                | ProbabilisticCommand::FilterInfo { name } => {
                    if is_system_collection(name) {
                        ClusterStatement::LocalOnly
                    } else {
                        ClusterStatement::SingleKeyOp {
                            collection: SKETCHES_STATE_COLLECTION.to_string(),
                            shard_key: name.as_bytes().to_vec(),
                            is_write: false,
                        }
                    }
                }
                ProbabilisticCommand::HllMerge { dest, .. }
                | ProbabilisticCommand::SketchMerge { dest, .. } => {
                    ClusterStatement::Unsupported(format!(
                        "unsupported distributed probabilistic MERGE into `{dest}` across sharded ranges"
                    ))
                }
            }
        }
        QueryExpr::SetConfig { key, .. } => {
            if key == "durability.mode" || key.starts_with("durability.") {
                ClusterStatement::Ddl {
                    collection: String::new(),
                    shard_column: String::new(),
                    time_bucket_ns: None,
                    is_create: false,
                    strict_peers: false,
                }
            } else {
                ClusterStatement::LocalOnly
            }
        }
        QueryExpr::Truncate(t) => {
            if is_system_collection(&t.name) {
                ClusterStatement::LocalOnly
            } else {
                ClusterStatement::Unsupported(format!(
                    "unsupported distributed TRUNCATE on `{}` across sharded ranges",
                    t.name
                ))
            }
        }
        QueryExpr::CopyFrom(c) => {
            if is_system_collection(&c.table) {
                ClusterStatement::LocalOnly
            } else {
                ClusterStatement::Unsupported(format!(
                    "unsupported distributed COPY FROM into `{}` across sharded ranges",
                    c.table
                ))
            }
        }
        QueryExpr::Function(func) => match func.as_ref() {
            reddb_rql::stored_function::FunctionCommand::Show { .. } => ClusterStatement::LocalOnly,
            reddb_rql::stored_function::FunctionCommand::Create { .. }
            | reddb_rql::stored_function::FunctionCommand::Drop { .. }
            | reddb_rql::stored_function::FunctionCommand::Call { .. } => {
                ClusterStatement::Unsupported(
                    "unsupported in sharded cluster: stored function DDL/CALL cannot silently run on a single node"
                        .to_string(),
                )
            }
        },
        QueryExpr::TreeCommand(cmd) => match cmd {
            reddb_rql::ast::TreeCommand::Validate { .. } => ClusterStatement::LocalOnly,
            reddb_rql::ast::TreeCommand::Insert { .. }
            | reddb_rql::ast::TreeCommand::Move { .. }
            | reddb_rql::ast::TreeCommand::Delete { .. }
            | reddb_rql::ast::TreeCommand::Rebalance { .. } => ClusterStatement::Unsupported(
                "unsupported distributed TREE mutation across sharded ranges".to_string(),
            ),
        },
        QueryExpr::MigratePolicyMode { dry_run: true, .. } => ClusterStatement::LocalOnly,
        QueryExpr::CreateTree(_)
        | QueryExpr::DropTree(_)
        | QueryExpr::CreateVcsRef(_)
        | QueryExpr::DropVcsRef(_)
        | QueryExpr::ForkStore(_)
        | QueryExpr::PromoteFork(_)
        | QueryExpr::DropFork(_)
        | QueryExpr::VcsCommand(_)
        | QueryExpr::SetSecret { .. }
        | QueryExpr::DeleteSecret { .. }
        | QueryExpr::SetKv { .. }
        | QueryExpr::DeleteKv { .. }
        | QueryExpr::CreateMigration(_)
        | QueryExpr::ApplyMigration(_)
        | QueryExpr::RollbackMigration(_)
        | QueryExpr::EventsBackfill(_)
        | QueryExpr::CreateSequence(_)
        | QueryExpr::DropSequence(_)
        | QueryExpr::CreateServer(_)
        | QueryExpr::DropServer(_)
        | QueryExpr::CreateForeignTable(_)
        | QueryExpr::DropForeignTable(_)
        | QueryExpr::Grant(_)
        | QueryExpr::Revoke(_)
        | QueryExpr::AlterUser(_)
        | QueryExpr::CreateUser(_)
        | QueryExpr::CreateIamPolicy { .. }
        | QueryExpr::DropIamPolicy { .. }
        | QueryExpr::AttachPolicy { .. }
        | QueryExpr::DetachPolicy { .. }
        | QueryExpr::MigratePolicyMode { dry_run: false, .. } => ClusterStatement::Unsupported(
            "unsupported mutating or administrative DDL/DML statement in sharded cluster mode"
                .to_string(),
        ),
        QueryExpr::Vector(v) => {
            if is_system_collection(&v.collection) {
                ClusterStatement::LocalOnly
            } else {
                ClusterStatement::VectorSearch {
                    collection: v.collection.clone(),
                    k: v.k.max(1),
                    is_hybrid: false,
                }
            }
        }
        QueryExpr::Hybrid(h) => {
            if is_system_collection(&h.vector.collection) {
                ClusterStatement::LocalOnly
            } else {
                ClusterStatement::VectorSearch {
                    collection: h.vector.collection.clone(),
                    k: h.limit.unwrap_or(h.vector.k).max(1),
                    is_hybrid: true,
                }
            }
        }
        QueryExpr::Join(_) => {
            let tables: Vec<String> = crate::runtime::impl_core::collect_table_refs(&bound_expr)
                .into_iter()
                .filter(|table| !is_system_collection(table))
                .collect();
            if tables.is_empty() {
                ClusterStatement::LocalOnly
            } else {
                ClusterStatement::DistributedJoin { tables }
            }
        }
        QueryExpr::Explain(_) => {
            let inner_sql = crate::runtime::impl_core::strip_explain_prefix(sql)
                .unwrap_or(sql)
                .to_owned();
            ClusterStatement::Explain {
                analyze: false,
                inner_sql,
            }
        }
        QueryExpr::Graph(_)
        | QueryExpr::Path(_)
        | QueryExpr::GraphCommand(_)
        | QueryExpr::SearchCommand(_)
        | QueryExpr::Ask(_)
        | QueryExpr::ShowConfig { .. }
        | QueryExpr::ShowSecrets { .. }
        | QueryExpr::ShowTenant
        | QueryExpr::SetTenant(_)
        | QueryExpr::ShowPolicies { .. }
        | QueryExpr::ShowEffectivePermissions { .. }
        | QueryExpr::ExplainAlter(_)
        | QueryExpr::ExplainMigration(_)
        | QueryExpr::SimulatePolicy { .. }
        | QueryExpr::LintPolicy { .. }
        | QueryExpr::Scrub { .. }
        | QueryExpr::MaintenanceCommand(_)
        | QueryExpr::EventsBackfillStatus { .. }
        | QueryExpr::RankOf(_)
        | QueryExpr::ApproxRankOf(_)
        | QueryExpr::RankRange(_) => ClusterStatement::LocalOnly,
    };
    (classified, Some(bound_expr))
}

pub(super) fn cmp_range_bound(a: &RangeBound, b: &RangeBound) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    match (a, b) {
        (RangeBound::Min, RangeBound::Min) | (RangeBound::Max, RangeBound::Max) => Ordering::Equal,
        (RangeBound::Min, _) | (_, RangeBound::Max) => Ordering::Less,
        (RangeBound::Max, _) | (_, RangeBound::Min) => Ordering::Greater,
        (RangeBound::Key(ka), RangeBound::Key(kb)) => ka.cmp(kb),
    }
}

pub(super) fn ranges_cover_full_keyspace(sorted_ranges: &[&RangeOwnership]) -> bool {
    let Some(first) = sorted_ranges.first() else {
        return false;
    };
    if *first.bounds().lower() != RangeBound::Min {
        return false;
    }
    for pair in sorted_ranges.windows(2) {
        if pair[0].bounds().upper() != pair[1].bounds().lower() {
            return false;
        }
    }
    sorted_ranges
        .last()
        .is_some_and(|last| *last.bounds().upper() == RangeBound::Max)
}

pub(super) fn expr_contains_subquery(expr: &Expr) -> bool {
    let mut found = false;
    reddb_engine::query::parameters::visit_expr(expr, &mut |part| {
        if matches!(part, Expr::Subquery { .. }) {
            found = true;
        }
    });
    found
}

pub(super) fn update_modifies_shard_column(
    upd: &reddb_rql::ast::UpdateQuery,
    shard_col: &str,
) -> bool {
    let hits_target = |name: &str| {
        if shard_col == DOCUMENT_SHARD_COLUMN {
            let lower = name.to_ascii_lowercase();
            lower == "id"
                || lower == "body"
                || lower.starts_with("id.")
                || lower.starts_with("body.id")
        } else {
            name.eq_ignore_ascii_case(shard_col)
        }
    };
    upd.assignment_exprs
        .iter()
        .any(|(name, _)| hits_target(name))
        || upd.assignments.iter().any(|(name, _)| hits_target(name))
}

pub(super) fn classify_scatter_update(
    upd: &reddb_rql::ast::UpdateQuery,
    shard_col: &str,
) -> ClusterStatement {
    if update_modifies_shard_column(upd, shard_col) {
        return ClusterStatement::Unsupported(format!(
            "unsupported distributed UPDATE on `{}`: modifying shard key column is not supported across sharded ranges",
            upd.table
        ));
    }
    if upd.source.is_some() {
        return ClusterStatement::Unsupported(format!(
            "unsupported distributed UPDATE ... FROM / MERGE on `{}` across sharded ranges",
            upd.table
        ));
    }
    if upd.returning.is_some() {
        return ClusterStatement::Unsupported(format!(
            "unsupported distributed secondary-key UPDATE ... RETURNING on `{}` across sharded ranges",
            upd.table
        ));
    }
    if upd.claim_limit.is_some() || upd.limit.is_some() || !upd.order_by.is_empty() {
        return ClusterStatement::Unsupported(format!(
            "unsupported distributed secondary-key UPDATE with LIMIT/ORDER BY/CLAIM on `{}` across sharded ranges",
            upd.table
        ));
    }
    if upd.where_expr.as_ref().is_some_and(expr_contains_subquery)
        || upd
            .assignment_exprs
            .iter()
            .any(|(_, expr)| expr_contains_subquery(expr))
    {
        return ClusterStatement::Unsupported(format!(
            "unsupported distributed secondary-key UPDATE with subquery on `{}` across sharded ranges",
            upd.table
        ));
    }
    ClusterStatement::ScatterWrite {
        collection: upd.table.clone(),
        is_delete: false,
    }
}

pub(super) fn classify_scatter_delete(del: &reddb_rql::ast::DeleteQuery) -> ClusterStatement {
    if del.source.is_some() {
        return ClusterStatement::Unsupported(format!(
            "unsupported distributed DELETE ... USING on `{}` across sharded ranges",
            del.table
        ));
    }
    if del.returning.is_some() {
        return ClusterStatement::Unsupported(format!(
            "unsupported distributed secondary-key DELETE ... RETURNING on `{}` across sharded ranges",
            del.table
        ));
    }
    if del.where_expr.as_ref().is_some_and(expr_contains_subquery) {
        return ClusterStatement::Unsupported(format!(
            "unsupported distributed secondary-key DELETE with subquery on `{}` across sharded ranges",
            del.table
        ));
    }
    ClusterStatement::ScatterWrite {
        collection: del.table.clone(),
        is_delete: true,
    }
}

pub(super) fn placing_column(
    runtime: &RedDBRuntime,
    table: &str,
    columns: &[String],
    shard_col: &str,
) -> Result<usize, String> {
    let position = |name: &str| columns.iter().position(|c| c.eq_ignore_ascii_case(name));
    if let Some(idx) = position(shard_col) {
        return Ok(idx);
    }
    use crate::catalog::CollectionModel;
    let model = runtime
        .db()
        .collection_contract_arc(table)
        .map(|contract| contract.declared_model);
    match model {
        Some(CollectionModel::Table(_)) if !columns.is_empty() => Err(format!(
            "unsupported in a cluster: an INSERT into `{table}` must name the column `{shard_col}`, because its value decides which server keeps the row. A default or a generated number isn't filled in"
        )),
        Some(CollectionModel::TIME_SERIES) if shard_col.eq_ignore_ascii_case("metric") => {
            Ok(position("event_name").unwrap_or(0))
        }
        _ => Ok(0),
    }
}

pub(super) fn filled_in_tenant(
    runtime: &RedDBRuntime,
    table: &str,
    shard_col: &str,
) -> Option<String> {
    let column = runtime.tenant_column(table)?;
    if !column.eq_ignore_ascii_case(shard_col) {
        return None;
    }
    crate::runtime::execution_context::current_tenant()
}

pub(super) fn insert_for_tenant(ins: InsertQuery, tenant: String) -> ClusterStatement {
    let shard_key = value_to_shard_key_bytes(&Value::text(tenant));
    let rows = ins.values.len().max(ins.value_exprs.len());
    if rows == 1 {
        return ClusterStatement::SingleKeyOp {
            collection: ins.table,
            shard_key,
            is_write: true,
        };
    }
    ClusterStatement::MultiRowInsert {
        collection: ins.table,
        entity_type: ins.entity_type,
        columns: ins.columns,
        rows: ins.values,
        shard_keys: vec![shard_key; rows],
    }
}

pub(super) fn classify_insert<F, B>(
    runtime: &RedDBRuntime,
    ins: InsertQuery,
    shard_col_lookup: &F,
    time_bucket_lookup: &B,
) -> ClusterStatement
where
    F: Fn(&str) -> String,
    B: Fn(&str) -> Option<u64>,
{
    if is_system_collection(&ins.table) {
        return ClusterStatement::LocalOnly;
    }
    if ins.source.is_some() {
        return ClusterStatement::Unsupported(format!(
            "unsupported distributed INSERT ... SELECT into `{}` across sharded ranges",
            ins.table
        ));
    }
    let shard_col = shard_col_lookup(&ins.table);
    let time_bucket_ns = time_bucket_lookup(&ins.table);
    let col_idx = match placing_column(runtime, &ins.table, &ins.columns, &shard_col) {
        Ok(idx) => idx,
        Err(reason) => match filled_in_tenant(runtime, &ins.table, &shard_col) {
            Some(tenant) => return insert_for_tenant(ins, tenant),
            None => return ClusterStatement::Unsupported(reason),
        },
    };
    let rows: Vec<Vec<Value>> = if !ins.values.is_empty() {
        ins.values
    } else {
        ins.value_exprs
            .iter()
            .map(|row| {
                row.iter()
                    .map(|e| match e {
                        Expr::Literal { value, .. } => value.clone(),
                        _ => Value::Null,
                    })
                    .collect()
            })
            .collect()
    };
    if rows.is_empty() {
        return ClusterStatement::Unsupported(format!(
            "unsupported distributed INSERT into `{}`: no extractable row values",
            ins.table
        ));
    }
    let shard_keys: Vec<Vec<u8>> = rows
        .iter()
        .filter_map(|row| {
            if shard_col == DOCUMENT_SHARD_COLUMN {
                return row.first().map(native_document_key);
            }
            if ins.entity_type == InsertEntityType::Vector
                && shard_col == "content"
                && !ins
                    .columns
                    .iter()
                    .any(|c| c.eq_ignore_ascii_case("content"))
            {
                return Some(value_to_shard_key_bytes(&Value::Null));
            }
            row.get(col_idx)
                .map(|v| value_to_shard_key_bytes_bucketed(v, time_bucket_ns))
        })
        .collect();
    if shard_keys.len() != rows.len() {
        return ClusterStatement::Unsupported(format!(
            "unsupported distributed INSERT into `{}`: unable to extract shard keys for all rows",
            ins.table
        ));
    }
    if rows.len() == 1 {
        ClusterStatement::SingleKeyOp {
            collection: ins.table,
            shard_key: shard_keys.into_iter().next().unwrap(),
            is_write: true,
        }
    } else {
        ClusterStatement::MultiRowInsert {
            collection: ins.table,
            entity_type: ins.entity_type,
            columns: ins.columns,
            rows,
            shard_keys,
        }
    }
}

pub(super) fn classify_table_read<F, B>(
    tq: TableQuery,
    shard_col_lookup: &F,
    time_bucket_lookup: &B,
) -> ClusterStatement
where
    F: Fn(&str) -> String,
    B: Fn(&str) -> Option<u64>,
{
    if is_cluster_hypertable_maintenance_select(&tq) {
        return ClusterStatement::ClusterBroadcastSelect;
    }
    if tq.table.is_empty() || is_system_collection(&tq.table) {
        return ClusterStatement::LocalOnly;
    }
    let shard_col = shard_col_lookup(&tq.table);
    let time_bucket_ns = time_bucket_lookup(&tq.table);
    if let Some(key) = extract_equality_key_from_where(
        tq.where_expr.as_ref(),
        tq.filter.as_ref(),
        &shard_col,
        time_bucket_ns,
    ) {
        return ClusterStatement::SingleKeyOp {
            collection: tq.table,
            shard_key: key,
            is_write: false,
        };
    }
    if let Some(interval_ns) = time_bucket_ns.filter(|&v| v > 0) {
        if let Some(chunk_key) = extract_single_chunk_bucket_from_where(
            tq.where_expr.as_ref(),
            tq.filter.as_ref(),
            &shard_col,
            interval_ns,
        ) {
            return ClusterStatement::SingleKeyOp {
                collection: tq.table,
                shard_key: chunk_key,
                is_write: false,
            };
        }
    }
    if compares_rows_of_servers(&tq, &shard_col) {
        return ClusterStatement::LocalOnly;
    }
    let is_count_star = is_count_star_query(&tq);
    let has_filter = tq.where_expr.is_some() || tq.filter.is_some();
    ClusterStatement::ScatterRead {
        collection: tq.table,
        is_count_star,
        has_filter,
        limit: tq.limit,
    }
}

pub(super) fn compares_rows_of_servers(tq: &TableQuery, shard_col: &str) -> bool {
    let is_shard_col = |expr: &Expr| {
        matches!(expr, Expr::Column { field, .. }
            if field_ref_column_name(field)
                .is_some_and(|name| name.eq_ignore_ascii_case(shard_col)))
    };
    let selected = || {
        tq.select_items.iter().filter_map(|item| match item {
            SelectItem::Expr { expr, .. } => Some(expr),
            SelectItem::Wildcard => None,
        })
    };
    if !tq.distinct_on.is_empty() {
        if !tq.distinct_on.iter().any(is_shard_col) {
            return true;
        }
    } else if tq.distinct
        && !tq.select_items.is_empty()
        && !tq.select_items.contains(&SelectItem::Wildcard)
        && !selected().any(is_shard_col)
    {
        return true;
    }
    let sort_keys = tq.order_by.iter().filter_map(|key| key.expr.as_ref());
    selected().chain(sort_keys).any(|expr| {
        let mut found = false;
        reddb_engine::query::parameters::visit_expr(expr, &mut |part| {
            found |= matches!(part, Expr::WindowFunctionCall { window, .. }
                if !window.partition_by.iter().any(is_shard_col));
        });
        found
    })
}

pub(super) fn is_cluster_hypertable_maintenance_select(tq: &TableQuery) -> bool {
    let matches_fn = |name: &str| {
        name.eq_ignore_ascii_case("HYPERTABLE_DROP_CHUNKS_BEFORE")
            || name.eq_ignore_ascii_case("HYPERTABLE_SWEEP_EXPIRED")
            || name.eq_ignore_ascii_case("HYPERTABLE_SWEEP_ALL_EXPIRED")
            || name.eq_ignore_ascii_case("HYPERTABLE_SET_TTL")
    };
    for item in &tq.select_items {
        if let SelectItem::Expr {
            expr: Expr::FunctionCall { name, .. },
            ..
        } = item
        {
            if matches_fn(name) {
                return true;
            }
        }
    }
    for col in &tq.columns {
        if let Projection::Function(func, _) = col {
            if matches_fn(func) {
                return true;
            }
        }
    }
    false
}

pub(super) fn is_literal_count_star_call(name: &str, args: &[Expr]) -> bool {
    if !name.eq_ignore_ascii_case("count") {
        return false;
    }
    match args {
        [] => true,
        [Expr::Column { field, .. }] => field_ref_column_name(field).as_deref() == Some("*"),
        _ => false,
    }
}

pub(super) fn is_count_star_query(tq: &TableQuery) -> bool {
    if tq.distinct
        || !tq.distinct_on.is_empty()
        || !tq.group_by.is_empty()
        || !tq.group_by_exprs.is_empty()
        || !tq.grouping_sets.is_empty()
        || tq.having_expr.is_some()
        || tq.having.is_some()
        || tq.sessionize.is_some()
        || tq.expand.is_some()
        || !tq.order_by.is_empty()
    {
        return false;
    }
    if !tq.select_items.is_empty() {
        if tq.select_items.len() != 1 {
            return false;
        }
        return matches!(
            &tq.select_items[0],
            SelectItem::Expr {
                expr: Expr::FunctionCall { name, args, .. },
                ..
            } if is_literal_count_star_call(name, args)
        );
    }
    if tq.columns.len() == 1 {
        if let Projection::Function(func, args) = &tq.columns[0] {
            return func.eq_ignore_ascii_case("count")
                && (args.is_empty()
                    || matches!(args.as_slice(), [Projection::All])
                    || matches!(args.as_slice(), [Projection::Column(c)] if c == "*"));
        }
    }
    false
}

pub(super) fn count_star_output_name(tq: Option<&TableQuery>) -> &str {
    let Some(tq) = tq else {
        return "count(*)";
    };
    if let [SelectItem::Expr {
        alias: Some(alias), ..
    }] = tq.select_items.as_slice()
    {
        return alias.as_str();
    }
    if let [Projection::Alias(_, alias)] = tq.columns.as_slice() {
        return alias.as_str();
    }
    "count(*)"
}

pub(super) fn is_system_collection(name: &str) -> bool {
    name.starts_with("red.")
        || name.starts_with("pg_")
        || name.starts_with("information_schema")
        || name.eq_ignore_ascii_case("any")
}

pub(super) fn extract_equality_key_from_where(
    where_expr: Option<&Expr>,
    filter: Option<&Filter>,
    shard_col: &str,
    time_bucket_ns: Option<u64>,
) -> Option<Vec<u8>> {
    if let Some(expr) = where_expr {
        if let Some(key) = extract_eq_from_expr(expr, shard_col, time_bucket_ns) {
            return Some(key);
        }
    }
    if let Some(f) = filter {
        return extract_eq_from_filter(f, shard_col, time_bucket_ns);
    }
    None
}

pub(super) struct PrunedScatterDecision {
    pub(super) target_range_ids: BTreeSet<u64>,
    pub(super) is_pruned: bool,
    pub(super) is_point_like: bool,
}

pub(super) fn find_partition_list_group(
    raw: &str,
    groups: &BTreeMap<String, Vec<String>>,
    allow_default: bool,
) -> Option<String> {
    groups
        .iter()
        .find(|(_, members)| members.iter().any(|v| v == raw))
        .map(|(name, _)| name.clone())
        .or_else(|| {
            allow_default.then(|| crate::cluster::partitioning::DEFAULT_LIST_GROUP.to_owned())
        })
}

pub(super) fn value_as_list_text(value: &Value) -> Option<String> {
    match value {
        Value::Text(s) => Some(s.to_string()),
        Value::Integer(n) | Value::BigInt(n) => Some(n.to_string()),
        Value::UnsignedInteger(u) => Some(u.to_string()),
        Value::Boolean(b) => Some(if *b { "true" } else { "false" }.to_owned()),
        _ => None,
    }
}

pub(super) fn value_as_ordered_i64(value: &Value) -> Option<i64> {
    match value {
        Value::Integer(n) | Value::BigInt(n) | Value::Timestamp(n) | Value::TimestampMs(n) => {
            Some(*n)
        }
        Value::UnsignedInteger(u) => i64::try_from(*u).ok(),
        _ => None,
    }
}

pub(super) fn encode_partition_routing_key_for_values(
    spec: &crate::cluster::partitioning::PartitionSpec,
    values: &BTreeMap<String, Option<Value>>,
) -> Option<Vec<u8>> {
    use crate::cluster::partitioning::{
        encode_ordered_i64, encode_partition_key_prefix, hash_key_to_slot, PartitionSpec,
    };
    let lookup = |col: &str| -> Option<Option<&Value>> {
        values
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(col))
            .map(|(_, v)| v.as_ref())
    };
    match spec {
        PartitionSpec::Hash { column, .. } => {
            let val = lookup(column)??;
            Some(value_to_shard_key_bytes(val))
        }
        PartitionSpec::List {
            column,
            groups,
            allow_default,
            has_null_partition,
        } => {
            let Some(val) = lookup(column)? else {
                return has_null_partition.then(|| vec![0x00u8]);
            };
            let raw = value_as_list_text(val)?;
            let group = find_partition_list_group(&raw, groups, *allow_default)?;
            let slot = hash_key_to_slot(raw.as_bytes());
            let prefix = encode_partition_key_prefix(Some(&group), None, Some(slot));
            let mut out = Vec::with_capacity(prefix.len() + 1);
            out.push(0x01u8);
            out.extend_from_slice(&prefix);
            Some(out)
        }
        PartitionSpec::Range {
            column,
            has_null_partition,
            ..
        } => {
            let Some(val) = lookup(column)? else {
                return has_null_partition.then(|| vec![0x00u8]);
            };
            if let Some(n) = value_as_ordered_i64(val) {
                let mut out = Vec::with_capacity(9);
                out.push(0x01u8);
                out.extend_from_slice(&encode_ordered_i64(n));
                return Some(out);
            }
            match val {
                Value::Text(s) => {
                    let mut out = Vec::with_capacity(s.len() + 1);
                    out.push(0x01u8);
                    out.extend_from_slice(s.as_bytes());
                    Some(out)
                }
                Value::Blob(b) => Some(b.clone()),
                _ => None,
            }
        }
        PartitionSpec::Composite {
            scheme,
            null_partition_columns,
        } => {
            let list_group = match scheme.list_level() {
                Some((col, groups, allow_default)) => {
                    let Some(val) = lookup(col)? else {
                        return null_partition_columns.contains(col).then(|| vec![0x00u8]);
                    };
                    let raw = value_as_list_text(val)?;
                    Some(find_partition_list_group(&raw, groups, allow_default)?)
                }
                None => None,
            };
            let window_start_ns = match scheme.time_range_level() {
                Some((col, window_ns, _)) => {
                    let Some(val) = lookup(col)? else {
                        return null_partition_columns.contains(col).then(|| vec![0x00u8]);
                    };
                    let ts = value_as_ordered_i64(val)?;
                    let start = ts.div_euclid(window_ns).checked_mul(window_ns)?;
                    Some(start)
                }
                None => None,
            };
            let hash_slot = match scheme.hash_level() {
                Some((col, _)) => {
                    let Some(val) = lookup(col)? else {
                        return null_partition_columns.contains(col).then(|| vec![0x00u8]);
                    };
                    hash_key_to_slot(&value_to_shard_key_bytes(val))
                }
                None => 0u16,
            };
            Some(encode_partition_key_prefix(
                list_group.as_deref(),
                window_start_ns,
                Some(hash_slot),
            ))
        }
    }
}

pub(super) fn canonical_partition_column<'a>(
    spec: &'a crate::cluster::partitioning::PartitionSpec,
    field: &reddb_rql::ast::FieldRef,
) -> Option<&'a str> {
    let col_name = field_ref_column_name(field)?;
    spec.partition_columns()
        .into_iter()
        .find(|pcol| pcol.eq_ignore_ascii_case(&col_name))
}

pub(super) fn value_to_partition_key_value_for_column(
    spec: &crate::cluster::partitioning::PartitionSpec,
    column: &str,
    value: &Value,
) -> Option<crate::cluster::partitioning::PartitionKeyValue> {
    use crate::cluster::partitioning::{PartitionKeyValue, PartitionSpec};
    if matches!(value, Value::Null) {
        return None;
    }
    let is_hash = match spec {
        PartitionSpec::Hash { column: c, .. } => c.eq_ignore_ascii_case(column),
        PartitionSpec::Composite { scheme, .. } => scheme
            .hash_level()
            .is_some_and(|(c, _)| c.eq_ignore_ascii_case(column)),
        _ => false,
    };
    if is_hash {
        return Some(PartitionKeyValue::Bytes(value_to_shard_key_bytes(value)));
    }
    let is_list = match spec {
        PartitionSpec::List { column: c, .. } => c.eq_ignore_ascii_case(column),
        PartitionSpec::Composite { scheme, .. } => scheme
            .list_level()
            .is_some_and(|(c, _, _)| c.eq_ignore_ascii_case(column)),
        _ => false,
    };
    if is_list {
        return value_as_list_text(value).map(PartitionKeyValue::Text);
    }
    if let Some(n) = value_as_ordered_i64(value) {
        return Some(PartitionKeyValue::TimestampNs(n));
    }
    match value {
        Value::Text(s) => Some(PartitionKeyValue::Text(s.to_string())),
        Value::Blob(b) => Some(PartitionKeyValue::Bytes(b.clone())),
        _ => None,
    }
}

pub(super) fn table_query_to_scatter_predicate(
    tq: &TableQuery,
    spec: &crate::cluster::partitioning::PartitionSpec,
) -> crate::cluster::partitioning::ScatterPredicate {
    use crate::cluster::partitioning::ScatterPredicate;
    match (tq.where_expr.as_ref(), tq.filter.as_ref()) {
        (None, None) => ScatterPredicate::Unbounded,
        (Some(expr), None) => expr_to_scatter_predicate(expr, spec, 0),
        (None, Some(filter)) => filter_to_scatter_predicate(filter, spec, 0),
        (Some(expr), Some(filter)) => ScatterPredicate::And(vec![
            expr_to_scatter_predicate(expr, spec, 1),
            filter_to_scatter_predicate(filter, spec, 1),
        ]),
    }
}

pub(super) fn bin_op_to_range_compare(
    op: BinOp,
    flipped: bool,
) -> Option<crate::cluster::partitioning::RangeCompareOp> {
    use crate::cluster::partitioning::RangeCompareOp;
    match (op, flipped) {
        (BinOp::Gt, false) | (BinOp::Lt, true) => Some(RangeCompareOp::Gt),
        (BinOp::Ge, false) | (BinOp::Le, true) => Some(RangeCompareOp::Ge),
        (BinOp::Lt, false) | (BinOp::Gt, true) => Some(RangeCompareOp::Lt),
        (BinOp::Le, false) | (BinOp::Ge, true) => Some(RangeCompareOp::Le),
        _ => None,
    }
}

pub(super) fn compare_op_to_range_compare(
    op: CompareOp,
    flipped: bool,
) -> Option<crate::cluster::partitioning::RangeCompareOp> {
    use crate::cluster::partitioning::RangeCompareOp;
    match (op, flipped) {
        (CompareOp::Gt, false) | (CompareOp::Lt, true) => Some(RangeCompareOp::Gt),
        (CompareOp::Ge, false) | (CompareOp::Le, true) => Some(RangeCompareOp::Ge),
        (CompareOp::Lt, false) | (CompareOp::Gt, true) => Some(RangeCompareOp::Lt),
        (CompareOp::Le, false) | (CompareOp::Ge, true) => Some(RangeCompareOp::Le),
        _ => None,
    }
}

pub(super) fn expr_to_scatter_predicate(
    expr: &Expr,
    spec: &crate::cluster::partitioning::PartitionSpec,
    depth: usize,
) -> crate::cluster::partitioning::ScatterPredicate {
    use crate::cluster::partitioning::{ScatterPredicate, SCATTER_PREDICATE_MAX_DEPTH};
    let non_prunable = |reason: &str| ScatterPredicate::NonPrunable {
        reason: reason.to_owned(),
    };
    if depth >= SCATTER_PREDICATE_MAX_DEPTH {
        return non_prunable("predicate depth limit exceeded");
    }
    match expr {
        Expr::BinaryOp {
            op: BinOp::And,
            lhs,
            rhs,
            ..
        } => ScatterPredicate::And(vec![
            expr_to_scatter_predicate(lhs, spec, depth + 1),
            expr_to_scatter_predicate(rhs, spec, depth + 1),
        ]),
        Expr::BinaryOp {
            op: BinOp::Or,
            lhs,
            rhs,
            ..
        } => ScatterPredicate::Or(vec![
            expr_to_scatter_predicate(lhs, spec, depth + 1),
            expr_to_scatter_predicate(rhs, spec, depth + 1),
        ]),
        Expr::BinaryOp {
            op: BinOp::Eq,
            lhs,
            rhs,
            ..
        } => match (lhs.as_ref(), rhs.as_ref()) {
            (Expr::Column { field, .. }, Expr::Literal { value, .. })
            | (Expr::Literal { value, .. }, Expr::Column { field, .. }) => {
                let Some(col) = canonical_partition_column(spec, field) else {
                    return non_prunable("non-partition equality column");
                };
                let Some(pk) = value_to_partition_key_value_for_column(spec, col, value) else {
                    return non_prunable("unconvertible equality literal");
                };
                ScatterPredicate::Eq {
                    column: col.to_owned(),
                    value: pk,
                }
            }
            _ => non_prunable("complex equality expression"),
        },
        Expr::BinaryOp { op, lhs, rhs, .. }
            if matches!(op, BinOp::Gt | BinOp::Ge | BinOp::Lt | BinOp::Le) =>
        {
            match (lhs.as_ref(), rhs.as_ref()) {
                (Expr::Column { field, .. }, Expr::Literal { value, .. }) => {
                    let Some(col) = canonical_partition_column(spec, field) else {
                        return non_prunable("non-partition comparison column");
                    };
                    let Some(range_op) = bin_op_to_range_compare(*op, false) else {
                        return non_prunable("unsupported compare op");
                    };
                    let Some(pk) = value_to_partition_key_value_for_column(spec, col, value) else {
                        return non_prunable("unconvertible comparison literal");
                    };
                    ScatterPredicate::Compare {
                        column: col.to_owned(),
                        op: range_op,
                        value: pk,
                    }
                }
                (Expr::Literal { value, .. }, Expr::Column { field, .. }) => {
                    let Some(col) = canonical_partition_column(spec, field) else {
                        return non_prunable("non-partition comparison column");
                    };
                    let Some(range_op) = bin_op_to_range_compare(*op, true) else {
                        return non_prunable("unsupported compare op");
                    };
                    let Some(pk) = value_to_partition_key_value_for_column(spec, col, value) else {
                        return non_prunable("unconvertible comparison literal");
                    };
                    ScatterPredicate::Compare {
                        column: col.to_owned(),
                        op: range_op,
                        value: pk,
                    }
                }
                _ => non_prunable("complex comparison expression"),
            }
        }
        Expr::InList {
            target,
            values,
            negated: false,
            ..
        } => {
            let Expr::Column { field, .. } = target.as_ref() else {
                return non_prunable("non-column IN target");
            };
            let Some(col) = canonical_partition_column(spec, field) else {
                return non_prunable("non-partition IN column");
            };
            let mut converted = Vec::with_capacity(values.len());
            for item in values {
                let Expr::Literal { value, .. } = item else {
                    return non_prunable("non-literal IN element");
                };
                let Some(pk) = value_to_partition_key_value_for_column(spec, col, value) else {
                    return non_prunable("unconvertible IN literal");
                };
                converted.push(pk);
            }
            ScatterPredicate::InList {
                column: col.to_owned(),
                values: converted,
            }
        }
        Expr::Between {
            target,
            low,
            high,
            negated: false,
            ..
        } => {
            let Expr::Column { field, .. } = target.as_ref() else {
                return non_prunable("non-column BETWEEN target");
            };
            let Some(col) = canonical_partition_column(spec, field) else {
                return non_prunable("non-partition BETWEEN column");
            };
            let (Expr::Literal { value: lo_val, .. }, Expr::Literal { value: hi_val, .. }) =
                (low.as_ref(), high.as_ref())
            else {
                return non_prunable("non-literal BETWEEN bounds");
            };
            let (Some(lo_pk), Some(hi_pk)) = (
                value_to_partition_key_value_for_column(spec, col, lo_val),
                value_to_partition_key_value_for_column(spec, col, hi_val),
            ) else {
                return non_prunable("unconvertible BETWEEN bounds");
            };
            ScatterPredicate::Between {
                column: col.to_owned(),
                low: lo_pk,
                high: hi_pk,
            }
        }
        Expr::IsNull {
            operand,
            negated: false,
            ..
        } => {
            let Expr::Column { field, .. } = operand.as_ref() else {
                return non_prunable("non-column IS NULL operand");
            };
            let Some(col) = canonical_partition_column(spec, field) else {
                return non_prunable("non-partition IS NULL column");
            };
            ScatterPredicate::IsNull {
                column: col.to_owned(),
            }
        }
        _ => non_prunable("unsupported predicate expression"),
    }
}

pub(super) fn filter_to_scatter_predicate(
    filter: &Filter,
    spec: &crate::cluster::partitioning::PartitionSpec,
    depth: usize,
) -> crate::cluster::partitioning::ScatterPredicate {
    use crate::cluster::partitioning::{ScatterPredicate, SCATTER_PREDICATE_MAX_DEPTH};
    let non_prunable = |reason: &str| ScatterPredicate::NonPrunable {
        reason: reason.to_owned(),
    };
    if depth >= SCATTER_PREDICATE_MAX_DEPTH {
        return non_prunable("predicate depth limit exceeded");
    }
    match filter {
        Filter::And(l, r) => ScatterPredicate::And(vec![
            filter_to_scatter_predicate(l, spec, depth + 1),
            filter_to_scatter_predicate(r, spec, depth + 1),
        ]),
        Filter::Or(l, r) => ScatterPredicate::Or(vec![
            filter_to_scatter_predicate(l, spec, depth + 1),
            filter_to_scatter_predicate(r, spec, depth + 1),
        ]),
        Filter::Compare { field, op, value } => {
            let Some(col) = canonical_partition_column(spec, field) else {
                return non_prunable("non-partition filter column");
            };
            let Some(pk) = value_to_partition_key_value_for_column(spec, col, value) else {
                return non_prunable("unconvertible filter value");
            };
            if *op == CompareOp::Eq {
                ScatterPredicate::Eq {
                    column: col.to_owned(),
                    value: pk,
                }
            } else if let Some(range_op) = compare_op_to_range_compare(*op, false) {
                ScatterPredicate::Compare {
                    column: col.to_owned(),
                    op: range_op,
                    value: pk,
                }
            } else {
                non_prunable("unsupported filter compare op")
            }
        }
        Filter::CompareExpr { lhs, op, rhs } => {
            let bin = match op {
                CompareOp::Eq => BinOp::Eq,
                CompareOp::Ne => BinOp::Ne,
                CompareOp::Lt => BinOp::Lt,
                CompareOp::Le => BinOp::Le,
                CompareOp::Gt => BinOp::Gt,
                CompareOp::Ge => BinOp::Ge,
            };
            expr_to_scatter_predicate(
                &Expr::BinaryOp {
                    op: bin,
                    lhs: Box::new(lhs.clone()),
                    rhs: Box::new(rhs.clone()),
                    span: reddb_rql::ast::Span::default(),
                },
                spec,
                depth + 1,
            )
        }
        Filter::In { field, values } => {
            let Some(col) = canonical_partition_column(spec, field) else {
                return non_prunable("non-partition IN column");
            };
            let mut converted = Vec::with_capacity(values.len());
            for value in values {
                let Some(pk) = value_to_partition_key_value_for_column(spec, col, value) else {
                    return non_prunable("unconvertible IN literal");
                };
                converted.push(pk);
            }
            ScatterPredicate::InList {
                column: col.to_owned(),
                values: converted,
            }
        }
        Filter::Between { field, low, high } => {
            let Some(col) = canonical_partition_column(spec, field) else {
                return non_prunable("non-partition BETWEEN column");
            };
            let (Some(lo_pk), Some(hi_pk)) = (
                value_to_partition_key_value_for_column(spec, col, low),
                value_to_partition_key_value_for_column(spec, col, high),
            ) else {
                return non_prunable("unconvertible BETWEEN bounds");
            };
            ScatterPredicate::Between {
                column: col.to_owned(),
                low: lo_pk,
                high: hi_pk,
            }
        }
        Filter::IsNull(field) => {
            let Some(col) = canonical_partition_column(spec, field) else {
                return non_prunable("non-partition IS NULL column");
            };
            ScatterPredicate::IsNull {
                column: col.to_owned(),
            }
        }
        _ => non_prunable("unsupported filter expression"),
    }
}

pub(super) fn extract_all_partition_eq_values(
    where_expr: Option<&Expr>,
    filter: Option<&Filter>,
    spec: &crate::cluster::partitioning::PartitionSpec,
) -> Option<BTreeMap<String, Option<Value>>> {
    fn record_eq(
        out: &mut BTreeMap<String, Option<Value>>,
        conflict: &mut bool,
        col: &str,
        val: Option<Value>,
    ) {
        if let Some(existing) = out.get(col) {
            if *existing != val {
                *conflict = true;
            }
        } else {
            out.insert(col.to_owned(), val);
        }
    }
    fn collect_expr(
        expr: &Expr,
        spec: &crate::cluster::partitioning::PartitionSpec,
        out: &mut BTreeMap<String, Option<Value>>,
        conflict: &mut bool,
    ) {
        match expr {
            Expr::BinaryOp {
                op: BinOp::And,
                lhs,
                rhs,
                ..
            } => {
                collect_expr(lhs, spec, out, conflict);
                collect_expr(rhs, spec, out, conflict);
            }
            Expr::BinaryOp {
                op: BinOp::Eq,
                lhs,
                rhs,
                ..
            } => match (lhs.as_ref(), rhs.as_ref()) {
                (Expr::Column { field, .. }, Expr::Literal { value, .. })
                | (Expr::Literal { value, .. }, Expr::Column { field, .. }) => {
                    if let Some(col) = canonical_partition_column(spec, field) {
                        record_eq(
                            out,
                            conflict,
                            col,
                            (!matches!(value, Value::Null)).then(|| value.clone()),
                        );
                    }
                }
                _ => {}
            },
            Expr::IsNull {
                operand,
                negated: false,
                ..
            } => {
                if let Expr::Column { field, .. } = operand.as_ref() {
                    if let Some(col) = canonical_partition_column(spec, field) {
                        record_eq(out, conflict, col, None);
                    }
                }
            }
            _ => {}
        }
    }
    fn collect_filter(
        filter: &Filter,
        spec: &crate::cluster::partitioning::PartitionSpec,
        out: &mut BTreeMap<String, Option<Value>>,
        conflict: &mut bool,
    ) {
        match filter {
            Filter::And(l, r) => {
                collect_filter(l, spec, out, conflict);
                collect_filter(r, spec, out, conflict);
            }
            Filter::Compare {
                field,
                op: CompareOp::Eq,
                value,
            } => {
                if let Some(col) = canonical_partition_column(spec, field) {
                    record_eq(
                        out,
                        conflict,
                        col,
                        (!matches!(value, Value::Null)).then(|| value.clone()),
                    );
                }
            }
            Filter::IsNull(field) => {
                if let Some(col) = canonical_partition_column(spec, field) {
                    record_eq(out, conflict, col, None);
                }
            }
            _ => {}
        }
    }
    let mut out = BTreeMap::new();
    let mut conflict = false;
    if let Some(expr) = where_expr {
        collect_expr(expr, spec, &mut out, &mut conflict);
    }
    if let Some(f) = filter {
        collect_filter(f, spec, &mut out, &mut conflict);
    }
    if conflict {
        return None;
    }
    let required_cols = spec.partition_columns();
    if required_cols.is_empty() || !required_cols.iter().all(|col| out.contains_key(*col)) {
        return None;
    }
    Some(out)
}

pub(super) fn scatter_shard_field(shard: &str) -> &str {
    if shard == DOCUMENT_SHARD_COLUMN {
        "body"
    } else {
        shard
    }
}

pub(super) fn project_shard_field(tq: &mut TableQuery, source: &str) -> Option<String> {
    if tq.distinct
        || !tq.distinct_on.is_empty()
        || !tq.group_by.is_empty()
        || !tq.group_by_exprs.is_empty()
        || tq.sessionize.is_some()
    {
        return None;
    }
    let projections = reddb_rql::sql_lowering::effective_table_projections(tq);
    let mut present = false;
    let mut shadowed = false;
    for projection in &projections {
        match projection {
            Projection::All => present = true,
            Projection::Column(name) => present |= name == source,
            Projection::Field(field, None) => present |= field_ref_matches(field, source),
            Projection::Alias(_, alias) | Projection::Field(_, Some(alias)) => {
                shadowed |= alias == source;
            }
            _ => return None,
        }
    }
    if present && !shadowed {
        return None;
    }
    let mut hidden = "__reddb_shard_key".to_string();
    while projections.iter().any(|p| match p {
        Projection::Column(name)
        | Projection::Alias(_, name)
        | Projection::Field(_, Some(name)) => name == &hidden,
        Projection::Field(field, None) => field_ref_matches(field, &hidden),
        _ => false,
    }) {
        hidden.push('_');
    }
    if !tq.select_items.is_empty() {
        tq.select_items.push(SelectItem::Expr {
            expr: Expr::Column {
                field: reddb_rql::ast::FieldRef::TableColumn {
                    table: tq.alias.clone().unwrap_or_else(|| tq.table.clone()),
                    column: source.to_string(),
                },
                span: reddb_rql::ast::Span::default(),
            },
            alias: Some(hidden.clone()),
        });
    }
    tq.columns
        .push(Projection::Alias(source.to_string(), hidden.clone()));
    Some(hidden)
}

pub(super) struct ScatterSortKey {
    pub(super) column: String,
    pub(super) fallback_column: Option<String>,
    pub(super) ascending: bool,
    pub(super) nulls_first: bool,
}

pub(super) struct ScatterSortPlan {
    pub(super) keys: Vec<ScatterSortKey>,
    pub(super) hidden_columns: Vec<String>,
}

pub(super) fn plan_and_inject_scatter_sort_keys(
    tq: &mut TableQuery,
    inject_into_query: bool,
) -> RedDBResult<Option<ScatterSortPlan>> {
    if tq.order_by.is_empty() {
        return Ok(None);
    }
    if tq.distinct
        || !tq.distinct_on.is_empty()
        || !tq.group_by.is_empty()
        || !tq.group_by_exprs.is_empty()
        || tq.sessionize.is_some()
    {
        return Ok(None);
    }
    let mut explicit_aliases: HashMap<String, String> = HashMap::new();
    let mut explicit_unaliased: HashMap<String, String> = HashMap::new();
    let mut ordered_output_names: Vec<Option<String>> = Vec::new();
    let mut all_used_names: HashSet<String> = HashSet::new();
    if !tq.select_items.is_empty() {
        for item in &tq.select_items {
            match item {
                SelectItem::Wildcard => {
                    ordered_output_names.push(None);
                }
                SelectItem::Expr {
                    expr,
                    alias: Some(alias),
                } => {
                    let lower = alias.to_ascii_lowercase();
                    explicit_aliases.insert(lower.clone(), alias.clone());
                    all_used_names.insert(lower);
                    ordered_output_names.push(Some(alias.clone()));
                    let _ = expr;
                }
                SelectItem::Expr { expr, alias: None } => {
                    if let Expr::Column { field, .. } = expr {
                        if let Some(col) = field_ref_column_name(field) {
                            let lower = col.to_ascii_lowercase();
                            explicit_unaliased.insert(lower.clone(), col.clone());
                            all_used_names.insert(lower);
                            ordered_output_names.push(Some(col));
                        } else {
                            ordered_output_names.push(None);
                        }
                    } else {
                        ordered_output_names.push(None);
                    }
                }
            }
        }
    } else {
        for proj in reddb_rql::sql_lowering::effective_table_projections(tq) {
            match proj {
                Projection::All => ordered_output_names.push(None),
                Projection::Column(name) => {
                    let lower = name.to_ascii_lowercase();
                    explicit_unaliased.insert(lower.clone(), name.clone());
                    all_used_names.insert(lower);
                    ordered_output_names.push(Some(name));
                }
                Projection::Field(field, None) => {
                    if let Some(col) = field_ref_column_name(&field) {
                        let lower = col.to_ascii_lowercase();
                        explicit_unaliased.insert(lower.clone(), col.clone());
                        all_used_names.insert(lower);
                        ordered_output_names.push(Some(col));
                    } else {
                        ordered_output_names.push(None);
                    }
                }
                Projection::Alias(_, alias) | Projection::Field(_, Some(alias)) => {
                    let lower = alias.to_ascii_lowercase();
                    explicit_aliases.insert(lower.clone(), alias.clone());
                    all_used_names.insert(lower);
                    ordered_output_names.push(Some(alias));
                }
                _ => ordered_output_names.push(None),
            }
        }
    }
    let mut keys = Vec::with_capacity(tq.order_by.len());
    let mut hidden_columns = Vec::new();
    let mut extra_select_items: Vec<SelectItem> = Vec::new();
    let mut extra_projections: Vec<Projection> = Vec::new();
    for (idx, clause) in tq.order_by.iter().enumerate() {
        if let Some(Expr::Literal {
            value: Value::Integer(pos),
            ..
        }) = &clause.expr
        {
            if *pos >= 1 {
                let ord_idx = (*pos - 1) as usize;
                if let Some(Some(out_name)) = ordered_output_names.get(ord_idx) {
                    keys.push(ScatterSortKey {
                        column: out_name.clone(),
                        fallback_column: None,
                        ascending: clause.ascending,
                        nulls_first: clause.nulls_first,
                    });
                    continue;
                }
            }
        }
        let is_simple_column = matches!(clause.expr, None | Some(Expr::Column { .. }));
        let key_opt = order_clause_column_key(clause);
        if is_simple_column {
            if let Some(ref col) = key_opt {
                let lower = col.to_ascii_lowercase();
                if let Some(alias_name) = explicit_aliases.get(&lower) {
                    keys.push(ScatterSortKey {
                        column: alias_name.clone(),
                        fallback_column: None,
                        ascending: clause.ascending,
                        nulls_first: clause.nulls_first,
                    });
                    continue;
                }
                if let Some(unaliased_name) = explicit_unaliased.get(&lower) {
                    keys.push(ScatterSortKey {
                        column: unaliased_name.clone(),
                        fallback_column: None,
                        ascending: clause.ascending,
                        nulls_first: clause.nulls_first,
                    });
                    continue;
                }
            }
        }
        let mut hidden = format!("__reddb_sort_key_{idx}");
        while all_used_names.contains(&hidden.to_ascii_lowercase()) {
            hidden.push('_');
        }
        all_used_names.insert(hidden.to_ascii_lowercase());
        if inject_into_query {
            let sort_expr = match &clause.expr {
                Some(expr) => expr.clone(),
                None => Expr::Column {
                    field: clause.field.clone(),
                    span: reddb_rql::ast::Span::default(),
                },
            };
            if !tq.select_items.is_empty() {
                extra_select_items.push(SelectItem::Expr {
                    expr: sort_expr,
                    alias: Some(hidden.clone()),
                });
            } else if let Some(ref src_col) = key_opt {
                extra_projections.push(Projection::Alias(src_col.clone(), hidden.clone()));
            } else {
                return Err(RedDBError::InvalidOperation(
                    "unsupported distributed ORDER BY expression without SELECT projection list"
                        .to_string(),
                ));
            }
            if !tq.columns.is_empty() {
                if let Some(ref src_col) = key_opt {
                    extra_projections.push(Projection::Alias(src_col.clone(), hidden.clone()));
                }
            }
        }
        hidden_columns.push(hidden.clone());
        keys.push(ScatterSortKey {
            column: hidden,
            fallback_column: key_opt,
            ascending: clause.ascending,
            nulls_first: clause.nulls_first,
        });
    }
    if inject_into_query {
        if !extra_select_items.is_empty() {
            tq.select_items.extend(extra_select_items);
        }
        if !extra_projections.is_empty() {
            tq.columns.extend(extra_projections);
        }
    }
    Ok(Some(ScatterSortPlan {
        keys,
        hidden_columns,
    }))
}

pub(super) fn add_columns(columns: &mut Vec<String>, more: Vec<String>) {
    if columns.is_empty() {
        *columns = more;
        return;
    }
    let known = columns.len();
    for name in more {
        if !columns.contains(&name) {
            columns.push(name);
        }
    }
    if columns.len() > known {
        columns.sort();
    }
}

pub(super) fn strip_hidden_scatter_sort_columns(
    result: &mut RuntimeQueryResult,
    sort_plan: Option<&ScatterSortPlan>,
) {
    let Some(plan) = sort_plan else {
        return;
    };
    if plan.hidden_columns.is_empty() {
        return;
    }
    result
        .result
        .columns
        .retain(|c| !plan.hidden_columns.iter().any(|h| h == c));
    for row in &mut result.result.records {
        for hidden in &plan.hidden_columns {
            row.remove_column(hidden);
        }
    }
}

pub(super) fn field_ref_matches(field: &reddb_rql::ast::FieldRef, shard_col: &str) -> bool {
    match field {
        reddb_rql::ast::FieldRef::TableColumn { column, .. } => {
            column.eq_ignore_ascii_case(shard_col)
        }
        reddb_rql::ast::FieldRef::NodeProperty { property, .. }
        | reddb_rql::ast::FieldRef::EdgeProperty { property, .. } => {
            property.eq_ignore_ascii_case(shard_col)
        }
        reddb_rql::ast::FieldRef::NodeId { .. } => shard_col.eq_ignore_ascii_case("id"),
    }
}

pub(super) fn extract_eq_from_expr(
    expr: &Expr,
    shard_col: &str,
    time_bucket_ns: Option<u64>,
) -> Option<Vec<u8>> {
    match expr {
        Expr::BinaryOp { op, lhs, rhs, .. } => match op {
            reddb_rql::ast::BinOp::Eq => match (lhs.as_ref(), rhs.as_ref()) {
                (Expr::Column { field, .. }, Expr::Literal { value, .. })
                | (Expr::Literal { value, .. }, Expr::Column { field, .. })
                    if field_ref_matches(field, shard_col) =>
                {
                    Some(value_to_shard_key_bytes_bucketed(value, time_bucket_ns))
                }
                _ => None,
            },
            reddb_rql::ast::BinOp::And => extract_eq_from_expr(lhs, shard_col, time_bucket_ns)
                .or_else(|| extract_eq_from_expr(rhs, shard_col, time_bucket_ns)),
            _ => None,
        },
        _ => None,
    }
}

pub(super) fn extract_eq_from_filter(
    filter: &Filter,
    shard_col: &str,
    time_bucket_ns: Option<u64>,
) -> Option<Vec<u8>> {
    match filter {
        Filter::Compare { field, op, value }
            if *op == CompareOp::Eq && field_ref_matches(field, shard_col) =>
        {
            Some(value_to_shard_key_bytes_bucketed(value, time_bucket_ns))
        }
        Filter::And(lhs, rhs) => extract_eq_from_filter(lhs, shard_col, time_bucket_ns)
            .or_else(|| extract_eq_from_filter(rhs, shard_col, time_bucket_ns)),
        _ => None,
    }
}

pub(super) fn extract_single_chunk_bucket_from_where(
    where_expr: Option<&Expr>,
    filter: Option<&Filter>,
    time_col: &str,
    interval_ns: u64,
) -> Option<Vec<u8>> {
    let mut lower_inc: Option<u64> = None;
    let mut upper_inc: Option<u64> = None;
    fn visit_expr(expr: &Expr, time_col: &str, lower: &mut Option<u64>, upper: &mut Option<u64>) {
        if let Expr::BinaryOp { op, lhs, rhs, .. } = expr {
            match op {
                reddb_rql::ast::BinOp::And => {
                    visit_expr(lhs, time_col, lower, upper);
                    visit_expr(rhs, time_col, lower, upper);
                }
                reddb_rql::ast::BinOp::Ge
                | reddb_rql::ast::BinOp::Gt
                | reddb_rql::ast::BinOp::Le
                | reddb_rql::ast::BinOp::Lt => {
                    if let (Expr::Column { field, .. }, Expr::Literal { value, .. }) =
                        (lhs.as_ref(), rhs.as_ref())
                    {
                        if field_ref_matches(field, time_col) {
                            if let Some(ts) = value_as_u64_ns(value) {
                                match op {
                                    reddb_rql::ast::BinOp::Ge => {
                                        *lower = Some(lower.map_or(ts, |v| v.max(ts)));
                                    }
                                    reddb_rql::ast::BinOp::Gt => {
                                        let v = ts.saturating_add(1);
                                        *lower = Some(lower.map_or(v, |cur| cur.max(v)));
                                    }
                                    reddb_rql::ast::BinOp::Le => {
                                        *upper = Some(upper.map_or(ts, |v| v.min(ts)));
                                    }
                                    reddb_rql::ast::BinOp::Lt if ts > 0 => {
                                        let v = ts - 1;
                                        *upper = Some(upper.map_or(v, |cur| cur.min(v)));
                                    }
                                    _ => {}
                                }
                            }
                        }
                    }
                }
                _ => {}
            }
        }
    }
    fn visit_filter(
        filter: &Filter,
        time_col: &str,
        lower: &mut Option<u64>,
        upper: &mut Option<u64>,
    ) {
        match filter {
            Filter::And(l, r) => {
                visit_filter(l, time_col, lower, upper);
                visit_filter(r, time_col, lower, upper);
            }
            Filter::Compare { field, op, value } if field_ref_matches(field, time_col) => {
                if let Some(ts) = value_as_u64_ns(value) {
                    match op {
                        CompareOp::Ge => *lower = Some(lower.map_or(ts, |v| v.max(ts))),
                        CompareOp::Gt => {
                            let v = ts.saturating_add(1);
                            *lower = Some(lower.map_or(v, |cur| cur.max(v)));
                        }
                        CompareOp::Le => *upper = Some(upper.map_or(ts, |v| v.min(ts))),
                        CompareOp::Lt if ts > 0 => {
                            let v = ts - 1;
                            *upper = Some(upper.map_or(v, |cur| cur.min(v)));
                        }
                        _ => {}
                    }
                }
            }
            _ => {}
        }
    }
    if let Some(expr) = where_expr {
        visit_expr(expr, time_col, &mut lower_inc, &mut upper_inc);
    }
    if let Some(f) = filter {
        visit_filter(f, time_col, &mut lower_inc, &mut upper_inc);
    }
    let (lo, hi) = (lower_inc?, upper_inc?);
    if lo <= hi && (lo / interval_ns) == (hi / interval_ns) {
        let bucket_start = (lo / interval_ns) * interval_ns;
        return Some(bucket_start.to_string().into_bytes());
    }
    None
}

pub(super) fn value_as_u64_ns(val: &Value) -> Option<u64> {
    match val {
        Value::Integer(n) | Value::BigInt(n) | Value::Timestamp(n) if *n >= 0 => Some(*n as u64),
        Value::UnsignedInteger(n) => Some(*n),
        _ => None,
    }
}

pub(super) fn metrics_shard_key(tenant: &str, namespace: &str) -> Vec<u8> {
    format!("{}:{tenant}{namespace}", tenant.len()).into_bytes()
}

pub(super) const DOCUMENT_SHARD_COLUMN: &str = "__reddb_document_id";

pub(super) fn native_document_key(value: &Value) -> Vec<u8> {
    if let crate::json::Value::Object(fields) = value.to_json() {
        if let Some(id) = fields.get("id") {
            return id.to_string().into_bytes();
        }
    }
    value_to_shard_key_bytes(&Value::Null)
}

pub(super) fn extract_scatter_entity_shard_key(
    entity: &crate::storage::UnifiedEntity,
    shard_col: &str,
    time_bucket_ns: Option<u64>,
    optional_vector_content: bool,
    fallback_schema: Option<&[String]>,
) -> Option<Vec<u8>> {
    match &entity.data {
        crate::storage::EntityData::Row(row) if shard_col == DOCUMENT_SHARD_COLUMN => {
            if let Some(val) = row_field_ci(row, "body") {
                return Some(native_document_key(val));
            }
            if let Some(schema) = fallback_schema {
                if let Some(idx) = schema.iter().position(|n| n.eq_ignore_ascii_case("body")) {
                    if let Some(val) = row.columns.get(idx) {
                        return Some(native_document_key(val));
                    }
                }
            }
            row.columns.first().map(native_document_key)
        }
        crate::storage::EntityData::Row(row) => {
            if let Some(named) = &row.named {
                if let Some(val) = named
                    .iter()
                    .find(|(k, _)| k.eq_ignore_ascii_case(shard_col))
                    .map(|(_, v)| v)
                {
                    return Some(value_to_shard_key_bytes_bucketed(val, time_bucket_ns));
                }
            }
            if let Some(schema) = row.schema.as_deref().map(Vec::as_slice).or(fallback_schema) {
                if let Some(idx) = schema
                    .iter()
                    .position(|n| n.eq_ignore_ascii_case(shard_col))
                {
                    if let Some(val) = row.columns.get(idx) {
                        return Some(value_to_shard_key_bytes_bucketed(val, time_bucket_ns));
                    }
                }
            }
            if shard_col.eq_ignore_ascii_case("_entity_id") || shard_col.eq_ignore_ascii_case("rid")
            {
                return Some(value_to_shard_key_bytes_bucketed(
                    &Value::UnsignedInteger(entity.logical_id().raw()),
                    time_bucket_ns,
                ));
            }
            if row.named.is_none() && row.schema.is_none() && fallback_schema.is_none() {
                return row
                    .columns
                    .first()
                    .map(|v| value_to_shard_key_bytes_bucketed(v, time_bucket_ns));
            }
            None
        }
        crate::storage::EntityData::TimeSeries(point)
            if point.tags.contains_key("__reddb_kind") =>
        {
            match (point.tags.get("__tenant_id"), point.tags.get("__namespace")) {
                (Some(tenant), Some(namespace)) => Some(metrics_shard_key(tenant, namespace)),
                _ => Some(entity.id.raw().to_be_bytes().to_vec()),
            }
        }
        crate::storage::EntityData::TimeSeries(point) => {
            if shard_col.eq_ignore_ascii_case("metric") {
                return Some(point.metric.as_bytes().to_vec());
            }
            if shard_col.eq_ignore_ascii_case("timestamp") {
                return Some(value_to_shard_key_bytes_bucketed(
                    &Value::UnsignedInteger(point.timestamp_ns),
                    time_bucket_ns,
                ));
            }
            if let Some((_, tag)) = point
                .tags
                .iter()
                .find(|(k, _)| k.eq_ignore_ascii_case(shard_col))
            {
                return Some(tag.as_bytes().to_vec());
            }
            point
                .fields
                .iter()
                .find(|(name, _)| name.eq_ignore_ascii_case(shard_col))
                .map(|(_, value)| value_to_shard_key_bytes_bucketed(value, time_bucket_ns))
        }
        crate::storage::EntityData::Vector(vector) if shard_col == "content" => {
            if let Some(content) = vector.content.as_deref() {
                Some(content.as_bytes().to_vec())
            } else if optional_vector_content {
                Some(value_to_shard_key_bytes(&Value::Null))
            } else {
                None
            }
        }
        crate::storage::EntityData::Node(_) | crate::storage::EntityData::Edge(_)
            if shard_col == "label" =>
        {
            Some(entity.kind.collection().as_bytes().to_vec())
        }
        crate::storage::EntityData::Node(node) => node
            .properties
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(shard_col))
            .map(|(_, v)| value_to_shard_key_bytes_bucketed(v, time_bucket_ns)),
        crate::storage::EntityData::Edge(edge) => edge
            .properties
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(shard_col))
            .map(|(_, v)| value_to_shard_key_bytes_bucketed(v, time_bucket_ns)),
        crate::storage::EntityData::QueueMessage(_) => {
            Some(entity.kind.collection().as_bytes().to_vec())
        }
        _ => None,
    }
}

pub(super) fn parsed_definition(sql: &str) -> Option<QueryExpr> {
    parse_multi(crate::runtime::within_clause::inner_statement(sql).ok()?).ok()
}

pub(super) fn drops_a_collection(expr: &QueryExpr) -> bool {
    matches!(
        expr,
        QueryExpr::DropTable(_)
            | QueryExpr::DropGraph(_)
            | QueryExpr::DropVector(_)
            | QueryExpr::DropDocument(_)
            | QueryExpr::DropKv(_)
            | QueryExpr::DropCollection(_)
            | QueryExpr::DropTimeSeries(_)
            | QueryExpr::DropQueue(_)
    )
}

pub(super) fn extract_entity_shard_key_for_collection(
    entity: &crate::storage::UnifiedEntity,
    shard_col: &str,
    time_bucket_ns: Option<u64>,
) -> Option<Vec<u8>> {
    match &entity.data {
        crate::storage::EntityData::Row(row) if shard_col == DOCUMENT_SHARD_COLUMN => {
            row_field_ci(row, "body")
                .or_else(|| row.columns.first())
                .map(native_document_key)
        }
        crate::storage::EntityData::Row(row) => {
            if let Some(named) = &row.named {
                if let Some(val) = named
                    .iter()
                    .find(|(k, _)| k.eq_ignore_ascii_case(shard_col))
                    .map(|(_, v)| v)
                {
                    return Some(value_to_shard_key_bytes_bucketed(val, time_bucket_ns));
                }
            }
            if let Some(schema) = &row.schema {
                if let Some(idx) = schema
                    .iter()
                    .position(|n| n.eq_ignore_ascii_case(shard_col))
                {
                    if let Some(val) = row.columns.get(idx) {
                        return Some(value_to_shard_key_bytes_bucketed(val, time_bucket_ns));
                    }
                }
            }
            row.columns
                .first()
                .map(|v| value_to_shard_key_bytes_bucketed(v, time_bucket_ns))
        }
        crate::storage::EntityData::TimeSeries(point)
            if point.tags.contains_key("__reddb_kind") =>
        {
            match (point.tags.get("__tenant_id"), point.tags.get("__namespace")) {
                (Some(tenant), Some(namespace)) => Some(metrics_shard_key(tenant, namespace)),
                _ => Some(entity.id.raw().to_be_bytes().to_vec()),
            }
        }
        crate::storage::EntityData::TimeSeries(point) => {
            if shard_col.eq_ignore_ascii_case("metric") {
                return Some(point.metric.as_bytes().to_vec());
            }
            point
                .fields
                .iter()
                .find(|(name, _)| name.eq_ignore_ascii_case(shard_col))
                .map(|(_, value)| value_to_shard_key_bytes_bucketed(value, time_bucket_ns))
                .or_else(|| Some(entity.id.raw().to_be_bytes().to_vec()))
        }
        crate::storage::EntityData::Node(_) | crate::storage::EntityData::Edge(_)
            if shard_col == "label" =>
        {
            Some(entity.kind.collection().as_bytes().to_vec())
        }
        crate::storage::EntityData::QueueMessage(_) => {
            Some(entity.kind.collection().as_bytes().to_vec())
        }
        crate::storage::EntityData::Vector(vector) if shard_col == "content" => Some(
            vector
                .content
                .as_deref()
                .map(|s| s.as_bytes().to_vec())
                .unwrap_or_else(|| value_to_shard_key_bytes(&Value::Null)),
        ),
        crate::storage::EntityData::Node(node) => node
            .properties
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(shard_col))
            .map(|(_, v)| value_to_shard_key_bytes_bucketed(v, time_bucket_ns))
            .or_else(|| Some(entity.id.raw().to_be_bytes().to_vec())),
        _ => Some(entity.id.raw().to_be_bytes().to_vec()),
    }
}

pub(super) fn value_to_shard_key_bytes_bucketed(
    value: &Value,
    time_bucket_ns: Option<u64>,
) -> Vec<u8> {
    if let Some(interval) = time_bucket_ns.filter(|&v| v > 0) {
        if let Some(ts_ns) = value_as_u64_ns(value) {
            let bucket_start = (ts_ns / interval) * interval;
            return bucket_start.to_string().into_bytes();
        }
    }
    value_to_shard_key_bytes(value)
}

pub(super) fn wire_value_to_shard_key_bytes(
    value: &WireValue,
    time_bucket_ns: Option<u64>,
) -> Vec<u8> {
    if let Some(interval) = time_bucket_ns.filter(|&v| v > 0) {
        match value {
            WireValue::I64(n) if *n >= 0 => {
                let bucket_start = ((*n as u64) / interval) * interval;
                return bucket_start.to_string().into_bytes();
            }
            WireValue::U64(n) | WireValue::Timestamp(n) => {
                let bucket_start = (*n / interval) * interval;
                return bucket_start.to_string().into_bytes();
            }
            _ => {}
        }
    }
    match value {
        WireValue::I64(i) => i.to_string().into_bytes(),
        WireValue::U64(u) | WireValue::Timestamp(u) => u.to_string().into_bytes(),
        WireValue::F64(f) => f.to_string().into_bytes(),
        WireValue::Text(s) => s.as_bytes().to_vec(),
        WireValue::Bool(b) => {
            if *b {
                b"true".to_vec()
            } else {
                b"false".to_vec()
            }
        }
        WireValue::Bytes(b) => b.clone(),
        WireValue::Null => b"Null".to_vec(),
    }
}

pub fn value_to_shard_key_bytes(value: &Value) -> Vec<u8> {
    match value {
        Value::Integer(i) | Value::BigInt(i) | Value::Duration(i) => i.to_string().into_bytes(),
        Value::UnsignedInteger(u) => u.to_string().into_bytes(),
        Value::Float(f) => f.to_string().into_bytes(),
        Value::Text(s) => s.as_bytes().to_vec(),
        Value::Boolean(b) => {
            if *b {
                b"true".to_vec()
            } else {
                b"false".to_vec()
            }
        }
        Value::Blob(b) => b.clone(),
        Value::Uuid(u) => u.to_vec(),
        Value::DecimalText(s) => s.as_bytes().to_vec(),
        Value::Timestamp(t) | Value::TimestampMs(t) => t.to_string().into_bytes(),
        Value::Date(d) => d.to_string().into_bytes(),
        Value::Port(p) => p.to_string().into_bytes(),
        other => format!("{other:?}").into_bytes(),
    }
}

pub fn slot_for_key(key: &str) -> HashSlot {
    hash_shard_key_to_slot(key.as_bytes())
}

pub(super) fn build_sub_insert_sql(
    table: &str,
    entity_type: InsertEntityType,
    columns: &[String],
    rows: &[Vec<Value>],
    indices: &[usize],
) -> String {
    let mut sql = String::with_capacity(64 + indices.len() * 48);
    sql.push_str("INSERT INTO ");
    sql.push_str(&reddb_rql::renderer::render_identifier(table));
    sql.push_str(match entity_type {
        InsertEntityType::Row => "",
        InsertEntityType::Node => " NODE",
        InsertEntityType::Edge => " EDGE",
        InsertEntityType::Vector => " VECTOR",
        InsertEntityType::Document => " DOCUMENT",
        InsertEntityType::Kv => " KV",
    });
    if entity_type != InsertEntityType::Document && !columns.is_empty() {
        sql.push_str(" (");
        for (i, c) in columns.iter().enumerate() {
            if i > 0 {
                sql.push_str(", ");
            }
            sql.push_str(&reddb_rql::renderer::render_identifier(c));
        }
        sql.push(')');
    }
    sql.push_str(" VALUES ");
    for (ri, &row_idx) in indices.iter().enumerate() {
        if ri > 0 {
            sql.push_str(", ");
        }
        sql.push('(');
        for (ci, val) in rows[row_idx].iter().enumerate() {
            if ci > 0 {
                sql.push_str(", ");
            }
            sql.push_str(&format_sql_literal(val));
        }
        sql.push(')');
    }
    sql
}

pub(super) fn format_sql_literal(val: &Value) -> String {
    match val {
        Value::Null => "NULL".to_string(),
        Value::Boolean(b) => {
            if *b {
                "TRUE".to_string()
            } else {
                "FALSE".to_string()
            }
        }
        Value::Integer(i) | Value::BigInt(i) | Value::Duration(i) => i.to_string(),
        Value::UnsignedInteger(u) => u.to_string(),
        Value::Float(_) => reddb_rql::renderer::render_value_sql(val),
        Value::Json(bytes) if serde_json::from_slice::<serde::de::IgnoredAny>(bytes).is_ok() => {
            reddb_rql::renderer::render_value_sql(val)
        }
        Value::Array(items) => {
            let values: Vec<_> = items.iter().map(format_sql_literal).collect();
            format!("[{}]", values.join(", "))
        }
        Value::Vector(items) => {
            let values: Vec<_> = items.iter().map(f32::to_string).collect();
            format!("[{}]", values.join(", "))
        }
        Value::Text(s) if s.contains('\\') => {
            format!("'{}'", s.replace('\\', "\\\\").replace('\'', "''"))
        }
        Value::Text(s) => format!("'{}'", s.replace('\'', "''")),
        Value::DecimalText(s) => s.clone(),
        Value::Timestamp(t) | Value::TimestampMs(t) => t.to_string(),
        other => format!("'{}'", format!("{other:?}").replace('\'', "''")),
    }
}

pub(super) fn encode_values_json(params: &[Value]) -> RedDBResult<Vec<u8>> {
    if params.is_empty() {
        return Ok(Vec::new());
    }
    let arr = params
        .iter()
        .map(value_to_serde_json)
        .collect::<RedDBResult<Vec<_>>>()?;
    serde_json::to_vec(&arr).map_err(|e| RedDBError::Query(e.to_string()))
}

pub(super) fn decode_values_json(bytes: &[u8]) -> serde_json::Result<Vec<Value>> {
    if bytes.is_empty() {
        return Ok(Vec::new());
    }
    let arr = serde_json::from_slice::<Vec<serde_json::Value>>(bytes)?;
    Ok(arr.into_iter().map(serde_json_to_value).collect())
}

pub(super) fn value_to_serde_json(val: &Value) -> RedDBResult<serde_json::Value> {
    Ok(match val {
        Value::Null => serde_json::Value::Null,
        Value::Boolean(b) => serde_json::Value::Bool(*b),
        Value::Integer(i) | Value::BigInt(i) | Value::Duration(i) => {
            serde_json::Value::Number((*i).into())
        }
        Value::UnsignedInteger(u) => serde_json::Value::Number((*u).into()),
        Value::Float(f) => serde_json::Number::from_f64(*f)
            .map(serde_json::Value::Number)
            .unwrap_or(serde_json::Value::Null),
        Value::Text(s) => serde_json::Value::String(s.to_string()),
        Value::DecimalText(s) => serde_json::Value::String(s.clone()),
        Value::Timestamp(t) | Value::TimestampMs(t) => serde_json::Value::Number((*t).into()),
        Value::Date(d) => serde_json::Value::Number((*d).into()),
        Value::Port(p) => serde_json::Value::Number((*p).into()),
        Value::Array(items) => serde_json::Value::Array(
            items
                .iter()
                .map(value_to_serde_json)
                .collect::<RedDBResult<_>>()?,
        ),
        Value::Json(_) | Value::Vector(_) => serde_json::from_str(&val.to_json().to_string())
            .map_err(|e| RedDBError::Query(e.to_string()))?,
        other => serde_json::Value::String(format!("{other:?}")),
    })
}

pub(super) fn serde_json_to_value(val: serde_json::Value) -> Value {
    match val {
        serde_json::Value::Null => Value::Null,
        serde_json::Value::Bool(b) => Value::Boolean(b),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Value::Integer(i)
            } else if let Some(u) = n.as_u64() {
                Value::UnsignedInteger(u)
            } else if let Some(f) = n.as_f64() {
                Value::Float(f)
            } else {
                Value::Null
            }
        }
        serde_json::Value::String(s) => Value::text(s),
        serde_json::Value::Array(items) => {
            Value::Array(items.into_iter().map(serde_json_to_value).collect())
        }
        serde_json::Value::Object(map) => {
            Value::Json(serde_json::to_vec(&serde_json::Value::Object(map)).unwrap_or_default())
        }
    }
}

pub(crate) fn is_missing_forwarded_range(msg: &str) -> bool {
    let Some((id, collection)) = msg
        .strip_prefix("expected range ")
        .and_then(|rest| rest.strip_suffix('\''))
        .and_then(|rest| rest.split_once(" not found in collection '"))
    else {
        return false;
    };
    matches!(id.as_bytes().first(), Some(b'1'..=b'9'))
        && id.parse::<u64>().is_ok()
        && !collection.trim().is_empty()
}

pub(super) fn forward_error(err: &RedDBError) -> String {
    match err {
        RedDBError::ReadOnly(msg) if msg == CLUSTER_NOT_READY => msg.clone(),
        RedDBError::Query(msg)
            if msg.starts_with(LOCAL_INSTALL_PENDING)
                || msg.starts_with(CAUSAL_BOOKMARK_TIMEOUT)
                || matches!(
                    msg.as_str(),
                    MIRROR_QUORUM_UNAVAILABLE
                        | FORWARD_UNCERTAIN
                        | OWNER_UNAVAILABLE
                        | SCATTER_UNAVAILABLE
                ) =>
        {
            msg.clone()
        }
        RedDBError::CommitUncertain { .. } => FORWARD_UNCERTAIN.into(),
        _ => err.to_string(),
    }
}

#[derive(serde::Serialize, serde::Deserialize)]
pub(super) struct ForwardRows {
    pub(super) columns: Vec<String>,
    pub(super) rows: Vec<serde_json::Map<String, serde_json::Value>>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) unsigned: Vec<(usize, String)>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) blobs: Vec<(usize, String)>,
}

fn forward_result_value(value: &Value) -> RedDBResult<serde_json::Value> {
    match value {
        Value::Null
        | Value::Boolean(_)
        | Value::Integer(_)
        | Value::BigInt(_)
        | Value::Duration(_)
        | Value::UnsignedInteger(_)
        | Value::Float(_)
        | Value::Text(_)
        | Value::DecimalText(_)
        | Value::Timestamp(_)
        | Value::TimestampMs(_)
        | Value::Date(_)
        | Value::Port(_) => value_to_serde_json(value),
        _ => {
            let mut json = String::new();
            crate::presentation::query_result_server::write_value_json(&mut json, value);
            serde_json::from_str(&json).map_err(|e| RedDBError::Query(e.to_string()))
        }
    }
}

pub(super) fn encode_runtime_result_to_forward_reply(
    res: RuntimeQueryResult,
) -> RedDBResult<ClusterForwardReply> {
    let mut rows_out = Vec::with_capacity(res.result.records.len());
    let mut unsigned = Vec::new();
    let mut blobs = Vec::new();
    for rec in &res.result.records {
        let mut obj = serde_json::Map::new();
        for (k, v) in rec.iter_fields() {
            match v {
                Value::UnsignedInteger(_) => {
                    unsigned.push((rows_out.len(), k.to_string()));
                    obj.insert(k.to_string(), value_to_serde_json(v)?);
                }
                Value::Blob(bytes) => {
                    blobs.push((rows_out.len(), k.to_string()));
                    obj.insert(
                        k.to_string(),
                        serde_json::Value::String(reddb_types::encoding::base64_encode(bytes)),
                    );
                }
                _ => {
                    obj.insert(k.to_string(), forward_result_value(v)?);
                }
            }
        }
        rows_out.push(obj);
    }
    let envelope = ForwardRows {
        columns: res.result.columns,
        rows: rows_out,
        unsigned,
        blobs,
    };
    Ok(ClusterForwardReply {
        ok: true,
        statement_type: res.statement_type.to_string(),
        affected: res.affected_rows,
        rows_json: serde_json::to_vec(&envelope).map_err(|e| RedDBError::Query(e.to_string()))?,
        bookmark: res.bookmark.unwrap_or_default(),
        error: String::new(),
        moved_json: Vec::new(),
        served_ranges: Vec::new(),
    })
}

pub(super) fn decode_forward_reply_to_runtime_result(
    sql: &str,
    reply: ClusterForwardReply,
) -> RedDBResult<RuntimeQueryResult> {
    let stmt_type: &'static str = match reply.statement_type.as_str() {
        "select" => "select",
        "insert" => "insert",
        "update" => "update",
        "delete" => "delete",
        "create" => "create",
        "drop" => "drop",
        "alter" => "alter",
        "begin" => "begin",
        "commit" => "commit",
        "rollback" => "rollback",
        "savepoint" => "savepoint",
        "release_savepoint" => "release_savepoint",
        "rollback_to_savepoint" => "rollback_to_savepoint",
        _ => "select",
    };

    let mut unified = UnifiedResult::empty();
    {
        let env: ForwardRows = serde_json::from_slice(&reply.rows_json)
            .map_err(|_| RedDBError::Query(SCATTER_UNAVAILABLE.into()))?;
        unified.columns = env.columns;
        for row in env.rows {
            let mut record = UnifiedRecord::new();
            for (key, value) in row {
                record.set(key.as_str(), serde_json_to_value(value));
            }
            unified.push(record);
        }
        for (index, key) in env.unsigned {
            let Some(record) = unified.records.get_mut(index) else {
                return Err(RedDBError::Query(SCATTER_UNAVAILABLE.into()));
            };
            match record.get(&key) {
                Some(Value::Integer(n)) if *n >= 0 => {
                    let value = Value::UnsignedInteger(
                        u64::try_from(*n)
                            .map_err(|_| RedDBError::Query(SCATTER_UNAVAILABLE.into()))?,
                    );
                    record.set(key.as_str(), value);
                }
                Some(Value::UnsignedInteger(_)) => {}
                _ => return Err(RedDBError::Query(SCATTER_UNAVAILABLE.into())),
            }
        }
        for (index, key) in env.blobs {
            let Some(record) = unified.records.get_mut(index) else {
                return Err(RedDBError::Query(SCATTER_UNAVAILABLE.into()));
            };
            match record.get(&key) {
                Some(Value::Text(encoded)) => {
                    let bytes = reddb_types::encoding::base64::Base64::Standard
                        .decode(encoded.as_ref())
                        .ok_or_else(|| RedDBError::Query(SCATTER_UNAVAILABLE.into()))?;
                    record.set(key.as_str(), Value::Blob(bytes));
                }
                Some(Value::Blob(_)) => {}
                _ => return Err(RedDBError::Query(SCATTER_UNAVAILABLE.into())),
            }
        }
    }

    Ok(RuntimeQueryResult {
        query: sql.to_string(),
        mode: QueryMode::Sql,
        statement: stmt_type,
        engine: "cluster",
        result: unified,
        affected_rows: reply.affected,
        statement_type: stmt_type,
        bookmark: (!reply.bookmark.is_empty()).then_some(reply.bookmark),
        notice: None,
    })
}

pub(super) fn build_count_star_result_with_name(
    sql: &str,
    column_name: &str,
    count: u64,
) -> RuntimeQueryResult {
    let mut unified = UnifiedResult::with_columns(vec![column_name.to_string()]);
    let mut rec = UnifiedRecord::new();
    rec.set(column_name, Value::Integer(count as i64));
    unified.push(rec);
    RuntimeQueryResult {
        query: sql.to_string(),
        mode: QueryMode::Sql,
        statement: "select",
        engine: "cluster",
        result: unified,
        affected_rows: 0,
        statement_type: "select",
        bookmark: None,
        notice: None,
    }
}

#[cfg(test)]
pub(super) fn build_count_star_result(sql: &str, count: u64) -> RuntimeQueryResult {
    build_count_star_result_with_name(sql, "count(*)", count)
}

pub(super) fn checked_count_star(res: &RuntimeQueryResult) -> RedDBResult<u64> {
    extract_count_star(res).ok_or_else(|| RedDBError::Query(SCATTER_UNAVAILABLE.into()))
}

pub(super) fn extract_count_star(res: &RuntimeQueryResult) -> Option<u64> {
    let [row] = res.result.records.as_slice() else {
        return None;
    };
    let mut fields = row.iter_fields();
    let (_, value) = fields.next()?;
    if fields.next().is_some() {
        return None;
    }
    match value {
        Value::Integer(i) | Value::BigInt(i) if *i >= 0 => Some(*i as u64),
        Value::UnsignedInteger(u) if *u <= i64::MAX as u64 => Some(*u),
        _ => None,
    }
}
