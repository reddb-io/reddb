use super::*;

impl LiveClusterCoordinator {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn compute_local_partial_agg(
        &self,
        runtime: &RedDBRuntime,
        coll_id: &CollectionId,
        shard_col: &str,
        time_bucket_ns: Option<u64>,
        sql: &str,
        tq: &TableQuery,
        spec: &DistributedAggSpec,
    ) -> RedDBResult<BTreeMap<Vec<OrdGroupValue>, Vec<PartialAggState>>> {
        if let Some(direct) = self.try_compute_local_partial_agg_direct(
            runtime,
            coll_id,
            shard_col,
            time_bucket_ns,
            tq,
            spec,
        )? {
            return Ok(direct);
        }
        self.compute_local_partial_agg_sql_fallback(
            runtime,
            coll_id,
            shard_col,
            time_bucket_ns,
            sql,
            tq,
            spec,
        )
    }
    pub(super) fn collection_has_exact_range_partition(&self, coll_id: &CollectionId) -> bool {
        let catalog = self.catalog.read();
        let mut ranges: Vec<(&RangeBounds, ShardKeyMode)> = catalog
            .ranges_for(coll_id)
            .map(|r| (r.bounds(), r.shard_key_mode()))
            .collect();
        if ranges.is_empty() {
            return false;
        }
        let mode = ranges[0].1;
        if ranges.iter().any(|(_, m)| *m != mode) {
            return false;
        }
        ranges.sort_by(|(a, _), (b, _)| compare_range_bound(a.lower(), b.lower()));
        if *ranges[0].0.lower() != RangeBound::Min {
            return false;
        }
        for win in ranges.windows(2) {
            if win[0].0.upper() != win[1].0.lower() {
                return false;
            }
        }
        *ranges[ranges.len() - 1].0.upper() == RangeBound::Max
    }
    pub(super) fn maybe_prune_local_partial_agg(
        &self,
        coll_id: &CollectionId,
        shard_col: &str,
        tq: &TableQuery,
        spec: &DistributedAggSpec,
        partials: &mut BTreeMap<Vec<OrdGroupValue>, Vec<PartialAggState>>,
    ) {
        let exact_partition = self.collection_has_exact_range_partition(coll_id);
        let Some(mode) = plan_local_agg_topk_prune(tq, spec, shard_col, exact_partition) else {
            self.distributed_agg_prune_metrics
                .unpruned_legs_total
                .fetch_add(1, Ordering::Relaxed);
            return;
        };
        let dropped = prune_local_partial_agg_top_k(spec, mode, partials);
        if dropped > 0 {
            self.distributed_agg_prune_metrics
                .pruned_groups_dropped_total
                .fetch_add(dropped as u64, Ordering::Relaxed);
            match mode {
                LocalAggTopKPruneMode::OneOwnerPerGroup { .. } => {
                    self.distributed_agg_prune_metrics
                        .one_owner_pruned_legs_total
                        .fetch_add(1, Ordering::Relaxed);
                }
                LocalAggTopKPruneMode::SplitOrderedFullGroupKey { .. } => {
                    self.distributed_agg_prune_metrics
                        .split_group_key_pruned_legs_total
                        .fetch_add(1, Ordering::Relaxed);
                }
            }
        } else {
            self.distributed_agg_prune_metrics
                .unpruned_legs_total
                .fetch_add(1, Ordering::Relaxed);
        }
    }
    #[allow(clippy::too_many_arguments)]
    pub(super) fn compute_local_partial_agg_sql_fallback(
        &self,
        runtime: &RedDBRuntime,
        coll_id: &CollectionId,
        shard_col: &str,
        time_bucket_ns: Option<u64>,
        sql: &str,
        tq: &TableQuery,
        spec: &DistributedAggSpec,
    ) -> RedDBResult<BTreeMap<Vec<OrdGroupValue>, Vec<PartialAggState>>> {
        let source = scatter_shard_field(shard_col);
        let has_default_time_bucket = spec.group_exprs.iter().any(|g| {
            matches!(
                g,
                dist_telemetry_agg::DistGroupExpr::TimeBucket { ts_col: None, .. }
            )
        });
        let mut scan_tq = tq.clone();
        let shard_field_key = if has_default_time_bucket {
            scan_tq.columns.clear();
            scan_tq.select_items = vec![SelectItem::Wildcard];
            project_shard_field(&mut scan_tq, source).unwrap_or_else(|| source.to_string())
        } else {
            let mut needed_cols: Vec<String> = Vec::new();
            let mut push_unique = |name: &str| {
                if !needed_cols.iter().any(|c| c.eq_ignore_ascii_case(name)) {
                    needed_cols.push(name.to_string());
                }
            };
            push_unique(source);
            if let Some(part_spec) = self.ordered_partition_spec_for(coll_id.as_str()) {
                for pcol in part_spec.partition_columns() {
                    push_unique(pcol);
                }
            }
            for g in &spec.group_exprs {
                match g {
                    dist_telemetry_agg::DistGroupExpr::Column(col)
                    | dist_telemetry_agg::DistGroupExpr::TimeBucket {
                        ts_col: Some(col), ..
                    } => push_unique(col),
                    dist_telemetry_agg::DistGroupExpr::TimeBucket { ts_col: None, .. } => {}
                }
            }
            for item in &spec.items {
                if let DistAggItem::Agg {
                    arg_col: Some(col), ..
                } = item
                {
                    push_unique(col);
                }
            }
            scan_tq.columns = needed_cols
                .iter()
                .map(|c| Projection::Column(c.clone()))
                .collect();
            scan_tq.select_items = needed_cols
                .iter()
                .map(|c| SelectItem::Expr {
                    expr: Expr::Column {
                        field: reddb_rql::ast::FieldRef::TableColumn {
                            table: coll_id.as_str().to_string(),
                            column: c.clone(),
                        },
                        span: reddb_rql::ast::Span::default(),
                    },
                    alias: None,
                })
                .collect();
            source.to_string()
        };
        scan_tq.group_by.clear();
        scan_tq.group_by_exprs.clear();
        scan_tq.order_by.clear();
        scan_tq.limit = None;
        scan_tq.offset = None;
        let raw = runtime.execute_prepared_query(sql, QueryExpr::Table(scan_tq))?;
        let mut owned_filter = self.owned_hash_filter_for(coll_id, time_bucket_ns);
        let ordered_spec = self.ordered_partition_spec_for(coll_id.as_str());
        let scoped_ids = current_owner_pruned_range_ids();
        let catalog = self.catalog.read();
        let mut groups: BTreeMap<Vec<OrdGroupValue>, Vec<PartialAggState>> = BTreeMap::new();
        for rec in &raw.result.records {
            let owned = if let Some(ref pspec) = ordered_spec {
                Self::encode_record_partition_routing_key(pspec, rec, &[]).is_some_and(|kb| {
                    catalog.route_shard_key(coll_id, &kb).is_some_and(|r| {
                        r.role_of(&self.local_identity) == RangeRole::Owner
                            && scoped_ids
                                .as_ref()
                                .is_none_or(|a| a.contains(&r.range_id().value()))
                    })
                })
            } else {
                match rec.get(&shard_field_key) {
                    Some(val) if shard_col == DOCUMENT_SHARD_COLUMN => catalog
                        .route_shard_key(coll_id, &native_document_key(val))
                        .is_some_and(|r| {
                            r.role_of(&self.local_identity) == RangeRole::Owner
                                && scoped_ids
                                    .as_ref()
                                    .is_none_or(|a| a.contains(&r.range_id().value()))
                        }),
                    Some(val) => {
                        if let Some(ref mut hf) = owned_filter {
                            hf.is_value_owned(val)
                        } else {
                            let key_bytes = value_to_shard_key_bytes_bucketed(val, time_bucket_ns);
                            catalog
                                .route_shard_key(coll_id, &key_bytes)
                                .is_some_and(|r| {
                                    r.role_of(&self.local_identity) == RangeRole::Owner
                                        && scoped_ids
                                            .as_ref()
                                            .is_none_or(|a| a.contains(&r.range_id().value()))
                                })
                        }
                    }
                    None => false,
                }
            };
            if !owned {
                continue;
            }
            let mut group_key = Vec::with_capacity(spec.group_exprs.len());
            for g in &spec.group_exprs {
                let val = eval_dist_group_expr_on_record(g, rec)?;
                group_key.push(OrdGroupValue::from_value(val));
            }
            let states = groups
                .entry(group_key)
                .or_insert_with(|| spec.init_states());
            for (item_idx, item) in spec.items.iter().enumerate() {
                if let DistAggItem::Agg { kind, arg_col, .. } = item {
                    let val = arg_col.as_deref().and_then(|c| record_get_ci(rec, c));
                    states[item_idx].accumulate(kind, val)?;
                }
            }
        }
        Ok(groups)
    }
    pub(super) fn owned_hash_spans_for(&self, coll_id: &CollectionId) -> Option<Vec<(u16, u16)>> {
        let catalog = self.catalog.read();
        if catalog.shard_key_mode(coll_id) != Some(ShardKeyMode::Hash) {
            return None;
        }
        let scoped_ids = current_owner_pruned_range_ids();
        let mut spans: Vec<(u16, u16)> = Vec::new();
        for range in catalog.ranges_for(coll_id) {
            if range.role_of(&self.local_identity) == RangeRole::Owner
                && scoped_ids
                    .as_ref()
                    .is_none_or(|a| a.contains(&range.range_id().value()))
            {
                let wire = WireRangeOwnership::from_range(range);
                spans.push((wire.slot_start, wire.slot_end));
            }
        }
        spans.sort_unstable();
        Some(spans)
    }
    pub(super) fn owned_hash_filter_for(
        &self,
        coll_id: &CollectionId,
        time_bucket_ns: Option<u64>,
    ) -> Option<OwnedHashFilter> {
        let catalog = self.catalog.read();
        if catalog.shard_key_mode(coll_id) != Some(ShardKeyMode::Hash) {
            return None;
        }
        let scoped_ids = current_owner_pruned_range_ids();
        let mut spans: Vec<(u16, u16)> = Vec::new();
        for range in catalog.ranges_for(coll_id) {
            if range.role_of(&self.local_identity) == RangeRole::Owner
                && scoped_ids
                    .as_ref()
                    .is_none_or(|a| a.contains(&range.range_id().value()))
            {
                let wire = WireRangeOwnership::from_range(range);
                spans.push((wire.slot_start, wire.slot_end));
            }
        }
        spans.sort_unstable();
        Some(OwnedHashFilter {
            spans,
            time_bucket_ns,
            text_memo: HashMap::new(),
            last_i64: None,
            last_u64: None,
        })
    }
    pub(super) fn evaluate_local_bloom_shadow_proposal(
        &self,
        runtime: &RedDBRuntime,
        coll_id: &CollectionId,
        shard_col: &str,
        time_bucket_ns: Option<u64>,
        eq_col: &str,
        eq_bytes: &[u8],
        expected_cuts: &[LegRangeCut],
    ) -> BloomShadowProposal {
        if expected_cuts.is_empty() {
            return BloomShadowProposal::Include;
        }
        let coll_name = coll_id.as_str();
        if runtime.current_xid().is_some()
            || self.collection_read_generation(coll_name).pending
            || crate::runtime::masking::active_table_has_masking(coll_name)
            || crate::runtime::execution_context::current_tenant().is_some()
            || crate::runtime::execution_context::current_auth_identity().is_some()
            || crate::runtime::rls_injection::rls_is_enabled(runtime, coll_name)
            || runtime.is_rls_enabled(coll_name)
            || runtime.tenant_column(coll_name).is_some()
            || runtime.vcs_is_versioned(coll_name).unwrap_or(true)
        {
            return BloomShadowProposal::UncertainInclude;
        }
        if self.collection_install_incomplete(coll_name)
            && expected_cuts
                .iter()
                .any(|c| self.range_install_incomplete(coll_name, c.range_id))
        {
            return BloomShadowProposal::UncertainInclude;
        }
        if self.owned_range_cuts_now(coll_id) != expected_cuts {
            return BloomShadowProposal::UncertainInclude;
        }
        if self
            .owned_hash_filter_for(coll_id, time_bucket_ns)
            .is_none()
        {
            return BloomShadowProposal::UncertainInclude;
        }
        let db = runtime.db();
        if db.collection_has_timed_visibility(coll_name) {
            return BloomShadowProposal::UncertainInclude;
        }
        let store = db.store();
        let Some(coll) = store.get_collection(coll_name) else {
            return BloomShadowProposal::ProposedPrunable;
        };
        if coll.has_any_metadata_expiry_versions() {
            return BloomShadowProposal::UncertainInclude;
        }
        let col_lc = eq_col.to_ascii_lowercase();
        let mut missing_cuts: Vec<LegRangeCut> = Vec::new();
        {
            let cache = self.cluster_bloom_cache.read();
            if cache.max_entries == 0 {
                return BloomShadowProposal::UncertainInclude;
            }
            let mut any_might_contain = false;
            for cut in expected_cuts {
                let expected_gen = cache.current_write_gen(coll_name, cut.range_id);
                if let Some(entry) = cache.get_fresh(coll_name, &col_lc, cut, expected_gen) {
                    if entry.filter.might_contain(eq_bytes) {
                        any_might_contain = true;
                    }
                } else {
                    missing_cuts.push(*cut);
                }
            }
            if missing_cuts.is_empty() {
                return if any_might_contain {
                    BloomShadowProposal::Include
                } else {
                    BloomShadowProposal::ProposedPrunable
                };
            }
        }
        let gen_before = self.collection_read_generation(coll_name);
        let write_gens_before: Vec<(u64, u64)> = {
            let cache = self.cluster_bloom_cache.read();
            missing_cuts
                .iter()
                .map(|c| (c.range_id, cache.current_write_gen(coll_name, c.range_id)))
                .collect()
        };
        let Ok((snapshot_ctx, _retention)) = runtime.native_read_snapshot() else {
            return BloomShadowProposal::UncertainInclude;
        };
        let mut built: Vec<(LegRangeCut, u64, ClusterRangeBloomFilter)> = missing_cuts
            .iter()
            .zip(write_gens_before.iter())
            .map(|(cut, &(_, wgen))| (*cut, wgen, ClusterRangeBloomFilter::new()))
            .collect();
        let mut uncertain_build = false;
        let scan_res = coll.try_scan_for_each(Some(&snapshot_ctx), usize::MAX, |entity| {
            let Some(key_bytes) =
                extract_entity_shard_key_for_collection(entity, shard_col, time_bucket_ns)
            else {
                uncertain_build = true;
                return false;
            };
            let slot = hash_shard_key_to_slot(&key_bytes).value();
            let Some((_, _, filter)) = built
                .iter_mut()
                .find(|(cut, _, _)| slot >= cut.slot_start && slot < cut.slot_end)
            else {
                return true;
            };
            match extract_bloom_entity_value(entity, eq_col) {
                BloomEntityVal::MissingOrNull => {}
                BloomEntityVal::Key(bytes) => filter.insert(&bytes),
                BloomEntityVal::Uncertain => {
                    uncertain_build = true;
                    return false;
                }
            }
            true
        });
        if scan_res.is_err()
            || uncertain_build
            || self.collection_read_generation(coll_name) != gen_before
            || self.owned_range_cuts_now(coll_id) != expected_cuts
        {
            return BloomShadowProposal::UncertainInclude;
        }
        let mut cache = self.cluster_bloom_cache.write();
        if cache.max_entries == 0 {
            return BloomShadowProposal::UncertainInclude;
        }
        for (cut, wgen, _) in &built {
            if cache.current_write_gen(coll_name, cut.range_id) != *wgen {
                return BloomShadowProposal::UncertainInclude;
            }
        }
        let mut evictions = 0u64;
        for (cut, wgen, filter) in built {
            evictions += cache.insert_entry(coll_name, &col_lc, cut, wgen, filter);
        }
        if evictions > 0 {
            self.cluster_bloom_shadow_metrics
                .invalidations_total
                .fetch_add(evictions, Ordering::Relaxed);
        }
        let mut any_might_contain = false;
        for cut in expected_cuts {
            let expected_gen = cache.current_write_gen(coll_name, cut.range_id);
            let Some(entry) = cache.get_fresh(coll_name, &col_lc, cut, expected_gen) else {
                return BloomShadowProposal::UncertainInclude;
            };
            if entry.filter.might_contain(eq_bytes) {
                any_might_contain = true;
            }
        }
        if any_might_contain {
            BloomShadowProposal::Include
        } else {
            BloomShadowProposal::ProposedPrunable
        }
    }
    pub(super) fn record_bloom_shadow_leg_outcome(
        &self,
        collection: &str,
        column: &str,
        proposal: BloomShadowProposal,
        has_hit: bool,
    ) {
        self.cluster_bloom_shadow_metrics
            .legs_total
            .fetch_add(1, Ordering::Relaxed);
        match proposal {
            BloomShadowProposal::Include => {}
            BloomShadowProposal::UncertainInclude => {
                self.cluster_bloom_shadow_metrics
                    .uncertain_included_total
                    .fetch_add(1, Ordering::Relaxed);
            }
            BloomShadowProposal::ProposedPrunable => {
                self.cluster_bloom_shadow_metrics
                    .legs_proposed_prunable_total
                    .fetch_add(1, Ordering::Relaxed);
                if has_hit {
                    self.cluster_bloom_shadow_metrics
                        .false_negatives_total
                        .fetch_add(1, Ordering::Relaxed);
                    tracing::warn!(
                        target: "reddb::cluster::bloom_shadow",
                        node_id = %self.config.node_id,
                        collection,
                        column,
                        "shadow Bloom mask proposed prunable on a leg that returned actual matching rows"
                    );
                }
            }
        }
    }
    pub(super) fn can_use_direct_storage_scan(
        &self,
        runtime: &RedDBRuntime,
        coll_id: &CollectionId,
        tq: Option<&TableQuery>,
    ) -> bool {
        if runtime.current_xid().is_some() {
            return false;
        }
        let coll = coll_id.as_str();
        if crate::runtime::rls_injection::rls_is_enabled(runtime, coll)
            || runtime.tenant_column(coll).is_some()
            || runtime.vcs_is_versioned(coll).unwrap_or(true)
            || crate::runtime::masking::active_table_has_masking(coll)
        {
            return false;
        }
        let db = runtime.db();
        if db.collection_contract_arc(coll).is_some_and(|contract| {
            contract
                .declared_columns
                .iter()
                .any(|col| col.data_type.eq_ignore_ascii_case("secret") || col.masking.is_some())
        }) {
            return false;
        }
        let store = db.store();
        if store.config().resident_memory_bytes_max.is_some()
            || store.get_collection(coll).is_some_and(|c| c.has_backing())
        {
            return false;
        }
        if let Some(tq) = tq {
            if db.collection_contract_arc(coll).is_some_and(|contract| {
                use crate::catalog::CollectionModel;
                matches!(
                    contract.declared_model,
                    CollectionModel::Document
                        | CollectionModel::GRAPH
                        | CollectionModel::Vector
                        | CollectionModel::TIME_SERIES
                )
            }) {
                return false;
            }
            if tq.distinct
                || !tq.distinct_on.is_empty()
                || tq.as_of.is_some()
                || tq.sessionize.is_some()
                || tq.expand.is_some()
                || tq.having.is_some()
                || tq.having_expr.is_some()
            {
                return false;
            }
        }
        true
    }
    #[allow(clippy::too_many_arguments)]
    pub(super) fn try_compute_local_partial_agg_direct(
        &self,
        runtime: &RedDBRuntime,
        coll_id: &CollectionId,
        shard_col: &str,
        time_bucket_ns: Option<u64>,
        tq: &TableQuery,
        spec: &DistributedAggSpec,
    ) -> RedDBResult<Option<BTreeMap<Vec<OrdGroupValue>, Vec<PartialAggState>>>> {
        if !spec.all_group_exprs_are_columns() {
            return Ok(None);
        }
        if shard_col == DOCUMENT_SHARD_COLUMN {
            return self.try_compute_local_document_partial_agg_direct(runtime, coll_id, tq, spec);
        }
        if !self.can_use_direct_storage_scan(runtime, coll_id, Some(tq)) {
            return Ok(None);
        }
        let Some(preds) = compile_direct_predicates(tq) else {
            return Ok(None);
        };
        let Some(mut owned_filter) = self.owned_hash_filter_for(coll_id, time_bucket_ns) else {
            return Ok(None);
        };
        if owned_filter.spans.is_empty() {
            return Ok(Some(BTreeMap::new()));
        }
        let db = runtime.db();
        let store = db.store();
        let Some(coll) = store.get_collection(coll_id.as_str()) else {
            return Ok(Some(BTreeMap::new()));
        };
        if coll.has_any_metadata_expiry_versions() {
            return Ok(None);
        }
        let group_cols: Vec<&str> = spec
            .group_exprs
            .iter()
            .filter_map(|expr| match expr {
                dist_telemetry_agg::DistGroupExpr::Column(col) => Some(col.as_str()),
                dist_telemetry_agg::DistGroupExpr::TimeBucket { .. } => None,
            })
            .collect();
        let (snapshot_ctx, _retention) = runtime.native_read_snapshot()?;
        let zone_preds = build_zone_preds(&preds);
        let agg_specs: Vec<(usize, &DistAggKind, Option<&str>)> = spec
            .items
            .iter()
            .enumerate()
            .filter_map(|(idx, item)| match item {
                DistAggItem::Agg { kind, arg_col, .. } => Some((idx, kind, arg_col.as_deref())),
                DistAggItem::GroupKey { .. } => None,
            })
            .collect();
        let no_groups = group_cols.is_empty();
        let single_group = group_cols.len() == 1;
        let mut single_states = if no_groups {
            Some(spec.init_states())
        } else {
            None
        };
        let mut single_any_row = false;
        let mut text_groups: HashMap<String, Vec<PartialAggState>> = HashMap::new();
        let mut groups: BTreeMap<Vec<OrdGroupValue>, Vec<PartialAggState>> = BTreeMap::new();
        let mut cached_schema_ptr: usize = 0;
        let mut shard_slot: Option<usize> = None;
        let mut pred_slots: Vec<Option<usize>> = vec![None; preds.len()];
        let mut group_slots: Vec<Option<usize>> = vec![None; group_cols.len()];
        let mut agg_slots: Vec<Option<usize>> = vec![None; agg_specs.len()];
        let mut scan_err: Option<RedDBError> = None;
        coll.scan_for_each_zoned_with_stats(Some(&snapshot_ctx), &zone_preds, |entity| {
            let crate::storage::EntityData::Row(row) = &entity.data else {
                return true;
            };
            if row.named.is_none() {
                if let Some(schema) = &row.schema {
                    let ptr = Arc::as_ptr(schema) as usize;
                    if ptr != cached_schema_ptr {
                        cached_schema_ptr = ptr;
                        shard_slot = schema
                            .iter()
                            .position(|c| c.eq_ignore_ascii_case(shard_col));
                        for (i, pred) in preds.iter().enumerate() {
                            pred_slots[i] = schema
                                .iter()
                                .position(|c| c.eq_ignore_ascii_case(&pred.col_name));
                        }
                        for (i, gcol) in group_cols.iter().enumerate() {
                            group_slots[i] =
                                schema.iter().position(|c| c.eq_ignore_ascii_case(gcol));
                        }
                        for (i, &(_, _, col)) in agg_specs.iter().enumerate() {
                            agg_slots[i] = col.and_then(|name| {
                                schema.iter().position(|c| c.eq_ignore_ascii_case(name))
                            });
                        }
                    }
                    for (i, pred) in preds.iter().enumerate() {
                        let val = pred_slots[i].and_then(|idx| row.columns.get(idx));
                        if !eval_direct_pred(val, pred) {
                            return true;
                        }
                    }
                    let shard_val = shard_slot
                        .and_then(|idx| row.columns.get(idx))
                        .or_else(|| row.columns.first());
                    let Some(sv) = shard_val else {
                        return true;
                    };
                    if !owned_filter.is_value_owned(sv) {
                        return true;
                    }
                    if no_groups {
                        single_any_row = true;
                        let states = single_states.as_mut().expect("no_groups state");
                        for (i, &(item_idx, kind, _)) in agg_specs.iter().enumerate() {
                            let val = agg_slots[i].and_then(|idx| row.columns.get(idx));
                            if let Err(err) = states[item_idx].accumulate(kind, val) {
                                scan_err = Some(err);
                                return false;
                            }
                        }
                    } else if single_group {
                        let gval = group_slots[0].and_then(|idx| row.columns.get(idx));
                        if let Some(Value::Text(s)) = gval {
                            let states = if let Some(existing) = text_groups.get_mut(s.as_ref()) {
                                existing
                            } else {
                                text_groups
                                    .entry(s.to_string())
                                    .or_insert_with(|| spec.init_states())
                            };
                            for (i, &(item_idx, kind, _)) in agg_specs.iter().enumerate() {
                                let val = agg_slots[i].and_then(|idx| row.columns.get(idx));
                                if let Err(err) = states[item_idx].accumulate(kind, val) {
                                    scan_err = Some(err);
                                    return false;
                                }
                            }
                        } else {
                            let gk = vec![OrdGroupValue::from_value(
                                gval.cloned().unwrap_or(Value::Null),
                            )];
                            let states = groups.entry(gk).or_insert_with(|| spec.init_states());
                            for (i, &(item_idx, kind, _)) in agg_specs.iter().enumerate() {
                                let val = agg_slots[i].and_then(|idx| row.columns.get(idx));
                                if let Err(err) = states[item_idx].accumulate(kind, val) {
                                    scan_err = Some(err);
                                    return false;
                                }
                            }
                        }
                    } else {
                        let gk: Vec<OrdGroupValue> = group_slots
                            .iter()
                            .map(|slot| {
                                OrdGroupValue::from_value(
                                    slot.and_then(|idx| row.columns.get(idx))
                                        .cloned()
                                        .unwrap_or(Value::Null),
                                )
                            })
                            .collect();
                        let states = groups.entry(gk).or_insert_with(|| spec.init_states());
                        for (i, &(item_idx, kind, _)) in agg_specs.iter().enumerate() {
                            let val = agg_slots[i].and_then(|idx| row.columns.get(idx));
                            if let Err(err) = states[item_idx].accumulate(kind, val) {
                                scan_err = Some(err);
                                return false;
                            }
                        }
                    }
                    return true;
                }
            }
            for pred in &preds {
                let val = row_field_ci(row, &pred.col_name);
                if !eval_direct_pred(val, pred) {
                    return true;
                }
            }
            let shard_val = row_field_ci(row, shard_col).or_else(|| row.columns.first());
            let Some(sv) = shard_val else {
                return true;
            };
            if !owned_filter.is_value_owned(sv) {
                return true;
            }
            if no_groups {
                single_any_row = true;
                let states = single_states.as_mut().expect("no_groups state");
                for &(item_idx, kind, col) in &agg_specs {
                    let val = col.and_then(|c| row_field_ci(row, c));
                    if let Err(err) = states[item_idx].accumulate(kind, val) {
                        scan_err = Some(err);
                        return false;
                    }
                }
            } else {
                let gk: Vec<OrdGroupValue> = group_cols
                    .iter()
                    .map(|g| {
                        OrdGroupValue::from_value(
                            row_field_ci(row, g).cloned().unwrap_or(Value::Null),
                        )
                    })
                    .collect();
                let states = groups.entry(gk).or_insert_with(|| spec.init_states());
                for &(item_idx, kind, col) in &agg_specs {
                    let val = col.and_then(|c| row_field_ci(row, c));
                    if let Err(err) = states[item_idx].accumulate(kind, val) {
                        scan_err = Some(err);
                        return false;
                    }
                }
            }
            true
        });
        if let Some(err) = scan_err {
            return Err(err);
        }
        if no_groups {
            if single_any_row {
                if let Some(states) = single_states {
                    groups.insert(Vec::new(), states);
                }
            }
        } else if !text_groups.is_empty() {
            for (k, v) in text_groups {
                groups.insert(vec![OrdGroupValue::Text(k)], v);
            }
        }
        Ok(Some(groups))
    }
    pub(super) fn can_use_direct_document_partial_agg(
        &self,
        runtime: &RedDBRuntime,
        coll_id: &CollectionId,
        tq: &TableQuery,
    ) -> bool {
        if runtime.current_xid().is_some() {
            return false;
        }
        if tq.distinct
            || !tq.distinct_on.is_empty()
            || tq.as_of.is_some()
            || tq.sessionize.is_some()
            || tq.expand.is_some()
            || tq.having.is_some()
            || tq.having_expr.is_some()
            || !tq.grouping_sets.is_empty()
        {
            return false;
        }
        let coll = coll_id.as_str();
        if crate::runtime::masking::active_table_has_masking(coll)
            || crate::runtime::execution_context::current_tenant().is_some()
            || crate::runtime::execution_context::current_auth_identity().is_some()
            || crate::runtime::rls_injection::rls_is_enabled(runtime, coll)
            || runtime.is_rls_enabled(coll)
            || runtime.tenant_column(coll).is_some()
            || runtime.vcs_is_versioned(coll).unwrap_or(true)
        {
            return false;
        }
        let db = runtime.db();
        if db.collection_has_timed_visibility(coll) {
            return false;
        }
        let Some(contract) = db.collection_contract_arc(coll) else {
            return false;
        };
        if contract.declared_model != crate::catalog::CollectionModel::Document {
            return false;
        }
        if contract
            .declared_columns
            .iter()
            .any(|col| col.data_type.eq_ignore_ascii_case("secret") || col.masking.is_some())
        {
            return false;
        }
        true
    }
    pub(super) fn try_compute_local_document_partial_agg_direct(
        &self,
        runtime: &RedDBRuntime,
        coll_id: &CollectionId,
        tq: &TableQuery,
        spec: &DistributedAggSpec,
    ) -> RedDBResult<Option<BTreeMap<Vec<OrdGroupValue>, Vec<PartialAggState>>>> {
        use reddb_engine::storage::manager::BorrowedDocumentScanItem;
        use reddb_types::document_body_codec::{
            decode_borrowed_value_at_offset, resolve_field_offsets_last_wins, BorrowedDocValue,
        };
        const MAX_DIRECT_DOC_ROOT_FIELDS: usize = 24;
        let coll_name = coll_id.as_str();
        let generation = self.collection_read_generation(coll_name);
        if generation.pending && !self.only_displaced_installs(coll_id) {
            return Ok(None);
        }
        if !self.can_use_direct_document_partial_agg(runtime, coll_id, tq) {
            return Ok(None);
        }
        let Some(preds) = compile_direct_predicates(tq) else {
            return Ok(None);
        };
        let Some(mut owned_filter) = self.owned_hash_filter_for(coll_id, None) else {
            return Ok(None);
        };
        if owned_filter.spans.is_empty() {
            self.document_direct_partial_agg_legs_total
                .fetch_add(1, Ordering::Relaxed);
            return Ok(Some(BTreeMap::new()));
        }
        let mut root_names: Vec<&str> = Vec::with_capacity(8);
        root_names.push("id");
        fn intern_doc_root<'a>(
            root_names: &mut Vec<&'a str>,
            name: &'a str,
            max: usize,
        ) -> Option<usize> {
            if !is_direct_doc_root_field(name) {
                return None;
            }
            if let Some(pos) = root_names.iter().position(|&existing| existing == name) {
                return Some(pos);
            }
            if root_names.len() >= max {
                return None;
            }
            root_names.push(name);
            Some(root_names.len() - 1)
        }
        let mut pred_slots: Vec<usize> = Vec::with_capacity(preds.len());
        for pred in &preds {
            let Some(slot) =
                intern_doc_root(&mut root_names, &pred.col_name, MAX_DIRECT_DOC_ROOT_FIELDS)
            else {
                return Ok(None);
            };
            pred_slots.push(slot);
        }
        if !spec.all_group_exprs_are_columns()
            || spec.items.iter().any(|item| {
                matches!(
                    item,
                    DistAggItem::Agg {
                        kind: DistAggKind::HllMerge
                            | DistAggKind::HistogramState(_)
                            | DistAggKind::HistogramMerge,
                        ..
                    }
                )
            })
        {
            return Ok(None);
        }
        let group_cols: Vec<&str> = spec
            .group_exprs
            .iter()
            .filter_map(|expr| match expr {
                dist_telemetry_agg::DistGroupExpr::Column(col) => Some(col.as_str()),
                dist_telemetry_agg::DistGroupExpr::TimeBucket { .. } => None,
            })
            .collect();
        let mut group_slots: Vec<usize> = Vec::with_capacity(group_cols.len());
        for gcol in &group_cols {
            let Some(slot) = intern_doc_root(&mut root_names, gcol, MAX_DIRECT_DOC_ROOT_FIELDS)
            else {
                return Ok(None);
            };
            group_slots.push(slot);
        }
        let mut agg_specs: Vec<(usize, &DistAggKind, Option<usize>)> =
            Vec::with_capacity(spec.items.len());
        for (idx, item) in spec.items.iter().enumerate() {
            if let DistAggItem::Agg { kind, arg_col, .. } = item {
                let slot = match arg_col.as_deref() {
                    Some(col) => {
                        match intern_doc_root(&mut root_names, col, MAX_DIRECT_DOC_ROOT_FIELDS) {
                            Some(s) => Some(s),
                            None => return Ok(None),
                        }
                    }
                    None => None,
                };
                agg_specs.push((idx, kind, slot));
            }
        }
        let db = runtime.db();
        let store = db.store();
        let Some(coll) = store.get_collection(coll_name) else {
            self.document_direct_partial_agg_legs_total
                .fetch_add(1, Ordering::Relaxed);
            return Ok(Some(BTreeMap::new()));
        };
        if coll.has_any_metadata_expiry_versions() {
            return Ok(None);
        }
        let (snapshot_ctx, _retention) = runtime.native_read_snapshot()?;
        let null_doc_owned = owned_filter
            .contains_slot(hash_shard_key_to_slot(&value_to_shard_key_bytes(&Value::Null)).value());
        let no_groups = group_cols.is_empty();
        let single_group = group_cols.len() == 1;
        let mut single_states = if no_groups {
            Some(spec.init_states())
        } else {
            None
        };
        let mut single_any_row = false;
        let mut text_groups: HashMap<String, Vec<PartialAggState>> = HashMap::new();
        let mut int_groups: HashMap<i64, Vec<PartialAggState>> = HashMap::new();
        let mut groups: BTreeMap<Vec<OrdGroupValue>, Vec<PartialAggState>> = BTreeMap::new();
        let mut bailed = false;
        let root_len = root_names.len();
        let scan_res = coll.try_scan_borrowed_documents(Some(&snapshot_ctx), usize::MAX, |item| {
            let body: &[u8] = match item {
                BorrowedDocumentScanItem::Borrowed(doc) => doc.body,
                BorrowedDocumentScanItem::Entity(entity) => {
                    match borrow_resident_document_body(entity) {
                        ResidentDocBodyBorrow::Document(bytes) => bytes,
                        ResidentDocBodyBorrow::ModerationHidden => return true,
                        ResidentDocBodyBorrow::NeedFullDecode => {
                            bailed = true;
                            return false;
                        }
                    }
                }
            };
            let mut offsets = [None; MAX_DIRECT_DOC_ROOT_FIELDS];
            if resolve_field_offsets_last_wins(body, None, &root_names, &mut offsets[..root_len])
                .is_err()
            {
                bailed = true;
                return false;
            }
            for (i, pred) in preds.iter().enumerate() {
                let val_opt = match offsets[pred_slots[i]] {
                    Some(off) => match decode_borrowed_value_at_offset(body, off) {
                        Ok(BorrowedDocValue::Secret { .. }) | Err(_) => {
                            bailed = true;
                            return false;
                        }
                        Ok(v) => Some(v),
                    },
                    None => None,
                };
                match eval_direct_pred_borrowed(val_opt, body, pred) {
                    Ok(true) => {}
                    Ok(false) => return true,
                    Err(_) => {
                        bailed = true;
                        return false;
                    }
                }
            }
            let owned = match offsets[0] {
                None => null_doc_owned,
                Some(id_off) => match decode_borrowed_value_at_offset(body, id_off) {
                    Ok(id_val) => match is_borrowed_doc_id_owned(&mut owned_filter, id_val, body) {
                        Ok(Some(is_owned)) => is_owned,
                        Ok(None) | Err(_) => {
                            bailed = true;
                            return false;
                        }
                    },
                    Err(_) => {
                        bailed = true;
                        return false;
                    }
                },
            };
            if !owned {
                return true;
            }
            let accumulate_row = |states: &mut [PartialAggState]| -> bool {
                for &(item_idx, kind, slot_opt) in &agg_specs {
                    let val_opt = match slot_opt.and_then(|s| offsets[s]) {
                        Some(off) => match decode_borrowed_value_at_offset(body, off) {
                            Ok(BorrowedDocValue::Secret { .. }) | Err(_) => return false,
                            Ok(v) => Some(v),
                        },
                        None => None,
                    };
                    match states[item_idx].accumulate_borrowed(kind, val_opt, body) {
                        Ok(true) => {}
                        Ok(false) | Err(_) => return false,
                    }
                }
                true
            };
            if no_groups {
                single_any_row = true;
                let states = single_states.as_mut().expect("no_groups state");
                if !accumulate_row(states) {
                    bailed = true;
                    return false;
                }
            } else if single_group {
                let gval = match offsets[group_slots[0]] {
                    Some(off) => match decode_borrowed_value_at_offset(body, off) {
                        Ok(BorrowedDocValue::Secret { .. }) | Err(_) => {
                            bailed = true;
                            return false;
                        }
                        Ok(v) => v,
                    },
                    None => BorrowedDocValue::Null,
                };
                match gval {
                    BorrowedDocValue::Text(s) => {
                        let states = if let Some(existing) = text_groups.get_mut(s) {
                            existing
                        } else {
                            text_groups
                                .entry(s.to_owned())
                                .or_insert_with(|| spec.init_states())
                        };
                        if !accumulate_row(states) {
                            bailed = true;
                            return false;
                        }
                    }
                    BorrowedDocValue::Integer(i) | BorrowedDocValue::BigInt(i) => {
                        let states = int_groups.entry(i).or_insert_with(|| spec.init_states());
                        if !accumulate_row(states) {
                            bailed = true;
                            return false;
                        }
                    }
                    BorrowedDocValue::UnsignedInteger(u) => {
                        let gk = vec![OrdGroupValue::Uint(u)];
                        let states = groups.entry(gk).or_insert_with(|| spec.init_states());
                        if !accumulate_row(states) {
                            bailed = true;
                            return false;
                        }
                    }
                    other => {
                        let Ok(owned_val) = other.to_owned_value(body) else {
                            bailed = true;
                            return false;
                        };
                        let gk = vec![OrdGroupValue::from_value(owned_val)];
                        let states = groups.entry(gk).or_insert_with(|| spec.init_states());
                        if !accumulate_row(states) {
                            bailed = true;
                            return false;
                        }
                    }
                }
            } else {
                let mut gk = Vec::with_capacity(group_slots.len());
                for &slot in &group_slots {
                    let gval = match offsets[slot] {
                        Some(off) => match decode_borrowed_value_at_offset(body, off) {
                            Ok(BorrowedDocValue::Secret { .. }) | Err(_) => {
                                bailed = true;
                                return false;
                            }
                            Ok(v) => v,
                        },
                        None => BorrowedDocValue::Null,
                    };
                    let Ok(owned_val) = gval.to_owned_value(body) else {
                        bailed = true;
                        return false;
                    };
                    gk.push(OrdGroupValue::from_value(owned_val));
                }
                let states = groups.entry(gk).or_insert_with(|| spec.init_states());
                if !accumulate_row(states) {
                    bailed = true;
                    return false;
                }
            }
            true
        });
        if scan_res.is_err() || bailed || generation != self.collection_read_generation(coll_name) {
            return Ok(None);
        }
        if no_groups {
            if single_any_row {
                if let Some(states) = single_states {
                    groups.insert(Vec::new(), states);
                }
            }
        } else {
            let merge_into_groups =
                |groups: &mut BTreeMap<Vec<OrdGroupValue>, Vec<PartialAggState>>,
                 key: Vec<OrdGroupValue>,
                 incoming: Vec<PartialAggState>|
                 -> RedDBResult<()> {
                    use std::collections::btree_map::Entry;
                    match groups.entry(key) {
                        Entry::Vacant(slot) => {
                            slot.insert(incoming);
                        }
                        Entry::Occupied(mut slot) => {
                            let existing = slot.get_mut();
                            for (idx, item) in spec.items.iter().enumerate() {
                                if let DistAggItem::Agg { kind, .. } = item {
                                    existing[idx].merge(kind, &incoming[idx])?;
                                }
                            }
                        }
                    }
                    Ok(())
                };
            for (k, v) in text_groups {
                merge_into_groups(&mut groups, vec![OrdGroupValue::Text(k)], v)?;
            }
            for (k, v) in int_groups {
                merge_into_groups(&mut groups, vec![OrdGroupValue::Int(k)], v)?;
            }
        }
        self.document_direct_partial_agg_legs_total
            .fetch_add(1, Ordering::Relaxed);
        Ok(Some(groups))
    }
    pub(super) fn count_local_owned_rows(
        &self,
        runtime: &RedDBRuntime,
        coll_id: &CollectionId,
        shard_col: &str,
        time_bucket_ns: Option<u64>,
    ) -> RedDBResult<u64> {
        let db = runtime.db();
        let store = db.store();
        let Some(coll) = store.get_collection(coll_id.as_str()) else {
            return Ok(0);
        };
        let (snapshot_ctx, _retention) = runtime.native_read_snapshot()?;
        let owned_hash = self.owned_hash_filter_for(coll_id, time_bucket_ns);
        let ordered_spec = self.ordered_partition_spec_for(coll_id.as_str());
        let scoped_ids = current_owner_pruned_range_ids();
        let owned_ordered: Option<Vec<RangeOwnership>> = if owned_hash.is_none() {
            let owned: Vec<RangeOwnership> = self
                .catalog
                .read()
                .ranges_for(coll_id)
                .filter(|r| {
                    r.role_of(&self.local_identity) == RangeRole::Owner
                        && scoped_ids
                            .as_ref()
                            .is_none_or(|a| a.contains(&r.range_id().value()))
                })
                .cloned()
                .collect();
            if owned.is_empty() {
                return Ok(0);
            }
            Some(owned)
        } else {
            None
        };
        if let Some(ref filter) = owned_hash {
            if filter.spans.is_empty() {
                return Ok(0);
            }
        }
        let has_timed_visibility = db.collection_has_timed_visibility(coll_id.as_str());
        if has_timed_visibility {
            let read_now_ms = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as u64;
            let contract = db.collection_contract_arc(coll_id.as_str());
            let mut owned_filter = owned_hash;
            let mut count = 0u64;
            coll.try_scan_for_each_with_metadata(Some(&snapshot_ctx), |entity, metadata| {
                if contract.as_ref().is_some_and(|c| {
                    c.retention_column.is_some()
                        && crate::runtime::retention_filter::explicit_policy_expired(
                            c,
                            entity,
                            read_now_ms,
                        )
                }) {
                    return true;
                }
                if metadata
                    .as_ref()
                    .and_then(|m| {
                        reddb_engine::storage::manager::metadata_expiry_deadline_ms(entity, m)
                    })
                    .is_some_and(|dl| read_now_ms >= dl)
                {
                    return true;
                }
                let key_opt = if let Some(ref pspec) = ordered_spec {
                    Self::encode_entity_partition_routing_key(pspec, entity)
                } else {
                    extract_entity_shard_key_for_collection(entity, shard_col, time_bucket_ns)
                };
                if let Some(key_bytes) = key_opt {
                    let is_owned = if let Some(filter) = owned_filter.as_mut() {
                        let slot = hash_shard_key_to_slot(&key_bytes).value();
                        filter.contains_slot(slot)
                    } else if let Some(ref ranges) = owned_ordered {
                        ranges.iter().any(|r| r.bounds().contains(&key_bytes))
                    } else {
                        false
                    };
                    if is_owned {
                        count += 1;
                    }
                }
                true
            })
            .map_err(|err| RedDBError::Internal(err.to_string()))?;
            return Ok(count);
        }
        let mut count = 0u64;
        if let Some(mut owned_filter) = owned_hash {
            if shard_col != DOCUMENT_SHARD_COLUMN {
                let mut cached_schema_ptr: usize = 0;
                let mut shard_slot: Option<usize> = None;
                coll.try_scan_for_each(Some(&snapshot_ctx), usize::MAX, |entity| {
                    match &entity.data {
                        crate::storage::EntityData::Row(row) if row.named.is_none() => {
                            if let Some(schema) = &row.schema {
                                let ptr = Arc::as_ptr(schema) as usize;
                                if ptr != cached_schema_ptr {
                                    cached_schema_ptr = ptr;
                                    shard_slot = schema
                                        .iter()
                                        .position(|c| c.eq_ignore_ascii_case(shard_col));
                                }
                                let sv = shard_slot
                                    .and_then(|idx| row.columns.get(idx))
                                    .or_else(|| row.columns.first());
                                if sv.is_some_and(|v| owned_filter.is_value_owned(v)) {
                                    count += 1;
                                }
                                return true;
                            }
                        }
                        _ => {}
                    }
                    if let Some(key_bytes) =
                        extract_entity_shard_key_for_collection(entity, shard_col, time_bucket_ns)
                    {
                        let slot = hash_shard_key_to_slot(&key_bytes).value();
                        if owned_filter.contains_slot(slot) {
                            count += 1;
                        }
                    }
                    true
                })
                .map_err(|err| RedDBError::Internal(err.to_string()))?;
                return Ok(count);
            }
            coll.try_scan_for_each(Some(&snapshot_ctx), usize::MAX, |entity| {
                if let Some(key_bytes) =
                    extract_entity_shard_key_for_collection(entity, shard_col, time_bucket_ns)
                {
                    let slot = hash_shard_key_to_slot(&key_bytes).value();
                    if owned_filter.contains_slot(slot) {
                        count += 1;
                    }
                }
                true
            })
            .map_err(|err| RedDBError::Internal(err.to_string()))?;
            return Ok(count);
        }
        let owned_ranges = owned_ordered.unwrap_or_default();
        coll.try_scan_for_each(Some(&snapshot_ctx), usize::MAX, |entity| {
            let key_opt = if let Some(ref pspec) = ordered_spec {
                Self::encode_entity_partition_routing_key(pspec, entity)
            } else {
                extract_entity_shard_key_for_collection(entity, shard_col, time_bucket_ns)
            };
            if let Some(key_bytes) = key_opt {
                if owned_ranges.iter().any(|r| r.bounds().contains(&key_bytes)) {
                    count += 1;
                }
            }
            true
        })
        .map_err(|err| RedDBError::Internal(err.to_string()))?;
        Ok(count)
    }
    pub(super) fn count_local_owned_filtered_rows(
        &self,
        runtime: &RedDBRuntime,
        coll_id: &CollectionId,
        shard_col: &str,
        time_bucket_ns: Option<u64>,
        sql: &str,
        parsed_expr: Option<QueryExpr>,
    ) -> RedDBResult<u64> {
        let Some(QueryExpr::Table(mut tq)) = parsed_expr else {
            return self.count_local_owned_rows(runtime, coll_id, shard_col, time_bucket_ns);
        };
        if let Some(direct_count) = self.try_count_local_owned_filtered_direct(
            runtime,
            coll_id,
            shard_col,
            time_bucket_ns,
            &tq,
        )? {
            return Ok(direct_count);
        }
        let source = scatter_shard_field(shard_col);
        let ordered_spec = self.ordered_partition_spec_for(coll_id.as_str());
        let mut proj_cols: Vec<String> = vec![source.to_string()];
        if let Some(ref pspec) = ordered_spec {
            for pcol in pspec.partition_columns() {
                if !proj_cols.iter().any(|c| c.eq_ignore_ascii_case(pcol)) {
                    proj_cols.push(pcol.to_string());
                }
            }
        }
        tq.columns = proj_cols
            .iter()
            .map(|c| Projection::Column(c.clone()))
            .collect();
        tq.select_items = proj_cols
            .iter()
            .map(|c| SelectItem::Expr {
                expr: Expr::Column {
                    field: reddb_rql::ast::FieldRef::TableColumn {
                        table: coll_id.as_str().to_string(),
                        column: c.clone(),
                    },
                    span: reddb_rql::ast::Span::default(),
                },
                alias: None,
            })
            .collect();
        tq.limit = None;
        tq.offset = None;
        let raw = runtime.execute_prepared_query(sql, QueryExpr::Table(tq))?;
        let mut owned_filter = self.owned_hash_filter_for(coll_id, time_bucket_ns);
        let scoped_ids = current_owner_pruned_range_ids();
        let catalog = self.catalog.read();
        let mut count = 0u64;
        for rec in &raw.result.records {
            let owned = if let Some(ref pspec) = ordered_spec {
                Self::encode_record_partition_routing_key(pspec, rec, &[]).is_some_and(|kb| {
                    catalog.route_shard_key(coll_id, &kb).is_some_and(|r| {
                        r.role_of(&self.local_identity) == RangeRole::Owner
                            && scoped_ids
                                .as_ref()
                                .is_none_or(|a| a.contains(&r.range_id().value()))
                    })
                })
            } else {
                match rec.get(source) {
                    Some(val) if shard_col == DOCUMENT_SHARD_COLUMN => catalog
                        .route_shard_key(coll_id, &native_document_key(val))
                        .is_some_and(|r| {
                            r.role_of(&self.local_identity) == RangeRole::Owner
                                && scoped_ids
                                    .as_ref()
                                    .is_none_or(|a| a.contains(&r.range_id().value()))
                        }),
                    Some(val) => {
                        if let Some(ref mut hf) = owned_filter {
                            hf.is_value_owned(val)
                        } else {
                            let key_bytes = value_to_shard_key_bytes_bucketed(val, time_bucket_ns);
                            catalog
                                .route_shard_key(coll_id, &key_bytes)
                                .is_some_and(|r| {
                                    r.role_of(&self.local_identity) == RangeRole::Owner
                                        && scoped_ids
                                            .as_ref()
                                            .is_none_or(|a| a.contains(&r.range_id().value()))
                                })
                        }
                    }
                    None => false,
                }
            };
            if owned {
                count += 1;
            }
        }
        Ok(count)
    }
    pub(super) fn try_count_local_owned_filtered_direct(
        &self,
        runtime: &RedDBRuntime,
        coll_id: &CollectionId,
        shard_col: &str,
        time_bucket_ns: Option<u64>,
        tq: &TableQuery,
    ) -> RedDBResult<Option<u64>> {
        if !self.can_use_direct_storage_scan(runtime, coll_id, Some(tq)) {
            return Ok(None);
        }
        let Some(preds) = compile_direct_predicates(tq) else {
            return Ok(None);
        };
        let Some(mut owned_filter) = self.owned_hash_filter_for(coll_id, time_bucket_ns) else {
            return Ok(None);
        };
        if owned_filter.spans.is_empty() {
            return Ok(Some(0));
        }
        let db = runtime.db();
        let store = db.store();
        let Some(coll) = store.get_collection(coll_id.as_str()) else {
            return Ok(Some(0));
        };
        if coll.has_any_metadata_expiry_versions() {
            return Ok(None);
        }
        let (snapshot_ctx, _retention) = runtime.native_read_snapshot()?;
        let zone_preds = build_zone_preds(&preds);
        let mut count = 0u64;
        let mut cached_schema_ptr: usize = 0;
        let mut shard_slot: Option<usize> = None;
        let mut pred_slots: Vec<Option<usize>> = vec![None; preds.len()];
        coll.scan_for_each_zoned_with_stats(Some(&snapshot_ctx), &zone_preds, |entity| {
            let crate::storage::EntityData::Row(row) = &entity.data else {
                return true;
            };
            if row.named.is_none() {
                if let Some(schema) = &row.schema {
                    let ptr = Arc::as_ptr(schema) as usize;
                    if ptr != cached_schema_ptr {
                        cached_schema_ptr = ptr;
                        shard_slot = schema
                            .iter()
                            .position(|c| c.eq_ignore_ascii_case(shard_col));
                        for (i, pred) in preds.iter().enumerate() {
                            pred_slots[i] = schema
                                .iter()
                                .position(|c| c.eq_ignore_ascii_case(&pred.col_name));
                        }
                    }
                    for (i, pred) in preds.iter().enumerate() {
                        let val = pred_slots[i].and_then(|idx| row.columns.get(idx));
                        if !eval_direct_pred(val, pred) {
                            return true;
                        }
                    }
                    let shard_val = shard_slot
                        .and_then(|idx| row.columns.get(idx))
                        .or_else(|| row.columns.first());
                    if shard_val.is_some_and(|v| owned_filter.is_value_owned(v)) {
                        count += 1;
                    }
                    return true;
                }
            }
            for pred in &preds {
                let val = row_field_ci(row, &pred.col_name);
                if !eval_direct_pred(val, pred) {
                    return true;
                }
            }
            let shard_val = row_field_ci(row, shard_col).or_else(|| row.columns.first());
            if shard_val.is_some_and(|v| owned_filter.is_value_owned(v)) {
                count += 1;
            }
            true
        });
        Ok(Some(count))
    }
    pub(super) fn filter_result_to_owned_ranges_with_aliases(
        &self,
        result: &mut RuntimeQueryResult,
        coll_id: &CollectionId,
        shard_col: &str,
        key: &str,
        time_bucket_ns: Option<u64>,
        partition_aliases: &[(String, String)],
    ) -> RedDBResult<()> {
        let optional_content = shard_col == "content"
            && self
                .runtime_ref()?
                .db()
                .collection_contract_arc(coll_id.as_str())
                .is_some_and(|c| c.declared_model == crate::catalog::CollectionModel::Vector);
        let ordered_spec = self.ordered_partition_spec_for(coll_id.as_str());
        let catalog = self.catalog.read();
        let mut missing = false;
        result.result.records.retain(|rec| {
            if let Some(ref pspec) = ordered_spec {
                let Some(key_bytes) =
                    Self::encode_record_partition_routing_key(pspec, rec, partition_aliases)
                else {
                    missing = true;
                    return false;
                };
                return catalog
                    .route_shard_key(coll_id, &key_bytes)
                    .is_some_and(|r| r.role_of(&self.local_identity) == RangeRole::Owner);
            }
            let Some(val) = rec.get(key).or(optional_content.then_some(&Value::Null)) else {
                missing = true;
                return false;
            };
            let key_bytes = if shard_col == DOCUMENT_SHARD_COLUMN {
                native_document_key(val)
            } else {
                value_to_shard_key_bytes_bucketed(val, time_bucket_ns)
            };
            catalog
                .route_shard_key(coll_id, &key_bytes)
                .is_some_and(|r| r.role_of(&self.local_identity) == RangeRole::Owner)
        });
        if missing {
            return Err(RedDBError::Query(SCATTER_UNAVAILABLE.into()));
        }
        result.result.pre_serialized_json = None;
        Ok(())
    }
    pub(super) fn filter_result_to_range_ids(
        &self,
        result: &mut RuntimeQueryResult,
        coll_id: &CollectionId,
        shard_col: &str,
        key: &str,
        time_bucket_ns: Option<u64>,
        allowed_range_ids: &BTreeSet<u64>,
    ) -> RedDBResult<()> {
        self.filter_result_to_range_ids_with_aliases(
            result,
            coll_id,
            shard_col,
            key,
            time_bucket_ns,
            allowed_range_ids,
            &[],
        )
    }
    #[allow(clippy::too_many_arguments)]
    pub(super) fn filter_result_to_range_ids_with_aliases(
        &self,
        result: &mut RuntimeQueryResult,
        coll_id: &CollectionId,
        shard_col: &str,
        key: &str,
        time_bucket_ns: Option<u64>,
        allowed_range_ids: &BTreeSet<u64>,
        partition_aliases: &[(String, String)],
    ) -> RedDBResult<()> {
        let optional_content = shard_col == "content"
            && self
                .runtime_ref()?
                .db()
                .collection_contract_arc(coll_id.as_str())
                .is_some_and(|c| c.declared_model == crate::catalog::CollectionModel::Vector);
        let ordered_spec = self.ordered_partition_spec_for(coll_id.as_str());
        let catalog = self.catalog.read();
        let mut missing = false;
        result.result.records.retain(|rec| {
            if let Some(ref pspec) = ordered_spec {
                let Some(key_bytes) =
                    Self::encode_record_partition_routing_key(pspec, rec, partition_aliases)
                else {
                    missing = true;
                    return false;
                };
                return catalog
                    .route_shard_key(coll_id, &key_bytes)
                    .is_some_and(|r| allowed_range_ids.contains(&r.range_id().value()));
            }
            let Some(val) = rec.get(key).or(optional_content.then_some(&Value::Null)) else {
                missing = true;
                return false;
            };
            let key_bytes = if shard_col == DOCUMENT_SHARD_COLUMN {
                native_document_key(val)
            } else {
                value_to_shard_key_bytes_bucketed(val, time_bucket_ns)
            };
            catalog
                .route_shard_key(coll_id, &key_bytes)
                .is_some_and(|r| allowed_range_ids.contains(&r.range_id().value()))
        });
        if missing {
            return Err(RedDBError::Query(SCATTER_UNAVAILABLE.into()));
        }
        result.result.pre_serialized_json = None;
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq)]
pub(super) enum DistAggKind {
    CountStar,
    CountCol,
    CountNull,
    CountNonNullLit,
    Sum,
    Avg,
    Min,
    Max,
    ApproxCountDistinct,
    HllState,
    HllMerge,
    ApproxPercentile(u64),
    TDigestState,
    TDigestMerge,
    ApproxTopK(usize),
    HistogramState(Arc<[f64]>),
    HistogramMerge,
}

impl DistAggKind {
    pub(super) fn contract_tag(&self) -> String {
        match self {
            Self::CountStar => "count_star".to_string(),
            Self::CountCol => "count_col".to_string(),
            Self::CountNull => "count_null".to_string(),
            Self::CountNonNullLit => "count_non_null_lit".to_string(),
            Self::Sum => "sum".to_string(),
            Self::Avg => "avg".to_string(),
            Self::Min => "min".to_string(),
            Self::Max => "max".to_string(),
            Self::ApproxCountDistinct => "approx_cd".to_string(),
            Self::HllState => "hll_state".to_string(),
            Self::HllMerge => "hll_merge".to_string(),
            Self::ApproxPercentile(bits) => format!("approx_pct:{bits:016x}"),
            Self::TDigestState => "td_state".to_string(),
            Self::TDigestMerge => "td_merge".to_string(),
            Self::ApproxTopK(k) => format!("approx_topk:{k}"),
            Self::HistogramState(bounds) => format!(
                "hist_state:{}",
                dist_telemetry_agg::bounds_contract_tag(bounds)
            ),
            Self::HistogramMerge => "hist_merge".to_string(),
        }
    }
}

#[derive(Debug, Clone)]
pub(super) enum DistAggItem {
    GroupKey {
        group_idx: usize,
        group_expr: dist_telemetry_agg::DistGroupExpr,
        output_name: String,
    },
    Agg {
        kind: DistAggKind,
        arg_col: Option<String>,
        post_scalar: Option<dist_telemetry_agg::PostAggScalar>,
        output_name: String,
    },
}

impl DistAggItem {
    pub(super) fn output_name(&self) -> &str {
        match self {
            Self::GroupKey { output_name, .. } | Self::Agg { output_name, .. } => output_name,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DistributedAggPruneMetricsSnapshot {
    pub one_owner_pruned_legs_total: u64,
    pub split_group_key_pruned_legs_total: u64,
    pub pruned_groups_dropped_total: u64,
    pub unpruned_legs_total: u64,
}

#[derive(Default)]
pub(super) struct DistributedAggPruneMetrics {
    pub(super) one_owner_pruned_legs_total: AtomicU64,
    pub(super) split_group_key_pruned_legs_total: AtomicU64,
    pub(super) pruned_groups_dropped_total: AtomicU64,
    pub(super) unpruned_legs_total: AtomicU64,
}

impl DistributedAggPruneMetrics {
    pub(super) fn snapshot(&self) -> DistributedAggPruneMetricsSnapshot {
        DistributedAggPruneMetricsSnapshot {
            one_owner_pruned_legs_total: self.one_owner_pruned_legs_total.load(Ordering::Relaxed),
            split_group_key_pruned_legs_total: self
                .split_group_key_pruned_legs_total
                .load(Ordering::Relaxed),
            pruned_groups_dropped_total: self.pruned_groups_dropped_total.load(Ordering::Relaxed),
            unpruned_legs_total: self.unpruned_legs_total.load(Ordering::Relaxed),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum LocalAggTopKPruneMode {
    OneOwnerPerGroup { keep_k: usize },
    SplitOrderedFullGroupKey { keep_k: usize },
}

pub(super) fn compare_range_bound(a: &RangeBound, b: &RangeBound) -> std::cmp::Ordering {
    match (a, b) {
        (RangeBound::Min, RangeBound::Min) | (RangeBound::Max, RangeBound::Max) => {
            std::cmp::Ordering::Equal
        }
        (RangeBound::Min, _) | (_, RangeBound::Max) => std::cmp::Ordering::Less,
        (RangeBound::Max, _) | (_, RangeBound::Min) => std::cmp::Ordering::Greater,
        (RangeBound::Key(ka), RangeBound::Key(kb)) => ka.cmp(kb),
    }
}

pub(super) fn plan_local_agg_topk_prune(
    tq: &TableQuery,
    spec: &DistributedAggSpec,
    shard_col: &str,
    exact_range_partition: bool,
) -> Option<LocalAggTopKPruneMode> {
    if spec.group_exprs.is_empty() || spec.resolved_order_by.is_empty() {
        return None;
    }
    if tq.having_expr.is_some()
        || tq.having.is_some()
        || tq.distinct
        || !tq.distinct_on.is_empty()
        || !tq.grouping_sets.is_empty()
        || tq.sessionize.is_some()
        || tq.expand.is_some()
        || tq.limit_param.is_some()
        || tq.offset_param.is_some()
    {
        return None;
    }
    let lim = spec.limit?;
    let off = spec.offset.unwrap_or(0);
    let sum = off.checked_add(lim)?;
    let keep_k = if lim == 0 {
        0usize
    } else {
        usize::try_from(sum).ok()?
    };
    if exact_range_partition
        && shard_col != DOCUMENT_SHARD_COLUMN
        && spec.group_exprs.iter().any(|g| {
            matches!(g, dist_telemetry_agg::DistGroupExpr::Column(col) if col.eq_ignore_ascii_case(shard_col))
        })
    {
        return Some(LocalAggTopKPruneMode::OneOwnerPerGroup { keep_k });
    }
    let mut covered = vec![false; spec.group_exprs.len()];
    for ord_spec in &spec.resolved_order_by {
        match spec.items.get(ord_spec.item_idx) {
            Some(DistAggItem::GroupKey { group_idx, .. }) => {
                if *group_idx >= covered.len() {
                    return None;
                }
                covered[*group_idx] = true;
            }
            _ => return None,
        }
    }
    if covered.into_iter().all(|c| c) {
        return Some(LocalAggTopKPruneMode::SplitOrderedFullGroupKey { keep_k });
    }
    None
}

pub(super) fn group_keys_are_type_homogeneous(
    partials: &BTreeMap<Vec<OrdGroupValue>, Vec<PartialAggState>>,
    group_col_count: usize,
) -> bool {
    let mut expected_tag: Vec<Option<u8>> = vec![None; group_col_count];
    for gkey in partials.keys() {
        if gkey.len() != group_col_count {
            return false;
        }
        for (gi, gv) in gkey.iter().enumerate() {
            if matches!(gv, OrdGroupValue::Null) {
                continue;
            }
            let tag = gv.type_tag();
            match expected_tag[gi] {
                None => expected_tag[gi] = Some(tag),
                Some(prev) if prev != tag => return false,
                Some(_) => {}
            }
        }
    }
    true
}

pub(super) fn compare_ord_group_value_with_order(
    a: &OrdGroupValue,
    b: &OrdGroupValue,
    ascending: bool,
    nulls_first: bool,
) -> std::cmp::Ordering {
    match (
        matches!(a, OrdGroupValue::Null),
        matches!(b, OrdGroupValue::Null),
    ) {
        (true, true) => std::cmp::Ordering::Equal,
        (true, false) => {
            if nulls_first {
                std::cmp::Ordering::Less
            } else {
                std::cmp::Ordering::Greater
            }
        }
        (false, true) => {
            if nulls_first {
                std::cmp::Ordering::Greater
            } else {
                std::cmp::Ordering::Less
            }
        }
        (false, false) => {
            let base = a.cmp(b);
            if ascending {
                base
            } else {
                base.reverse()
            }
        }
    }
}

pub(super) fn compare_agg_value_with_order(
    va: &Value,
    vb: &Value,
    ascending: bool,
    nulls_first: bool,
) -> std::cmp::Ordering {
    match (matches!(va, Value::Null), matches!(vb, Value::Null)) {
        (true, true) => std::cmp::Ordering::Equal,
        (true, false) => {
            if nulls_first {
                std::cmp::Ordering::Less
            } else {
                std::cmp::Ordering::Greater
            }
        }
        (false, true) => {
            if nulls_first {
                std::cmp::Ordering::Greater
            } else {
                std::cmp::Ordering::Less
            }
        }
        (false, false) => {
            let base = compare_values_for_sort(va, vb);
            if ascending {
                base
            } else {
                base.reverse()
            }
        }
    }
}

pub(super) fn prune_local_partial_agg_top_k(
    spec: &DistributedAggSpec,
    mode: LocalAggTopKPruneMode,
    partials: &mut BTreeMap<Vec<OrdGroupValue>, Vec<PartialAggState>>,
) -> usize {
    let keep_k = match mode {
        LocalAggTopKPruneMode::OneOwnerPerGroup { keep_k }
        | LocalAggTopKPruneMode::SplitOrderedFullGroupKey { keep_k } => keep_k,
    };
    let before = partials.len();
    if before <= keep_k {
        return 0;
    }
    if keep_k == 0 {
        partials.clear();
        return before;
    }

    match mode {
        LocalAggTopKPruneMode::OneOwnerPerGroup { keep_k } => {
            let mut entries: Vec<(Vec<Value>, Vec<OrdGroupValue>, Vec<PartialAggState>)> =
                Vec::with_capacity(before);
            let taken = std::mem::take(partials);
            for (gkey, states) in taken {
                let mut sort_vals = Vec::with_capacity(spec.resolved_order_by.len());
                let mut failed = false;
                for ord_spec in &spec.resolved_order_by {
                    let val = match &spec.items[ord_spec.item_idx] {
                        DistAggItem::GroupKey { group_idx, .. } => Ok(gkey[*group_idx].to_value()),
                        DistAggItem::Agg {
                            kind, post_scalar, ..
                        } => states[ord_spec.item_idx].finalize(kind, *post_scalar),
                    };
                    match val {
                        Ok(v) => sort_vals.push(v),
                        Err(_) => {
                            failed = true;
                            break;
                        }
                    }
                }
                if failed {
                    partials.insert(gkey, states);
                    for (_, prev_gkey, prev_states) in entries {
                        partials.insert(prev_gkey, prev_states);
                    }
                    return 0;
                }
                entries.push((sort_vals, gkey, states));
            }
            entries.select_nth_unstable_by(keep_k - 1, |a, b| {
                for (idx, ord_spec) in spec.resolved_order_by.iter().enumerate() {
                    let ord = compare_agg_value_with_order(
                        &a.0[idx],
                        &b.0[idx],
                        ord_spec.ascending,
                        ord_spec.nulls_first,
                    );
                    if ord != std::cmp::Ordering::Equal {
                        return ord;
                    }
                }
                a.1.cmp(&b.1)
            });
            entries.truncate(keep_k);
            for (_, gkey, states) in entries {
                partials.insert(gkey, states);
            }
            before.saturating_sub(partials.len())
        }
        LocalAggTopKPruneMode::SplitOrderedFullGroupKey { keep_k } => {
            if !group_keys_are_type_homogeneous(partials, spec.group_exprs.len()) {
                return 0;
            }
            let mut order_cols: Vec<(usize, bool, bool)> =
                Vec::with_capacity(spec.resolved_order_by.len());
            for ord_spec in &spec.resolved_order_by {
                let DistAggItem::GroupKey { group_idx, .. } = &spec.items[ord_spec.item_idx] else {
                    return 0;
                };
                order_cols.push((*group_idx, ord_spec.ascending, ord_spec.nulls_first));
            }
            let mut entries: Vec<(Vec<OrdGroupValue>, Vec<PartialAggState>)> =
                std::mem::take(partials).into_iter().collect();
            entries.select_nth_unstable_by(keep_k - 1, |a, b| {
                for &(gi, asc, nulls_first) in &order_cols {
                    let ord =
                        compare_ord_group_value_with_order(&a.0[gi], &b.0[gi], asc, nulls_first);
                    if ord != std::cmp::Ordering::Equal {
                        return ord;
                    }
                }
                a.0.cmp(&b.0)
            });
            entries.truncate(keep_k);
            for (gkey, states) in entries {
                partials.insert(gkey, states);
            }
            before.saturating_sub(partials.len())
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ResolvedAggOrderBy {
    pub(super) item_idx: usize,
    pub(super) ascending: bool,
    pub(super) nulls_first: bool,
}

#[derive(Debug, Clone)]
pub(super) struct DistributedAggSpec {
    pub(super) group_exprs: Vec<dist_telemetry_agg::DistGroupExpr>,
    pub(super) items: Vec<DistAggItem>,
    pub(super) resolved_order_by: Vec<ResolvedAggOrderBy>,
    pub(super) limit: Option<u64>,
    pub(super) offset: Option<u64>,
}

impl DistributedAggSpec {
    pub(super) fn all_group_exprs_are_columns(&self) -> bool {
        self.group_exprs
            .iter()
            .all(|expr| matches!(expr, dist_telemetry_agg::DistGroupExpr::Column(_)))
    }

    pub(super) fn init_states(&self) -> Vec<PartialAggState> {
        self.items
            .iter()
            .map(|item| match item {
                DistAggItem::Agg {
                    kind: DistAggKind::HistogramState(bounds),
                    ..
                } => PartialAggState {
                    histogram: Some(
                        dist_telemetry_agg::HistogramPartialSlot::new_state(Arc::clone(bounds))
                            .expect("invariant: planned histogram bounds are pre-validated"),
                    ),
                    ..Default::default()
                },
                DistAggItem::Agg {
                    kind: DistAggKind::HistogramMerge,
                    ..
                } => PartialAggState {
                    histogram: Some(dist_telemetry_agg::HistogramPartialSlot::new_merge()),
                    ..Default::default()
                },
                _ => PartialAggState::default(),
            })
            .collect()
    }

    pub(super) fn partial_wire_columns(&self) -> Vec<String> {
        let mut cols = Vec::with_capacity(self.group_exprs.len() + self.items.len() * 2);
        for gi in 0..self.group_exprs.len() {
            cols.push(format!("__g_{gi}"));
        }
        for (ii, item) in self.items.iter().enumerate() {
            let DistAggItem::Agg { kind, .. } = item else {
                continue;
            };
            match kind {
                DistAggKind::CountStar
                | DistAggKind::CountCol
                | DistAggKind::CountNull
                | DistAggKind::CountNonNullLit => {
                    cols.push(format!("__c_{ii}"));
                }
                DistAggKind::Sum => {
                    cols.push(format!("__c_{ii}"));
                    cols.push(format!("__s_{ii}"));
                    cols.push(format!("__si_{ii}"));
                    cols.push(format!("__sint_{ii}"));
                }
                DistAggKind::Avg => {
                    cols.push(format!("__c_{ii}"));
                    cols.push(format!("__s_{ii}"));
                }
                DistAggKind::Min | DistAggKind::Max => {
                    cols.push(format!("__m_{ii}"));
                }
                DistAggKind::ApproxCountDistinct
                | DistAggKind::HllState
                | DistAggKind::HllMerge => {
                    cols.push(format!("__hll_{ii}"));
                }
                DistAggKind::ApproxPercentile(_)
                | DistAggKind::TDigestState
                | DistAggKind::TDigestMerge => {
                    cols.push(format!("__td_{ii}"));
                }
                DistAggKind::ApproxTopK(_) => {
                    cols.push(format!("__tk_{ii}"));
                }
                DistAggKind::HistogramState(_) | DistAggKind::HistogramMerge => {
                    cols.push(format!("__hist_{ii}"));
                }
            }
        }
        cols
    }

    pub(super) fn partial_contract_tag(&self) -> String {
        use std::fmt::Write;
        let mut out = String::from("dist_agg_v2|g=");
        for (idx, gexpr) in self.group_exprs.iter().enumerate() {
            if idx > 0 {
                out.push(',');
            }
            let key = gexpr.contract_key();
            let _ = write!(out, "{}:{key}", key.len());
        }
        out.push_str("|i=");
        for (idx, item) in self.items.iter().enumerate() {
            if idx > 0 {
                out.push(',');
            }
            match item {
                DistAggItem::GroupKey {
                    group_idx,
                    group_expr,
                    output_name,
                } => {
                    let key = group_expr.contract_key();
                    let _ = write!(
                        out,
                        "G:{group_idx}:{}:{key}->{}:{}",
                        key.len(),
                        output_name.len(),
                        output_name
                    );
                }
                DistAggItem::Agg {
                    kind,
                    arg_col,
                    post_scalar,
                    output_name,
                } => {
                    let arg = arg_col.as_deref().unwrap_or("");
                    let post = post_scalar
                        .as_ref()
                        .map(dist_telemetry_agg::PostAggScalar::contract_tag)
                        .unwrap_or_default();
                    let _ = write!(
                        out,
                        "A:{}:{}:{}:{}->{}:{}",
                        kind.contract_tag(),
                        arg.len(),
                        arg.to_ascii_lowercase(),
                        post,
                        output_name.len(),
                        output_name
                    );
                }
            }
        }
        out.push_str("|o=");
        for (idx, ord) in self.resolved_order_by.iter().enumerate() {
            if idx > 0 {
                out.push(',');
            }
            let _ = write!(
                out,
                "{}:{}:{}",
                ord.item_idx,
                if ord.ascending { 'a' } else { 'd' },
                if ord.nulls_first { 'f' } else { 'l' }
            );
        }
        let _ = write!(out, "|l={:?}|off={:?}", self.limit, self.offset);
        out
    }
}

pub(super) enum DistributedAggPlan {
    NotAggregate,
    Supported(DistributedAggSpec),
    InvalidQuery(String),
    Unsupported(String),
}

#[derive(Debug, Clone)]
pub(super) struct PartialAggState {
    pub(super) count: u64,
    pub(super) sum_f64: f64,
    pub(super) sum_i64: i64,
    pub(super) all_int: bool,
    pub(super) extrema: Option<Value>,
    pub(super) hll: Option<reddb_engine::query::runtime::sketches::HyperLogLog>,
    pub(super) tdigest: Option<reddb_engine::query::runtime::sketches::TDigest>,
    pub(super) top_k: Option<reddb_engine::query::runtime::sketches::SpaceSavingTopK>,
    pub(super) histogram: Option<dist_telemetry_agg::HistogramPartialSlot>,
}

impl Default for PartialAggState {
    fn default() -> Self {
        Self {
            count: 0,
            sum_f64: 0.0,
            sum_i64: 0,
            all_int: true,
            extrema: None,
            hll: None,
            tdigest: None,
            top_k: None,
            histogram: None,
        }
    }
}

pub(super) fn approx_hll_value_key(value: &Value) -> String {
    use std::fmt::Write;
    let mut buf = String::with_capacity(32);
    match value {
        Value::Null => buf.push_str("null"),
        Value::Boolean(v) => {
            buf.push_str("b:");
            let _ = write!(buf, "{v}");
        }
        Value::Integer(v) | Value::BigInt(v) => {
            buf.push_str("i:");
            let _ = write!(buf, "{v}");
        }
        Value::UnsignedInteger(v) => {
            buf.push_str("u:");
            let _ = write!(buf, "{v}");
        }
        Value::Float(v) => {
            buf.push_str("f:");
            let _ = write!(buf, "{:016x}", v.to_bits());
        }
        Value::Text(v) => {
            buf.push_str("t:");
            buf.push_str(v);
        }
        other => {
            buf.push_str("o:");
            buf.push_str(&other.display_string());
        }
    }
    buf
}

pub(super) fn value_as_finite_f64(value: &Value) -> Option<f64> {
    match value {
        Value::Integer(i) | Value::BigInt(i) => Some(*i as f64),
        Value::UnsignedInteger(u) => Some(*u as f64),
        Value::Float(f) if f.is_finite() => Some(*f),
        _ => None,
    }
}

pub(super) fn decode_blob_from_value(value: &Value) -> Option<Vec<u8>> {
    match value {
        Value::Blob(bytes) => Some(bytes.clone()),
        Value::Text(encoded) => {
            reddb_types::encoding::base64::Base64::Standard.decode(encoded.as_ref())
        }
        _ => None,
    }
}

impl PartialAggState {
    pub(super) fn accumulate(
        &mut self,
        kind: &DistAggKind,
        val: Option<&Value>,
    ) -> RedDBResult<()> {
        use reddb_engine::query::runtime::sketches::{HyperLogLog, SpaceSavingTopK, TDigest};

        match kind {
            DistAggKind::CountStar | DistAggKind::CountNonNullLit => {
                self.count = self.count.saturating_add(1);
            }
            DistAggKind::CountNull => {}
            DistAggKind::CountCol => {
                if let Some(v) = val {
                    if !matches!(v, Value::Null) {
                        self.count = self.count.saturating_add(1);
                    }
                }
            }
            DistAggKind::Sum | DistAggKind::Avg => {
                let Some(v) = val else {
                    return Ok(());
                };
                match v {
                    Value::Integer(i) | Value::BigInt(i) => {
                        self.count = self.count.saturating_add(1);
                        self.sum_f64 += *i as f64;
                        if self.all_int {
                            if let Some(next) = self.sum_i64.checked_add(*i) {
                                self.sum_i64 = next;
                            } else {
                                self.all_int = false;
                            }
                        }
                    }
                    Value::UnsignedInteger(u) => {
                        self.count = self.count.saturating_add(1);
                        self.sum_f64 += *u as f64;
                        if self.all_int {
                            if let Ok(i) = i64::try_from(*u) {
                                if let Some(next) = self.sum_i64.checked_add(i) {
                                    self.sum_i64 = next;
                                } else {
                                    self.all_int = false;
                                }
                            } else {
                                self.all_int = false;
                            }
                        }
                    }
                    Value::Float(f) if f.is_finite() => {
                        self.count = self.count.saturating_add(1);
                        self.sum_f64 += *f;
                        self.all_int = false;
                    }
                    _ => {}
                }
            }
            DistAggKind::Min => {
                let Some(v) = val else {
                    return Ok(());
                };
                if matches!(v, Value::Null) {
                    return Ok(());
                }
                match &self.extrema {
                    None => self.extrema = Some(v.clone()),
                    Some(cur) if compare_values_for_sort(v, cur) == std::cmp::Ordering::Less => {
                        self.extrema = Some(v.clone());
                    }
                    _ => {}
                }
            }
            DistAggKind::Max => {
                let Some(v) = val else {
                    return Ok(());
                };
                if matches!(v, Value::Null) {
                    return Ok(());
                }
                match &self.extrema {
                    None => self.extrema = Some(v.clone()),
                    Some(cur) if compare_values_for_sort(v, cur) == std::cmp::Ordering::Greater => {
                        self.extrema = Some(v.clone());
                    }
                    _ => {}
                }
            }
            DistAggKind::ApproxCountDistinct | DistAggKind::HllState => {
                let Some(v) = val else {
                    return Ok(());
                };
                if !matches!(v, Value::Null) {
                    let key = approx_hll_value_key(v);
                    self.hll
                        .get_or_insert_with(HyperLogLog::new)
                        .add(key.as_bytes());
                }
            }
            DistAggKind::HllMerge => {
                let Some(v) = val else {
                    return Ok(());
                };
                dist_telemetry_agg::try_merge_hll_slot(&mut self.hll, v)?;
            }
            DistAggKind::ApproxPercentile(_) | DistAggKind::TDigestState => {
                let Some(n) = val.and_then(value_as_finite_f64) else {
                    return Ok(());
                };
                self.tdigest.get_or_insert_with(TDigest::new).add(n);
            }
            DistAggKind::TDigestMerge => {
                let Some(v) = val else {
                    return Ok(());
                };
                if let Some(bytes) = decode_blob_from_value(v) {
                    if let Some(incoming) = TDigest::from_bytes(&bytes) {
                        match &mut self.tdigest {
                            Some(existing) => existing.merge(&incoming),
                            None => self.tdigest = Some(incoming),
                        }
                    }
                }
            }
            DistAggKind::ApproxTopK(_) => {
                let Some(v) = val else {
                    return Ok(());
                };
                if !matches!(v, Value::Null) {
                    let text = match v {
                        Value::Text(s) => s.to_string(),
                        other => other.display_string(),
                    };
                    self.top_k
                        .get_or_insert_with(SpaceSavingTopK::new)
                        .add(text, 1);
                }
            }
            DistAggKind::HistogramState(bounds) => {
                let Some(v) = val else {
                    return Ok(());
                };
                let slot = match &mut self.histogram {
                    Some(existing) => existing,
                    None => {
                        let created = dist_telemetry_agg::HistogramPartialSlot::new_state(
                            Arc::clone(bounds),
                        )?;
                        self.histogram.insert(created)
                    }
                };
                slot.observe_value(v)?;
            }
            DistAggKind::HistogramMerge => {
                let Some(v) = val else {
                    return Ok(());
                };
                let slot = self
                    .histogram
                    .get_or_insert_with(dist_telemetry_agg::HistogramPartialSlot::new_merge);
                slot.merge_value(v)?;
            }
        }
        Ok(())
    }

    pub(super) fn accumulate_borrowed(
        &mut self,
        kind: &DistAggKind,
        val: Option<reddb_types::document_body_codec::BorrowedDocValue<'_>>,
        body: &[u8],
    ) -> Result<bool, reddb_types::document_body_codec::DocBodyError> {
        use reddb_types::document_body_codec::BorrowedDocValue;

        if matches!(val, Some(BorrowedDocValue::Secret { .. })) {
            return Ok(false);
        }
        if matches!(
            kind,
            DistAggKind::HllMerge | DistAggKind::HistogramState(_) | DistAggKind::HistogramMerge
        ) {
            return Ok(false);
        }
        match kind {
            DistAggKind::CountStar | DistAggKind::CountNonNullLit => {
                self.count = self.count.saturating_add(1);
                Ok(true)
            }
            DistAggKind::CountNull => Ok(true),
            DistAggKind::CountCol => {
                if let Some(v) = val {
                    if !matches!(v, BorrowedDocValue::Null) {
                        self.count = self.count.saturating_add(1);
                    }
                }
                Ok(true)
            }
            DistAggKind::Sum | DistAggKind::Avg => {
                let Some(v) = val else {
                    return Ok(true);
                };
                match v {
                    BorrowedDocValue::Integer(i) | BorrowedDocValue::BigInt(i) => {
                        self.count = self.count.saturating_add(1);
                        self.sum_f64 += i as f64;
                        if self.all_int {
                            if let Some(next) = self.sum_i64.checked_add(i) {
                                self.sum_i64 = next;
                            } else {
                                self.all_int = false;
                            }
                        }
                    }
                    BorrowedDocValue::UnsignedInteger(u) => {
                        self.count = self.count.saturating_add(1);
                        self.sum_f64 += u as f64;
                        if self.all_int {
                            if let Ok(i) = i64::try_from(u) {
                                if let Some(next) = self.sum_i64.checked_add(i) {
                                    self.sum_i64 = next;
                                } else {
                                    self.all_int = false;
                                }
                            } else {
                                self.all_int = false;
                            }
                        }
                    }
                    BorrowedDocValue::Float(f) if f.is_finite() => {
                        self.count = self.count.saturating_add(1);
                        self.sum_f64 += f;
                        self.all_int = false;
                    }
                    BorrowedDocValue::Other { .. } => {
                        let owned = v.to_owned_value(body)?;
                        if self.accumulate(kind, Some(&owned)).is_err() {
                            return Ok(false);
                        }
                    }
                    _ => {}
                }
                Ok(true)
            }
            DistAggKind::Min | DistAggKind::Max => {
                let Some(v) = val else {
                    return Ok(true);
                };
                if matches!(v, BorrowedDocValue::Null) {
                    return Ok(true);
                }
                let want = if matches!(kind, DistAggKind::Min) {
                    std::cmp::Ordering::Less
                } else {
                    std::cmp::Ordering::Greater
                };
                match v {
                    BorrowedDocValue::Integer(i) | BorrowedDocValue::BigInt(i) => {
                        let replace = match &self.extrema {
                            None => true,
                            Some(Value::Integer(cur) | Value::BigInt(cur)) => i.cmp(cur) == want,
                            Some(cur) => compare_values_for_sort(&Value::Integer(i), cur) == want,
                        };
                        if replace {
                            self.extrema = Some(Value::Integer(i));
                        }
                    }
                    BorrowedDocValue::UnsignedInteger(u) => {
                        let candidate = Value::UnsignedInteger(u);
                        let replace = match &self.extrema {
                            None => true,
                            Some(cur) => compare_values_for_sort(&candidate, cur) == want,
                        };
                        if replace {
                            self.extrema = Some(candidate);
                        }
                    }
                    BorrowedDocValue::Float(f) => {
                        let candidate = Value::Float(f);
                        let replace = match &self.extrema {
                            None => true,
                            Some(cur) => compare_values_for_sort(&candidate, cur) == want,
                        };
                        if replace {
                            self.extrema = Some(candidate);
                        }
                    }
                    BorrowedDocValue::Text(s) => {
                        let replace = match &self.extrema {
                            None => true,
                            Some(Value::Text(cur)) => s.cmp(cur.as_ref()) == want,
                            Some(cur) => compare_values_for_sort(&Value::text_str(s), cur) == want,
                        };
                        if replace {
                            self.extrema = Some(Value::text_str(s));
                        }
                    }
                    other => {
                        let owned = other.to_owned_value(body)?;
                        if self.accumulate(kind, Some(&owned)).is_err() {
                            return Ok(false);
                        }
                    }
                }
                Ok(true)
            }
            _ => {
                let Some(v) = val else {
                    return Ok(true);
                };
                let owned = v.to_owned_value(body)?;
                if self.accumulate(kind, Some(&owned)).is_err() {
                    return Ok(false);
                }
                Ok(true)
            }
        }
    }

    pub(super) fn merge(&mut self, kind: &DistAggKind, other: &PartialAggState) -> RedDBResult<()> {
        match kind {
            DistAggKind::CountStar
            | DistAggKind::CountCol
            | DistAggKind::CountNull
            | DistAggKind::CountNonNullLit => {
                self.count = self.count.saturating_add(other.count);
            }
            DistAggKind::Sum | DistAggKind::Avg => {
                if other.count == 0 {
                    return Ok(());
                }
                self.count = self.count.saturating_add(other.count);
                self.sum_f64 += other.sum_f64;
                if self.all_int && other.all_int {
                    if let Some(next) = self.sum_i64.checked_add(other.sum_i64) {
                        self.sum_i64 = next;
                    } else {
                        self.all_int = false;
                    }
                } else {
                    self.all_int = false;
                }
            }
            DistAggKind::Min => {
                if let Some(v) = &other.extrema {
                    self.accumulate(&DistAggKind::Min, Some(v))?;
                }
            }
            DistAggKind::Max => {
                if let Some(v) = &other.extrema {
                    self.accumulate(&DistAggKind::Max, Some(v))?;
                }
            }
            DistAggKind::ApproxCountDistinct | DistAggKind::HllState | DistAggKind::HllMerge => {
                dist_telemetry_agg::try_merge_hll_states(&mut self.hll, other.hll.as_ref())?;
            }
            DistAggKind::ApproxPercentile(_)
            | DistAggKind::TDigestState
            | DistAggKind::TDigestMerge => {
                if let Some(incoming) = &other.tdigest {
                    match &mut self.tdigest {
                        Some(existing) => existing.merge(incoming),
                        None => self.tdigest = Some(incoming.clone()),
                    }
                }
            }
            DistAggKind::ApproxTopK(_) => {
                if let Some(incoming) = &other.top_k {
                    match &mut self.top_k {
                        Some(existing) => existing.merge(incoming),
                        None => self.top_k = Some(incoming.clone()),
                    }
                }
            }
            DistAggKind::HistogramState(bounds) => {
                if let Some(incoming) = &other.histogram {
                    let dst = match &mut self.histogram {
                        Some(existing) => existing,
                        None => {
                            let created = dist_telemetry_agg::HistogramPartialSlot::new_state(
                                Arc::clone(bounds),
                            )?;
                            self.histogram.insert(created)
                        }
                    };
                    dst.merge_slot(incoming)?;
                }
            }
            DistAggKind::HistogramMerge => {
                if let Some(incoming) = &other.histogram {
                    let dst = self
                        .histogram
                        .get_or_insert_with(dist_telemetry_agg::HistogramPartialSlot::new_merge);
                    dst.merge_slot(incoming)?;
                }
            }
        }
        Ok(())
    }

    pub(super) fn finalize(
        &self,
        kind: &DistAggKind,
        post_scalar: Option<dist_telemetry_agg::PostAggScalar>,
    ) -> RedDBResult<Value> {
        let base = match kind {
            DistAggKind::CountStar
            | DistAggKind::CountCol
            | DistAggKind::CountNull
            | DistAggKind::CountNonNullLit => {
                Value::Integer(i64::try_from(self.count).unwrap_or(i64::MAX))
            }
            DistAggKind::Sum => {
                if self.count == 0 {
                    Value::Null
                } else if self.all_int {
                    Value::Integer(self.sum_i64)
                } else {
                    Value::Float(self.sum_f64)
                }
            }
            DistAggKind::Avg => {
                if self.count == 0 {
                    Value::Null
                } else {
                    Value::Float(self.sum_f64 / (self.count as f64))
                }
            }
            DistAggKind::Min | DistAggKind::Max => self.extrema.clone().unwrap_or(Value::Null),
            DistAggKind::ApproxCountDistinct => Value::Integer(
                i64::try_from(self.hll.as_ref().map_or(0, |hll| hll.count())).unwrap_or(i64::MAX),
            ),
            DistAggKind::HllState | DistAggKind::HllMerge => match self.hll.as_ref() {
                Some(hll) => Value::Blob(hll.as_bytes().to_vec()),
                None => Value::Null,
            },
            DistAggKind::ApproxPercentile(q_bits) => {
                let q = f64::from_bits(*q_bits).clamp(0.0, 1.0);
                self.tdigest
                    .as_ref()
                    .and_then(|td| td.quantile(q))
                    .map(Value::Float)
                    .unwrap_or(Value::Null)
            }
            DistAggKind::TDigestState | DistAggKind::TDigestMerge => match self.tdigest.as_ref() {
                Some(td) if !td.is_empty() => Value::Blob(td.to_bytes()),
                _ => Value::Null,
            },
            DistAggKind::ApproxTopK(k) => match self.top_k.as_ref() {
                Some(sketch) => Value::Array(
                    sketch
                        .top_k(*k)
                        .into_iter()
                        .map(|(item, _)| Value::text(item))
                        .collect(),
                ),
                None => Value::Array(Vec::new()),
            },
            DistAggKind::HistogramState(_) | DistAggKind::HistogramMerge => {
                self.histogram.as_ref().map_or(
                    Value::Null,
                    dist_telemetry_agg::HistogramPartialSlot::finalize_value,
                )
            }
        };
        match post_scalar {
            Some(scalar) => dist_telemetry_agg::apply_post_agg_scalar(&scalar, base),
            None => Ok(base),
        }
    }
}

pub(super) fn field_ref_column_name(field: &reddb_rql::ast::FieldRef) -> Option<String> {
    match field {
        reddb_rql::ast::FieldRef::TableColumn { column, .. } => Some(column.clone()),
        reddb_rql::ast::FieldRef::NodeProperty { property, .. }
        | reddb_rql::ast::FieldRef::EdgeProperty { property, .. } => Some(property.clone()),
        reddb_rql::ast::FieldRef::NodeId { .. } => Some("id".to_string()),
    }
}

pub(super) fn is_sql_aggregate_fn_name(upper: &str) -> bool {
    matches!(
        upper,
        "COUNT"
            | "AVG"
            | "SUM"
            | "MIN"
            | "MAX"
            | "STDDEV"
            | "VARIANCE"
            | "MEDIAN"
            | "PERCENTILE"
            | "GROUP_CONCAT"
            | "STRING_AGG"
            | "FIRST"
            | "LAST"
            | "ARRAY_AGG"
            | "COUNT_DISTINCT"
            | "SUM_DISTINCT"
            | "APPROX_COUNT_DISTINCT"
            | "APPROX_PERCENTILE"
            | "APPROX_TOP_K"
            | "HLL_STATE"
            | "HLL_MERGE"
            | "TDIGEST_STATE"
            | "TDIGEST_MERGE"
            | "HISTOGRAM_STATE"
            | "HISTOGRAM_MERGE"
    )
}

pub(super) fn expr_contains_aggregate(expr: &Expr) -> bool {
    match expr {
        Expr::FunctionCall { name, args, .. } => {
            is_sql_aggregate_fn_name(&name.to_ascii_uppercase())
                || args.iter().any(expr_contains_aggregate)
        }
        Expr::BinaryOp { lhs, rhs, .. } => {
            expr_contains_aggregate(lhs) || expr_contains_aggregate(rhs)
        }
        Expr::UnaryOp { operand, .. } | Expr::IsNull { operand, .. } => {
            expr_contains_aggregate(operand)
        }
        Expr::Cast { inner, .. } => expr_contains_aggregate(inner),
        Expr::Case {
            branches, else_, ..
        } => {
            branches
                .iter()
                .any(|(c, v)| expr_contains_aggregate(c) || expr_contains_aggregate(v))
                || else_.as_deref().is_some_and(expr_contains_aggregate)
        }
        Expr::InList { target, values, .. } => {
            expr_contains_aggregate(target) || values.iter().any(expr_contains_aggregate)
        }
        Expr::Between {
            target, low, high, ..
        } => {
            expr_contains_aggregate(target)
                || expr_contains_aggregate(low)
                || expr_contains_aggregate(high)
        }
        Expr::Literal { .. }
        | Expr::Column { .. }
        | Expr::Parameter { .. }
        | Expr::Subquery { .. }
        | Expr::WindowFunctionCall { .. } => false,
    }
}

pub(super) fn projection_contains_aggregate(proj: &Projection) -> bool {
    match proj {
        Projection::Function(name, args) => {
            is_sql_aggregate_fn_name(&name.to_ascii_uppercase())
                || args.iter().any(projection_contains_aggregate)
        }
        _ => false,
    }
}

pub(super) fn query_has_aggregation(tq: &TableQuery) -> bool {
    if !tq.group_by.is_empty()
        || !tq.group_by_exprs.is_empty()
        || !tq.grouping_sets.is_empty()
        || tq.having_expr.is_some()
        || tq.having.is_some()
    {
        return true;
    }
    if tq.select_items.iter().any(|item| match item {
        SelectItem::Expr { expr, .. } => expr_contains_aggregate(expr),
        SelectItem::Wildcard => false,
    }) {
        return true;
    }
    if tq
        .order_by
        .iter()
        .any(|c| c.expr.as_ref().is_some_and(expr_contains_aggregate))
    {
        return true;
    }
    if tq.select_items.is_empty() && tq.columns.iter().any(projection_contains_aggregate) {
        return true;
    }
    false
}

pub(super) fn default_dist_agg_label(upper_fn: &str, args: &[Expr], fallback: String) -> String {
    if let Some(proj_args) = reddb_rql::sql_lowering::function_args_to_projections(upper_fn, args) {
        if let Some(col_name) =
            reddb_engine::query::runtime::aggregation::aggregate_argument_key(&proj_args)
        {
            let projection = Projection::Function(upper_fn.to_string(), proj_args);
            return reddb_engine::query::runtime::aggregation::aggregate_output_name(
                &projection,
                upper_fn,
                &col_name,
            );
        }
    }
    fallback
}

pub(super) enum DistAggParseError {
    InvalidQuery(String),
    Unsupported(String),
}

impl DistAggParseError {
    pub(super) fn into_message(self) -> String {
        match self {
            Self::InvalidQuery(msg) | Self::Unsupported(msg) => msg,
        }
    }
}

pub(super) fn parse_static_numeric_f64(expr: &Expr, depth: u32) -> Option<f64> {
    if depth > reddb_rql::limits::JSON_LITERAL_MAX_DEPTH {
        return None;
    }
    match expr {
        Expr::Literal { value, .. } => match value {
            Value::Integer(signed) | Value::BigInt(signed) => Some(*signed as f64),
            Value::UnsignedInteger(unsigned) => Some(*unsigned as f64),
            Value::Float(float_value) => Some(*float_value),
            Value::Decimal(scaled) => Some(reddb_types::types::decimal_to_f64(*scaled)),
            _ => None,
        },
        Expr::UnaryOp {
            op: reddb_rql::ast::UnaryOp::Neg,
            operand,
            ..
        } => parse_static_numeric_f64(operand, depth + 1).map(|v| -v),
        _ => None,
    }
}

pub(super) fn parse_supported_dist_agg_call(
    name: &str,
    args: &[Expr],
) -> Result<
    (
        DistAggKind,
        Option<String>,
        Option<dist_telemetry_agg::PostAggScalar>,
        String,
    ),
    DistAggParseError,
> {
    let upper = name.to_ascii_uppercase();
    let lower = upper.to_ascii_lowercase();
    match upper.as_str() {
        "COUNT" => {
            if args.is_empty() {
                Ok((DistAggKind::CountStar, None, None, "count(*)".to_string()))
            } else if args.len() == 1 {
                match &args[0] {
                    Expr::Column { field, .. } => {
                        let c = field_ref_column_name(field).ok_or_else(|| {
                            DistAggParseError::Unsupported(
                                "distributed aggregate query does not support complex COUNT(...) target"
                                    .to_string(),
                            )
                        })?;
                        if c == "*" {
                            Ok((DistAggKind::CountStar, None, None, "count(*)".to_string()))
                        } else {
                            let lbl = default_dist_agg_label(&upper, args, format!("count({c})"));
                            Ok((DistAggKind::CountCol, Some(c), None, lbl))
                        }
                    }
                    Expr::Literal {
                        value: Value::Null, ..
                    } => {
                        let lbl = default_dist_agg_label(&upper, args, "count()".to_string());
                        Ok((DistAggKind::CountNull, None, None, lbl))
                    }
                    Expr::Literal { value, .. } => {
                        let lbl = default_dist_agg_label(
                            &upper,
                            args,
                            format!("count({})", value.display_string()),
                        );
                        Ok((DistAggKind::CountNonNullLit, None, None, lbl))
                    }
                    _ => Err(DistAggParseError::Unsupported(
                        "distributed aggregate query does not support complex COUNT(...) expressions"
                            .to_string(),
                    )),
                }
            } else {
                Err(DistAggParseError::Unsupported(
                    "distributed aggregate query expects at most one COUNT(...) argument"
                        .to_string(),
                ))
            }
        }
        "SUM" | "AVG" | "MIN" | "MAX" => {
            if args.len() != 1 {
                return Err(DistAggParseError::Unsupported(format!(
                    "distributed aggregate query expects exactly one {upper}(...) argument"
                )));
            }
            let Expr::Column { field, .. } = &args[0] else {
                return Err(DistAggParseError::Unsupported(format!(
                    "distributed aggregate query does not support non-column {upper}(...) expressions"
                )));
            };
            let col = field_ref_column_name(field).ok_or_else(|| {
                DistAggParseError::Unsupported(format!(
                    "distributed aggregate query does not support {upper}(...) field reference"
                ))
            })?;
            let kind = match upper.as_str() {
                "SUM" => DistAggKind::Sum,
                "AVG" => DistAggKind::Avg,
                "MIN" => DistAggKind::Min,
                _ => DistAggKind::Max,
            };
            let lbl = default_dist_agg_label(&upper, args, format!("{lower}({col})"));
            Ok((kind, Some(col), None, lbl))
        }
        "APPROX_COUNT_DISTINCT"
        | "HLL_STATE"
        | "HLL_MERGE"
        | "TDIGEST_STATE"
        | "TDIGEST_MERGE" => {
            if args.len() != 1 {
                return Err(DistAggParseError::Unsupported(format!(
                    "distributed aggregate query expects exactly one {upper}(...) argument"
                )));
            }
            let Expr::Column { field, .. } = &args[0] else {
                return Err(DistAggParseError::Unsupported(format!(
                    "distributed aggregate query does not support non-column {upper}(...) expressions"
                )));
            };
            let col = field_ref_column_name(field).ok_or_else(|| {
                DistAggParseError::Unsupported(format!(
                    "distributed aggregate query does not support {upper}(...) field reference"
                ))
            })?;
            let kind = match upper.as_str() {
                "APPROX_COUNT_DISTINCT" => DistAggKind::ApproxCountDistinct,
                "HLL_STATE" => DistAggKind::HllState,
                "HLL_MERGE" => DistAggKind::HllMerge,
                "TDIGEST_STATE" => DistAggKind::TDigestState,
                _ => DistAggKind::TDigestMerge,
            };
            let lbl = default_dist_agg_label(&upper, args, format!("{lower}({col})"));
            Ok((kind, Some(col), None, lbl))
        }
        "HISTOGRAM_STATE" => {
            let (col, bounds) = dist_telemetry_agg::parse_histogram_bounds_from_args(args)
                .map_err(|err| match err {
                    RedDBError::Query(msg) => DistAggParseError::InvalidQuery(msg),
                    other => DistAggParseError::InvalidQuery(other.to_string()),
                })?;
            let lbl = default_dist_agg_label(&upper, args, format!("histogram_state({col})"));
            Ok((DistAggKind::HistogramState(bounds), Some(col), None, lbl))
        }
        "HISTOGRAM_MERGE" => {
            if args.len() != 1 {
                return Err(DistAggParseError::InvalidQuery(
                    "HISTOGRAM_MERGE requires exactly 1 BLOB RHB1 histogram argument".to_string(),
                ));
            }
            let Expr::Column { field, .. } = &args[0] else {
                return Err(DistAggParseError::InvalidQuery(
                    "HISTOGRAM_MERGE requires a column argument".to_string(),
                ));
            };
            let col = field_ref_column_name(field)
                .filter(|name| !name.is_empty() && name != "*")
                .ok_or_else(|| {
                    DistAggParseError::InvalidQuery(
                        "HISTOGRAM_MERGE requires a valid column reference".to_string(),
                    )
                })?;
            let lbl = default_dist_agg_label(&upper, args, format!("histogram_merge({col})"));
            Ok((DistAggKind::HistogramMerge, Some(col), None, lbl))
        }
        "HISTOGRAM_QUANTILE" => {
            if args.len() != 2 {
                return Err(DistAggParseError::InvalidQuery(
                    "HISTOGRAM_QUANTILE requires 2 arguments (histogram_blob, quantile)"
                        .to_string(),
                ));
            }
            let q = parse_static_numeric_f64(&args[1], 0).ok_or_else(|| {
                DistAggParseError::InvalidQuery(
                    "HISTOGRAM_QUANTILE requires a finite numeric quantile in 0.0..=1.0"
                        .to_string(),
                )
            })?;
            if !q.is_finite() || !(0.0..=1.0).contains(&q) {
                return Err(DistAggParseError::InvalidQuery(format!(
                    "HISTOGRAM_QUANTILE: histogram quantile {q} must be finite and within 0.0..=1.0"
                )));
            }
            let Expr::FunctionCall {
                name: inner_name,
                args: inner_args,
                ..
            } = &args[0]
            else {
                return Err(DistAggParseError::Unsupported(
                    "unsupported distributed aggregate query: HISTOGRAM_QUANTILE must wrap HISTOGRAM_STATE or HISTOGRAM_MERGE"
                        .to_string(),
                ));
            };
            let (inner_kind, inner_col, inner_post, inner_lbl) =
                parse_supported_dist_agg_call(inner_name, inner_args)?;
            if inner_post.is_some()
                || !matches!(
                    inner_kind,
                    DistAggKind::HistogramState(_) | DistAggKind::HistogramMerge
                )
            {
                return Err(DistAggParseError::Unsupported(
                    "unsupported distributed aggregate query: HISTOGRAM_QUANTILE must wrap HISTOGRAM_STATE or HISTOGRAM_MERGE"
                        .to_string(),
                ));
            }
            Ok((
                inner_kind,
                inner_col,
                Some(dist_telemetry_agg::PostAggScalar::HistogramQuantile(q)),
                format!("histogram_quantile({inner_lbl},{q})"),
            ))
        }
        "HISTOGRAM_MEAN" | "HISTOGRAM_COUNT" => {
            if args.len() != 1 {
                return Err(DistAggParseError::InvalidQuery(format!(
                    "{upper} requires exactly 1 histogram argument"
                )));
            }
            let Expr::FunctionCall {
                name: inner_name,
                args: inner_args,
                ..
            } = &args[0]
            else {
                return Err(DistAggParseError::Unsupported(format!(
                    "unsupported distributed aggregate query: {upper} must wrap HISTOGRAM_STATE or HISTOGRAM_MERGE"
                )));
            };
            let (inner_kind, inner_col, inner_post, inner_lbl) =
                parse_supported_dist_agg_call(inner_name, inner_args)?;
            if inner_post.is_some()
                || !matches!(
                    inner_kind,
                    DistAggKind::HistogramState(_) | DistAggKind::HistogramMerge
                )
            {
                return Err(DistAggParseError::Unsupported(format!(
                    "unsupported distributed aggregate query: {upper} must wrap HISTOGRAM_STATE or HISTOGRAM_MERGE"
                )));
            }
            let scalar = if upper == "HISTOGRAM_MEAN" {
                dist_telemetry_agg::PostAggScalar::HistogramMean
            } else {
                dist_telemetry_agg::PostAggScalar::HistogramCount
            };
            Ok((
                inner_kind,
                inner_col,
                Some(scalar),
                format!("{lower}({inner_lbl})"),
            ))
        }
        "APPROX_PERCENTILE" => {
            if args.is_empty() || args.len() > 2 {
                return Err(DistAggParseError::Unsupported(
                    "distributed aggregate query expects 1 or 2 APPROX_PERCENTILE(...) arguments"
                        .to_string(),
                ));
            }
            let Expr::Column { field, .. } = &args[0] else {
                return Err(DistAggParseError::Unsupported(
                    "distributed aggregate query requires a column argument for APPROX_PERCENTILE"
                        .to_string(),
                ));
            };
            let col = field_ref_column_name(field).ok_or_else(|| {
                DistAggParseError::Unsupported(
                    "distributed aggregate query does not support APPROX_PERCENTILE field reference"
                        .to_string(),
                )
            })?;
            let q = match args.get(1) {
                None => 0.5,
                Some(Expr::Literal { value, .. }) => value_as_finite_f64(value).ok_or_else(|| {
                    DistAggParseError::Unsupported(
                        "distributed aggregate query requires a finite numeric quantile for APPROX_PERCENTILE"
                            .to_string(),
                    )
                })?,
                Some(_) => {
                    return Err(DistAggParseError::Unsupported(
                        "distributed aggregate query requires a literal quantile for APPROX_PERCENTILE"
                            .to_string(),
                    ));
                }
            }
            .clamp(0.0, 1.0);
            let lbl = default_dist_agg_label(&upper, args, format!("{lower}({col})"));
            Ok((
                DistAggKind::ApproxPercentile(q.to_bits()),
                Some(col),
                None,
                lbl,
            ))
        }
        "APPROX_TOP_K" => {
            if args.is_empty() || args.len() > 2 {
                return Err(DistAggParseError::Unsupported(
                    "distributed aggregate query expects 1 or 2 APPROX_TOP_K(...) arguments"
                        .to_string(),
                ));
            }
            let Expr::Column { field, .. } = &args[0] else {
                return Err(DistAggParseError::Unsupported(
                    "distributed aggregate query requires a column argument for APPROX_TOP_K"
                        .to_string(),
                ));
            };
            let col = field_ref_column_name(field).ok_or_else(|| {
                DistAggParseError::Unsupported(
                    "distributed aggregate query does not support APPROX_TOP_K field reference"
                        .to_string(),
                )
            })?;
            let k = match args.get(1) {
                None => 10usize,
                Some(Expr::Literal { value, .. }) => value_as_finite_f64(value)
                    .ok_or_else(|| {
                        DistAggParseError::Unsupported(
                            "distributed aggregate query requires a finite numeric k for APPROX_TOP_K"
                                .to_string(),
                        )
                    })?
                    .max(1.0) as usize,
                Some(_) => {
                    return Err(DistAggParseError::Unsupported(
                        "distributed aggregate query requires a literal k for APPROX_TOP_K"
                            .to_string(),
                    ));
                }
            };
            let lbl = default_dist_agg_label(&upper, args, format!("{lower}({col})"));
            Ok((DistAggKind::ApproxTopK(k), Some(col), None, lbl))
        }
        "COUNT_DISTINCT" => Err(DistAggParseError::Unsupported(
            "unsupported distributed aggregate query: COUNT(DISTINCT ...) is not yet supported across sharded ranges"
                .to_string(),
        )),
        "SUM_DISTINCT" => Err(DistAggParseError::Unsupported(
            "unsupported distributed aggregate query: SUM(DISTINCT ...) is not yet supported across sharded ranges"
                .to_string(),
        )),
        other if is_sql_aggregate_fn_name(other) => Err(DistAggParseError::Unsupported(format!(
            "unsupported distributed aggregate query: {other}(...) is not yet supported across sharded ranges"
        ))),
        _ => Err(DistAggParseError::Unsupported(format!(
            "unsupported distributed aggregate query: expression `{name}(...)` is not supported in distributed aggregate projection"
        ))),
    }
}

pub(super) fn resolve_select_time_bucket_alias(
    select_items: &[SelectItem],
    alias_name: &str,
) -> Option<dist_telemetry_agg::DistGroupExpr> {
    for sel in select_items {
        if let SelectItem::Expr {
            expr,
            alias: Some(alias),
        } = sel
        {
            if alias.eq_ignore_ascii_case(alias_name) {
                if let Some(parsed @ dist_telemetry_agg::DistGroupExpr::TimeBucket { .. }) =
                    dist_telemetry_agg::parse_dist_group_expr(expr)
                {
                    return Some(parsed);
                }
            }
        }
    }
    None
}

pub(super) fn resolve_distributed_agg_order_by(
    order_by: &[reddb_rql::ast::OrderByClause],
    items: &[DistAggItem],
) -> Result<Vec<ResolvedAggOrderBy>, String> {
    let mut resolved = Vec::with_capacity(order_by.len());
    for clause in order_by {
        let item_idx = match &clause.expr {
            Some(expr)
                if dist_telemetry_agg::parse_dist_group_expr(expr).is_some_and(|g| {
                    matches!(g, dist_telemetry_agg::DistGroupExpr::TimeBucket { .. })
                }) =>
            {
                let parsed = dist_telemetry_agg::parse_dist_group_expr(expr)
                    .expect("invariant: checked TimeBucket above");
                items
                    .iter()
                    .position(|item| match item {
                        DistAggItem::GroupKey { group_expr, .. } => {
                            group_expr.matches_group_expr(&parsed)
                        }
                        DistAggItem::Agg { .. } => false,
                    })
                    .ok_or_else(|| {
                        format!(
                            "unsupported distributed aggregate ORDER BY `{}`: expression is not present in the SELECT projection",
                            parsed.default_output_name()
                        )
                    })?
            }
            Some(Expr::FunctionCall { name, args, .. }) => {
                let (kind, arg_col, post_scalar, default_label) =
                    match parse_supported_dist_agg_call(name, args) {
                        Ok(parsed) => parsed,
                        Err(err) => {
                            let reason = err.into_message();
                            return Err(format!(
                                "unsupported distributed aggregate ORDER BY expression `{name}(...)`: {reason}"
                            ));
                        }
                    };
                items
                    .iter()
                    .position(|item| match item {
                        DistAggItem::Agg {
                            kind: item_kind,
                            arg_col: item_arg,
                            post_scalar: item_post,
                            ..
                        } => {
                            *item_kind == kind
                                && *item_post == post_scalar
                                && match (item_arg.as_deref(), arg_col.as_deref()) {
                                    (Some(a), Some(b)) => a.eq_ignore_ascii_case(b),
                                    (None, None) => true,
                                    _ => false,
                                }
                        }
                        DistAggItem::GroupKey { .. } => false,
                    })
                    .ok_or_else(|| {
                        format!(
                            "unsupported distributed aggregate ORDER BY `{default_label}`: expression is not present in the SELECT projection"
                        )
                    })?
            }
            Some(Expr::Literal {
                value: Value::Integer(pos) | Value::BigInt(pos),
                ..
            }) => {
                if *pos >= 1 && usize::try_from(*pos).is_ok_and(|p| p <= items.len()) {
                    usize::try_from(*pos - 1).unwrap_or(0)
                } else {
                    return Err(format!(
                        "unsupported distributed aggregate ORDER BY ordinal {pos}: out of range 1..={}",
                        items.len()
                    ));
                }
            }
            Some(Expr::Column { field, .. }) => {
                let col = field_ref_column_name(field).ok_or_else(|| {
                    "unsupported distributed aggregate ORDER BY: unrecognized column reference"
                        .to_string()
                })?;
                items
                    .iter()
                    .position(|item| item.output_name().eq_ignore_ascii_case(&col))
                    .or_else(|| {
                        items.iter().position(|item| match item {
                            DistAggItem::GroupKey {
                                group_expr: dist_telemetry_agg::DistGroupExpr::Column(source_col),
                                ..
                            } => source_col.eq_ignore_ascii_case(&col),
                            _ => false,
                        })
                    })
                    .ok_or_else(|| {
                        format!(
                            "unsupported distributed aggregate ORDER BY `{col}`: does not match any projected group key or aggregate alias"
                        )
                    })?
            }
            None => {
                let col = field_ref_column_name(&clause.field).ok_or_else(|| {
                    "unsupported distributed aggregate ORDER BY: unrecognized sort field"
                        .to_string()
                })?;
                items
                    .iter()
                    .position(|item| item.output_name().eq_ignore_ascii_case(&col))
                    .or_else(|| {
                        items.iter().position(|item| match item {
                            DistAggItem::GroupKey {
                                group_expr: dist_telemetry_agg::DistGroupExpr::Column(source_col),
                                ..
                            } => source_col.eq_ignore_ascii_case(&col),
                            _ => false,
                        })
                    })
                    .ok_or_else(|| {
                        format!(
                            "unsupported distributed aggregate ORDER BY `{col}`: does not match any projected group key or aggregate alias"
                        )
                    })?
            }
            Some(_) => {
                return Err(
                    "unsupported distributed aggregate ORDER BY expression: only projected group keys, aliases, ordinals, and projected aggregates are supported"
                        .to_string(),
                );
            }
        };
        resolved.push(ResolvedAggOrderBy {
            item_idx,
            ascending: clause.ascending,
            nulls_first: clause.nulls_first,
        });
    }
    Ok(resolved)
}

pub(super) fn plan_distributed_agg(tq: &TableQuery) -> DistributedAggPlan {
    if !query_has_aggregation(tq) {
        return DistributedAggPlan::NotAggregate;
    }
    if tq.having_expr.is_some() || tq.having.is_some() {
        return DistributedAggPlan::Unsupported(
            "unsupported distributed aggregate query: HAVING is not yet supported across sharded ranges"
                .to_string(),
        );
    }
    if !tq.grouping_sets.is_empty() {
        return DistributedAggPlan::Unsupported(
            "unsupported distributed aggregate query: GROUPING SETS / ROLLUP / CUBE are not yet supported across sharded ranges"
                .to_string(),
        );
    }
    if tq.distinct || !tq.distinct_on.is_empty() {
        return DistributedAggPlan::Unsupported(
            "unsupported distributed aggregate query: SELECT DISTINCT over aggregates is not yet supported across sharded ranges"
                .to_string(),
        );
    }
    if tq.sessionize.is_some() || tq.expand.is_some() {
        return DistributedAggPlan::Unsupported(
            "unsupported distributed aggregate query: SESSIONIZE/EXPAND with aggregation is not supported across sharded ranges"
                .to_string(),
        );
    }
    if tq.select_items.is_empty() {
        return DistributedAggPlan::Unsupported(
            "unsupported distributed aggregate query: empty or legacy aggregate projection is not supported across sharded ranges"
                .to_string(),
        );
    }

    let mut group_exprs: Vec<dist_telemetry_agg::DistGroupExpr> = Vec::new();
    if !tq.group_by_exprs.is_empty() {
        for expr in &tq.group_by_exprs {
            let parsed = if let Expr::Column { field, .. } = expr {
                let Some(col) = field_ref_column_name(field) else {
                    return DistributedAggPlan::Unsupported(
                        "unsupported distributed aggregate query: complex GROUP BY field is not supported across sharded ranges"
                            .to_string(),
                    );
                };
                resolve_select_time_bucket_alias(&tq.select_items, &col)
                    .unwrap_or(dist_telemetry_agg::DistGroupExpr::Column(col))
            } else if let Some(parsed) = dist_telemetry_agg::parse_dist_group_expr(expr) {
                parsed
            } else {
                return DistributedAggPlan::Unsupported(
                    "unsupported distributed aggregate query: expression GROUP BY is not yet supported across sharded ranges"
                        .to_string(),
                );
            };
            if !group_exprs.iter().any(|g| g.matches_group_expr(&parsed)) {
                group_exprs.push(parsed);
            }
        }
    } else {
        for col in &tq.group_by {
            let parsed = resolve_select_time_bucket_alias(&tq.select_items, col)
                .unwrap_or_else(|| dist_telemetry_agg::DistGroupExpr::Column(col.clone()));
            if !group_exprs.iter().any(|g| g.matches_group_expr(&parsed)) {
                group_exprs.push(parsed);
            }
        }
    }

    let mut items = Vec::with_capacity(tq.select_items.len());
    let mut has_agg = false;
    for sel in &tq.select_items {
        let SelectItem::Expr { expr, alias } = sel else {
            return DistributedAggPlan::Unsupported(
                "unsupported distributed aggregate query: wildcard projection is not supported with aggregation across sharded ranges"
                    .to_string(),
            );
        };
        if let Some(parsed_group) = dist_telemetry_agg::parse_dist_group_expr(expr) {
            let Some(group_idx) = group_exprs
                .iter()
                .position(|g| g.matches_group_expr(&parsed_group))
            else {
                return match parsed_group {
                    dist_telemetry_agg::DistGroupExpr::Column(col) => {
                        DistributedAggPlan::Unsupported(format!(
                            "unsupported distributed aggregate query: non-grouped column `{col}` in aggregate projection"
                        ))
                    }
                    dist_telemetry_agg::DistGroupExpr::TimeBucket { canonical, .. } => {
                        DistributedAggPlan::Unsupported(format!(
                            "unsupported distributed aggregate query: non-grouped expression `{canonical}` in aggregate projection"
                        ))
                    }
                };
            };
            let output_name = alias
                .clone()
                .unwrap_or_else(|| parsed_group.default_output_name().to_string());
            items.push(DistAggItem::GroupKey {
                group_idx,
                group_expr: parsed_group,
                output_name,
            });
            continue;
        }
        match expr {
            Expr::FunctionCall { name, args, .. } => {
                let (kind, arg_col, post_scalar, default_label) =
                    match parse_supported_dist_agg_call(name, args) {
                        Ok(parsed) => parsed,
                        Err(DistAggParseError::InvalidQuery(reason)) => {
                            return DistributedAggPlan::InvalidQuery(reason);
                        }
                        Err(DistAggParseError::Unsupported(reason)) => {
                            return DistributedAggPlan::Unsupported(reason);
                        }
                    };
                has_agg = true;
                items.push(DistAggItem::Agg {
                    kind,
                    arg_col,
                    post_scalar,
                    output_name: alias.clone().unwrap_or(default_label),
                });
            }
            _ => {
                return DistributedAggPlan::Unsupported(
                    "unsupported distributed aggregate query: computed expressions in aggregate SELECT list are not yet supported across sharded ranges"
                        .to_string(),
                );
            }
        }
    }

    if !has_agg && group_exprs.is_empty() {
        return DistributedAggPlan::Unsupported(
            "unsupported distributed aggregate query: aggregate ORDER BY without projected aggregates is not supported across sharded ranges"
                .to_string(),
        );
    }

    let resolved_order_by = match resolve_distributed_agg_order_by(&tq.order_by, &items) {
        Ok(resolved) => resolved,
        Err(reason) => return DistributedAggPlan::Unsupported(reason),
    };

    DistributedAggPlan::Supported(DistributedAggSpec {
        group_exprs,
        items,
        resolved_order_by,
        limit: tq.limit,
        offset: tq.offset,
    })
}

#[cfg(test)]
pub(super) fn extract_distributed_agg_spec(tq: &TableQuery) -> Option<DistributedAggSpec> {
    match plan_distributed_agg(tq) {
        DistributedAggPlan::Supported(spec) => Some(spec),
        DistributedAggPlan::NotAggregate
        | DistributedAggPlan::InvalidQuery(_)
        | DistributedAggPlan::Unsupported(_) => None,
    }
}

pub(super) fn eval_dist_group_expr_on_record(
    expr: &dist_telemetry_agg::DistGroupExpr,
    rec: &UnifiedRecord,
) -> RedDBResult<Value> {
    match expr {
        dist_telemetry_agg::DistGroupExpr::Column(col) => {
            Ok(record_get_ci(rec, col).cloned().unwrap_or(Value::Null))
        }
        dist_telemetry_agg::DistGroupExpr::TimeBucket { ts_col, .. } => {
            let mut row = BTreeMap::new();
            if let Some(col) = ts_col {
                if let Some(val) = record_get_ci(rec, col) {
                    row.insert(col.clone(), val.clone());
                }
            } else {
                for candidate in ["timestamp_ns", "timestamp_ms", "timestamp"] {
                    if let Some(val) = record_get_ci(rec, candidate) {
                        row.insert(candidate.to_string(), val.clone());
                    }
                }
            }
            dist_telemetry_agg::eval_dist_group_expr(expr, &row)
        }
    }
}

pub(super) fn encode_partial_agg_result(
    sql: &str,
    spec: &DistributedAggSpec,
    partials: &BTreeMap<Vec<OrdGroupValue>, Vec<PartialAggState>>,
) -> RuntimeQueryResult {
    let mut unified = UnifiedResult::with_columns(spec.partial_wire_columns());
    for (gkey, states) in partials {
        let mut rec = UnifiedRecord::new();
        for (gi, gv) in gkey.iter().enumerate() {
            rec.set(&format!("__g_{gi}"), gv.to_value());
        }
        for (ii, item) in spec.items.iter().enumerate() {
            let DistAggItem::Agg { kind, .. } = item else {
                continue;
            };
            let st = &states[ii];
            match kind {
                DistAggKind::CountStar
                | DistAggKind::CountCol
                | DistAggKind::CountNull
                | DistAggKind::CountNonNullLit => {
                    rec.set(&format!("__c_{ii}"), Value::Integer(st.count as i64));
                }
                DistAggKind::Sum => {
                    rec.set(&format!("__c_{ii}"), Value::Integer(st.count as i64));
                    rec.set(&format!("__s_{ii}"), Value::Float(st.sum_f64));
                    rec.set(&format!("__si_{ii}"), Value::Integer(st.sum_i64));
                    rec.set(&format!("__sint_{ii}"), Value::Boolean(st.all_int));
                }
                DistAggKind::Avg => {
                    rec.set(&format!("__c_{ii}"), Value::Integer(st.count as i64));
                    rec.set(&format!("__s_{ii}"), Value::Float(st.sum_f64));
                }
                DistAggKind::Min | DistAggKind::Max => {
                    rec.set(
                        &format!("__m_{ii}"),
                        st.extrema.clone().unwrap_or(Value::Null),
                    );
                }
                DistAggKind::ApproxCountDistinct
                | DistAggKind::HllState
                | DistAggKind::HllMerge => {
                    let encoded = st.hll.as_ref().map(|hll| {
                        Value::text(reddb_types::encoding::base64_encode(hll.as_bytes()))
                    });
                    rec.set(&format!("__hll_{ii}"), encoded.unwrap_or(Value::Null));
                }
                DistAggKind::ApproxPercentile(_)
                | DistAggKind::TDigestState
                | DistAggKind::TDigestMerge => {
                    let encoded = st.tdigest.as_ref().filter(|td| !td.is_empty()).map(|td| {
                        Value::text(reddb_types::encoding::base64_encode(&td.to_bytes()))
                    });
                    rec.set(&format!("__td_{ii}"), encoded.unwrap_or(Value::Null));
                }
                DistAggKind::ApproxTopK(_) => {
                    let encoded = st.top_k.as_ref().map(|tk| {
                        Value::text(reddb_types::encoding::base64_encode(&tk.to_bytes()))
                    });
                    rec.set(&format!("__tk_{ii}"), encoded.unwrap_or(Value::Null));
                }
                DistAggKind::HistogramState(_) | DistAggKind::HistogramMerge => {
                    let encoded = st.histogram.as_ref().map_or(
                        Value::Null,
                        dist_telemetry_agg::HistogramPartialSlot::encode_wire_value,
                    );
                    rec.set(&format!("__hist_{ii}"), encoded);
                }
            }
        }
        unified.push(rec);
    }
    RuntimeQueryResult {
        query: sql.to_string(),
        mode: QueryMode::Sql,
        statement: "select",
        engine: "cluster",
        result: unified,
        affected_rows: 0,
        statement_type: "select",
        bookmark: Some(spec.partial_contract_tag()),
        notice: None,
    }
}

pub(super) fn malformed_partial_err(leg_idx: usize, detail: impl std::fmt::Display) -> RedDBError {
    RedDBError::Query(format!(
        "malformed distributed partial aggregate in leg {leg_idx}: {detail}"
    ))
}

pub(super) fn require_partial_field<'a>(
    rec: &'a UnifiedRecord,
    field: &str,
    leg_idx: usize,
) -> RedDBResult<&'a Value> {
    rec.get(field)
        .ok_or_else(|| malformed_partial_err(leg_idx, format!("missing required field `{field}`")))
}

pub(super) fn require_partial_u64(
    rec: &UnifiedRecord,
    field: &str,
    leg_idx: usize,
) -> RedDBResult<u64> {
    match require_partial_field(rec, field, leg_idx)? {
        Value::Integer(i) | Value::BigInt(i) if *i >= 0 => Ok(*i as u64),
        Value::UnsignedInteger(u) if *u <= i64::MAX as u64 => Ok(*u),
        other => Err(malformed_partial_err(
            leg_idx,
            format!("field `{field}` expected non-negative integer, got {other:?}"),
        )),
    }
}

pub(super) fn require_partial_i64(
    rec: &UnifiedRecord,
    field: &str,
    leg_idx: usize,
) -> RedDBResult<i64> {
    match require_partial_field(rec, field, leg_idx)? {
        Value::Integer(i) | Value::BigInt(i) => Ok(*i),
        Value::UnsignedInteger(u) => i64::try_from(*u).map_err(|_| {
            malformed_partial_err(
                leg_idx,
                format!("field `{field}` unsigned integer {u} overflows i64"),
            )
        }),
        other => Err(malformed_partial_err(
            leg_idx,
            format!("field `{field}` expected integer, got {other:?}"),
        )),
    }
}

pub(super) fn require_partial_finite_f64(
    rec: &UnifiedRecord,
    field: &str,
    leg_idx: usize,
) -> RedDBResult<f64> {
    match require_partial_field(rec, field, leg_idx)? {
        Value::Float(f) if f.is_finite() => Ok(*f),
        Value::Integer(i) | Value::BigInt(i) => Ok(*i as f64),
        Value::UnsignedInteger(u) => Ok(*u as f64),
        other => Err(malformed_partial_err(
            leg_idx,
            format!("field `{field}` expected finite number, got {other:?}"),
        )),
    }
}

pub(super) fn require_partial_bool(
    rec: &UnifiedRecord,
    field: &str,
    leg_idx: usize,
) -> RedDBResult<bool> {
    match require_partial_field(rec, field, leg_idx)? {
        Value::Boolean(b) => Ok(*b),
        other => Err(malformed_partial_err(
            leg_idx,
            format!("field `{field}` expected boolean, got {other:?}"),
        )),
    }
}

pub(super) fn merge_partial_agg_results(
    sql: &str,
    spec: &DistributedAggSpec,
    legs: Vec<RuntimeQueryResult>,
) -> RedDBResult<RuntimeQueryResult> {
    let expected_cols = spec.partial_wire_columns();
    let expected_contract = spec.partial_contract_tag();
    let mut merged: BTreeMap<Vec<OrdGroupValue>, Vec<PartialAggState>> = BTreeMap::new();

    for (leg_idx, leg) in legs.into_iter().enumerate() {
        if leg.bookmark.as_deref() != Some(expected_contract.as_str()) {
            return Err(malformed_partial_err(
                leg_idx,
                "partial contract metadata mismatch",
            ));
        }
        if leg.result.columns != expected_cols {
            return Err(malformed_partial_err(
                leg_idx,
                format!(
                    "partial schema mismatch (expected {:?}, got {:?})",
                    expected_cols, leg.result.columns
                ),
            ));
        }
        for rec in &leg.result.records {
            let field_count = rec.iter_fields().count();
            if field_count != expected_cols.len() {
                return Err(malformed_partial_err(
                    leg_idx,
                    format!(
                        "expected {} partial fields, got {field_count}",
                        expected_cols.len()
                    ),
                ));
            }
            let mut group_key = Vec::with_capacity(spec.group_exprs.len());
            for gi in 0..spec.group_exprs.len() {
                let gv = require_partial_field(rec, &format!("__g_{gi}"), leg_idx)?;
                group_key.push(OrdGroupValue::from_value(gv.clone()));
            }
            let mut partials: Vec<Option<(&DistAggKind, PartialAggState)>> =
                Vec::with_capacity(spec.items.len());
            for (ii, item) in spec.items.iter().enumerate() {
                let DistAggItem::Agg { kind, .. } = item else {
                    partials.push(None);
                    continue;
                };
                let partial = match kind {
                    DistAggKind::CountStar
                    | DistAggKind::CountCol
                    | DistAggKind::CountNonNullLit => PartialAggState {
                        count: require_partial_u64(rec, &format!("__c_{ii}"), leg_idx)?,
                        ..Default::default()
                    },
                    DistAggKind::CountNull => {
                        let count = require_partial_u64(rec, &format!("__c_{ii}"), leg_idx)?;
                        if count != 0 {
                            return Err(malformed_partial_err(
                                leg_idx,
                                format!("field `__c_{ii}` for COUNT(NULL) must be 0, got {count}"),
                            ));
                        }
                        PartialAggState::default()
                    }
                    DistAggKind::Sum => {
                        let count = require_partial_u64(rec, &format!("__c_{ii}"), leg_idx)?;
                        let sum_f64 =
                            require_partial_finite_f64(rec, &format!("__s_{ii}"), leg_idx)?;
                        let all_int = require_partial_bool(rec, &format!("__sint_{ii}"), leg_idx)?;
                        let sum_i64 = require_partial_i64(rec, &format!("__si_{ii}"), leg_idx)?;
                        if count == 0 && (sum_i64 != 0 || sum_f64 != 0.0) {
                            return Err(malformed_partial_err(
                                leg_idx,
                                format!(
                                    "zero-count SUM slot {ii} has non-zero partial sum ({sum_i64}, {sum_f64})"
                                ),
                            ));
                        }
                        PartialAggState {
                            count,
                            sum_f64,
                            sum_i64,
                            all_int,
                            ..Default::default()
                        }
                    }
                    DistAggKind::Avg => {
                        let count = require_partial_u64(rec, &format!("__c_{ii}"), leg_idx)?;
                        let sum_f64 =
                            require_partial_finite_f64(rec, &format!("__s_{ii}"), leg_idx)?;
                        if count == 0 && sum_f64 != 0.0 {
                            return Err(malformed_partial_err(
                                leg_idx,
                                format!(
                                    "zero-count AVG slot {ii} has non-zero partial sum {sum_f64}"
                                ),
                            ));
                        }
                        PartialAggState {
                            count,
                            sum_f64,
                            all_int: false,
                            ..Default::default()
                        }
                    }
                    DistAggKind::Min | DistAggKind::Max => {
                        let raw = require_partial_field(rec, &format!("__m_{ii}"), leg_idx)?;
                        let extrema = (!matches!(raw, Value::Null)).then(|| raw.clone());
                        PartialAggState {
                            extrema,
                            ..Default::default()
                        }
                    }
                    DistAggKind::ApproxCountDistinct
                    | DistAggKind::HllState
                    | DistAggKind::HllMerge => {
                        let raw = require_partial_field(rec, &format!("__hll_{ii}"), leg_idx)?;
                        let mut hll = None;
                        dist_telemetry_agg::try_merge_hll_slot(&mut hll, raw).map_err(|err| {
                            malformed_partial_err(leg_idx, format!("field `__hll_{ii}`: {err}"))
                        })?;
                        PartialAggState {
                            hll,
                            ..Default::default()
                        }
                    }
                    DistAggKind::ApproxPercentile(_)
                    | DistAggKind::TDigestState
                    | DistAggKind::TDigestMerge => {
                        let raw = require_partial_field(rec, &format!("__td_{ii}"), leg_idx)?;
                        let tdigest = if matches!(raw, Value::Null) {
                            None
                        } else {
                            let bytes = decode_blob_from_value(raw).ok_or_else(|| {
                                malformed_partial_err(
                                    leg_idx,
                                    format!("field `__td_{ii}` has invalid blob encoding"),
                                )
                            })?;
                            let parsed =
                                reddb_engine::query::runtime::sketches::TDigest::from_bytes(&bytes)
                                    .ok_or_else(|| {
                                        malformed_partial_err(
                                            leg_idx,
                                            format!("field `__td_{ii}` has corrupt TDigest state"),
                                        )
                                    })?;
                            Some(parsed)
                        };
                        PartialAggState {
                            tdigest,
                            ..Default::default()
                        }
                    }
                    DistAggKind::ApproxTopK(_) => {
                        let raw = require_partial_field(rec, &format!("__tk_{ii}"), leg_idx)?;
                        let top_k = if matches!(raw, Value::Null) {
                            None
                        } else {
                            let bytes = decode_blob_from_value(raw).ok_or_else(|| {
                                malformed_partial_err(
                                    leg_idx,
                                    format!("field `__tk_{ii}` has invalid blob encoding"),
                                )
                            })?;
                            let parsed =
                                reddb_engine::query::runtime::sketches::SpaceSavingTopK::from_bytes(
                                    &bytes,
                                )
                                .ok_or_else(|| {
                                    malformed_partial_err(
                                        leg_idx,
                                        format!(
                                            "field `__tk_{ii}` has corrupt SpaceSavingTopK state"
                                        ),
                                    )
                                })?;
                            Some(parsed)
                        };
                        PartialAggState {
                            top_k,
                            ..Default::default()
                        }
                    }
                    DistAggKind::HistogramState(bounds) => {
                        let raw = require_partial_field(rec, &format!("__hist_{ii}"), leg_idx)?;
                        let mut slot = dist_telemetry_agg::HistogramPartialSlot::new_state(
                            Arc::clone(bounds),
                        )?;
                        if let Some(hist) =
                            dist_telemetry_agg::HistogramPartialSlot::decode_wire_value_with_bounds(
                                raw, bounds,
                            )
                            .map_err(|err| {
                                malformed_partial_err(
                                    leg_idx,
                                    format!("field `__hist_{ii}`: {err}"),
                                )
                            })?
                        {
                            slot.merge_histogram(&hist).map_err(|err| {
                                malformed_partial_err(
                                    leg_idx,
                                    format!("field `__hist_{ii}`: {err}"),
                                )
                            })?;
                        }
                        PartialAggState {
                            histogram: Some(slot),
                            ..Default::default()
                        }
                    }
                    DistAggKind::HistogramMerge => {
                        let raw = require_partial_field(rec, &format!("__hist_{ii}"), leg_idx)?;
                        let mut slot = dist_telemetry_agg::HistogramPartialSlot::new_merge();
                        slot.merge_value(raw).map_err(|err| {
                            malformed_partial_err(leg_idx, format!("field `__hist_{ii}`: {err}"))
                        })?;
                        PartialAggState {
                            histogram: Some(slot),
                            ..Default::default()
                        }
                    }
                };
                partials.push(Some((kind, partial)));
            }
            let accs = merged
                .entry(group_key)
                .or_insert_with(|| spec.init_states());
            for (ii, maybe_partial) in partials.into_iter().enumerate() {
                if let Some((kind, partial)) = maybe_partial {
                    accs[ii].merge(kind, &partial)?;
                }
            }
        }
    }
    if spec.group_exprs.is_empty() && merged.is_empty() {
        merged.insert(Vec::new(), spec.init_states());
    }

    let mut finalized_rows: Vec<Vec<Value>> = Vec::with_capacity(merged.len());
    for (gkey, states) in merged {
        let mut row = Vec::with_capacity(spec.items.len());
        for (ii, item) in spec.items.iter().enumerate() {
            let value = match item {
                DistAggItem::GroupKey { group_idx, .. } => gkey[*group_idx].to_value(),
                DistAggItem::Agg {
                    kind, post_scalar, ..
                } => states[ii].finalize(kind, *post_scalar)?,
            };
            row.push(value);
        }
        finalized_rows.push(row);
    }

    if !spec.resolved_order_by.is_empty() {
        finalized_rows.sort_by(|a, b| {
            for ord_spec in &spec.resolved_order_by {
                let ord = compare_agg_value_with_order(
                    &a[ord_spec.item_idx],
                    &b[ord_spec.item_idx],
                    ord_spec.ascending,
                    ord_spec.nulls_first,
                );
                if ord != std::cmp::Ordering::Equal {
                    return ord;
                }
            }
            std::cmp::Ordering::Equal
        });
    }

    if let Some(off) = spec.offset {
        let off = (off as usize).min(finalized_rows.len());
        if off > 0 {
            finalized_rows.drain(0..off);
        }
    }
    if let Some(lim) = spec.limit {
        finalized_rows.truncate(lim as usize);
    }

    let columns: Vec<String> = spec
        .items
        .iter()
        .map(|item| item.output_name().to_string())
        .collect();
    let mut unified = UnifiedResult::with_columns(columns);
    for row_vals in finalized_rows {
        let mut rec = UnifiedRecord::new();
        for (item, val) in spec.items.iter().zip(row_vals) {
            rec.set(item.output_name(), val);
        }
        unified.push(rec);
    }

    Ok(RuntimeQueryResult {
        query: sql.to_string(),
        mode: QueryMode::Sql,
        statement: "select",
        engine: "cluster",
        result: unified,
        affected_rows: 0,
        statement_type: "select",
        bookmark: None,
        notice: None,
    })
}

pub(super) fn compare_values_for_sort(a: &Value, b: &Value) -> std::cmp::Ordering {
    match (a, b) {
        (Value::Null, Value::Null) => std::cmp::Ordering::Equal,
        (Value::Null, _) => std::cmp::Ordering::Less,
        (_, Value::Null) => std::cmp::Ordering::Greater,
        (
            Value::Integer(x) | Value::BigInt(x) | Value::Timestamp(x),
            Value::Integer(y) | Value::BigInt(y) | Value::Timestamp(y),
        ) => x.cmp(y),
        (Value::UnsignedInteger(x), Value::UnsignedInteger(y)) => x.cmp(y),
        (Value::Float(x), Value::Float(y)) => x.total_cmp(y),
        (Value::Integer(x) | Value::BigInt(x), Value::Float(y)) => (*x as f64).total_cmp(y),
        (Value::Float(x), Value::Integer(y) | Value::BigInt(y)) => x.total_cmp(&(*y as f64)),
        (Value::Text(x), Value::Text(y)) => x.cmp(y),
        (Value::Boolean(x), Value::Boolean(y)) => x.cmp(y),
        _ => format!("{a:?}").cmp(&format!("{b:?}")),
    }
}

pub(super) fn order_clause_column_key(clause: &reddb_rql::ast::OrderByClause) -> Option<String> {
    if let Some(Expr::FunctionCall { name, args, .. }) = &clause.expr {
        let upper = name.to_ascii_uppercase();
        if args.is_empty() {
            return Some(format!("{upper}(*)"));
        }
        if let Some(Expr::Column { field, .. }) = args.first() {
            if let Some(col) = field_ref_column_name(field) {
                return Some(format!("{upper}({col})"));
            }
        }
    }
    if let Some(Expr::Column { field, .. }) = &clause.expr {
        if let Some(col) = field_ref_column_name(field) {
            return Some(col);
        }
    }
    field_ref_column_name(&clause.field)
}

pub(super) fn record_get_ci<'a>(rec: &'a UnifiedRecord, col: &str) -> Option<&'a Value> {
    if let Some(v) = rec.get(col) {
        return Some(v);
    }
    for (k, v) in rec.iter_fields() {
        if k.eq_ignore_ascii_case(col) {
            return Some(v);
        }
    }
    None
}

pub(super) fn scatter_leg_topk_budget(
    tq: &TableQuery,
    sort_plan: Option<&ScatterSortPlan>,
    limit: Option<u64>,
) -> Option<usize> {
    let keep = tq.offset.unwrap_or(0).checked_add(limit?)?;
    if (!tq.order_by.is_empty() && sort_plan?.keys.len() != tq.order_by.len())
        || tq.limit_param.is_some()
        || tq.offset_param.is_some()
        || tq.distinct
        || !tq.distinct_on.is_empty()
        || tq.sessionize.is_some()
        || tq.expand.is_some()
        || !matches!(tq.source, None | Some(reddb_rql::ast::TableSource::Name(_)))
        || query_has_aggregation(tq)
    {
        return None;
    }
    let unsupported = |expr: &Expr| {
        let mut found = false;
        reddb_engine::query::parameters::visit_expr(expr, &mut |part| {
            found |= matches!(
                part,
                Expr::WindowFunctionCall { .. } | Expr::Subquery { .. }
            );
        });
        found
    };
    if tq
        .select_items
        .iter()
        .any(|item| matches!(item, SelectItem::Expr { expr, .. } if unsupported(expr)))
        || tq
            .order_by
            .iter()
            .any(|c| c.expr.as_ref().is_some_and(unsupported))
        || tq.where_expr.as_ref().is_some_and(unsupported)
        || tq
            .columns
            .iter()
            .any(|p| matches!(p, Projection::Window { .. }))
    {
        return None;
    }
    usize::try_from(keep).ok()
}

pub(super) fn truncate_scatter_leg_to_topk(
    result: &mut RuntimeQueryResult,
    tq: &TableQuery,
    sort_plan: Option<&ScatterSortPlan>,
    limit: Option<u64>,
) {
    let Some(keep) = scatter_leg_topk_budget(tq, sort_plan, limit) else {
        return;
    };
    if result.result.records.len() <= keep {
        return;
    }
    apply_scatter_order_offset_limit_planned(
        &mut result.result.records,
        sort_plan,
        &tq.order_by,
        None,
        Some(keep as u64),
    );
    result.result.pre_serialized_json = None;
}

pub(super) fn apply_scatter_order_offset_limit_planned(
    records: &mut Vec<UnifiedRecord>,
    sort_plan: Option<&ScatterSortPlan>,
    order_by: &[reddb_rql::ast::OrderByClause],
    offset: Option<u64>,
    limit: Option<u64>,
) {
    if let Some(plan) = sort_plan {
        if !plan.keys.is_empty() {
            records.sort_by(|a, b| {
                for key in &plan.keys {
                    let va = record_get_ci(a, &key.column)
                        .or_else(|| {
                            key.fallback_column
                                .as_deref()
                                .and_then(|fb| record_get_ci(a, fb))
                        })
                        .unwrap_or(&Value::Null);
                    let vb = record_get_ci(b, &key.column)
                        .or_else(|| {
                            key.fallback_column
                                .as_deref()
                                .and_then(|fb| record_get_ci(b, fb))
                        })
                        .unwrap_or(&Value::Null);
                    let ord = compare_agg_value_with_order(va, vb, key.ascending, key.nulls_first);
                    if ord != std::cmp::Ordering::Equal {
                        return ord;
                    }
                }
                std::cmp::Ordering::Equal
            });
        }
        if let Some(off) = offset {
            let off = (off as usize).min(records.len());
            if off > 0 {
                records.drain(0..off);
            }
        }
        if let Some(lim) = limit {
            records.truncate(lim as usize);
        }
        return;
    }
    apply_scatter_order_offset_limit(records, order_by, offset, limit);
}

pub(super) fn apply_scatter_order_offset_limit(
    records: &mut Vec<UnifiedRecord>,
    order_by: &[reddb_rql::ast::OrderByClause],
    offset: Option<u64>,
    limit: Option<u64>,
) {
    if !order_by.is_empty() {
        let keys: Vec<(Option<String>, bool, bool)> = order_by
            .iter()
            .map(|c| (order_clause_column_key(c), c.ascending, c.nulls_first))
            .collect();
        records.sort_by(|a, b| {
            for (col_opt, asc, nulls_first) in &keys {
                let Some(col) = col_opt.as_deref() else {
                    continue;
                };
                let va = record_get_ci(a, col).unwrap_or(&Value::Null);
                let vb = record_get_ci(b, col).unwrap_or(&Value::Null);
                let ord = match (matches!(va, Value::Null), matches!(vb, Value::Null)) {
                    (true, true) => std::cmp::Ordering::Equal,
                    (true, false) => {
                        if *nulls_first {
                            std::cmp::Ordering::Less
                        } else {
                            std::cmp::Ordering::Greater
                        }
                    }
                    (false, true) => {
                        if *nulls_first {
                            std::cmp::Ordering::Greater
                        } else {
                            std::cmp::Ordering::Less
                        }
                    }
                    (false, false) => {
                        let base = compare_values_for_sort(va, vb);
                        if *asc {
                            base
                        } else {
                            base.reverse()
                        }
                    }
                };
                if ord != std::cmp::Ordering::Equal {
                    return ord;
                }
            }
            std::cmp::Ordering::Equal
        });
    }
    if let Some(off) = offset {
        let off = (off as usize).min(records.len());
        if off > 0 {
            records.drain(0..off);
        }
    }
    if let Some(lim) = limit {
        records.truncate(lim as usize);
    }
}

pub(super) struct OwnedHashFilter {
    pub(super) spans: Vec<(u16, u16)>,
    pub(super) time_bucket_ns: Option<u64>,
    pub(super) text_memo: HashMap<String, bool>,
    pub(super) last_i64: Option<(i64, bool)>,
    pub(super) last_u64: Option<(u64, bool)>,
}

impl OwnedHashFilter {
    #[inline]
    pub(super) fn contains_slot(&self, slot: u16) -> bool {
        self.spans.iter().any(|&(s, e)| slot >= s && slot < e)
    }

    #[inline]
    pub(super) fn is_i64_owned(&mut self, i: i64) -> bool {
        if let Some(interval) = self.time_bucket_ns.filter(|&v| v > 0) {
            if i >= 0 {
                let bucket = ((i as u64) / interval) * interval;
                return self.is_u64_key_owned(bucket);
            }
        }
        if let Some((prev, owned)) = self.last_i64 {
            if prev == i {
                return owned;
            }
        }
        let mut buf = [0u8; 24];
        let slice = fmt_i64_stack(i, &mut buf);
        let owned = self.contains_slot(hash_shard_key_to_slot(slice).value());
        self.last_i64 = Some((i, owned));
        owned
    }

    #[inline]
    pub(super) fn is_u64_key_owned(&mut self, key: u64) -> bool {
        if let Some((prev, owned)) = self.last_u64 {
            if prev == key {
                return owned;
            }
        }
        let mut buf = [0u8; 24];
        let slice = fmt_u64_stack(key, &mut buf);
        let owned = self.contains_slot(hash_shard_key_to_slot(slice).value());
        self.last_u64 = Some((key, owned));
        owned
    }

    #[inline]
    pub(super) fn is_u64_owned(&mut self, u: u64) -> bool {
        let n = if let Some(interval) = self.time_bucket_ns.filter(|&v| v > 0) {
            (u / interval) * interval
        } else {
            u
        };
        self.is_u64_key_owned(n)
    }

    #[inline]
    pub(super) fn is_value_owned(&mut self, val: &Value) -> bool {
        match val {
            Value::Text(s) => {
                if let Some(&cached) = self.text_memo.get(s.as_ref()) {
                    return cached;
                }
                let slot = hash_shard_key_to_slot(s.as_bytes()).value();
                let owned = self.contains_slot(slot);
                if self.text_memo.len() < 4096 {
                    self.text_memo.insert(s.to_string(), owned);
                }
                owned
            }
            Value::Integer(i) | Value::BigInt(i) | Value::Timestamp(i) => self.is_i64_owned(*i),
            Value::UnsignedInteger(u) => self.is_u64_owned(*u),
            other => {
                let bytes = value_to_shard_key_bytes_bucketed(other, self.time_bucket_ns);
                self.contains_slot(hash_shard_key_to_slot(&bytes).value())
            }
        }
    }
}

#[inline]
pub(super) fn fmt_u64_stack(mut n: u64, buf: &mut [u8; 24]) -> &[u8] {
    let mut i = buf.len();
    loop {
        i -= 1;
        buf[i] = b'0' + (n % 10) as u8;
        n /= 10;
        if n == 0 {
            break;
        }
    }
    &buf[i..]
}

#[inline]
pub(super) fn fmt_i64_stack(n: i64, buf: &mut [u8; 24]) -> &[u8] {
    let neg = n < 0;
    let mut u = n.unsigned_abs();
    let mut i = buf.len();
    loop {
        i -= 1;
        buf[i] = b'0' + (u % 10) as u8;
        u /= 10;
        if u == 0 {
            break;
        }
    }
    if neg {
        i -= 1;
        buf[i] = b'-';
    }
    &buf[i..]
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum DirectPredOp {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    IsNull,
    IsNotNull,
}

#[derive(Debug, Clone)]
pub(super) struct DirectColPred {
    pub(super) col_name: String,
    pub(super) op: DirectPredOp,
    pub(super) rhs: Value,
}

pub(super) fn flip_direct_op(op: DirectPredOp) -> DirectPredOp {
    match op {
        DirectPredOp::Eq => DirectPredOp::Eq,
        DirectPredOp::Ne => DirectPredOp::Ne,
        DirectPredOp::Lt => DirectPredOp::Gt,
        DirectPredOp::Le => DirectPredOp::Ge,
        DirectPredOp::Gt => DirectPredOp::Lt,
        DirectPredOp::Ge => DirectPredOp::Le,
        other => other,
    }
}

pub(super) fn binop_to_direct(op: BinOp) -> Option<DirectPredOp> {
    match op {
        BinOp::Eq => Some(DirectPredOp::Eq),
        BinOp::Ne => Some(DirectPredOp::Ne),
        BinOp::Lt => Some(DirectPredOp::Lt),
        BinOp::Le => Some(DirectPredOp::Le),
        BinOp::Gt => Some(DirectPredOp::Gt),
        BinOp::Ge => Some(DirectPredOp::Ge),
        _ => None,
    }
}

pub(super) fn compare_op_to_direct(op: CompareOp) -> DirectPredOp {
    match op {
        CompareOp::Eq => DirectPredOp::Eq,
        CompareOp::Ne => DirectPredOp::Ne,
        CompareOp::Lt => DirectPredOp::Lt,
        CompareOp::Le => DirectPredOp::Le,
        CompareOp::Gt => DirectPredOp::Gt,
        CompareOp::Ge => DirectPredOp::Ge,
    }
}

pub(super) fn collect_expr_direct_preds(expr: &Expr, out: &mut Vec<DirectColPred>) -> bool {
    match expr {
        Expr::BinaryOp {
            op: BinOp::And,
            lhs,
            rhs,
            ..
        } => collect_expr_direct_preds(lhs, out) && collect_expr_direct_preds(rhs, out),
        Expr::BinaryOp { op, lhs, rhs, .. } => {
            let Some(dop) = binop_to_direct(*op) else {
                return false;
            };
            match (lhs.as_ref(), rhs.as_ref()) {
                (Expr::Column { field, .. }, Expr::Literal { value, .. }) => {
                    let Some(col) = field_ref_column_name(field) else {
                        return false;
                    };
                    out.push(DirectColPred {
                        col_name: col,
                        op: dop,
                        rhs: value.clone(),
                    });
                    true
                }
                (Expr::Literal { value, .. }, Expr::Column { field, .. }) => {
                    let Some(col) = field_ref_column_name(field) else {
                        return false;
                    };
                    out.push(DirectColPred {
                        col_name: col,
                        op: flip_direct_op(dop),
                        rhs: value.clone(),
                    });
                    true
                }
                _ => false,
            }
        }
        Expr::Between {
            target,
            low,
            high,
            negated: false,
            ..
        } => {
            let (
                Expr::Column { field, .. },
                Expr::Literal { value: lo, .. },
                Expr::Literal { value: hi, .. },
            ) = (target.as_ref(), low.as_ref(), high.as_ref())
            else {
                return false;
            };
            let Some(col) = field_ref_column_name(field) else {
                return false;
            };
            out.push(DirectColPred {
                col_name: col.clone(),
                op: DirectPredOp::Ge,
                rhs: lo.clone(),
            });
            out.push(DirectColPred {
                col_name: col,
                op: DirectPredOp::Le,
                rhs: hi.clone(),
            });
            true
        }
        Expr::IsNull {
            operand, negated, ..
        } => {
            let Expr::Column { field, .. } = operand.as_ref() else {
                return false;
            };
            let Some(col) = field_ref_column_name(field) else {
                return false;
            };
            out.push(DirectColPred {
                col_name: col,
                op: if *negated {
                    DirectPredOp::IsNotNull
                } else {
                    DirectPredOp::IsNull
                },
                rhs: Value::Null,
            });
            true
        }
        _ => false,
    }
}

pub(super) fn collect_filter_direct_preds(filter: &Filter, out: &mut Vec<DirectColPred>) -> bool {
    match filter {
        Filter::And(a, b) => {
            collect_filter_direct_preds(a, out) && collect_filter_direct_preds(b, out)
        }
        Filter::Compare { field, op, value } => {
            let Some(col) = field_ref_column_name(field) else {
                return false;
            };
            out.push(DirectColPred {
                col_name: col,
                op: compare_op_to_direct(*op),
                rhs: value.clone(),
            });
            true
        }
        _ => false,
    }
}

pub(super) fn compile_direct_predicates(tq: &TableQuery) -> Option<Vec<DirectColPred>> {
    let mut out = Vec::new();
    if let Some(expr) = &tq.where_expr {
        if !collect_expr_direct_preds(expr, &mut out) {
            return None;
        }
        return Some(out);
    }
    if let Some(filter) = &tq.filter {
        if !collect_filter_direct_preds(filter, &mut out) {
            return None;
        }
        return Some(out);
    }
    Some(out)
}

pub(super) fn build_zone_preds(
    preds: &[DirectColPred],
) -> Vec<(&str, crate::storage::unified::segment::ZoneColPred<'_>)> {
    use crate::storage::unified::segment::ZoneColPred;
    preds
        .iter()
        .filter_map(|p| {
            if matches!(p.rhs, Value::Null) {
                return None;
            }
            let zp = match p.op {
                DirectPredOp::Eq => ZoneColPred::Eq(&p.rhs),
                DirectPredOp::Gt => ZoneColPred::Gt(&p.rhs),
                DirectPredOp::Ge => ZoneColPred::Gte(&p.rhs),
                DirectPredOp::Lt => ZoneColPred::Lt(&p.rhs),
                DirectPredOp::Le => ZoneColPred::Lte(&p.rhs),
                DirectPredOp::Ne | DirectPredOp::IsNull | DirectPredOp::IsNotNull => return None,
            };
            Some((p.col_name.as_str(), zp))
        })
        .collect()
}

#[inline]
pub(super) fn value_as_i64_fast(v: &Value) -> Option<i64> {
    match v {
        Value::Integer(i) | Value::BigInt(i) | Value::Timestamp(i) => Some(*i),
        Value::UnsignedInteger(u) => i64::try_from(*u).ok(),
        _ => None,
    }
}

#[inline]
pub(super) fn eval_direct_pred(val: Option<&Value>, pred: &DirectColPred) -> bool {
    match pred.op {
        DirectPredOp::IsNull => matches!(val, None | Some(Value::Null)),
        DirectPredOp::IsNotNull => !matches!(val, None | Some(Value::Null)),
        _ => {
            let Some(v) = val else {
                return false;
            };
            if matches!(v, Value::Null) || matches!(pred.rhs, Value::Null) {
                return false;
            }
            let ord =
                if let (Some(a), Some(b)) = (value_as_i64_fast(v), value_as_i64_fast(&pred.rhs)) {
                    a.cmp(&b)
                } else if let (Value::Text(a), Value::Text(b)) = (v, &pred.rhs) {
                    a.as_ref().cmp(b.as_ref())
                } else {
                    compare_values_for_sort(v, &pred.rhs)
                };
            match pred.op {
                DirectPredOp::Eq => ord == std::cmp::Ordering::Equal,
                DirectPredOp::Ne => ord != std::cmp::Ordering::Equal,
                DirectPredOp::Lt => ord == std::cmp::Ordering::Less,
                DirectPredOp::Le => ord != std::cmp::Ordering::Greater,
                DirectPredOp::Gt => ord == std::cmp::Ordering::Greater,
                DirectPredOp::Ge => ord != std::cmp::Ordering::Less,
                DirectPredOp::IsNull | DirectPredOp::IsNotNull => unreachable!(),
            }
        }
    }
}

#[inline]
pub(super) fn row_field_ci<'a>(row: &'a crate::storage::RowData, col: &str) -> Option<&'a Value> {
    if let Some(named) = &row.named {
        if let Some((_, v)) = named.iter().find(|(k, _)| k.eq_ignore_ascii_case(col)) {
            return Some(v);
        }
    }
    if let Some(schema) = &row.schema {
        if let Some(idx) = schema.iter().position(|c| c.eq_ignore_ascii_case(col)) {
            return row.columns.get(idx);
        }
    }
    None
}

pub(super) enum ResidentDocBodyBorrow<'a> {
    Document(&'a [u8]),
    ModerationHidden,
    NeedFullDecode,
}

#[inline]
pub(super) fn borrow_resident_document_body(
    entity: &crate::storage::UnifiedEntity,
) -> ResidentDocBodyBorrow<'_> {
    use reddb_engine::storage::visibility::{
        MODERATION_STATUS_FIELD, MODERATION_STATUS_PENDING, MODERATION_STATUS_REJECTED,
    };

    let crate::storage::EntityKind::TableRow { .. } = &entity.kind else {
        return ResidentDocBodyBorrow::NeedFullDecode;
    };
    let crate::storage::EntityData::Row(row) = &entity.data else {
        return ResidentDocBodyBorrow::NeedFullDecode;
    };
    if entity.has_aux()
        && (!entity.embeddings().is_empty()
            || !entity.cross_refs().is_empty()
            || entity.branch_version().is_some())
    {
        return ResidentDocBodyBorrow::NeedFullDecode;
    }

    let mut body_slice: Option<&[u8]> = None;
    let mut moderation_hidden = false;

    if let Some(named) = &row.named {
        if named.is_empty() || named.len() > 2 {
            return ResidentDocBodyBorrow::NeedFullDecode;
        }
        for (name, val) in named.iter() {
            if name == "body" {
                if body_slice.is_some() {
                    return ResidentDocBodyBorrow::NeedFullDecode;
                }
                match val {
                    Value::Json(bytes)
                        if bytes.starts_with(reddb_types::document_body_codec::MAGIC) =>
                    {
                        body_slice = Some(bytes.as_slice());
                    }
                    _ => return ResidentDocBodyBorrow::NeedFullDecode,
                }
            } else if name == MODERATION_STATUS_FIELD {
                match val {
                    Value::Text(status)
                        if status.as_ref() == MODERATION_STATUS_PENDING
                            || status.as_ref() == MODERATION_STATUS_REJECTED =>
                    {
                        moderation_hidden = true;
                    }
                    _ => return ResidentDocBodyBorrow::NeedFullDecode,
                }
            } else {
                return ResidentDocBodyBorrow::NeedFullDecode;
            }
        }
    } else if let Some(schema) = &row.schema {
        if schema.is_empty() || schema.len() > 2 || row.columns.len() != schema.len() {
            return ResidentDocBodyBorrow::NeedFullDecode;
        }
        for (name, val) in schema.iter().zip(row.columns.iter()) {
            if name == "body" {
                if body_slice.is_some() {
                    return ResidentDocBodyBorrow::NeedFullDecode;
                }
                match val {
                    Value::Json(bytes)
                        if bytes.starts_with(reddb_types::document_body_codec::MAGIC) =>
                    {
                        body_slice = Some(bytes.as_slice());
                    }
                    _ => return ResidentDocBodyBorrow::NeedFullDecode,
                }
            } else if name == MODERATION_STATUS_FIELD {
                match val {
                    Value::Text(status)
                        if status.as_ref() == MODERATION_STATUS_PENDING
                            || status.as_ref() == MODERATION_STATUS_REJECTED =>
                    {
                        moderation_hidden = true;
                    }
                    _ => return ResidentDocBodyBorrow::NeedFullDecode,
                }
            } else {
                return ResidentDocBodyBorrow::NeedFullDecode;
            }
        }
    } else {
        return ResidentDocBodyBorrow::NeedFullDecode;
    }

    let Some(body) = body_slice else {
        return ResidentDocBodyBorrow::NeedFullDecode;
    };
    if moderation_hidden {
        return ResidentDocBodyBorrow::ModerationHidden;
    }
    ResidentDocBodyBorrow::Document(body)
}

pub(super) fn is_direct_doc_root_field(name: &str) -> bool {
    if name.is_empty() || name.contains('.') {
        return false;
    }
    !matches!(
        name.to_ascii_lowercase().as_str(),
        "body"
            | "rid"
            | "_rid"
            | "_entity_id"
            | "_row_id"
            | "_collection"
            | "_kind"
            | "_tenant"
            | "_created_at"
            | "_updated_at"
            | "_sequence_id"
            | "rcollection"
            | "rkind"
            | "rtenant"
            | "rcreated_at"
            | "rupdated_at"
            | "collection"
            | "kind"
            | "tenant"
            | "created_at"
            | "updated_at"
            | "metadata"
            | "__moderation_status"
    )
}

#[inline]
pub(super) fn is_borrowed_doc_id_owned(
    owned_filter: &mut OwnedHashFilter,
    id_val: reddb_types::document_body_codec::BorrowedDocValue<'_>,
    body: &[u8],
) -> Result<Option<bool>, reddb_types::document_body_codec::DocBodyError> {
    use reddb_types::document_body_codec::BorrowedDocValue;

    match id_val {
        BorrowedDocValue::Secret { .. } => Ok(None),
        BorrowedDocValue::Integer(i) | BorrowedDocValue::BigInt(i) => {
            Ok(Some(owned_filter.is_i64_owned(i)))
        }
        BorrowedDocValue::UnsignedInteger(u) => Ok(Some(owned_filter.is_u64_owned(u))),
        BorrowedDocValue::Text(s) => {
            if s.len() <= 254 && !s.bytes().any(|b| b < 0x20 || b == b'"' || b == b'\\') {
                let mut buf = [0u8; 256];
                buf[0] = b'"';
                buf[1..1 + s.len()].copy_from_slice(s.as_bytes());
                buf[1 + s.len()] = b'"';
                Ok(Some(owned_filter.contains_slot(
                    hash_shard_key_to_slot(&buf[..s.len() + 2]).value(),
                )))
            } else {
                let bytes = crate::json::Value::String(s.to_owned())
                    .to_string()
                    .into_bytes();
                Ok(Some(
                    owned_filter.contains_slot(hash_shard_key_to_slot(&bytes).value()),
                ))
            }
        }
        BorrowedDocValue::Bool(b) => {
            let slice: &[u8] = if b { b"true" } else { b"false" };
            Ok(Some(
                owned_filter.contains_slot(hash_shard_key_to_slot(slice).value()),
            ))
        }
        BorrowedDocValue::Null => Ok(Some(
            owned_filter.contains_slot(hash_shard_key_to_slot(b"null").value()),
        )),
        other => {
            let owned = other.to_owned_value(body)?;
            let bytes = owned.to_json().to_string().into_bytes();
            Ok(Some(
                owned_filter.contains_slot(hash_shard_key_to_slot(&bytes).value()),
            ))
        }
    }
}

#[inline]
pub(super) fn eval_direct_pred_borrowed(
    val: Option<reddb_types::document_body_codec::BorrowedDocValue<'_>>,
    body: &[u8],
    pred: &DirectColPred,
) -> Result<bool, reddb_types::document_body_codec::DocBodyError> {
    use reddb_types::document_body_codec::BorrowedDocValue;
    match pred.op {
        DirectPredOp::IsNull => Ok(matches!(val, None | Some(BorrowedDocValue::Null))),
        DirectPredOp::IsNotNull => Ok(!matches!(val, None | Some(BorrowedDocValue::Null))),
        _ => {
            let Some(v) = val else {
                return Ok(false);
            };
            if matches!(v, BorrowedDocValue::Null) || matches!(pred.rhs, Value::Null) {
                return Ok(false);
            }
            let ord = match (v, &pred.rhs) {
                (
                    BorrowedDocValue::Integer(a) | BorrowedDocValue::BigInt(a),
                    Value::Integer(b) | Value::BigInt(b) | Value::Timestamp(b),
                ) => a.cmp(b),
                (BorrowedDocValue::Text(a), Value::Text(b)) => a.cmp(b.as_ref()),
                (BorrowedDocValue::Float(a), Value::Float(_)) => {
                    compare_values_for_sort(&Value::Float(a), &pred.rhs)
                }
                (BorrowedDocValue::Bool(a), Value::Boolean(b)) => a.cmp(b),
                (other, _) => {
                    let owned = other.to_owned_value(body)?;
                    return Ok(eval_direct_pred(Some(&owned), pred));
                }
            };
            Ok(match pred.op {
                DirectPredOp::Eq => ord == std::cmp::Ordering::Equal,
                DirectPredOp::Ne => ord != std::cmp::Ordering::Equal,
                DirectPredOp::Lt => ord == std::cmp::Ordering::Less,
                DirectPredOp::Le => ord != std::cmp::Ordering::Greater,
                DirectPredOp::Gt => ord == std::cmp::Ordering::Greater,
                DirectPredOp::Ge => ord != std::cmp::Ordering::Less,
                DirectPredOp::IsNull | DirectPredOp::IsNotNull => unreachable!(),
            })
        }
    }
}

pub const CLUSTER_BLOOM_SHADOW_CONFIG_KEY: &str = "runtime.cluster_bloom_shadow.enabled";

pub(super) const CLUSTER_BLOOM_DEFAULT_MAX_ENTRIES: usize = 256;

pub(super) const CLUSTER_BLOOM_WORDS: usize = 16;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClusterBloomShadowMode {
    Off,
    Shadow,
}

impl ClusterBloomShadowMode {
    pub(super) fn as_u8(self) -> u8 {
        match self {
            Self::Off => 0,
            Self::Shadow => 1,
        }
    }
    pub(super) fn from_u8(raw: u8) -> Self {
        match raw {
            1 => Self::Shadow,
            _ => Self::Off,
        }
    }
    pub fn parse_config_value(key: &str, value: &Value) -> Result<Self, String> {
        match value {
            Value::Boolean(false) => Ok(Self::Off),
            Value::Boolean(true) => Ok(Self::Shadow),
            Value::Text(s) => match s.trim().to_ascii_lowercase().as_str() {
                "off" | "false" | "0" | "disabled" => Ok(Self::Off),
                "shadow" | "true" | "1" | "on" => Ok(Self::Shadow),
                other => Err(format!(
                    "invalid value `{other}` for `{key}`: only `off`/`false` or `shadow`/`true` are supported (pruning is disabled)"
                )),
            },
            other => Err(format!(
                "invalid value `{other:?}` for `{key}`: expected boolean or `off`/`shadow`"
            )),
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ClusterBloomShadowMetricsSnapshot {
    pub enabled: bool,
    pub queries_total: u64,
    pub legs_total: u64,
    pub legs_proposed_prunable_total: u64,
    pub uncertain_included_total: u64,
    pub false_negatives_total: u64,
    pub invalidations_total: u64,
}

impl ClusterBloomShadowMetricsSnapshot {
    pub fn render_prometheus(&self) -> String {
        use std::fmt::Write as _;
        let mut out = String::with_capacity(512);
        let _ = writeln!(
            out,
            "reddb_cluster_bloom_shadow_enabled {}",
            u8::from(self.enabled)
        );
        let _ = writeln!(
            out,
            "reddb_cluster_bloom_shadow_queries_total {}",
            self.queries_total
        );
        let _ = writeln!(
            out,
            "reddb_cluster_bloom_shadow_legs_total {}",
            self.legs_total
        );
        let _ = writeln!(
            out,
            "reddb_cluster_bloom_shadow_legs_proposed_prunable_total {}",
            self.legs_proposed_prunable_total
        );
        let _ = writeln!(
            out,
            "reddb_cluster_bloom_shadow_uncertain_included_total {}",
            self.uncertain_included_total
        );
        let _ = writeln!(
            out,
            "reddb_cluster_bloom_shadow_false_negatives_total {}",
            self.false_negatives_total
        );
        let _ = writeln!(
            out,
            "reddb_cluster_bloom_shadow_invalidations_total {}",
            self.invalidations_total
        );
        out
    }
}

#[derive(Default)]
pub(super) struct ClusterBloomShadowMetrics {
    pub(super) queries_total: AtomicU64,
    pub(super) legs_total: AtomicU64,
    pub(super) legs_proposed_prunable_total: AtomicU64,
    pub(super) uncertain_included_total: AtomicU64,
    pub(super) false_negatives_total: AtomicU64,
    pub(super) invalidations_total: AtomicU64,
}

impl ClusterBloomShadowMetrics {
    pub(super) fn snapshot(&self, enabled: bool) -> ClusterBloomShadowMetricsSnapshot {
        ClusterBloomShadowMetricsSnapshot {
            enabled,
            queries_total: self.queries_total.load(Ordering::Relaxed),
            legs_total: self.legs_total.load(Ordering::Relaxed),
            legs_proposed_prunable_total: self.legs_proposed_prunable_total.load(Ordering::Relaxed),
            uncertain_included_total: self.uncertain_included_total.load(Ordering::Relaxed),
            false_negatives_total: self.false_negatives_total.load(Ordering::Relaxed),
            invalidations_total: self.invalidations_total.load(Ordering::Relaxed),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum BloomShadowProposal {
    Include,
    ProposedPrunable,
    UncertainInclude,
}

#[derive(Debug, Clone)]
pub(super) struct ClusterRangeBloomFilter {
    pub(super) words: [u64; CLUSTER_BLOOM_WORDS],
}

impl ClusterRangeBloomFilter {
    pub(super) fn new() -> Self {
        Self {
            words: [0u64; CLUSTER_BLOOM_WORDS],
        }
    }
    #[inline]
    pub(super) fn hashes(key: &[u8]) -> (u64, u64) {
        let mut h: u64 = 0xcbf29ce484222325;
        for &b in key {
            h ^= u64::from(b);
            h = h.wrapping_mul(0x100000001b3);
        }
        let mut z1 = h.wrapping_add(0x9e3779b97f4a7c15);
        z1 = (z1 ^ (z1 >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
        z1 = (z1 ^ (z1 >> 27)).wrapping_mul(0x94d049bb133111eb);
        let h1 = z1 ^ (z1 >> 31);
        let mut z2 = h.rotate_left(29).wrapping_add(0x517cc1b727220a95);
        z2 = (z2 ^ (z2 >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
        z2 = (z2 ^ (z2 >> 27)).wrapping_mul(0x94d049bb133111eb);
        let h2 = (z2 ^ (z2 >> 31)) | 1;
        (h1, h2)
    }
    #[inline]
    pub(super) fn insert(&mut self, key: &[u8]) {
        let bit_count = (CLUSTER_BLOOM_WORDS * 64) as u64;
        let (h1, h2) = Self::hashes(key);
        for probe in 0..4u64 {
            let bit = (h1.wrapping_add(probe.wrapping_mul(h2)) % bit_count) as usize;
            self.words[bit / 64] |= 1u64 << (bit % 64);
        }
    }
    #[inline]
    pub(super) fn might_contain(&self, key: &[u8]) -> bool {
        let bit_count = (CLUSTER_BLOOM_WORDS * 64) as u64;
        let (h1, h2) = Self::hashes(key);
        for probe in 0..4u64 {
            let bit = (h1.wrapping_add(probe.wrapping_mul(h2)) % bit_count) as usize;
            if (self.words[bit / 64] & (1u64 << (bit % 64))) == 0 {
                return false;
            }
        }
        true
    }
}

pub(super) struct RangeBloomEntry {
    pub(super) epoch: u64,
    pub(super) slot_start: u16,
    pub(super) slot_end: u16,
    pub(super) write_gen: u64,
    pub(super) filter: ClusterRangeBloomFilter,
}

pub(super) struct ClusterRangeBloomCache {
    pub(super) entries: HashMap<(String, String, u64), RangeBloomEntry>,
    pub(super) write_gens: HashMap<(String, u64), u64>,
    pub(super) max_entries: usize,
}

impl ClusterRangeBloomCache {
    pub(super) fn new(max_entries: usize) -> Self {
        Self {
            entries: HashMap::new(),
            write_gens: HashMap::new(),
            max_entries,
        }
    }
    pub(super) fn current_write_gen(&self, collection: &str, range_id: u64) -> u64 {
        self.write_gens
            .get(&(collection.to_string(), range_id))
            .copied()
            .unwrap_or(0)
    }
    pub(super) fn get_fresh(
        &self,
        collection: &str,
        col_lc: &str,
        cut: &LegRangeCut,
        expected_gen: u64,
    ) -> Option<&RangeBloomEntry> {
        let entry =
            self.entries
                .get(&(collection.to_string(), col_lc.to_string(), cut.range_id))?;
        (entry.epoch == cut.epoch
            && entry.slot_start == cut.slot_start
            && entry.slot_end == cut.slot_end
            && entry.write_gen == expected_gen)
            .then_some(entry)
    }
    pub(super) fn insert_entry(
        &mut self,
        collection: &str,
        col_lc: &str,
        cut: LegRangeCut,
        write_gen: u64,
        filter: ClusterRangeBloomFilter,
    ) -> u64 {
        let mut evicted = 0u64;
        let key = (collection.to_string(), col_lc.to_string(), cut.range_id);
        if !self.entries.contains_key(&key) && self.entries.len() >= self.max_entries {
            evicted = self.entries.len() as u64;
            self.entries.clear();
        }
        self.entries.insert(
            key,
            RangeBloomEntry {
                epoch: cut.epoch,
                slot_start: cut.slot_start,
                slot_end: cut.slot_end,
                write_gen,
                filter,
            },
        );
        evicted
    }
    pub(super) fn invalidate_range(&mut self, collection: &str, range_id: u64) -> u64 {
        let entry_gen = self
            .write_gens
            .entry((collection.to_string(), range_id))
            .or_insert(0);
        *entry_gen = entry_gen.wrapping_add(1);
        let before = self.entries.len();
        self.entries
            .retain(|(c, _, rid), _| !(c == collection && *rid == range_id));
        (before - self.entries.len()) as u64
    }
    pub(super) fn invalidate_collection(&mut self, collection: &str) -> u64 {
        for ((c, _), gen) in &mut self.write_gens {
            if c == collection {
                *gen = gen.wrapping_add(1);
            }
        }
        let before = self.entries.len();
        self.entries.retain(|(c, _, _), _| c != collection);
        (before - self.entries.len()) as u64
    }
    pub(super) fn clear_all(&mut self) -> u64 {
        let count = self.entries.len() as u64;
        self.entries.clear();
        count
    }
}

pub(super) fn canonical_bloom_value_bytes(val: &Value) -> Option<Vec<u8>> {
    match val {
        Value::Integer(i) | Value::BigInt(i) | Value::Timestamp(i) => {
            let mut out = Vec::with_capacity(9);
            out.push(b'I');
            out.extend_from_slice(&i.to_le_bytes());
            Some(out)
        }
        Value::UnsignedInteger(u) => {
            let mut out = Vec::with_capacity(9);
            if let Ok(i) = i64::try_from(*u) {
                out.push(b'I');
                out.extend_from_slice(&i.to_le_bytes());
            } else {
                out.push(b'U');
                out.extend_from_slice(&u.to_le_bytes());
            }
            Some(out)
        }
        Value::Text(s) => {
            let mut out = Vec::with_capacity(1 + s.len());
            out.push(b'T');
            out.extend_from_slice(s.as_bytes());
            Some(out)
        }
        Value::Boolean(b) => Some(vec![b'B', u8::from(*b)]),
        _ => None,
    }
}

pub(super) fn extract_bloom_shadow_eq_predicate(
    tq: &TableQuery,
    shard_col: &str,
) -> Option<(String, Vec<u8>)> {
    let preds = compile_direct_predicates(tq)?;
    for pred in preds {
        if pred.op != DirectPredOp::Eq {
            continue;
        }
        if pred.col_name.eq_ignore_ascii_case(shard_col)
            || !is_direct_doc_root_field(&pred.col_name)
        {
            continue;
        }
        if let Some(bytes) = canonical_bloom_value_bytes(&pred.rhs) {
            return Some((pred.col_name, bytes));
        }
    }
    None
}

pub(super) enum BloomEntityVal {
    MissingOrNull,
    Key(Vec<u8>),
    Uncertain,
}

pub(super) fn extract_bloom_entity_value(
    entity: &crate::storage::UnifiedEntity,
    col_name: &str,
) -> BloomEntityVal {
    use reddb_types::document_body_codec::{
        decode_borrowed_value_at_offset, resolve_field_offsets_last_wins, BorrowedDocValue,
    };
    match borrow_resident_document_body(entity) {
        ResidentDocBodyBorrow::Document(body) => {
            let mut offsets = [None; 1];
            if resolve_field_offsets_last_wins(body, None, &[col_name], &mut offsets).is_err() {
                return BloomEntityVal::Uncertain;
            }
            let Some(off) = offsets[0] else {
                return BloomEntityVal::MissingOrNull;
            };
            match decode_borrowed_value_at_offset(body, off) {
                Ok(BorrowedDocValue::Null) => BloomEntityVal::MissingOrNull,
                Ok(BorrowedDocValue::Secret { .. }) | Err(_) => BloomEntityVal::Uncertain,
                Ok(v) => match v.to_owned_value(body) {
                    Ok(owned) => match canonical_bloom_value_bytes(&owned) {
                        Some(bytes) => BloomEntityVal::Key(bytes),
                        None => BloomEntityVal::Uncertain,
                    },
                    Err(_) => BloomEntityVal::Uncertain,
                },
            }
        }
        ResidentDocBodyBorrow::ModerationHidden => BloomEntityVal::MissingOrNull,
        ResidentDocBodyBorrow::NeedFullDecode => match &entity.data {
            crate::storage::EntityData::Row(row) => {
                if row_field_ci(row, "body").is_some() {
                    return BloomEntityVal::Uncertain;
                }
                match row_field_ci(row, col_name) {
                    None | Some(Value::Null) => BloomEntityVal::MissingOrNull,
                    Some(v) => match canonical_bloom_value_bytes(v) {
                        Some(bytes) => BloomEntityVal::Key(bytes),
                        None => BloomEntityVal::Uncertain,
                    },
                }
            }
            _ => BloomEntityVal::Uncertain,
        },
    }
}
