use super::*;

impl LiveClusterCoordinator {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn execute_scatter_write(
        self: &Arc<Self>,
        coll_id: &CollectionId,
        sql: &str,
        params: &[Value],
        parsed_expr: Option<QueryExpr>,
        is_delete: bool,
        requested_commit_policy: Option<CommitPolicy>,
        incoming_hops: u8,
        local_only: bool,
    ) -> RedDBResult<RuntimeQueryResult> {
        let _ = self.runtime_ref()?;
        let coll_name = coll_id.as_str();
        let shard_col = self.shard_column_for(coll_name);
        let time_bucket_ns = self.time_bucket_ns_for(coll_name);
        let stmt_type = if is_delete { "delete" } else { "update" };
        if !local_only && incoming_hops >= 1 {
            return Err(RedDBError::Query(
                "max cluster forwarding hops exceeded for scatter-write".to_string(),
            ));
        }
        let (local_ranges, remote_owners, expected_all): (
            Vec<(RangeId, OwnershipEpoch, u16, u16, Option<RangeBounds>)>,
            Vec<(String, String, Vec<LegRangeCut>)>,
            BTreeSet<u64>,
        ) = {
            let catalog = self.catalog.read();
            let mut ranges: Vec<&RangeOwnership> = catalog.ranges_for(coll_id).collect();
            if ranges.is_empty() {
                return Err(RedDBError::Query(SCATTER_UNAVAILABLE.into()));
            }
            ranges.sort_by(|a, b| cmp_range_bound(a.bounds().lower(), b.bounds().lower()));
            let all_hash = ranges
                .iter()
                .all(|r| r.shard_key_mode() == ShardKeyMode::Hash);
            if all_hash && !ranges_cover_full_keyspace(&ranges) {
                return Err(RedDBError::Query(format!(
                    "cluster scatter-write aborted for `{coll_name}`: incomplete range keyspace coverage"
                )));
            }
            let mut local_r = Vec::new();
            let mut by_owner: BTreeMap<String, Vec<LegRangeCut>> = BTreeMap::new();
            let mut all_ids = BTreeSet::new();
            for range in ranges {
                let rid = range.range_id();
                all_ids.insert(rid.value());
                let cut = LegRangeCut::from_range(range);
                let owner_id = node_id_from_identity(range.owner());
                if owner_id == self.config.node_id {
                    let ordered_bounds = (range.shard_key_mode() == ShardKeyMode::Ordered)
                        .then(|| range.bounds().clone());
                    local_r.push((
                        rid,
                        range.epoch(),
                        cut.slot_start,
                        cut.slot_end,
                        ordered_bounds,
                    ));
                } else {
                    by_owner.entry(owner_id).or_default().push(cut);
                }
            }
            local_r.sort_unstable_by_key(|(rid, _, _, _, _)| rid.value());
            let mut remotes = Vec::with_capacity(by_owner.len());
            if !local_only {
                let peers = self.peers.read();
                for (owner_id, mut cuts) in by_owner {
                    cuts.sort_unstable();
                    let Some(peer) = peers.get(&owner_id) else {
                        return Err(RedDBError::Query(format!(
                            "{OWNER_UNAVAILABLE}: unknown range owner `{owner_id}` for `{coll_name}`"
                        )));
                    };
                    if peer.grpc_addr.is_empty() {
                        return Err(RedDBError::Query(format!(
                            "{OWNER_UNAVAILABLE}: missing gRPC endpoint for owner `{owner_id}`"
                        )));
                    }
                    remotes.push((owner_id, peer.grpc_addr.clone(), cuts));
                }
            }
            (local_r, remotes, all_ids)
        };
        if !self.supervisor.has_valid_cluster_lease() {
            return Err(RedDBError::ReadOnly(format!(
                "cluster owner lease expired for `{coll_name}` — scatter-write refused before mutation"
            )));
        }
        for &(range_id, _, _, _, _) in &local_ranges {
            self.require_complete_range(coll_name, range_id)?;
        }
        let ordered_spec = self.ordered_partition_spec_for(coll_name);
        let ack_timeout = Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS);
        if local_only {
            let (local_affected, _, local_frontier) = self.execute_scatter_write_local_ranges(
                coll_id,
                &shard_col,
                time_bucket_ns,
                sql,
                params,
                parsed_expr.as_ref(),
                ordered_spec.as_ref(),
                &local_ranges,
                requested_commit_policy,
                ack_timeout,
            )?;
            let mut res = RuntimeQueryResult::dml_result(
                sql.to_string(),
                local_affected,
                stmt_type,
                "cluster-scatter-write",
            );
            res.bookmark = local_frontier.map(|bm| bm.encode_token());
            return Ok(res);
        }
        let (local_affected, local_served, mut frontier, remote_results) =
            if remote_owners.is_empty() {
                let (affected, served, bm) = self.execute_scatter_write_local_ranges(
                    coll_id,
                    &shard_col,
                    time_bucket_ns,
                    sql,
                    params,
                    parsed_expr.as_ref(),
                    ordered_spec.as_ref(),
                    &local_ranges,
                    requested_commit_policy,
                    ack_timeout,
                )?;
                (affected, served, bm, Vec::new())
            } else {
                let params_json = encode_values_json(params)?;
                let policy_str = requested_commit_policy
                    .map(CommitPolicy::detail_label)
                    .unwrap_or_default();
                let fwd_snap = self.capture_forwarded_identity_snapshot();
                let caller_context = crate::runtime::execution_context::snapshot_bundle();
                let next_hop = u32::from(incoming_hops.saturating_add(1));
                let local_coord = Arc::clone(self);
                let local_coll_id = coll_id.clone();
                let local_sql = sql.to_string();
                let local_params = params.to_vec();
                let (local_res, remote_out) = self.block_on_cluster(async move {
                    let mut set = JoinSet::new();
                    for (owner_id, grpc_addr, expected_cuts) in remote_owners {
                        let sup = Arc::clone(&self.supervisor);
                        let cut_policy =
                            encode_leg_cut_v1(&policy_str, coll_name, &owner_id, &expected_cuts);
                        let (exp_rid, exp_epoch) = if expected_cuts.len() == 1 {
                            (expected_cuts[0].range_id, expected_cuts[0].epoch)
                        } else {
                            (0, 0)
                        };
                        let mut req = ClusterForwardRequest {
                            sql: sql.to_string(),
                            params_json: params_json.clone(),
                            commit_policy: cut_policy,
                            hop: next_hop,
                            collection: coll_name.to_string(),
                            expected_range_id: exp_rid,
                            expected_epoch: exp_epoch,
                            local_only: true,
                            ..Default::default()
                        };
                        fwd_snap.apply_to(&mut req);
                        set.spawn(async move {
                            let res = sup
                                .send_forward_query_rpc(&grpc_addr, req, ack_timeout)
                                .await
                                .map_err(|e| e.to_string());
                            (owner_id, expected_cuts, res)
                        });
                    }
                    let local_handle = (!local_ranges.is_empty()).then(|| {
                        tokio::task::spawn_blocking(move || {
                            crate::runtime::execution_context::with_snapshot_bundle(
                                &caller_context,
                                || {
                                    local_coord.execute_scatter_write_local_ranges(
                                        &local_coll_id,
                                        &shard_col,
                                        time_bucket_ns,
                                        &local_sql,
                                        &local_params,
                                        parsed_expr.as_ref(),
                                        ordered_spec.as_ref(),
                                        &local_ranges,
                                        requested_commit_policy,
                                        ack_timeout,
                                    )
                                },
                            )
                        })
                    });
                    let mut out = Vec::new();
                    while let Some(joined) = set.join_next().await {
                        match joined {
                            Ok(item) => out.push(item),
                            Err(err) => out.push((
                                String::from("<join>"),
                                Vec::new(),
                                Err(format!("scatter-write task panicked: {err}")),
                            )),
                        }
                    }
                    let local_outcome = match local_handle {
                        Some(handle) => match handle.await {
                            Ok(res) => res,
                            Err(err) => Err(RedDBError::Internal(format!(
                                "scatter-write local leg panicked: {err}"
                            ))),
                        },
                        None => Ok((0u64, Vec::new(), None)),
                    };
                    (local_outcome, out)
                })?;
                let (affected, served, bm) = local_res?;
                (affected, served, bm, remote_out)
            };
        let mut total_affected = local_affected;
        let mut covered_ranges: BTreeSet<u64> = local_served.into_iter().collect();
        if !remote_results.is_empty() {
            for (owner_id, expected_cuts, reply_res) in remote_results {
                let expected_rids: Vec<u64> = expected_cuts.iter().map(|c| c.range_id).collect();
                let reply = reply_res.map_err(|err| {
                    RedDBError::Query(format!(
                        "{FORWARD_UNCERTAIN}: scatter-write leg on `{owner_id}` failed: {err}"
                    ))
                })?;
                if !reply.ok {
                    return Err(RedDBError::Query(format!(
                        "scatter-write leg on `{owner_id}` rejected: {}",
                        reply.error
                    )));
                }
                let mut got_rids = reply.served_ranges;
                got_rids.sort_unstable();
                let verified_inner = decode_leg_served_v1(&reply.bookmark)
                    .ok()
                    .filter(|(c, o, cuts, _)| {
                        c == coll_name && o == &owner_id && cuts == &expected_cuts
                    })
                    .map(|(_, _, _, inner)| inner);
                let Some(inner_bookmark) = verified_inner else {
                    return Err(RedDBError::Query(format!(
                        "{FORWARD_UNCERTAIN}: scatter-write range ownership drifted on `{owner_id}` (expected {expected_rids:?}, served {got_rids:?})"
                    )));
                };
                if got_rids != expected_rids {
                    return Err(RedDBError::Query(format!(
                        "{FORWARD_UNCERTAIN}: scatter-write range ownership drifted on `{owner_id}` (expected {expected_rids:?}, served {got_rids:?})"
                    )));
                }
                if !inner_bookmark.is_empty() {
                    if let Ok(bm) = RangeCausalBookmark::decode_token(&inner_bookmark) {
                        merge_optional_bookmark(&mut frontier, bm);
                    }
                }
                for rid in got_rids {
                    if !covered_ranges.insert(rid) {
                        return Err(RedDBError::Query(format!(
                            "{FORWARD_UNCERTAIN}: duplicate range {rid} served during scatter-write"
                        )));
                    }
                }
                total_affected = total_affected.saturating_add(reply.affected);
            }
        }
        if covered_ranges != expected_all {
            return Err(RedDBError::Query(format!(
                "{FORWARD_UNCERTAIN}: scatter-write covered {covered_ranges:?} of expected {expected_all:?}"
            )));
        }
        let mut res = RuntimeQueryResult::dml_result(
            sql.to_string(),
            total_affected,
            stmt_type,
            "cluster-scatter-write",
        );
        res.bookmark = frontier.map(|bm| bm.encode_token());
        Ok(res)
    }
    #[allow(clippy::too_many_arguments)]
    fn execute_scatter_write_local_ranges(
        self: &Arc<Self>,
        coll_id: &CollectionId,
        shard_col: &str,
        time_bucket_ns: Option<u64>,
        sql: &str,
        params: &[Value],
        parsed_expr: Option<&QueryExpr>,
        ordered_spec: Option<&crate::cluster::partitioning::PartitionSpec>,
        local_ranges: &[(RangeId, OwnershipEpoch, u16, u16, Option<RangeBounds>)],
        requested_commit_policy: Option<CommitPolicy>,
        ack_timeout: Duration,
    ) -> RedDBResult<(u64, Vec<u64>, Option<RangeCausalBookmark>)> {
        let runtime = self.runtime_ref()?;
        let coll_name = coll_id.as_str();
        let mut local_affected = 0u64;
        let mut served = Vec::with_capacity(local_ranges.len());
        let mut frontier: Option<RangeCausalBookmark> = None;
        for (range_id, epoch, slot_start, slot_end, ordered_bounds) in local_ranges {
            let range_id = *range_id;
            let epoch = *epoch;
            let slot_start = *slot_start;
            let slot_end = *slot_end;
            let ordered_filter = ordered_spec
                .zip(ordered_bounds.as_ref())
                .map(|(s, b)| (s.clone(), b.clone()));
            let expr_for_range = parsed_expr.cloned();
            let (res, range_bm) = self.execute_local_range_write_for_range_with_bookmark(
                coll_id,
                range_id,
                epoch,
                requested_commit_policy,
                ack_timeout,
                || {
                    let before = runtime.cdc_current_lsn();
                    let mut scope_guard = ClusterRangeWriteScopeGuard::enter(
                        coll_name.to_string(),
                        shard_col.to_string(),
                        time_bucket_ns,
                        slot_start,
                        slot_end,
                        ordered_filter.clone(),
                    );
                    let res = match expr_for_range {
                        Some(expr) => runtime.execute_prepared_query(sql, expr)?,
                        None => runtime.execute_query_with_params(sql, params)?,
                    };
                    let matched_ids = scope_guard.take_matched_ids();
                    drop(scope_guard);
                    if res.affected_rows == 0 && matched_ids.is_empty() {
                        return Ok((res, 0u64, Vec::new().into_iter()));
                    }
                    let poll_cap = matched_ids.len().saturating_mul(4).max(4096);
                    let cdc = runtime.cdc_poll(before, poll_cap);
                    let changes: Vec<(ChangeOperation, u64, String)> = cdc
                        .into_iter()
                        .filter(|event| {
                            event.collection == coll_name
                                && (event.operation != ChangeOperation::Delete
                                    || matched_ids.contains(&event.entity_id))
                        })
                        .map(|event| (event.operation, event.entity_id, event.entity_kind))
                        .collect();
                    let affected = res.affected_rows;
                    Ok((res, affected, changes.into_iter()))
                },
            )?;
            local_affected = local_affected.saturating_add(res.affected_rows);
            served.push(range_id.value());
            if let Some(bm) = range_bm {
                merge_optional_bookmark(&mut frontier, bm);
            }
        }
        Ok((local_affected, served, frontier))
    }
    #[allow(clippy::too_many_arguments)]
    pub(super) fn execute_scatter_read(
        self: &Arc<Self>,
        coll_id: &CollectionId,
        sql: &str,
        params: &[Value],
        parsed_expr: Option<QueryExpr>,
        is_count_star: bool,
        has_filter: bool,
        limit: Option<u64>,
        local_only: bool,
    ) -> RedDBResult<RuntimeQueryResult> {
        let runtime = self.runtime_ref()?;
        let coll_name = coll_id.as_str();
        let shard_col = self.shard_column_for(coll_name);
        let time_bucket_ns = self.time_bucket_ns_for(coll_name);
        let parsed_tq = match &parsed_expr {
            Some(QueryExpr::Table(tq)) => Some(tq.clone()),
            _ => None,
        };
        let count_star_col = count_star_output_name(parsed_tq.as_ref());
        let agg_spec = if is_count_star {
            None
        } else if let Some(ref tq) = parsed_tq {
            match plan_distributed_agg(tq) {
                DistributedAggPlan::NotAggregate => None,
                DistributedAggPlan::Supported(spec) => Some(spec),
                DistributedAggPlan::InvalidQuery(reason) => {
                    return Err(RedDBError::Query(reason));
                }
                DistributedAggPlan::Unsupported(reason) => {
                    return Err(RedDBError::InvalidOperation(reason));
                }
            }
        } else {
            None
        };
        let allow_partial = current_allow_partial_regions();
        let shadow_eq_pred = if self.cluster_bloom_shadow_mode() == ClusterBloomShadowMode::Shadow {
            parsed_tq
                .as_ref()
                .and_then(|tq| extract_bloom_shadow_eq_predicate(tq, &shard_col))
        } else {
            None
        };
        if !local_only && shadow_eq_pred.is_some() {
            self.cluster_bloom_shadow_metrics
                .queries_total
                .fetch_add(1, Ordering::Relaxed);
        }
        let check_owned_ranges = || -> RedDBResult<()> {
            let scoped_ids = current_owner_pruned_range_ids();
            if self.collection_install_incomplete(coll_name)
                && self.catalog.read().ranges_for(coll_id).any(|range| {
                    range.owner() == &self.local_identity
                        && scoped_ids
                            .as_ref()
                            .is_none_or(|allowed| allowed.contains(&range.range_id().value()))
                        && self.range_install_incomplete(coll_name, range.range_id().value())
                })
            {
                return Err(RedDBError::Query(SCATTER_UNAVAILABLE.into()));
            }
            Ok(())
        };
        let execute_local_leg = || -> RedDBResult<RuntimeQueryResult> {
            self.check_rows_of_subqueries_are_here(coll_id, parsed_expr.as_ref(), |role| {
                role == RangeRole::Owner
            })?;
            let generation = self.collection_read_generation(coll_name);
            let shadow_proposal = shadow_eq_pred.as_ref().map(|(eq_col, eq_bytes)| {
                let cuts = self.owned_range_cuts_now(coll_id);
                self.evaluate_local_bloom_shadow_proposal(
                    runtime,
                    coll_id,
                    &shard_col,
                    time_bucket_ns,
                    eq_col,
                    eq_bytes,
                    &cuts,
                )
            });
            if let Err(err) = check_owned_ranges() {
                if shadow_proposal.is_some() {
                    self.cluster_bloom_shadow_metrics
                        .legs_total
                        .fetch_add(1, Ordering::Relaxed);
                    self.cluster_bloom_shadow_metrics
                        .uncertain_included_total
                        .fetch_add(1, Ordering::Relaxed);
                }
                return Err(err);
            }
            let scoped_ids = current_owner_pruned_range_ids();
            let local_rids: Vec<u64> = self
                .owned_range_cuts_now(coll_id)
                .into_iter()
                .filter(|c| {
                    scoped_ids
                        .as_ref()
                        .is_none_or(|allowed| allowed.contains(&c.range_id))
                })
                .map(|c| c.range_id)
                .collect();
            match self.gate_local_causal_read(
                coll_name,
                &local_rids,
                false,
                Some(&self.config.node_id),
            )? {
                LocalCausalGateOutcome::ProceedFresh => {}
                LocalCausalGateOutcome::ProceedStale { observed } => {
                    self.record_stale_read_freshness(&self.config.node_id, observed.applied_lsn, 0);
                }
                LocalCausalGateOutcome::RouteToOwner => {
                    return Err(RedDBError::Query(format!(
                        "{CAUSAL_BOOKMARK_TIMEOUT}: owner ranges {local_rids:?} of `{coll_name}` behind requested causal bookmark"
                    )));
                }
            }
            let _guard = LocalExecGuard::enter();
            let mut leg_plan = None;
            let mut result = if is_count_star {
                let count = if has_filter
                    || Self::collection_requires_client_identity(runtime, coll_name)
                {
                    self.count_local_owned_filtered_rows(
                        runtime,
                        coll_id,
                        &shard_col,
                        time_bucket_ns,
                        sql,
                        parsed_expr.clone(),
                    )?
                } else {
                    self.count_local_owned_rows(runtime, coll_id, &shard_col, time_bucket_ns)?
                };
                build_count_star_result_with_name(sql, count_star_col, count)
            } else if let Some(ref spec) = agg_spec {
                let tq = parsed_tq.as_ref().expect("agg_spec derived from parsed_tq");
                let mut partials = self.compute_local_partial_agg(
                    runtime,
                    coll_id,
                    &shard_col,
                    time_bucket_ns,
                    sql,
                    tq,
                    spec,
                )?;
                self.maybe_prune_local_partial_agg(coll_id, &shard_col, tq, spec, &mut partials);
                encode_partial_agg_result(sql, spec, &partials)
            } else {
                let source = scatter_shard_field(&shard_col);
                let can_use_private_scatter_scope = parsed_tq.as_ref().is_some_and(|tq| {
                    !tq.distinct
                        && tq.distinct_on.is_empty()
                        && tq.group_by.is_empty()
                        && tq.group_by_exprs.is_empty()
                        && tq.sessionize.is_none()
                        && tq.grouping_sets.is_empty()
                        && matches!(tq.source, None | Some(reddb_rql::ast::TableSource::Name(_)))
                        && tq.table == coll_name
                });
                let private_scoped_result = if can_use_private_scatter_scope {
                    if let Some(owned_spans) = self.owned_hash_spans_for(coll_id) {
                        let optional_vector_content =
                            shard_col == "content"
                                && runtime.db().collection_contract_arc(coll_name).is_some_and(
                                    |c| c.declared_model == crate::catalog::CollectionModel::Vector,
                                );
                        let mut local_tq = parsed_tq
                            .as_ref()
                            .expect("can_use_private_scatter_scope implies parsed_tq")
                            .clone();
                        leg_plan = plan_and_inject_scatter_sort_keys(&mut local_tq, true)?;
                        local_tq.limit = None;
                        local_tq.offset = None;
                        let scope_guard = ClusterScatterReadScopeGuard::enter(
                            coll_name.to_string(),
                            shard_col.clone(),
                            time_bucket_ns,
                            optional_vector_content,
                            owned_spans,
                        );
                        let raw =
                            runtime.execute_prepared_query(sql, QueryExpr::Table(local_tq))?;
                        let outcome = scope_guard.take_outcome();
                        drop(scope_guard);
                        #[cfg(test)]
                        LAST_CLUSTER_SCATTER_READ_OUTCOME.with(|cell| cell.set(outcome));
                        if outcome.enforced {
                            if outcome.saw_missing_key {
                                return Err(RedDBError::Query(SCATTER_UNAVAILABLE.into()));
                            }
                            let needs_explicit_key =
                                generation.pending && !self.only_displaced_installs(coll_id);
                            if needs_explicit_key
                                || generation != self.collection_read_generation(coll_name)
                            {
                                let projects_key = parsed_tq.as_ref().is_some_and(|tq| {
                                    tq.select_items.iter().any(|item| match item {
                                        SelectItem::Wildcard => true,
                                        SelectItem::Expr {
                                            expr: Expr::Column { field, .. },
                                            alias: None,
                                        } => field_ref_matches(field, source),
                                        _ => false,
                                    })
                                });
                                if !projects_key {
                                    return Err(RedDBError::Query(SCATTER_UNAVAILABLE.into()));
                                }
                            }
                            let mut raw = raw;
                            raw.result.pre_serialized_json = None;
                            Some(raw)
                        } else {
                            None
                        }
                    } else {
                        None
                    }
                } else {
                    None
                };
                if let Some(raw) = private_scoped_result {
                    raw
                } else {
                    let mut local = parsed_tq.clone();
                    let hidden = local
                        .as_mut()
                        .and_then(|tq| project_shard_field(tq, source));
                    let (partition_aliases, added_partition_hidden): (
                        Vec<(String, String)>,
                        Vec<String>,
                    ) = local
                        .as_mut()
                        .map(|tq| {
                            self.project_missing_partition_columns(
                                coll_name,
                                source,
                                hidden.as_deref(),
                                tq,
                            )
                        })
                        .unwrap_or_default();
                    leg_plan = local
                        .as_mut()
                        .map(|tq| plan_and_inject_scatter_sort_keys(tq, true))
                        .transpose()?
                        .flatten();
                    let injected_sort = leg_plan
                        .as_ref()
                        .is_some_and(|p| !p.hidden_columns.is_empty());
                    let key = hidden.as_deref().unwrap_or(source);
                    let mut raw = if let Some(mut tq) = local.filter(|q| {
                        hidden.is_some()
                            || !added_partition_hidden.is_empty()
                            || injected_sort
                            || q.limit.is_some()
                            || q.offset.is_some()
                    }) {
                        tq.limit = None;
                        tq.offset = None;
                        runtime.execute_prepared_query(sql, QueryExpr::Table(tq))?
                    } else {
                        runtime.execute_query_with_params(sql, params)?
                    };
                    let needs_explicit_key = generation.pending
                        && (hidden.is_none() || !self.only_displaced_installs(coll_id));
                    if needs_explicit_key
                        || generation != self.collection_read_generation(coll_name)
                    {
                        let projects_key = parsed_tq.as_ref().is_some_and(|tq| {
                            tq.select_items.iter().any(|item| match item {
                                SelectItem::Wildcard => true,
                                SelectItem::Expr {
                                    expr: Expr::Column { field, .. },
                                    alias: None,
                                } => field_ref_matches(field, source),
                                _ => false,
                            })
                        });
                        if hidden.is_some()
                            || !projects_key
                            || raw.result.records.iter().any(|r| r.get(key).is_none())
                        {
                            return Err(RedDBError::Query(SCATTER_UNAVAILABLE.into()));
                        }
                    }
                    if let Some(allowed) = current_owner_pruned_range_ids() {
                        self.filter_result_to_range_ids_with_aliases(
                            &mut raw,
                            coll_id,
                            &shard_col,
                            key,
                            time_bucket_ns,
                            &allowed,
                            &partition_aliases,
                        )?;
                    } else {
                        self.filter_result_to_owned_ranges_with_aliases(
                            &mut raw,
                            coll_id,
                            &shard_col,
                            key,
                            time_bucket_ns,
                            &partition_aliases,
                        )?;
                    }
                    if let Some(hidden) = hidden {
                        raw.result.columns.retain(|c| c != &hidden);
                        for row in &mut raw.result.records {
                            row.remove_column(&hidden);
                        }
                    }
                    for hidden_col in &added_partition_hidden {
                        raw.result.columns.retain(|c| c != hidden_col);
                        for row in &mut raw.result.records {
                            row.remove_column(hidden_col);
                        }
                    }
                    raw
                }
            };
            check_owned_ranges()?;
            self.check_read_generation(coll_name, generation)?;
            if let (Some(proposal), Some((eq_col, _))) = (shadow_proposal, shadow_eq_pred.as_ref())
            {
                let has_hit = if is_count_star {
                    extract_count_star(&result).unwrap_or(1) > 0
                } else {
                    !result.result.records.is_empty()
                };
                self.record_bloom_shadow_leg_outcome(coll_name, eq_col, proposal, has_hit);
            }
            if let Some(tq) = &parsed_tq {
                truncate_scatter_leg_to_topk(&mut result, tq, leg_plan.as_ref(), limit);
            }
            Ok(result)
        };
        if local_only {
            let result = execute_local_leg()?;
            let served_cuts = self.owned_range_cuts_now(coll_id);
            self.record_scatter_fresh_reads(coll_name, &served_cuts);
            return Ok(result);
        }
        let pruned_decision = self.plan_pruned_scatter_targets(coll_id, parsed_tq.as_ref());
        let is_pruned = pruned_decision.as_ref().is_some_and(|d| d.is_pruned);
        let trace_kind = match pruned_decision.as_ref() {
            Some(d) if d.is_pruned && d.is_point_like => {
                crate::cluster::range_trace::RangeTouchKind::PointRead
            }
            Some(d) if d.is_pruned => crate::cluster::range_trace::RangeTouchKind::PrunedScan,
            _ => crate::cluster::range_trace::RangeTouchKind::ScatterRead,
        };
        if pruned_decision
            .as_ref()
            .is_some_and(|d| d.is_pruned && d.target_range_ids.is_empty())
        {
            self.emit_multi_range_trace(coll_id, &[], trace_kind);
            if is_count_star {
                return Ok(build_count_star_result_with_name(sql, count_star_col, 0));
            }
            if let Some(ref spec) = agg_spec {
                let empty_leg = encode_partial_agg_result(sql, spec, &BTreeMap::new());
                return merge_partial_agg_results(sql, spec, vec![empty_leg]);
            }
            return Ok(RuntimeQueryResult {
                query: sql.to_string(),
                mode: QueryMode::Sql,
                statement: "table",
                engine: "cluster-pruned",
                result: UnifiedResult::empty(),
                affected_rows: 0,
                statement_type: "select",
                bookmark: None,
                notice: None,
            });
        }
        let sort_plan = if is_count_star || agg_spec.is_some() {
            None
        } else if let Some(ref tq) = parsed_tq {
            let mut tmp = tq.clone();
            plan_and_inject_scatter_sort_keys(&mut tmp, false)?
        } else {
            None
        };
        let try_local_leg = || match execute_local_leg() {
            Err(RedDBError::Query(msg)) if msg == SCATTER_UNAVAILABLE => Ok(None),
            result => result.map(Some),
        };
        let params_json = encode_values_json(params)?;
        let mut completed = None;
        let read_until = (!allow_partial && runtime.current_xid().is_none() && parsed_tq.is_some())
            .then(|| self.read_reassignment_deadline());
        enum ScatterRemoteLegOutcome {
            Served {
                owner_id: String,
                reply: ClusterForwardReply,
                cuts: Vec<LegRangeCut>,
            },
            Unavailable {
                owner_id: String,
                cuts: Vec<LegRangeCut>,
                reason: String,
            },
            Reassigned,
            RetryRound,
        }
        let max_rounds = if allow_partial { 1usize } else { 8usize };
        let mut skip_scatter_sleep = false;
        for scatter_round in 0..max_rounds {
            if scatter_round > 0 {
                if !skip_scatter_sleep {
                    std::thread::sleep(Duration::from_millis(50));
                }
                skip_scatter_sleep = false;
                self.sync_from_supervisor_log();
            }
            let (
                catalog_version,
                is_ordered_collection,
                expected_all,
                expected_full_cut,
                local_expected_cut,
                remote_owners,
                consulted_trace_entries,
            ): (
                u64,
                bool,
                BTreeSet<u64>,
                Vec<LegRangeCut>,
                Vec<LegRangeCut>,
                Vec<(String, Vec<LegRangeCut>, Vec<RangeOwnership>)>,
                Vec<(u64, String, u64)>,
            ) = {
                let catalog = self.catalog.read();
                let catalog_version = catalog.topology_snapshot().version().value();
                let ordered = catalog.shard_key_mode(coll_id) == Some(ShardKeyMode::Ordered);
                let mut all_ids = BTreeSet::new();
                let mut full_cut = Vec::new();
                let mut local_cuts = Vec::new();
                let mut by_owner: BTreeMap<String, (Vec<LegRangeCut>, Vec<RangeOwnership>)> =
                    BTreeMap::new();
                let mut trace_entries = Vec::new();
                for range in catalog.ranges_for(coll_id) {
                    if let Some(ref decision) = pruned_decision {
                        if decision.is_pruned
                            && !decision
                                .target_range_ids
                                .contains(&range.range_id().value())
                        {
                            continue;
                        }
                    }
                    let cut = LegRangeCut::from_range(range);
                    all_ids.insert(cut.range_id);
                    full_cut.push(cut);
                    let owner_id = node_id_from_identity(range.owner());
                    trace_entries.push((cut.range_id, owner_id.clone(), cut.epoch));
                    if owner_id == self.config.node_id {
                        local_cuts.push(cut);
                    } else {
                        let entry = by_owner.entry(owner_id).or_default();
                        entry.0.push(cut);
                        if is_pruned || ordered {
                            entry.1.push(range.clone());
                        }
                    }
                }
                full_cut.sort_unstable();
                local_cuts.sort_unstable();
                for (cuts, _) in by_owner.values_mut() {
                    cuts.sort_unstable();
                }
                let _policy = ReadFanoutPolicy::explicit(ReadFanoutBudget::new(
                    by_owner.len().saturating_add(1).max(1),
                    all_ids.len().max(1),
                    1_000_000,
                ));
                (
                    catalog_version,
                    ordered,
                    all_ids,
                    full_cut,
                    local_cuts,
                    by_owner
                        .into_iter()
                        .map(|(owner, (cuts, ranges))| (owner, cuts, ranges))
                        .collect(),
                    trace_entries,
                )
            };
            let cut_valid = if is_pruned || is_ordered_collection {
                !expected_full_cut.is_empty() && expected_full_cut.iter().all(|c| c.epoch > 0)
            } else {
                collection_cut_is_complete(&expected_full_cut)
            };
            if !cut_valid {
                continue;
            }
            let local_expected: Vec<u64> = local_expected_cut.iter().map(|c| c.range_id).collect();
            if remote_owners.is_empty() {
                let _pruned_local_guard = is_pruned
                    .then(|| OwnerPrunedScatterRangeScopeGuard::enter(local_expected_cut.clone()));
                let Some(local_result) = try_local_leg()? else {
                    continue;
                };
                drop(_pruned_local_guard);
                let local_after_cut = self.owned_range_cuts_now(coll_id);
                let local_cut_ok = if is_pruned {
                    !local_expected_cut.is_empty()
                        && local_expected_cut
                            .iter()
                            .all(|c| local_after_cut.contains(c))
                } else {
                    local_after_cut == local_expected_cut && !local_expected_cut.is_empty()
                };
                if !local_cut_ok {
                    continue;
                }
                if allow_partial {
                    let mut regions = BTreeMap::new();
                    let applied_lsn = local_expected_cut
                        .iter()
                        .map(|c| self.local_range_applied_lsn(coll_name, c.range_id))
                        .max()
                        .unwrap_or(0);
                    regions.insert(
                        self.node_region_label(&self.config.node_id),
                        RegionFreshnessStatus::Present {
                            applied_lsn,
                            lag_ms: 0,
                            max_event_ts_ns: None,
                        },
                    );
                    let report = build_scatter_report(true, catalog_version, regions, Vec::new())
                        .map_err(|err| {
                        RedDBError::Query(format!("{SCATTER_UNAVAILABLE}: {err}"))
                    })?;
                    crate::server::query_envelope::record_query_freshness(report);
                }
                self.record_scatter_fresh_reads(coll_name, &local_expected_cut);
                self.emit_multi_range_trace(coll_id, &consulted_trace_entries, trace_kind);
                if let Some(ref spec) = agg_spec {
                    let merged = merge_partial_agg_results(sql, spec, vec![local_result])?;
                    return Ok(merged);
                }
                let mut single = local_result;
                if let Some(ref tq) = parsed_tq {
                    apply_scatter_order_offset_limit_planned(
                        &mut single.result.records,
                        sort_plan.as_ref(),
                        &tq.order_by,
                        tq.offset,
                        limit,
                    );
                } else if let Some(lim) = limit {
                    single
                        .result
                        .records
                        .truncate(usize::try_from(lim).unwrap_or(usize::MAX));
                }
                strip_hidden_scatter_sort_columns(&mut single, sort_plan.as_ref());
                single.result.pre_serialized_json = None;
                return Ok(single);
            }
            if !local_only {
                if let Some(isolation) = self.active_cluster_snapshot_isolation(runtime) {
                    let connection_id = crate::runtime::execution_context::current_connection_id();
                    return Err(self.reject_cluster_snapshot_read(
                        connection_id,
                        isolation,
                        coll_name,
                    ));
                }
            }
            let fwd_snap = self.capture_forwarded_identity_snapshot();
            let round = self.block_on_cluster(async {
                let mut set = JoinSet::new();
                let timeout = Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS);
                for (owner_id, expected_cuts, owner_ranges) in remote_owners {
                    let coord = Arc::clone(self);
                    let sql_owned = sql.to_string();
                    let params_owned = params_json.clone();
                    let coll = coll_id.clone();
                    let expected_ranges: Vec<u64> =
                        expected_cuts.iter().map(|c| c.range_id).collect();
                    let cut_envelope = if is_pruned || is_ordered_collection {
                        encode_leg_cut_v2(coll.as_str(), &owner_id, is_pruned, &owner_ranges)
                            .map_err(RedDBError::Internal)?
                    } else {
                        encode_leg_cut_v1("", coll.as_str(), &owner_id, &expected_cuts)
                    };
                    let (exp_rid, exp_epoch) = if expected_cuts.len() == 1 {
                        (expected_cuts[0].range_id, expected_cuts[0].epoch)
                    } else {
                        (0, 0)
                    };
                    let snap_owned = fwd_snap.clone();
                    set.spawn(async move {
                        let Some(peer) = coord.peer_info(&owner_id) else {
                            if allow_partial {
                                return Ok::<_, RedDBError>(ScatterRemoteLegOutcome::Unavailable {
                                    reason: format!("unknown scatter peer `{owner_id}`"),
                                    owner_id,
                                    cuts: expected_cuts,
                                });
                            }
                            return Err(RedDBError::Internal(format!(
                                "unknown scatter peer `{owner_id}`"
                            )));
                        };
                        let attempts = if allow_partial { 1usize } else { 4usize };
                        for attempt in 0..attempts {
                            let mut fwd_req = ClusterForwardRequest {
                                sql: sql_owned.clone(),
                                params_json: params_owned.clone(),
                                commit_policy: cut_envelope.clone(),
                                hop: 1,
                                collection: coll.as_str().to_string(),
                                expected_range_id: exp_rid,
                                expected_epoch: exp_epoch,
                                local_only: true,
                                ..Default::default()
                            };
                            snap_owned.apply_to(&mut fwd_req);
                            let rpc = coord.supervisor.forward_query_with_stage(
                                &peer.grpc_addr,
                                fwd_req,
                                timeout,
                            );
                            let reply = if let Some(until) = read_until {
                                let owner_ident = peer.identity();
                                tokio::select! {
                                    res = rpc => res,
                                    changed = coord.wait_for_read_reassignment(
                                        &coll,
                                        &expected_ranges,
                                        &owner_ident,
                                        until,
                                    ) => {
                                        if changed {
                                            return Ok::<_, RedDBError>(
                                                ScatterRemoteLegOutcome::Reassigned,
                                            );
                                        }
                                        return Err(RedDBError::Query(SCATTER_UNAVAILABLE.into()));
                                    }
                                }
                            } else {
                                rpc.await
                            };
                            let reply = match reply {
                                Ok(reply) => reply,
                                Err(ForwardQueryError::TooLarge { message, .. }) => {
                                    return Err(RedDBError::Query(message));
                                }
                                Err(
                                    ForwardQueryError::Connect(err)
                                    | ForwardQueryError::Dispatched(err),
                                ) => {
                                    if coord.cluster_bloom_shadow_mode()
                                        == ClusterBloomShadowMode::Shadow
                                    {
                                        coord
                                            .cluster_bloom_shadow_metrics
                                            .uncertain_included_total
                                            .fetch_add(1, Ordering::Relaxed);
                                    }
                                    if allow_partial {
                                        return Ok(ScatterRemoteLegOutcome::Unavailable {
                                            owner_id,
                                            cuts: expected_cuts,
                                            reason: err,
                                        });
                                    }
                                    let Some(until) = read_until else {
                                        return Err(RedDBError::Internal(format!(
                                            "scatter read leg to {owner_id}: {err}"
                                        )));
                                    };
                                    if coord
                                        .wait_for_read_reassignment(
                                            &coll,
                                            &expected_ranges,
                                            &peer.identity(),
                                            until,
                                        )
                                        .await
                                    {
                                        return Ok::<_, RedDBError>(
                                            ScatterRemoteLegOutcome::Reassigned,
                                        );
                                    }
                                    return Err(RedDBError::Query(SCATTER_UNAVAILABLE.into()));
                                }
                            };
                            if !reply.ok {
                                if allow_partial && is_partial_omittable_reply_error(&reply.error) {
                                    return Ok(ScatterRemoteLegOutcome::Unavailable {
                                        owner_id,
                                        cuts: expected_cuts,
                                        reason: reply.error,
                                    });
                                }
                                if !allow_partial
                                    && (reply.error == SCATTER_UNAVAILABLE
                                        || reply.error.starts_with("MOVED "))
                                {
                                    break;
                                }
                                return Err(RedDBError::Query(reply.error));
                            }
                            let mut served = reply.served_ranges.clone();
                            served.sort_unstable();
                            let verified_inner = decode_leg_served_v1(&reply.bookmark)
                                .ok()
                                .filter(|(c, o, cuts, _)| {
                                    c == coll.as_str() && o == &owner_id && cuts == &expected_cuts
                                })
                                .map(|(_, _, _, inner)| inner);
                            if served == expected_ranges {
                                if let Some(inner_bookmark) = verified_inner {
                                    let mut clean_reply = reply;
                                    clean_reply.bookmark = inner_bookmark;
                                    return Ok::<_, RedDBError>(ScatterRemoteLegOutcome::Served {
                                        owner_id,
                                        reply: clean_reply,
                                        cuts: expected_cuts,
                                    });
                                }
                            }
                            if attempt + 1 >= attempts
                                || verified_inner.is_none()
                                || served.iter().any(|rid| !expected_ranges.contains(rid))
                            {
                                break;
                            }
                            tokio::time::sleep(Duration::from_millis(40)).await;
                        }
                        if allow_partial {
                            Ok(ScatterRemoteLegOutcome::Unavailable {
                                owner_id,
                                cuts: expected_cuts,
                                reason: SCATTER_UNAVAILABLE.to_string(),
                            })
                        } else {
                            Ok(ScatterRemoteLegOutcome::RetryRound)
                        }
                    });
                }
                let (local_res, local_unavailable_reason) = if local_expected.is_empty()
                    && (allow_partial
                        || (crate::runtime::execution_context::current_auth_identity().is_none()
                            && crate::runtime::execution_context::current_tenant().is_none()
                            && (is_pruned
                                || self.can_use_direct_storage_scan(
                                    runtime,
                                    coll_id,
                                    parsed_tq.as_ref(),
                                )))) {
                    (None, None)
                } else {
                    let local_attempt = {
                        let _pruned_local_guard = is_pruned.then(|| {
                            OwnerPrunedScatterRangeScopeGuard::enter(local_expected_cut.clone())
                        });
                        try_local_leg()?
                    };
                    match local_attempt {
                        Some(result) => (Some(result), None),
                        None if allow_partial => (None, Some(SCATTER_UNAVAILABLE.to_string())),
                        None => {
                            set.shutdown().await;
                            return Ok(None);
                        }
                    }
                };
                let mut served_remotes = Vec::new();
                let mut unavailable_remotes = Vec::new();
                while let Some(joined) = set.join_next().await {
                    let outcome = joined.map_err(|e| RedDBError::Internal(e.to_string()))??;
                    match outcome {
                        ScatterRemoteLegOutcome::Reassigned => {
                            set.shutdown().await;
                            return Ok::<_, RedDBError>(Some((
                                local_res,
                                local_unavailable_reason,
                                Vec::new(),
                                Vec::new(),
                                true,
                            )));
                        }
                        ScatterRemoteLegOutcome::Served {
                            owner_id,
                            reply,
                            cuts,
                        } => {
                            served_remotes.push((owner_id, reply, cuts));
                        }
                        ScatterRemoteLegOutcome::Unavailable {
                            owner_id,
                            cuts,
                            reason,
                        } => {
                            unavailable_remotes.push((owner_id, cuts, reason));
                        }
                        ScatterRemoteLegOutcome::RetryRound => {}
                    }
                }
                Ok::<_, RedDBError>(Some((
                    local_res,
                    local_unavailable_reason,
                    served_remotes,
                    unavailable_remotes,
                    false,
                )))
            })??;
            let Some((
                local_result,
                local_unavailable_reason,
                served_remotes,
                unavailable_remotes,
                reassigned,
            )) = round
            else {
                continue;
            };
            if reassigned {
                skip_scatter_sleep = true;
                continue;
            }
            if allow_partial {
                let local_after_cut = self.owned_range_cuts_now(coll_id);
                let local_cut_ok = if is_pruned {
                    !local_expected_cut.is_empty()
                        && local_expected_cut
                            .iter()
                            .all(|c| local_after_cut.contains(c))
                } else {
                    !local_expected_cut.is_empty() && local_after_cut == local_expected_cut
                };
                let local_ok = local_result.is_some() && local_cut_ok;
                let effective_local = local_ok.then_some(()).and(local_result);
                let succeeded_legs = usize::from(local_ok) + served_remotes.len();
                if succeeded_legs == 0 {
                    return Err(RedDBError::Query(SCATTER_UNAVAILABLE.into()));
                }
                let mut regions: BTreeMap<String, RegionFreshnessStatus> = BTreeMap::new();
                let mut omitted_partitions: Vec<OmittedPartition> = Vec::new();
                let mut record_present =
                    |region: String, applied_lsn: u64| match regions.get_mut(&region) {
                        Some(RegionFreshnessStatus::Present {
                            applied_lsn: existing_lsn,
                            ..
                        }) => {
                            *existing_lsn = (*existing_lsn).max(applied_lsn);
                        }
                        _ => {
                            regions.insert(
                                region,
                                RegionFreshnessStatus::Present {
                                    applied_lsn,
                                    lag_ms: 0,
                                    max_event_ts_ns: None,
                                },
                            );
                        }
                    };
                if local_ok {
                    let applied_lsn = local_expected_cut
                        .iter()
                        .map(|c| self.local_range_applied_lsn(coll_name, c.range_id))
                        .max()
                        .unwrap_or(0);
                    record_present(self.node_region_label(&self.config.node_id), applied_lsn);
                } else if !local_expected_cut.is_empty() {
                    let region = self.node_region_label(&self.config.node_id);
                    let reason =
                        local_unavailable_reason.unwrap_or_else(|| SCATTER_UNAVAILABLE.to_string());
                    for cut in &local_expected_cut {
                        omitted_partitions.push(OmittedPartition {
                            collection: coll_name.to_string(),
                            range_id: cut.range_id,
                            region: region.clone(),
                            reason: reason.clone(),
                        });
                    }
                }
                let mut remote_replies = Vec::with_capacity(served_remotes.len());
                {
                    let catalog = self.catalog.read();
                    for (owner_id, reply, cuts) in served_remotes {
                        let applied_lsn = cuts
                            .iter()
                            .filter_map(|c| catalog.range(coll_id, RangeId::new(c.range_id)))
                            .filter_map(|r| self.promotion_watermark(r, &owner_id))
                            .map(|(_, lsn)| lsn)
                            .max()
                            .unwrap_or(0);
                        record_present(self.node_region_label(&owner_id), applied_lsn);
                        remote_replies.push(reply);
                    }
                }
                for (owner_id, cuts, reason) in unavailable_remotes {
                    let region = self.node_region_label(&owner_id);
                    for cut in cuts {
                        omitted_partitions.push(OmittedPartition {
                            collection: coll_name.to_string(),
                            range_id: cut.range_id,
                            region: region.clone(),
                            reason: reason.clone(),
                        });
                    }
                }
                let report =
                    build_scatter_report(true, catalog_version, regions, omitted_partitions)
                        .map_err(|err| {
                            RedDBError::Query(format!("{SCATTER_UNAVAILABLE}: {err}"))
                        })?;
                crate::server::query_envelope::record_query_freshness(report);
                let completed_local_cuts = if local_ok {
                    local_expected_cut
                } else {
                    Vec::new()
                };
                completed = Some((
                    effective_local,
                    remote_replies,
                    completed_local_cuts,
                    consulted_trace_entries,
                ));
                break;
            }
            let local_after_cut = self.owned_range_cuts_now(coll_id);
            let local_cut_ok = if is_pruned {
                local_expected_cut
                    .iter()
                    .all(|c| local_after_cut.contains(c))
            } else {
                local_after_cut == local_expected_cut
            };
            if !local_cut_ok {
                continue;
            }
            let mut combined_cuts: Vec<LegRangeCut> = local_expected_cut.clone();
            let mut remote_replies = Vec::with_capacity(served_remotes.len());
            for (_, reply, verified_cuts) in served_remotes {
                combined_cuts.extend(verified_cuts);
                remote_replies.push(reply);
            }
            combined_cuts.sort_unstable();
            let remote_served_refs: Vec<&[u64]> = remote_replies
                .iter()
                .map(|r| r.served_ranges.as_slice())
                .collect();
            let exact = combined_cuts == expected_full_cut
                && scatter_partition_is_exact(&local_expected, &remote_served_refs, &expected_all);
            if exact {
                completed = Some((
                    local_result,
                    remote_replies,
                    local_expected_cut,
                    consulted_trace_entries,
                ));
                break;
            }
        }
        let (local_result, mut remote_replies, completed_local_cuts, consulted_trace_entries) =
            completed.ok_or_else(|| RedDBError::Query(SCATTER_UNAVAILABLE.into()))?;
        self.record_scatter_fresh_reads(coll_name, &completed_local_cuts);
        self.emit_multi_range_trace(coll_id, &consulted_trace_entries, trace_kind);
        let local_result = match local_result {
            Some(result) => result,
            None => decode_forward_reply_to_runtime_result(
                sql,
                remote_replies
                    .pop()
                    .ok_or_else(|| RedDBError::Query(SCATTER_UNAVAILABLE.into()))?,
            )?,
        };
        if is_count_star {
            let mut total = checked_count_star(&local_result)?;
            for reply in remote_replies {
                let leg = decode_forward_reply_to_runtime_result(sql, reply)?;
                total = total
                    .checked_add(checked_count_star(&leg)?)
                    .filter(|n| *n <= i64::MAX as u64)
                    .ok_or_else(|| RedDBError::Query(SCATTER_UNAVAILABLE.into()))?;
            }
            let mut merged = build_count_star_result_with_name(sql, count_star_col, total);
            if let Some(ref tq) = parsed_tq {
                apply_scatter_order_offset_limit(
                    &mut merged.result.records,
                    &tq.order_by,
                    tq.offset,
                    limit,
                );
            } else if let Some(lim) = limit {
                merged.result.records.truncate(lim as usize);
            }
            merged.result.pre_serialized_json = None;
            return Ok(merged);
        }
        if let Some(ref spec) = agg_spec {
            let mut legs = Vec::with_capacity(1 + remote_replies.len());
            legs.push(local_result);
            for reply in remote_replies {
                legs.push(decode_forward_reply_to_runtime_result(sql, reply)?);
            }
            return merge_partial_agg_results(sql, spec, legs);
        }
        let mut merged = local_result;
        for reply in remote_replies {
            let leg = decode_forward_reply_to_runtime_result(sql, reply)?;
            add_columns(&mut merged.result.columns, leg.result.columns);
            merged.result.records.extend(leg.result.records);
        }
        if let Some(ref tq) = parsed_tq {
            apply_scatter_order_offset_limit_planned(
                &mut merged.result.records,
                sort_plan.as_ref(),
                &tq.order_by,
                tq.offset,
                limit,
            );
        } else if let Some(lim) = limit {
            merged.result.records.truncate(lim as usize);
        }
        strip_hidden_scatter_sort_columns(&mut merged, sort_plan.as_ref());
        merged.result.pre_serialized_json = None;
        Ok(merged)
    }
    pub(super) fn verify_mirror_cuts_now(
        &self,
        coll_id: &CollectionId,
        cuts: &[LegRangeCut],
        read_pref: ClusterReadPreference,
    ) -> bool {
        if cuts.is_empty() {
            return false;
        }
        let peers_map = self.peers.read().clone();
        let reachable_peers = self
            .supervisor
            .recently_seen_peers(Duration::from_millis(self.config.failover_unreachable_ms));
        let catalog = self.catalog.read();
        for cut in cuts {
            let Some(range) = catalog.range(coll_id, RangeId::new(cut.range_id)) else {
                return false;
            };
            if LegRangeCut::from_range(range) != *cut {
                return false;
            }
            if range.role_of(&self.local_identity) != RangeRole::Replica {
                return false;
            }
            if self.range_install_incomplete(coll_id.as_str(), cut.range_id) {
                return false;
            }
            let owner_id = node_id_from_identity(range.owner());
            let owner_applied_lsn = self
                .promotion_watermark(range, &owner_id)
                .map(|(_, lsn)| lsn)
                .unwrap_or(0);
            let state = self.mirror_readiness_for_range(
                range,
                &self.config.node_id,
                owner_applied_lsn,
                &reachable_peers,
                &peers_map,
            );
            if !Self::mirror_eligible_for_preference(&state, read_pref) {
                return false;
            }
        }
        true
    }
    #[allow(clippy::too_many_arguments)]
    pub(super) fn execute_local_mirror_leg(
        &self,
        coll_id: &CollectionId,
        expected_cuts: &[LegRangeCut],
        sql: &str,
        params: &[Value],
        parsed_expr: Option<QueryExpr>,
        is_count_star: bool,
        has_filter: bool,
        read_pref: ClusterReadPreference,
    ) -> RedDBResult<RuntimeQueryResult> {
        let runtime = self.runtime_ref()?;
        let coll_name = coll_id.as_str();
        let shard_col = self.shard_column_for(coll_name);
        let time_bucket_ns = self.time_bucket_ns_for(coll_name);
        let parsed_tq = match &parsed_expr {
            Some(QueryExpr::Table(tq)) => Some(tq.clone()),
            _ => None,
        };
        let count_star_col = count_star_output_name(parsed_tq.as_ref());
        let agg_spec = if is_count_star {
            None
        } else if let Some(ref tq) = parsed_tq {
            match plan_distributed_agg(tq) {
                DistributedAggPlan::NotAggregate => None,
                DistributedAggPlan::Supported(spec) => Some(spec),
                DistributedAggPlan::InvalidQuery(reason) => {
                    return Err(RedDBError::Query(reason));
                }
                DistributedAggPlan::Unsupported(reason) => {
                    return Err(RedDBError::InvalidOperation(reason));
                }
            }
        } else {
            None
        };
        let generation = self.collection_read_generation(coll_name);
        if !self.verify_mirror_cuts_now(coll_id, expected_cuts, read_pref) {
            return Err(RedDBError::Query(SCATTER_UNAVAILABLE.into()));
        }
        let leg_system_time = parsed_expr
            .as_ref()
            .and_then(crate::cluster::follower_read::extract_system_time_clause)
            .copied();
        if let Some(ref st_expr) = leg_system_time {
            let peers_map = self.peers.read().clone();
            let reachable_peers = self
                .supervisor
                .recently_seen_peers(Duration::from_millis(self.config.failover_unreachable_ms));
            let ranges: Vec<RangeOwnership> = {
                let catalog = self.catalog.read();
                expected_cuts
                    .iter()
                    .filter_map(|cut| catalog.range(coll_id, RangeId::new(cut.range_id)).cloned())
                    .collect()
            };
            if ranges.len() != expected_cuts.len() {
                return Err(RedDBError::Query(format!(
                    "{}: missing mirror range for `{coll_name}`",
                    e2e_wiring::FOLLOWER_READ_FALLBACK_PREFIX
                )));
            }
            for range in &ranges {
                let owner_id = node_id_from_identity(range.owner());
                let owner_applied_lsn = self
                    .promotion_watermark(range, &owner_id)
                    .map(|(_, lsn)| lsn)
                    .unwrap_or(0);
                let local_state = self.mirror_readiness_for_range(
                    range,
                    &self.config.node_id,
                    owner_applied_lsn,
                    &reachable_peers,
                    &peers_map,
                );
                if matches!(
                    e2e_wiring::evaluate_local_mirror_follower_read(
                        self,
                        coll_id,
                        range,
                        &local_state,
                        st_expr,
                    )?,
                    e2e_wiring::LocalMirrorFollowerDecision::FallbackToOwner
                ) {
                    return Err(RedDBError::Query(format!(
                        "{}: mirror range `{coll_name}`/{} safe time behind target HLC",
                        e2e_wiring::FOLLOWER_READ_FALLBACK_PREFIX,
                        range.range_id().value()
                    )));
                }
            }
            self.follower_read_metrics.record_local_mirror_read();
        }
        let mirror_rids: Vec<u64> = expected_cuts.iter().map(|c| c.range_id).collect();
        match self.gate_local_causal_read(coll_name, &mirror_rids, false, None)? {
            LocalCausalGateOutcome::ProceedFresh => {}
            LocalCausalGateOutcome::ProceedStale { observed } => {
                self.record_stale_read_freshness(&self.config.node_id, observed.applied_lsn, 0);
            }
            LocalCausalGateOutcome::RouteToOwner => {
                return Err(RedDBError::Query(format!(
                    "{CAUSAL_BOOKMARK_TIMEOUT}: mirror ranges {mirror_rids:?} of `{coll_name}` behind requested causal bookmark"
                )));
            }
        }
        self.check_rows_of_subqueries_are_here(coll_id, parsed_expr.as_ref(), is_copy)?;
        let allowed_ids: BTreeSet<u64> = expected_cuts.iter().map(|c| c.range_id).collect();
        let _guard = LocalExecGuard::enter();
        let source = scatter_shard_field(&shard_col);
        let mut leg_plan = None;
        let mut result = if is_count_star {
            let ordered_spec = self.ordered_partition_spec_for(coll_name);
            let mut mirror_proj_cols: Vec<String> = vec![source.to_string()];
            if let Some(ref pspec) = ordered_spec {
                for pcol in pspec.partition_columns() {
                    if !mirror_proj_cols
                        .iter()
                        .any(|c| c.eq_ignore_ascii_case(pcol))
                    {
                        mirror_proj_cols.push(pcol.to_string());
                    }
                }
            }
            if !has_filter && !Self::collection_requires_client_identity(runtime, coll_name) {
                let mut local_tq = TableQuery::new(coll_name);
                local_tq.select_items = mirror_proj_cols
                    .iter()
                    .map(|c| SelectItem::Expr {
                        expr: Expr::Column {
                            field: reddb_rql::ast::FieldRef::TableColumn {
                                table: coll_name.to_string(),
                                column: c.clone(),
                            },
                            span: reddb_rql::ast::Span::default(),
                        },
                        alias: None,
                    })
                    .collect();
                let mut raw = runtime.execute_prepared_query(sql, QueryExpr::Table(local_tq))?;
                self.filter_result_to_range_ids(
                    &mut raw,
                    coll_id,
                    &shard_col,
                    source,
                    time_bucket_ns,
                    &allowed_ids,
                )?;
                build_count_star_result_with_name(
                    sql,
                    count_star_col,
                    raw.result.records.len() as u64,
                )
            } else if let Some(mut tq) = parsed_tq.clone() {
                let tbl = tq.alias.clone().unwrap_or_else(|| tq.table.clone());
                tq.select_items = mirror_proj_cols
                    .iter()
                    .map(|c| SelectItem::Expr {
                        expr: Expr::Column {
                            field: reddb_rql::ast::FieldRef::TableColumn {
                                table: tbl.clone(),
                                column: c.clone(),
                            },
                            span: reddb_rql::ast::Span::default(),
                        },
                        alias: None,
                    })
                    .collect();
                tq.limit = None;
                tq.offset = None;
                tq.order_by.clear();
                let mut raw = runtime.execute_prepared_query(sql, QueryExpr::Table(tq))?;
                self.filter_result_to_range_ids(
                    &mut raw,
                    coll_id,
                    &shard_col,
                    source,
                    time_bucket_ns,
                    &allowed_ids,
                )?;
                build_count_star_result_with_name(
                    sql,
                    count_star_col,
                    raw.result.records.len() as u64,
                )
            } else {
                return Err(RedDBError::Query(SCATTER_UNAVAILABLE.into()));
            }
        } else if let Some(ref spec) = agg_spec {
            let tq = parsed_tq.as_ref().expect("agg_spec derived from parsed_tq");
            let mut raw_tq = tq.clone();
            raw_tq.select_items = vec![SelectItem::Wildcard];
            raw_tq.group_by.clear();
            raw_tq.group_by_exprs.clear();
            raw_tq.having = None;
            raw_tq.order_by.clear();
            raw_tq.limit = None;
            raw_tq.offset = None;
            let hidden = project_shard_field(&mut raw_tq, source);
            let key = hidden.as_deref().unwrap_or(source);
            let mut raw = runtime.execute_prepared_query(sql, QueryExpr::Table(raw_tq))?;
            self.filter_result_to_range_ids(
                &mut raw,
                coll_id,
                &shard_col,
                key,
                time_bucket_ns,
                &allowed_ids,
            )?;
            let mut partials: BTreeMap<Vec<OrdGroupValue>, Vec<PartialAggState>> = BTreeMap::new();
            for rec in &raw.result.records {
                let mut gk = Vec::with_capacity(spec.group_exprs.len());
                for gexpr in &spec.group_exprs {
                    let val = eval_dist_group_expr_on_record(gexpr, rec)?;
                    gk.push(OrdGroupValue::from_value(val));
                }
                let states = partials.entry(gk).or_insert_with(|| spec.init_states());
                for (idx, item) in spec.items.iter().enumerate() {
                    if let DistAggItem::Agg { kind, arg_col, .. } = item {
                        let val = arg_col.as_deref().and_then(|c| record_get_ci(rec, c));
                        states[idx].accumulate(kind, val)?;
                    }
                }
            }
            encode_partial_agg_result(sql, spec, &partials)
        } else {
            let mut local = parsed_tq.clone();
            let hidden = local
                .as_mut()
                .and_then(|tq| project_shard_field(tq, source));
            let (partition_aliases, added_partition_hidden): (Vec<(String, String)>, Vec<String>) =
                local
                    .as_mut()
                    .map(|tq| {
                        self.project_missing_partition_columns(
                            coll_name,
                            source,
                            hidden.as_deref(),
                            tq,
                        )
                    })
                    .unwrap_or_default();
            leg_plan = local
                .as_mut()
                .map(|tq| plan_and_inject_scatter_sort_keys(tq, true))
                .transpose()?
                .flatten();
            let injected_sort = leg_plan
                .as_ref()
                .is_some_and(|p| !p.hidden_columns.is_empty());
            let key = hidden.as_deref().unwrap_or(source);
            let mut raw = if let Some(mut tq) = local.filter(|q| {
                hidden.is_some()
                    || !added_partition_hidden.is_empty()
                    || injected_sort
                    || q.limit.is_some()
                    || q.offset.is_some()
            }) {
                tq.limit = None;
                tq.offset = None;
                runtime.execute_prepared_query(sql, QueryExpr::Table(tq))?
            } else {
                runtime.execute_query_with_params(sql, params)?
            };
            self.filter_result_to_range_ids_with_aliases(
                &mut raw,
                coll_id,
                &shard_col,
                key,
                time_bucket_ns,
                &allowed_ids,
                &partition_aliases,
            )?;
            if let Some(hidden) = hidden {
                raw.result.columns.retain(|c| c != &hidden);
                for row in &mut raw.result.records {
                    row.remove_column(&hidden);
                }
            }
            for hidden_col in &added_partition_hidden {
                raw.result.columns.retain(|c| c != hidden_col);
                for row in &mut raw.result.records {
                    row.remove_column(hidden_col);
                }
            }
            raw
        };
        if !self.verify_mirror_cuts_now(coll_id, expected_cuts, read_pref) {
            return Err(RedDBError::Query(SCATTER_UNAVAILABLE.into()));
        }
        let leg_system_time = parsed_expr
            .as_ref()
            .and_then(crate::cluster::follower_read::extract_system_time_clause)
            .copied();
        if let Some(ref st_expr) = leg_system_time {
            let peers_map = self.peers.read().clone();
            let reachable_peers = self
                .supervisor
                .recently_seen_peers(Duration::from_millis(self.config.failover_unreachable_ms));
            let ranges: Vec<RangeOwnership> = {
                let catalog = self.catalog.read();
                expected_cuts
                    .iter()
                    .filter_map(|cut| catalog.range(coll_id, RangeId::new(cut.range_id)).cloned())
                    .collect()
            };
            if ranges.len() != expected_cuts.len() {
                return Err(RedDBError::Query(format!(
                    "{}: missing mirror range for `{coll_name}`",
                    e2e_wiring::FOLLOWER_READ_FALLBACK_PREFIX
                )));
            }
            for range in &ranges {
                let owner_id = node_id_from_identity(range.owner());
                let owner_applied_lsn = self
                    .promotion_watermark(range, &owner_id)
                    .map(|(_, lsn)| lsn)
                    .unwrap_or(0);
                let local_state = self.mirror_readiness_for_range(
                    range,
                    &self.config.node_id,
                    owner_applied_lsn,
                    &reachable_peers,
                    &peers_map,
                );
                if matches!(
                    e2e_wiring::evaluate_local_mirror_follower_read(
                        self,
                        coll_id,
                        range,
                        &local_state,
                        st_expr,
                    )?,
                    e2e_wiring::LocalMirrorFollowerDecision::FallbackToOwner
                ) {
                    return Err(RedDBError::Query(format!(
                        "{}: mirror range `{coll_name}`/{} safe time behind target HLC",
                        e2e_wiring::FOLLOWER_READ_FALLBACK_PREFIX,
                        range.range_id().value()
                    )));
                }
            }
            self.follower_read_metrics.record_local_mirror_read();
        }
        self.check_read_generation(coll_name, generation)?;
        if let Some(tq) = &parsed_tq {
            truncate_scatter_leg_to_topk(&mut result, tq, leg_plan.as_ref(), tq.limit);
        }
        Ok(result)
    }
    #[allow(clippy::too_many_arguments)]
    pub(super) fn execute_mirror_scatter_read(
        self: &Arc<Self>,
        coll_id: &CollectionId,
        sql: &str,
        params: &[Value],
        parsed_expr: Option<QueryExpr>,
        is_count_star: bool,
        has_filter: bool,
        limit: Option<u64>,
        local_only: bool,
        read_pref: ClusterReadPreference,
    ) -> RedDBResult<RuntimeQueryResult> {
        let runtime = self.runtime_ref()?;
        let coll_name = coll_id.as_str();
        if local_only {
            let Some(cuts) = current_mirror_scatter_cuts() else {
                return Err(RedDBError::Query(SCATTER_UNAVAILABLE.into()));
            };
            return self.execute_local_mirror_leg(
                coll_id,
                &cuts,
                sql,
                params,
                parsed_expr,
                is_count_star,
                has_filter,
                read_pref,
            );
        }
        if let Some(isolation) = self.active_cluster_snapshot_isolation(runtime) {
            let connection_id = crate::runtime::execution_context::current_connection_id();
            return Err(self.reject_cluster_snapshot_read(connection_id, isolation, coll_name));
        }
        let parsed_tq = match &parsed_expr {
            Some(QueryExpr::Table(tq)) => Some(tq.clone()),
            _ => None,
        };
        let count_star_col = count_star_output_name(parsed_tq.as_ref());
        let agg_spec = if is_count_star {
            None
        } else if let Some(ref tq) = parsed_tq {
            match plan_distributed_agg(tq) {
                DistributedAggPlan::NotAggregate => None,
                DistributedAggPlan::Supported(spec) => Some(spec),
                DistributedAggPlan::InvalidQuery(reason) => {
                    return Err(RedDBError::Query(reason));
                }
                DistributedAggPlan::Unsupported(reason) => {
                    return Err(RedDBError::InvalidOperation(reason));
                }
            }
        } else {
            None
        };
        let pruned_decision = self.plan_pruned_scatter_targets(coll_id, parsed_tq.as_ref());
        let is_pruned = pruned_decision.as_ref().is_some_and(|d| d.is_pruned);
        let trace_kind = match pruned_decision.as_ref() {
            Some(d) if d.is_pruned && d.is_point_like => {
                crate::cluster::range_trace::RangeTouchKind::PointRead
            }
            Some(d) if d.is_pruned => crate::cluster::range_trace::RangeTouchKind::PrunedScan,
            _ => crate::cluster::range_trace::RangeTouchKind::ScatterRead,
        };
        if pruned_decision
            .as_ref()
            .is_some_and(|d| d.is_pruned && d.target_range_ids.is_empty())
        {
            self.emit_multi_range_trace(coll_id, &[], trace_kind);
            if is_count_star {
                return Ok(build_count_star_result_with_name(sql, count_star_col, 0));
            }
            if let Some(ref spec) = agg_spec {
                let empty_leg = encode_partial_agg_result(sql, spec, &BTreeMap::new());
                return merge_partial_agg_results(sql, spec, vec![empty_leg]);
            }
            return Ok(RuntimeQueryResult {
                query: sql.to_string(),
                mode: QueryMode::Sql,
                statement: "table",
                engine: "cluster-pruned",
                result: UnifiedResult::empty(),
                affected_rows: 0,
                statement_type: "select",
                bookmark: None,
                notice: None,
            });
        }
        let sort_plan = if is_count_star || agg_spec.is_some() {
            None
        } else if let Some(ref tq) = parsed_tq {
            let mut tmp = tq.clone();
            plan_and_inject_scatter_sort_keys(&mut tmp, false)?
        } else {
            None
        };
        let causal_req = parse_causal_read_requirement()?;
        let allow_partial = current_allow_partial_regions();
        let peers_map = self.peers.read().clone();
        let reachable_peers = self
            .supervisor
            .recently_seen_peers(Duration::from_millis(self.config.failover_unreachable_ms));
        let (
            catalog_version,
            is_ordered_collection,
            expected_all,
            expected_full_cut,
            local_mirror_cuts,
            remote_mirrors,
            mut omitted_partitions,
            mirror_meta,
            consulted_trace_entries,
        ): (
            u64,
            bool,
            BTreeSet<u64>,
            Vec<LegRangeCut>,
            Vec<LegRangeCut>,
            Vec<(String, Vec<LegRangeCut>, Vec<RangeOwnership>)>,
            Vec<OmittedPartition>,
            BTreeMap<String, (u64, u64)>,
            Vec<(u64, String, u64)>,
        ) = {
            let catalog = self.catalog.read();
            let catalog_version = catalog.topology_snapshot().version().value();
            let ordered = catalog.shard_key_mode(coll_id) == Some(ShardKeyMode::Ordered);
            let mut all_ids = BTreeSet::new();
            let mut full_cut = Vec::new();
            let mut local_cuts = Vec::new();
            let mut by_mirror: BTreeMap<String, (Vec<LegRangeCut>, Vec<RangeOwnership>)> =
                BTreeMap::new();
            let mut omitted = Vec::new();
            let mut meta: BTreeMap<String, (u64, u64)> = BTreeMap::new();
            let mut trace_entries = Vec::new();
            for range in catalog.ranges_for(coll_id) {
                if let Some(ref decision) = pruned_decision {
                    if decision.is_pruned
                        && !decision
                            .target_range_ids
                            .contains(&range.range_id().value())
                    {
                        continue;
                    }
                }
                let cut = LegRangeCut::from_range(range);
                all_ids.insert(cut.range_id);
                full_cut.push(cut);
                let owner_id = node_id_from_identity(range.owner());
                let owner_applied_lsn = self
                    .promotion_watermark(range, &owner_id)
                    .map(|(_, lsn)| lsn)
                    .unwrap_or(0);
                let mut eligible: Vec<ClusterTopologyMirror> = range
                    .hot_mirror_replicas()
                    .iter()
                    .map(node_id_from_identity)
                    .filter(|mid| mid != &owner_id)
                    .map(|mid| {
                        self.mirror_readiness_for_range(
                            range,
                            &mid,
                            owner_applied_lsn,
                            &reachable_peers,
                            &peers_map,
                        )
                    })
                    .filter(|state| Self::mirror_eligible_for_preference(state, read_pref))
                    .collect();
                if eligible.is_empty() {
                    if allow_partial {
                        omitted.push(OmittedPartition {
                            collection: coll_name.to_string(),
                            range_id: cut.range_id,
                            region: self.node_region_label(&owner_id),
                            reason: "no healthy hot-mirror replica within read preference budget"
                                .to_string(),
                        });
                        continue;
                    }
                    return Err(RedDBError::Query(format!(
                        "no healthy hot-mirror replica within read preference budget for {}/{}",
                        coll_name, cut.range_id
                    )));
                }
                if let Some(local_state) =
                    eligible.iter().find(|m| m.node_id == self.config.node_id)
                {
                    let entry = meta.entry(self.config.node_id.clone()).or_insert((0, 0));
                    entry.0 = entry.0.max(local_state.applied_lsn);
                    entry.1 = entry.1.max(local_state.lag_ms);
                    local_cuts.push(cut);
                    trace_entries.push((cut.range_id, self.config.node_id.clone(), cut.epoch));
                } else {
                    eligible.sort_unstable_by(cmp_mirror_by_lag_and_node_id);
                    let pick = usize::try_from(cut.range_id).unwrap_or(0) % eligible.len();
                    let chosen = &eligible[pick];
                    let entry = meta.entry(chosen.node_id.clone()).or_insert((0, 0));
                    entry.0 = entry.0.max(chosen.applied_lsn);
                    entry.1 = entry.1.max(chosen.lag_ms);
                    trace_entries.push((cut.range_id, chosen.node_id.clone(), cut.epoch));
                    let mirror_entry = by_mirror.entry(chosen.node_id.clone()).or_default();
                    mirror_entry.0.push(cut);
                    if is_pruned || ordered {
                        mirror_entry.1.push(range.clone());
                    }
                }
            }
            full_cut.sort_unstable();
            local_cuts.sort_unstable();
            for (cuts, _) in by_mirror.values_mut() {
                cuts.sort_unstable();
            }
            (
                catalog_version,
                ordered,
                all_ids,
                full_cut,
                local_cuts,
                by_mirror
                    .into_iter()
                    .map(|(mirror, (cuts, ranges))| (mirror, cuts, ranges))
                    .collect(),
                omitted,
                meta,
                trace_entries,
            )
        };
        let cut_valid = if is_pruned || is_ordered_collection {
            !expected_full_cut.is_empty() && expected_full_cut.iter().all(|c| c.epoch > 0)
        } else {
            collection_cut_is_complete(&expected_full_cut)
        };
        if !cut_valid {
            return Err(RedDBError::Query(SCATTER_UNAVAILABLE.into()));
        }
        if local_mirror_cuts.is_empty() && remote_mirrors.is_empty() {
            return Err(RedDBError::Query(SCATTER_UNAVAILABLE.into()));
        }
        if !remote_mirrors.is_empty()
            && crate::runtime::execution_context::current_auth_identity().is_some()
            && Self::collection_requires_client_identity(runtime, coll_name)
            && !self.can_forward_client_identity()
        {
            return Err(RedDBError::Query(format!(
                "authenticated query on protected collection '{coll_name}' must target locally owned ranges"
            )));
        }
        let params_json = encode_values_json(params)?;
        let mut fwd_snap = self.capture_forwarded_identity_snapshot();
        let (pref_str, max_lag_ms) = read_pref.as_proto();
        fwd_snap.read_only = true;
        fwd_snap.read_preference = pref_str.to_string();
        fwd_snap.max_lag_ms = max_lag_ms;
        enum MirrorRemoteOutcome {
            Served {
                mirror_id: String,
                reply: ClusterForwardReply,
                cuts: Vec<LegRangeCut>,
            },
            Unavailable {
                mirror_id: String,
                cuts: Vec<LegRangeCut>,
                reason: String,
            },
        }
        let local_expected: Vec<u64> = local_mirror_cuts.iter().map(|c| c.range_id).collect();
        let should_reroute_owner = |err: &RedDBError| {
            is_causal_timeout_error(err)
                && causal_req
                    .as_ref()
                    .is_some_and(|req| req.fallback == CausalFallbackMode::RouteOwner)
        };
        let (local_result, local_failed_reason, served_remote_pairs, unavailable_remotes) =
            if remote_mirrors.is_empty() {
                match self.execute_local_mirror_leg(
                    coll_id,
                    &local_mirror_cuts,
                    sql,
                    params,
                    parsed_expr.clone(),
                    is_count_star,
                    has_filter,
                    read_pref,
                ) {
                    Ok(res) => {
                        self.local_handled_requests_total
                            .fetch_add(1, Ordering::Relaxed);
                        (Some(res), None, Vec::new(), Vec::new())
                    }
                    Err(err) if should_reroute_owner(&err) => {
                        let _owner_guard = ClusterReadContextGuard::enter(
                            ClusterReadPreference::OwnerStrong,
                            true,
                        );
                        return self.execute_scatter_read(
                            coll_id,
                            sql,
                            params,
                            parsed_expr,
                            is_count_star,
                            has_filter,
                            limit,
                            false,
                        );
                    }
                    Err(err) => return Err(err),
                }
            } else {
                let timeout = Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS);
                let block_res = self.block_on_cluster(async {
                    let mut set = JoinSet::new();
                    for (mirror_id, expected_cuts, mirror_ranges) in remote_mirrors {
                        let coord = Arc::clone(self);
                        let sql_owned = sql.to_string();
                        let params_owned = params_json.clone();
                        let coll = coll_id.clone();
                        let cut_envelope = if is_pruned || is_ordered_collection {
                            encode_leg_cut_v2(coll.as_str(), &mirror_id, is_pruned, &mirror_ranges)
                                .map_err(RedDBError::Internal)?
                        } else {
                            encode_leg_cut_v1("", coll.as_str(), &mirror_id, &expected_cuts)
                        };
                        let (exp_rid, exp_epoch) = if expected_cuts.len() == 1 {
                            (expected_cuts[0].range_id, expected_cuts[0].epoch)
                        } else {
                            (0, 0)
                        };
                        let snap_owned = fwd_snap.clone();
                        set.spawn(async move {
                            let Some(peer) = coord.peer_info(&mirror_id) else {
                                if allow_partial {
                                    return Ok::<_, RedDBError>(MirrorRemoteOutcome::Unavailable {
                                        reason: format!(
                                            "unknown hot-mirror scatter peer `{mirror_id}`"
                                        ),
                                        mirror_id,
                                        cuts: expected_cuts,
                                    });
                                }
                                return Err(RedDBError::Internal(format!(
                                    "unknown hot-mirror scatter peer `{mirror_id}`"
                                )));
                            };
                            let mut fwd_req = ClusterForwardRequest {
                                sql: sql_owned,
                                params_json: params_owned,
                                commit_policy: cut_envelope,
                                hop: 1,
                                collection: coll.as_str().to_string(),
                                expected_range_id: exp_rid,
                                expected_epoch: exp_epoch,
                                local_only: true,
                                ..Default::default()
                            };
                            snap_owned.apply_to(&mut fwd_req);
                            coord
                                .forwarded_requests_total
                                .fetch_add(1, Ordering::Relaxed);
                            let mut reply = match coord
                                .supervisor
                                .send_forward_query_rpc(&peer.grpc_addr, fwd_req, timeout)
                                .await
                            {
                                Ok(reply) => reply,
                                Err(err) if allow_partial => {
                                    return Ok(MirrorRemoteOutcome::Unavailable {
                                        mirror_id,
                                        cuts: expected_cuts,
                                        reason: err.to_string(),
                                    });
                                }
                                Err(err) => {
                                    return Err(RedDBError::Query(format!(
                                        "{SCATTER_UNAVAILABLE}: hot-mirror scatter leg on `{mirror_id}` failed: {err}"
                                    )));
                                }
                            };
                            if !reply.ok {
                                if allow_partial && is_partial_omittable_reply_error(&reply.error) {
                                    return Ok(MirrorRemoteOutcome::Unavailable {
                                        mirror_id,
                                        cuts: expected_cuts,
                                        reason: reply.error,
                                    });
                                }
                                if reply.error.starts_with("MOVED ") {
                                    return Err(RedDBError::Query(SCATTER_UNAVAILABLE.into()));
                                }
                                return Err(RedDBError::Query(reply.error));
                            }
                            let mut served = reply.served_ranges.clone();
                            served.sort_unstable();
                            let expected_rids: Vec<u64> =
                                expected_cuts.iter().map(|c| c.range_id).collect();
                            let verified_inner = decode_leg_served_v1(&reply.bookmark)
                                .ok()
                                .filter(|(c, o, cuts, _)| {
                                    c == coll.as_str()
                                        && o == &mirror_id
                                        && cuts == &expected_cuts
                                })
                                .map(|(_, _, _, inner)| inner);
                            let Some(inner_bookmark) = verified_inner else {
                                if allow_partial {
                                    return Ok(MirrorRemoteOutcome::Unavailable {
                                        mirror_id,
                                        cuts: expected_cuts,
                                        reason: SCATTER_UNAVAILABLE.to_string(),
                                    });
                                }
                                return Err(RedDBError::Query(SCATTER_UNAVAILABLE.into()));
                            };
                            if served != expected_rids {
                                if allow_partial {
                                    return Ok(MirrorRemoteOutcome::Unavailable {
                                        mirror_id,
                                        cuts: expected_cuts,
                                        reason: SCATTER_UNAVAILABLE.to_string(),
                                    });
                                }
                                return Err(RedDBError::Query(SCATTER_UNAVAILABLE.into()));
                            }
                            reply.bookmark = inner_bookmark;
                            Ok::<_, RedDBError>(MirrorRemoteOutcome::Served {
                                mirror_id,
                                reply,
                                cuts: expected_cuts,
                            })
                        });
                    }
                    let (loc, loc_failed) = if local_mirror_cuts.is_empty() {
                        (None, None)
                    } else {
                        match self.execute_local_mirror_leg(
                            coll_id,
                            &local_mirror_cuts,
                            sql,
                            params,
                            parsed_expr.clone(),
                            is_count_star,
                            has_filter,
                            read_pref,
                        ) {
                            Ok(res) => (Some(res), None),
                            Err(RedDBError::Query(msg))
                                if allow_partial && is_partial_omittable_reply_error(&msg) =>
                            {
                                (None, Some(msg))
                            }
                            Err(err) => {
                                set.shutdown().await;
                                return Err(err);
                            }
                        }
                    };
                    let mut served = Vec::new();
                    let mut failed = Vec::new();
                    while let Some(joined) = set.join_next().await {
                        let outcome = joined.map_err(|e| RedDBError::Internal(e.to_string()))??;
                        match outcome {
                            MirrorRemoteOutcome::Served {
                                mirror_id,
                                reply,
                                cuts,
                            } => served.push((mirror_id, reply, cuts)),
                            MirrorRemoteOutcome::Unavailable {
                                mirror_id,
                                cuts,
                                reason,
                            } => failed.push((mirror_id, cuts, reason)),
                        }
                    }
                    Ok::<_, RedDBError>((loc, loc_failed, served, failed))
                })?;
                match block_res {
                    Ok(tuple) => tuple,
                    Err(err) if should_reroute_owner(&err) => {
                        let _owner_guard = ClusterReadContextGuard::enter(
                            ClusterReadPreference::OwnerStrong,
                            true,
                        );
                        return self.execute_scatter_read(
                            coll_id,
                            sql,
                            params,
                            parsed_expr,
                            is_count_star,
                            has_filter,
                            limit,
                            false,
                        );
                    }
                    Err(err) => return Err(err),
                }
            };
        let mut combined_cuts: Vec<LegRangeCut> = if local_result.is_some() {
            local_mirror_cuts.clone()
        } else {
            Vec::new()
        };
        let mut remote_replies = Vec::with_capacity(served_remote_pairs.len());
        if allow_partial {
            let local_ok = local_result.is_some() && !local_mirror_cuts.is_empty();
            let succeeded_legs = usize::from(local_ok) + served_remote_pairs.len();
            if succeeded_legs == 0 {
                return Err(RedDBError::Query(SCATTER_UNAVAILABLE.into()));
            }
            let mut regions: BTreeMap<String, RegionFreshnessStatus> = BTreeMap::new();
            let mut record_present =
                |region: String, applied_lsn: u64, lag_ms: u64| match regions.get_mut(&region) {
                    Some(RegionFreshnessStatus::Present {
                        applied_lsn: existing_lsn,
                        lag_ms: existing_lag,
                        ..
                    }) => {
                        *existing_lsn = (*existing_lsn).max(applied_lsn);
                        *existing_lag = (*existing_lag).max(lag_ms);
                    }
                    _ => {
                        regions.insert(
                            region,
                            RegionFreshnessStatus::Present {
                                applied_lsn,
                                lag_ms,
                                max_event_ts_ns: None,
                            },
                        );
                    }
                };
            if local_ok {
                let (applied_lsn, lag_ms) = mirror_meta
                    .get(&self.config.node_id)
                    .copied()
                    .unwrap_or((0, 0));
                record_present(
                    self.node_region_label(&self.config.node_id),
                    applied_lsn,
                    lag_ms,
                );
            } else if !local_mirror_cuts.is_empty() {
                let region = self.node_region_label(&self.config.node_id);
                let reason = local_failed_reason.unwrap_or_else(|| SCATTER_UNAVAILABLE.to_string());
                for cut in &local_mirror_cuts {
                    omitted_partitions.push(OmittedPartition {
                        collection: coll_name.to_string(),
                        range_id: cut.range_id,
                        region: region.clone(),
                        reason: reason.clone(),
                    });
                }
            }
            for (mirror_id, reply, cuts) in served_remote_pairs {
                let (applied_lsn, lag_ms) = mirror_meta.get(&mirror_id).copied().unwrap_or((0, 0));
                record_present(self.node_region_label(&mirror_id), applied_lsn, lag_ms);
                combined_cuts.extend(cuts);
                remote_replies.push(reply);
            }
            for (mirror_id, cuts, reason) in unavailable_remotes {
                let region = self.node_region_label(&mirror_id);
                for cut in cuts {
                    omitted_partitions.push(OmittedPartition {
                        collection: coll_name.to_string(),
                        range_id: cut.range_id,
                        region: region.clone(),
                        reason: reason.clone(),
                    });
                }
            }
            let report =
                build_scatter_report(true, catalog_version, regions, omitted_partitions)
                    .map_err(|err| RedDBError::Query(format!("{SCATTER_UNAVAILABLE}: {err}")))?;
            crate::server::query_envelope::record_query_freshness(report);
        } else {
            for (_, reply, cuts) in served_remote_pairs {
                combined_cuts.extend(cuts);
                remote_replies.push(reply);
            }
            combined_cuts.sort_unstable();
            let remote_served_refs: Vec<&[u64]> = remote_replies
                .iter()
                .map(|r| r.served_ranges.as_slice())
                .collect();
            if combined_cuts != expected_full_cut
                || !scatter_partition_is_exact(&local_expected, &remote_served_refs, &expected_all)
            {
                return Err(RedDBError::Query(SCATTER_UNAVAILABLE.into()));
            }
        }
        self.emit_multi_range_trace(coll_id, &consulted_trace_entries, trace_kind);
        let local_result = match local_result {
            Some(result) => result,
            None => decode_forward_reply_to_runtime_result(
                sql,
                remote_replies
                    .pop()
                    .ok_or_else(|| RedDBError::Query(SCATTER_UNAVAILABLE.into()))?,
            )?,
        };
        if is_count_star {
            let mut total = checked_count_star(&local_result)?;
            for reply in remote_replies {
                let leg = decode_forward_reply_to_runtime_result(sql, reply)?;
                total = total
                    .checked_add(checked_count_star(&leg)?)
                    .filter(|n| i64::try_from(*n).is_ok())
                    .ok_or_else(|| RedDBError::Query(SCATTER_UNAVAILABLE.into()))?;
            }
            let mut merged = build_count_star_result_with_name(sql, count_star_col, total);
            if let Some(ref tq) = parsed_tq {
                apply_scatter_order_offset_limit(
                    &mut merged.result.records,
                    &tq.order_by,
                    tq.offset,
                    limit,
                );
            } else if let Some(lim) = limit {
                merged
                    .result
                    .records
                    .truncate(usize::try_from(lim).unwrap_or(usize::MAX));
            }
            merged.result.pre_serialized_json = None;
            return Ok(merged);
        }
        if let Some(ref spec) = agg_spec {
            let mut legs = Vec::with_capacity(1 + remote_replies.len());
            legs.push(local_result);
            for reply in remote_replies {
                legs.push(decode_forward_reply_to_runtime_result(sql, reply)?);
            }
            return merge_partial_agg_results(sql, spec, legs);
        }
        let mut merged = local_result;
        for reply in remote_replies {
            let leg = decode_forward_reply_to_runtime_result(sql, reply)?;
            add_columns(&mut merged.result.columns, leg.result.columns);
            merged.result.records.extend(leg.result.records);
        }
        if let Some(ref tq) = parsed_tq {
            apply_scatter_order_offset_limit_planned(
                &mut merged.result.records,
                sort_plan.as_ref(),
                &tq.order_by,
                tq.offset,
                limit,
            );
        } else if let Some(lim) = limit {
            merged
                .result
                .records
                .truncate(usize::try_from(lim).unwrap_or(usize::MAX));
        }
        strip_hidden_scatter_sort_columns(&mut merged, sort_plan.as_ref());
        merged.result.pre_serialized_json = None;
        Ok(merged)
    }
    pub(super) fn filter_vector_result_to_range_ids(
        &self,
        runtime: &RedDBRuntime,
        result: &mut RuntimeQueryResult,
        coll_id: &CollectionId,
        shard_col: &str,
        time_bucket_ns: Option<u64>,
        allowed_range_ids: &BTreeSet<u64>,
    ) -> RedDBResult<()> {
        let db = runtime.db();
        let store = db.store();
        let catalog = self.catalog.read();
        let optional_content = shard_col == "content"
            && db
                .collection_contract_arc(coll_id.as_str())
                .is_some_and(|c| c.declared_model == crate::catalog::CollectionModel::Vector);
        let key_field = scatter_shard_field(shard_col);
        result.result.records.retain(|rec| {
            let key_bytes = vector_record_identity_key(rec)
                .and_then(|raw_id| {
                    store
                        .try_get(coll_id.as_str(), EntityId::new(raw_id), usize::MAX)
                        .ok()
                        .flatten()
                })
                .and_then(|entity| {
                    extract_entity_shard_key_for_collection(&entity, shard_col, time_bucket_ns)
                })
                .or_else(|| {
                    rec.get(key_field)
                        .or_else(|| record_get_ci(rec, shard_col))
                        .or(optional_content.then_some(&Value::Null))
                        .map(|val| {
                            if shard_col == DOCUMENT_SHARD_COLUMN {
                                native_document_key(val)
                            } else {
                                value_to_shard_key_bytes_bucketed(val, time_bucket_ns)
                            }
                        })
                });
            let Some(key_bytes) = key_bytes else {
                return false;
            };
            catalog
                .route_shard_key(coll_id, &key_bytes)
                .is_some_and(|r| allowed_range_ids.contains(&r.range_id().value()))
        });
        result.result.pre_serialized_json = None;
        Ok(())
    }
    #[allow(clippy::too_many_arguments)]
    pub(super) fn execute_local_vector_leg(
        &self,
        coll_id: &CollectionId,
        assigned_cuts: &[LegRangeCut],
        total_collection_ranges: usize,
        sql: &str,
        params: &[Value],
        parsed_expr: Option<QueryExpr>,
        k: usize,
        is_hybrid: bool,
        is_mirror: bool,
        read_pref: ClusterReadPreference,
    ) -> RedDBResult<RuntimeQueryResult> {
        let runtime = self.runtime_ref()?;
        let coll_name = coll_id.as_str();
        let shard_col = self.shard_column_for(coll_name);
        let time_bucket_ns = self.time_bucket_ns_for(coll_name);
        let generation = self.collection_read_generation(coll_name);
        if is_mirror {
            if !self.verify_mirror_cuts_now(coll_id, assigned_cuts, read_pref) {
                return Err(RedDBError::Query(SCATTER_UNAVAILABLE.into()));
            }
        } else if self.owned_range_cuts_now(coll_id) != assigned_cuts
            || assigned_cuts
                .iter()
                .any(|c| self.range_install_incomplete(coll_name, c.range_id))
        {
            return Err(RedDBError::Query(SCATTER_UNAVAILABLE.into()));
        }
        if let Some(QueryExpr::Hybrid(ref hq)) = parsed_expr {
            let mut other_tables = crate::runtime::impl_core::collect_table_refs(&hq.structured);
            other_tables.retain(|t| t != coll_name);
            if !other_tables.is_empty() {
                self.check_every_row_is_here(&other_tables)?;
            }
        }
        let leg_rids: Vec<u64> = assigned_cuts.iter().map(|c| c.range_id).collect();
        match self.gate_local_causal_read(
            coll_name,
            &leg_rids,
            true,
            (!is_mirror).then_some(self.config.node_id.as_str()),
        )? {
            LocalCausalGateOutcome::ProceedFresh => {}
            LocalCausalGateOutcome::ProceedStale { observed } => {
                self.record_stale_read_freshness(&self.config.node_id, observed.applied_lsn, 0);
            }
            LocalCausalGateOutcome::RouteToOwner => {
                return Err(RedDBError::Query(format!(
                    "{CAUSAL_BOOKMARK_TIMEOUT}: {} ranges {leg_rids:?} of `{coll_name}` index behind requested causal bookmark",
                    if is_mirror { "mirror" } else { "owner" }
                )));
            }
        }
        let covers_all_ranges = assigned_cuts.len() >= total_collection_ranges.max(1);
        let adjusted_expr = if covers_all_ranges {
            parsed_expr
        } else {
            let overfetch_k = k
                .max(1)
                .saturating_mul(total_collection_ranges.max(1))
                .max(k.saturating_add(64));
            parsed_expr.map(|expr| match expr {
                QueryExpr::Vector(mut vq) => {
                    vq.k = vq.k.max(overfetch_k);
                    QueryExpr::Vector(vq)
                }
                QueryExpr::Hybrid(mut hq) => {
                    hq.vector.k = hq.vector.k.max(overfetch_k);
                    hq.limit = None;
                    QueryExpr::Hybrid(hq)
                }
                other => other,
            })
        };
        let mut result = {
            let _guard = LocalExecGuard::enter();
            match adjusted_expr {
                Some(expr) => runtime.execute_prepared_query(sql, expr)?,
                None => runtime.execute_query_with_params(sql, params)?,
            }
        };
        if !covers_all_ranges {
            let allowed_ids: BTreeSet<u64> = assigned_cuts.iter().map(|c| c.range_id).collect();
            self.filter_vector_result_to_range_ids(
                runtime,
                &mut result,
                coll_id,
                &shard_col,
                time_bucket_ns,
                &allowed_ids,
            )?;
            result.result.records.sort_by(compare_vector_ranked_records);
            result.result.records.truncate(k.max(1));
        }
        if is_mirror {
            if !self.verify_mirror_cuts_now(coll_id, assigned_cuts, read_pref) {
                return Err(RedDBError::Query(SCATTER_UNAVAILABLE.into()));
            }
        } else if self.owned_range_cuts_now(coll_id) != assigned_cuts
            || assigned_cuts
                .iter()
                .any(|c| self.range_install_incomplete(coll_name, c.range_id))
        {
            return Err(RedDBError::Query(SCATTER_UNAVAILABLE.into()));
        }
        self.check_read_generation(coll_name, generation)?;
        result.statement = if is_hybrid { "hybrid" } else { "vector" };
        result.statement_type = "select";
        result.result.pre_serialized_json = None;
        Ok(result)
    }
    #[allow(clippy::too_many_arguments)]
    pub(super) fn execute_vector_search(
        self: &Arc<Self>,
        coll_id: &CollectionId,
        sql: &str,
        params: &[Value],
        parsed_expr: Option<QueryExpr>,
        k: usize,
        is_hybrid: bool,
        local_only: bool,
        read_pref: ClusterReadPreference,
    ) -> RedDBResult<RuntimeQueryResult> {
        let runtime = self.runtime_ref()?;
        let coll_name = coll_id.as_str();
        let total_collection_ranges = self.catalog.read().ranges_for(coll_id).count();
        if local_only {
            if read_pref.uses_mirrors() {
                let Some(cuts) = current_mirror_scatter_cuts() else {
                    return Err(RedDBError::Query(SCATTER_UNAVAILABLE.into()));
                };
                return self.execute_local_vector_leg(
                    coll_id,
                    &cuts,
                    total_collection_ranges,
                    sql,
                    params,
                    parsed_expr,
                    k,
                    is_hybrid,
                    true,
                    read_pref,
                );
            }
            let owned_cuts = self.owned_range_cuts_now(coll_id);
            return self.execute_local_vector_leg(
                coll_id,
                &owned_cuts,
                total_collection_ranges,
                sql,
                params,
                parsed_expr,
                k,
                is_hybrid,
                false,
                read_pref,
            );
        }
        let causal_req = parse_causal_read_requirement()?;
        let allow_partial = current_allow_partial_regions();
        let params_json = encode_values_json(params)?;
        if read_pref.uses_mirrors() {
            let peers_map = self.peers.read().clone();
            let reachable_peers = self
                .supervisor
                .recently_seen_peers(Duration::from_millis(self.config.failover_unreachable_ms));
            let (
                catalog_version,
                expected_all,
                expected_full_cut,
                local_mirror_cuts,
                remote_mirrors,
                mut omitted_partitions,
                mirror_meta,
            ) = {
                let catalog = self.catalog.read();
                let catalog_version = catalog.topology_snapshot().version().value();
                let mut all_ids = BTreeSet::new();
                let mut full_cut = Vec::new();
                let mut local_cuts = Vec::new();
                let mut by_mirror: BTreeMap<String, Vec<LegRangeCut>> = BTreeMap::new();
                let mut omitted = Vec::new();
                let mut meta: BTreeMap<String, (u64, u64)> = BTreeMap::new();
                for range in catalog.ranges_for(coll_id) {
                    let cut = LegRangeCut::from_range(range);
                    all_ids.insert(cut.range_id);
                    full_cut.push(cut);
                    let owner_id = node_id_from_identity(range.owner());
                    let owner_applied_lsn = self
                        .promotion_watermark(range, &owner_id)
                        .map(|(_, lsn)| lsn)
                        .unwrap_or(0);
                    let mut eligible: Vec<ClusterTopologyMirror> = range
                        .hot_mirror_replicas()
                        .iter()
                        .map(node_id_from_identity)
                        .filter(|mid| mid != &owner_id)
                        .map(|mid| {
                            self.mirror_readiness_for_range(
                                range,
                                &mid,
                                owner_applied_lsn,
                                &reachable_peers,
                                &peers_map,
                            )
                        })
                        .filter(|state| Self::mirror_eligible_for_preference(state, read_pref))
                        .collect();
                    if eligible.is_empty() {
                        if allow_partial {
                            omitted.push(OmittedPartition {
                                collection: coll_name.to_string(),
                                range_id: cut.range_id,
                                region: self.node_region_label(&owner_id),
                                reason:
                                    "no healthy hot-mirror replica within read preference budget"
                                        .to_string(),
                            });
                            continue;
                        }
                        return Err(RedDBError::Query(format!(
                            "no healthy hot-mirror replica within read preference budget for {}/{}",
                            coll_name, cut.range_id
                        )));
                    }
                    if let Some(local_state) =
                        eligible.iter().find(|m| m.node_id == self.config.node_id)
                    {
                        let entry = meta.entry(self.config.node_id.clone()).or_insert((0, 0));
                        entry.0 = entry.0.max(local_state.applied_lsn);
                        entry.1 = entry.1.max(local_state.lag_ms);
                        local_cuts.push(cut);
                    } else {
                        eligible.sort_unstable_by(cmp_mirror_by_lag_and_node_id);
                        let pick = usize::try_from(cut.range_id).unwrap_or(0) % eligible.len();
                        let chosen = &eligible[pick];
                        let entry = meta.entry(chosen.node_id.clone()).or_insert((0, 0));
                        entry.0 = entry.0.max(chosen.applied_lsn);
                        entry.1 = entry.1.max(chosen.lag_ms);
                        by_mirror
                            .entry(chosen.node_id.clone())
                            .or_default()
                            .push(cut);
                    }
                }
                full_cut.sort_unstable();
                local_cuts.sort_unstable();
                for cuts in by_mirror.values_mut() {
                    cuts.sort_unstable();
                }
                let remotes: Vec<(String, Vec<LegRangeCut>)> = by_mirror.into_iter().collect();
                (
                    catalog_version,
                    all_ids,
                    full_cut,
                    local_cuts,
                    remotes,
                    omitted,
                    meta,
                )
            };
            if !collection_cut_is_complete(&expected_full_cut)
                || (local_mirror_cuts.is_empty() && remote_mirrors.is_empty())
            {
                return Err(RedDBError::Query(SCATTER_UNAVAILABLE.into()));
            }
            if !remote_mirrors.is_empty()
                && crate::runtime::execution_context::current_auth_identity().is_some()
                && Self::collection_requires_client_identity(runtime, coll_name)
                && !self.can_forward_client_identity()
            {
                return Err(RedDBError::Query(format!(
                    "authenticated query on protected collection '{coll_name}' must target locally owned ranges"
                )));
            }
            let mut fwd_snap = self.capture_forwarded_identity_snapshot();
            let (pref_str, max_lag_ms) = read_pref.as_proto();
            fwd_snap.read_only = true;
            fwd_snap.read_preference = pref_str.to_string();
            fwd_snap.max_lag_ms = max_lag_ms;
            let should_reroute_owner = |err: &RedDBError| {
                is_causal_timeout_error(err)
                    && causal_req
                        .as_ref()
                        .is_some_and(|req| req.fallback == CausalFallbackMode::RouteOwner)
            };
            enum VectorMirrorRemoteOutcome {
                Served {
                    mirror_id: String,
                    reply: ClusterForwardReply,
                    cuts: Vec<LegRangeCut>,
                },
                Unavailable {
                    mirror_id: String,
                    cuts: Vec<LegRangeCut>,
                    reason: String,
                },
            }
            let mirror_exec = self.block_on_cluster(async {
                let mut set = JoinSet::new();
                let timeout = Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS);
                for (mirror_id, expected_cuts) in remote_mirrors {
                    let coord = Arc::clone(self);
                    let sql_owned = sql.to_string();
                    let params_owned = params_json.clone();
                    let coll = coll_id.clone();
                    let cut_envelope =
                        encode_leg_cut_v1("", coll.as_str(), &mirror_id, &expected_cuts);
                    let (exp_rid, exp_epoch) = if expected_cuts.len() == 1 {
                        (expected_cuts[0].range_id, expected_cuts[0].epoch)
                    } else {
                        (0, 0)
                    };
                    let snap_owned = fwd_snap.clone();
                    set.spawn(async move {
                        let Some(peer) = coord.peer_info(&mirror_id) else {
                            if allow_partial {
                                return Ok::<_, RedDBError>(VectorMirrorRemoteOutcome::Unavailable {
                                    reason: format!(
                                        "unknown hot-mirror vector peer `{mirror_id}`"
                                    ),
                                    mirror_id,
                                    cuts: expected_cuts,
                                });
                            }
                            return Err(RedDBError::Internal(format!(
                                "unknown hot-mirror vector peer `{mirror_id}`"
                            )));
                        };
                        let mut fwd_req = ClusterForwardRequest {
                            sql: sql_owned,
                            params_json: params_owned,
                            commit_policy: cut_envelope,
                            hop: 1,
                            collection: coll.as_str().to_string(),
                            expected_range_id: exp_rid,
                            expected_epoch: exp_epoch,
                            local_only: true,
                            ..Default::default()
                        };
                        snap_owned.apply_to(&mut fwd_req);
                        coord
                            .forwarded_requests_total
                            .fetch_add(1, Ordering::Relaxed);
                        let mut reply = match coord
                            .supervisor
                            .send_forward_query_rpc(&peer.grpc_addr, fwd_req, timeout)
                            .await
                        {
                            Ok(reply) => reply,
                            Err(err) if allow_partial => {
                                return Ok(VectorMirrorRemoteOutcome::Unavailable {
                                    mirror_id,
                                    cuts: expected_cuts,
                                    reason: err.to_string(),
                                });
                            }
                            Err(err) => {
                                return Err(RedDBError::Query(format!(
                                    "{SCATTER_UNAVAILABLE}: hot-mirror vector leg on `{mirror_id}` failed: {err}"
                                )));
                            }
                        };
                        if !reply.ok {
                            if allow_partial && is_partial_omittable_reply_error(&reply.error) {
                                return Ok(VectorMirrorRemoteOutcome::Unavailable {
                                    mirror_id,
                                    cuts: expected_cuts,
                                    reason: reply.error,
                                });
                            }
                            if reply.error.starts_with("MOVED ") {
                                return Err(RedDBError::Query(SCATTER_UNAVAILABLE.into()));
                            }
                            return Err(RedDBError::Query(reply.error));
                        }
                        let mut served = reply.served_ranges.clone();
                        served.sort_unstable();
                        let expected_rids: Vec<u64> =
                            expected_cuts.iter().map(|c| c.range_id).collect();
                        let verified_inner = decode_leg_served_v1(&reply.bookmark)
                            .ok()
                            .filter(|(c, o, cuts, _)| {
                                c == coll.as_str()
                                    && o == &mirror_id
                                    && cuts == &expected_cuts
                            })
                            .map(|(_, _, _, inner)| inner);
                        let Some(inner_bookmark) = verified_inner else {
                            if allow_partial {
                                return Ok(VectorMirrorRemoteOutcome::Unavailable {
                                    mirror_id,
                                    cuts: expected_cuts,
                                    reason: SCATTER_UNAVAILABLE.to_string(),
                                });
                            }
                            return Err(RedDBError::Query(SCATTER_UNAVAILABLE.into()));
                        };
                        if served != expected_rids {
                            if allow_partial {
                                return Ok(VectorMirrorRemoteOutcome::Unavailable {
                                    mirror_id,
                                    cuts: expected_cuts,
                                    reason: SCATTER_UNAVAILABLE.to_string(),
                                });
                            }
                            return Err(RedDBError::Query(SCATTER_UNAVAILABLE.into()));
                        }
                        reply.bookmark = inner_bookmark;
                        Ok::<_, RedDBError>(VectorMirrorRemoteOutcome::Served {
                            mirror_id,
                            reply,
                            cuts: expected_cuts,
                        })
                    });
                }
                let (local_res, local_err) = if local_mirror_cuts.is_empty() {
                    (None, None)
                } else {
                    match self.execute_local_vector_leg(
                        coll_id,
                        &local_mirror_cuts,
                        total_collection_ranges,
                        sql,
                        params,
                        parsed_expr.clone(),
                        k,
                        is_hybrid,
                        true,
                        read_pref,
                    ) {
                        Ok(res) => (Some(res), None),
                        Err(RedDBError::Query(msg))
                            if allow_partial && is_partial_omittable_reply_error(&msg) =>
                        {
                            (None, Some(msg))
                        }
                        Err(err) => {
                            set.shutdown().await;
                            return Err(err);
                        }
                    }
                };
                let mut served = Vec::new();
                let mut failed = Vec::new();
                while let Some(joined) = set.join_next().await {
                    let outcome = joined.map_err(|e| RedDBError::Internal(e.to_string()))??;
                    match outcome {
                        VectorMirrorRemoteOutcome::Served {
                            mirror_id,
                            reply,
                            cuts,
                        } => served.push((mirror_id, reply, cuts)),
                        VectorMirrorRemoteOutcome::Unavailable {
                            mirror_id,
                            cuts,
                            reason,
                        } => failed.push((mirror_id, cuts, reason)),
                    }
                }
                Ok::<_, RedDBError>((local_res, local_err, served, failed))
            })?;
            let (local_res, local_err, served_remotes, unavailable_remotes) = match mirror_exec {
                Ok(tuple) => tuple,
                Err(err) if should_reroute_owner(&err) => {
                    let _owner_guard =
                        ClusterReadContextGuard::enter(ClusterReadPreference::OwnerStrong, true);
                    return self.execute_vector_search(
                        coll_id,
                        sql,
                        params,
                        parsed_expr,
                        k,
                        is_hybrid,
                        false,
                        ClusterReadPreference::OwnerStrong,
                    );
                }
                Err(err) => return Err(err),
            };
            let mut legs = Vec::new();
            if allow_partial {
                let local_ok = local_res.is_some() && !local_mirror_cuts.is_empty();
                let succeeded = usize::from(local_ok) + served_remotes.len();
                if succeeded == 0 {
                    return Err(RedDBError::Query(SCATTER_UNAVAILABLE.into()));
                }
                let mut regions: BTreeMap<String, RegionFreshnessStatus> = BTreeMap::new();
                let mut record_present = |region: String, applied_lsn: u64, lag_ms: u64| {
                    match regions.get_mut(&region) {
                        Some(RegionFreshnessStatus::Present {
                            applied_lsn: existing_lsn,
                            lag_ms: existing_lag,
                            ..
                        }) => {
                            *existing_lsn = (*existing_lsn).max(applied_lsn);
                            *existing_lag = (*existing_lag).max(lag_ms);
                        }
                        _ => {
                            regions.insert(
                                region,
                                RegionFreshnessStatus::Present {
                                    applied_lsn,
                                    lag_ms,
                                    max_event_ts_ns: None,
                                },
                            );
                        }
                    }
                };
                if let Some(local_leg) = local_res {
                    let (applied_lsn, lag_ms) = mirror_meta
                        .get(&self.config.node_id)
                        .copied()
                        .unwrap_or((0, 0));
                    record_present(
                        self.node_region_label(&self.config.node_id),
                        applied_lsn,
                        lag_ms,
                    );
                    legs.push(local_leg);
                } else if !local_mirror_cuts.is_empty() {
                    let region = self.node_region_label(&self.config.node_id);
                    let reason = local_err.unwrap_or_else(|| SCATTER_UNAVAILABLE.to_string());
                    for cut in &local_mirror_cuts {
                        omitted_partitions.push(OmittedPartition {
                            collection: coll_name.to_string(),
                            range_id: cut.range_id,
                            region: region.clone(),
                            reason: reason.clone(),
                        });
                    }
                }
                for (mirror_id, reply, _) in served_remotes {
                    let (applied_lsn, lag_ms) =
                        mirror_meta.get(&mirror_id).copied().unwrap_or((0, 0));
                    record_present(self.node_region_label(&mirror_id), applied_lsn, lag_ms);
                    legs.push(decode_forward_reply_to_runtime_result(sql, reply)?);
                }
                for (mirror_id, cuts, reason) in unavailable_remotes {
                    let region = self.node_region_label(&mirror_id);
                    for cut in cuts {
                        omitted_partitions.push(OmittedPartition {
                            collection: coll_name.to_string(),
                            range_id: cut.range_id,
                            region: region.clone(),
                            reason: reason.clone(),
                        });
                    }
                }
                let report =
                    build_scatter_report(true, catalog_version, regions, omitted_partitions)
                        .map_err(|err| {
                            RedDBError::Query(format!("{SCATTER_UNAVAILABLE}: {err}"))
                        })?;
                crate::server::query_envelope::record_query_freshness(report);
            } else {
                let local_expected: Vec<u64> =
                    local_mirror_cuts.iter().map(|c| c.range_id).collect();
                let mut combined_cuts = if local_res.is_some() {
                    local_mirror_cuts.clone()
                } else {
                    Vec::new()
                };
                let mut remote_replies = Vec::with_capacity(served_remotes.len());
                for (_, reply, cuts) in served_remotes {
                    combined_cuts.extend(cuts);
                    remote_replies.push(reply);
                }
                combined_cuts.sort_unstable();
                let remote_served_refs: Vec<&[u64]> = remote_replies
                    .iter()
                    .map(|r| r.served_ranges.as_slice())
                    .collect();
                if combined_cuts != expected_full_cut
                    || !scatter_partition_is_exact(
                        &local_expected,
                        &remote_served_refs,
                        &expected_all,
                    )
                {
                    return Err(RedDBError::Query(SCATTER_UNAVAILABLE.into()));
                }
                if let Some(local_leg) = local_res {
                    legs.push(local_leg);
                }
                for reply in remote_replies {
                    legs.push(decode_forward_reply_to_runtime_result(sql, reply)?);
                }
            }
            return Ok(merge_vector_search_results(sql, legs, k, is_hybrid));
        }
        let (catalog_version, expected_all, expected_full_cut, local_expected_cut, remote_owners) = {
            let catalog = self.catalog.read();
            let catalog_version = catalog.topology_snapshot().version().value();
            let mut all_ids = BTreeSet::new();
            let mut full_cut = Vec::new();
            let mut local_cuts = Vec::new();
            let mut by_owner: BTreeMap<String, Vec<LegRangeCut>> = BTreeMap::new();
            for range in catalog.ranges_for(coll_id) {
                let cut = LegRangeCut::from_range(range);
                all_ids.insert(cut.range_id);
                full_cut.push(cut);
                let owner_id = node_id_from_identity(range.owner());
                if owner_id == self.config.node_id {
                    local_cuts.push(cut);
                } else {
                    by_owner.entry(owner_id).or_default().push(cut);
                }
            }
            full_cut.sort_unstable();
            local_cuts.sort_unstable();
            for cuts in by_owner.values_mut() {
                cuts.sort_unstable();
            }
            let remotes: Vec<(String, Vec<LegRangeCut>)> = by_owner.into_iter().collect();
            (catalog_version, all_ids, full_cut, local_cuts, remotes)
        };
        if !collection_cut_is_complete(&expected_full_cut) {
            return Err(RedDBError::Query(SCATTER_UNAVAILABLE.into()));
        }
        if remote_owners.is_empty() {
            let res = self.execute_local_vector_leg(
                coll_id,
                &local_expected_cut,
                total_collection_ranges,
                sql,
                params,
                parsed_expr,
                k,
                is_hybrid,
                false,
                read_pref,
            )?;
            if allow_partial {
                let applied_lsn = local_expected_cut
                    .iter()
                    .map(|c| self.local_range_applied_lsn(coll_name, c.range_id))
                    .max()
                    .unwrap_or(0);
                let mut regions = BTreeMap::new();
                regions.insert(
                    self.node_region_label(&self.config.node_id),
                    RegionFreshnessStatus::Present {
                        applied_lsn,
                        lag_ms: 0,
                        max_event_ts_ns: None,
                    },
                );
                let report = build_scatter_report(true, catalog_version, regions, Vec::new())
                    .map_err(|err| RedDBError::Query(format!("{SCATTER_UNAVAILABLE}: {err}")))?;
                crate::server::query_envelope::record_query_freshness(report);
            }
            return Ok(res);
        }
        let fwd_snap = self.capture_forwarded_identity_snapshot();
        enum VectorOwnerRemoteOutcome {
            Served {
                owner_id: String,
                reply: ClusterForwardReply,
                cuts: Vec<LegRangeCut>,
            },
            Unavailable {
                owner_id: String,
                cuts: Vec<LegRangeCut>,
                reason: String,
            },
        }
        let (local_res, local_err, served_remotes, unavailable_remotes) =
            self.block_on_cluster(async {
                let mut set = JoinSet::new();
                let timeout = Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS);
                for (owner_id, expected_cuts) in remote_owners {
                    let coord = Arc::clone(self);
                    let sql_owned = sql.to_string();
                    let params_owned = params_json.clone();
                    let coll = coll_id.clone();
                    let cut_envelope =
                        encode_leg_cut_v1("", coll.as_str(), &owner_id, &expected_cuts);
                    let (exp_rid, exp_epoch) = if expected_cuts.len() == 1 {
                        (expected_cuts[0].range_id, expected_cuts[0].epoch)
                    } else {
                        (0, 0)
                    };
                    let snap_owned = fwd_snap.clone();
                    set.spawn(async move {
                        let Some(peer) = coord.peer_info(&owner_id) else {
                            if allow_partial {
                                return Ok::<_, RedDBError>(VectorOwnerRemoteOutcome::Unavailable {
                                    reason: format!("unknown vector scatter peer `{owner_id}`"),
                                    owner_id,
                                    cuts: expected_cuts,
                                });
                            }
                            return Err(RedDBError::Internal(format!(
                                "unknown vector scatter peer `{owner_id}`"
                            )));
                        };
                        let mut fwd_req = ClusterForwardRequest {
                            sql: sql_owned,
                            params_json: params_owned,
                            commit_policy: cut_envelope,
                            hop: 1,
                            collection: coll.as_str().to_string(),
                            expected_range_id: exp_rid,
                            expected_epoch: exp_epoch,
                            local_only: true,
                            ..Default::default()
                        };
                        snap_owned.apply_to(&mut fwd_req);
                        coord
                            .forwarded_requests_total
                            .fetch_add(1, Ordering::Relaxed);
                        let mut reply = match coord
                            .supervisor
                            .send_forward_query_rpc(&peer.grpc_addr, fwd_req, timeout)
                            .await
                        {
                            Ok(reply) => reply,
                            Err(err) if allow_partial => {
                                return Ok(VectorOwnerRemoteOutcome::Unavailable {
                                    owner_id,
                                    cuts: expected_cuts,
                                    reason: err.to_string(),
                                });
                            }
                            Err(err) => {
                                return Err(RedDBError::Query(format!(
                                    "{SCATTER_UNAVAILABLE}: vector scatter leg on `{owner_id}` failed: {err}"
                                )));
                            }
                        };
                        if !reply.ok {
                            if allow_partial && is_partial_omittable_reply_error(&reply.error) {
                                return Ok(VectorOwnerRemoteOutcome::Unavailable {
                                    owner_id,
                                    cuts: expected_cuts,
                                    reason: reply.error,
                                });
                            }
                            if reply.error.starts_with("MOVED ") {
                                return Err(RedDBError::Query(SCATTER_UNAVAILABLE.into()));
                            }
                            return Err(RedDBError::Query(reply.error));
                        }
                        let mut served = reply.served_ranges.clone();
                        served.sort_unstable();
                        let expected_rids: Vec<u64> =
                            expected_cuts.iter().map(|c| c.range_id).collect();
                        let verified_inner = decode_leg_served_v1(&reply.bookmark)
                            .ok()
                            .filter(|(c, o, cuts, _)| {
                                c == coll.as_str() && o == &owner_id && cuts == &expected_cuts
                            })
                            .map(|(_, _, _, inner)| inner);
                        let Some(inner_bookmark) = verified_inner else {
                            if allow_partial {
                                return Ok(VectorOwnerRemoteOutcome::Unavailable {
                                    owner_id,
                                    cuts: expected_cuts,
                                    reason: SCATTER_UNAVAILABLE.to_string(),
                                });
                            }
                            return Err(RedDBError::Query(SCATTER_UNAVAILABLE.into()));
                        };
                        if served != expected_rids {
                            if allow_partial {
                                return Ok(VectorOwnerRemoteOutcome::Unavailable {
                                    owner_id,
                                    cuts: expected_cuts,
                                    reason: SCATTER_UNAVAILABLE.to_string(),
                                });
                            }
                            return Err(RedDBError::Query(SCATTER_UNAVAILABLE.into()));
                        }
                        reply.bookmark = inner_bookmark;
                        Ok::<_, RedDBError>(VectorOwnerRemoteOutcome::Served {
                            owner_id,
                            reply,
                            cuts: expected_cuts,
                        })
                    });
                }
                let (loc, loc_err) = if local_expected_cut.is_empty() {
                    (None, None)
                } else {
                    match self.execute_local_vector_leg(
                        coll_id,
                        &local_expected_cut,
                        total_collection_ranges,
                        sql,
                        params,
                        parsed_expr,
                        k,
                        is_hybrid,
                        false,
                        read_pref,
                    ) {
                        Ok(res) => (Some(res), None),
                        Err(RedDBError::Query(msg))
                            if allow_partial && is_partial_omittable_reply_error(&msg) =>
                        {
                            (None, Some(msg))
                        }
                        Err(err) => {
                            set.shutdown().await;
                            return Err(err);
                        }
                    }
                };
                let mut served = Vec::new();
                let mut failed = Vec::new();
                while let Some(joined) = set.join_next().await {
                    let outcome = joined.map_err(|e| RedDBError::Internal(e.to_string()))??;
                    match outcome {
                        VectorOwnerRemoteOutcome::Served {
                            owner_id,
                            reply,
                            cuts,
                        } => served.push((owner_id, reply, cuts)),
                        VectorOwnerRemoteOutcome::Unavailable {
                            owner_id,
                            cuts,
                            reason,
                        } => failed.push((owner_id, cuts, reason)),
                    }
                }
                Ok::<_, RedDBError>((loc, loc_err, served, failed))
            })??;
        let mut legs = Vec::new();
        if allow_partial {
            let local_ok = local_res.is_some() && !local_expected_cut.is_empty();
            let succeeded = usize::from(local_ok) + served_remotes.len();
            if succeeded == 0 {
                return Err(RedDBError::Query(SCATTER_UNAVAILABLE.into()));
            }
            let mut regions: BTreeMap<String, RegionFreshnessStatus> = BTreeMap::new();
            let mut omitted_partitions: Vec<OmittedPartition> = Vec::new();
            let mut record_present =
                |region: String, applied_lsn: u64| match regions.get_mut(&region) {
                    Some(RegionFreshnessStatus::Present {
                        applied_lsn: existing_lsn,
                        ..
                    }) => {
                        *existing_lsn = (*existing_lsn).max(applied_lsn);
                    }
                    _ => {
                        regions.insert(
                            region,
                            RegionFreshnessStatus::Present {
                                applied_lsn,
                                lag_ms: 0,
                                max_event_ts_ns: None,
                            },
                        );
                    }
                };
            if let Some(local_leg) = local_res {
                let applied_lsn = local_expected_cut
                    .iter()
                    .map(|c| self.local_range_applied_lsn(coll_name, c.range_id))
                    .max()
                    .unwrap_or(0);
                record_present(self.node_region_label(&self.config.node_id), applied_lsn);
                legs.push(local_leg);
            } else if !local_expected_cut.is_empty() {
                let region = self.node_region_label(&self.config.node_id);
                let reason = local_err.unwrap_or_else(|| SCATTER_UNAVAILABLE.to_string());
                for cut in &local_expected_cut {
                    omitted_partitions.push(OmittedPartition {
                        collection: coll_name.to_string(),
                        range_id: cut.range_id,
                        region: region.clone(),
                        reason: reason.clone(),
                    });
                }
            }
            {
                let catalog = self.catalog.read();
                for (owner_id, reply, cuts) in served_remotes {
                    let applied_lsn = cuts
                        .iter()
                        .filter_map(|c| catalog.range(coll_id, RangeId::new(c.range_id)))
                        .filter_map(|r| self.promotion_watermark(r, &owner_id))
                        .map(|(_, lsn)| lsn)
                        .max()
                        .unwrap_or(0);
                    record_present(self.node_region_label(&owner_id), applied_lsn);
                    legs.push(decode_forward_reply_to_runtime_result(sql, reply)?);
                }
            }
            for (owner_id, cuts, reason) in unavailable_remotes {
                let region = self.node_region_label(&owner_id);
                for cut in cuts {
                    omitted_partitions.push(OmittedPartition {
                        collection: coll_name.to_string(),
                        range_id: cut.range_id,
                        region: region.clone(),
                        reason: reason.clone(),
                    });
                }
            }
            let report =
                build_scatter_report(true, catalog_version, regions, omitted_partitions)
                    .map_err(|err| RedDBError::Query(format!("{SCATTER_UNAVAILABLE}: {err}")))?;
            crate::server::query_envelope::record_query_freshness(report);
        } else {
            let local_expected: Vec<u64> = local_expected_cut.iter().map(|c| c.range_id).collect();
            let mut combined_cuts = if local_res.is_some() {
                local_expected_cut.clone()
            } else {
                Vec::new()
            };
            let mut remote_replies = Vec::with_capacity(served_remotes.len());
            for (_, reply, cuts) in served_remotes {
                combined_cuts.extend(cuts);
                remote_replies.push(reply);
            }
            combined_cuts.sort_unstable();
            let remote_served_refs: Vec<&[u64]> = remote_replies
                .iter()
                .map(|r| r.served_ranges.as_slice())
                .collect();
            if combined_cuts != expected_full_cut
                || !scatter_partition_is_exact(&local_expected, &remote_served_refs, &expected_all)
            {
                return Err(RedDBError::Query(SCATTER_UNAVAILABLE.into()));
            }
            if let Some(local_leg) = local_res {
                legs.push(local_leg);
            }
            for reply in remote_replies {
                legs.push(decode_forward_reply_to_runtime_result(sql, reply)?);
            }
        }
        Ok(merge_vector_search_results(sql, legs, k, is_hybrid))
    }
}

pub(super) fn vector_record_rank_score(record: &UnifiedRecord) -> f64 {
    [
        "_score",
        "hybrid_score",
        "final_score",
        "score",
        "graph_score",
        "table_score",
        "graph_match",
        "vector_score",
        "vector_similarity",
        "structured_score",
        "structured_match",
        "text_relevance",
    ]
    .into_iter()
    .find_map(|field| {
        record.get(field).and_then(|val| match val {
            Value::Float(f) if f.is_finite() => Some(*f),
            Value::Integer(i) | Value::BigInt(i) => Some(*i as f64),
            Value::UnsignedInteger(u) => Some(*u as f64),
            _ => None,
        })
    })
    .unwrap_or(0.0)
}

pub(super) fn vector_record_identity_key(record: &UnifiedRecord) -> Option<u64> {
    record
        .get("entity_id")
        .or_else(|| record.get("rid"))
        .and_then(|val| match val {
            Value::UnsignedInteger(id) => Some(*id),
            Value::Integer(id) | Value::BigInt(id) if *id >= 0 => u64::try_from(*id).ok(),
            _ => None,
        })
}

pub(super) fn compare_vector_ranked_records(
    left: &UnifiedRecord,
    right: &UnifiedRecord,
) -> std::cmp::Ordering {
    vector_record_rank_score(right)
        .total_cmp(&vector_record_rank_score(left))
        .then_with(|| vector_record_identity_key(left).cmp(&vector_record_identity_key(right)))
}

pub(super) fn merge_vector_search_results(
    sql: &str,
    legs: Vec<RuntimeQueryResult>,
    k: usize,
    is_hybrid: bool,
) -> RuntimeQueryResult {
    let mut columns: Vec<String> = Vec::new();
    let mut by_entity_id: HashMap<u64, UnifiedRecord> = HashMap::new();
    let mut unkeyed_records: Vec<UnifiedRecord> = Vec::new();
    for leg in legs {
        add_columns(&mut columns, leg.result.columns);
        for rec in leg.result.records {
            if let Some(eid) = vector_record_identity_key(&rec) {
                match by_entity_id.get_mut(&eid) {
                    Some(existing) => {
                        if vector_record_rank_score(&rec) > vector_record_rank_score(existing) {
                            *existing = rec;
                        }
                    }
                    None => {
                        by_entity_id.insert(eid, rec);
                    }
                }
            } else {
                unkeyed_records.push(rec);
            }
        }
    }
    let mut records: Vec<UnifiedRecord> =
        by_entity_id.into_values().chain(unkeyed_records).collect();
    records.sort_by(compare_vector_ranked_records);
    records.truncate(k.max(1));
    let mut unified = UnifiedResult::with_columns(columns);
    for rec in records {
        unified.push(rec);
    }
    RuntimeQueryResult {
        query: sql.to_string(),
        mode: QueryMode::Sql,
        statement: if is_hybrid { "hybrid" } else { "vector" },
        engine: "cluster",
        result: unified,
        affected_rows: 0,
        statement_type: "select",
        bookmark: None,
        notice: None,
    }
}

pub(super) fn scatter_partition_is_exact(
    local_served: &[u64],
    remote_served_sets: &[&[u64]],
    expected_all: &BTreeSet<u64>,
) -> bool {
    let mut seen: BTreeSet<u64> = BTreeSet::new();
    for &rid in local_served {
        if !expected_all.contains(&rid) || !seen.insert(rid) {
            return false;
        }
    }
    for served in remote_served_sets {
        for &rid in *served {
            if !expected_all.contains(&rid) || !seen.insert(rid) {
                return false;
            }
        }
    }
    seen == *expected_all
}

pub(super) fn is_transient_epoch_transition_error(err: &RedDBError) -> bool {
    match err {
        RedDBError::ReadOnly(msg) | RedDBError::Query(msg) => {
            !msg.contains("lease expired")
                && (msg.contains("fenced by hot-mirror replica")
                    || msg.contains("stale ownership epoch")
                    || msg.contains("not range owner")
                    || msg.contains("expected epoch"))
        }
        RedDBError::MovedRedirect(_) => true,
        _ => false,
    }
}
