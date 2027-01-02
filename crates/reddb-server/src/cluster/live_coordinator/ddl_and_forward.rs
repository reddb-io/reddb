use super::*;

impl LiveClusterCoordinator {
    pub(super) async fn persist_ddl_catalog_event(
        self: &Arc<Self>,
        event: ClusterCatalogEvent,
    ) -> RedDBResult<()> {
        let payload = serde_json::to_vec(&event)
            .map_err(|err| RedDBError::Internal(format!("serialize DDL catalog event: {err}")))?;
        let reply = self
            .supervisor
            .propose_to_leader(DurableControlPlaneKind::OwnershipTransition, payload)
            .await
            .map_err(|err| RedDBError::Internal(format!("propose DDL catalog event: {err}")))?;
        if !reply.committed {
            return Err(RedDBError::Internal(format!(
                "DDL catalog event not committed by supervisor quorum: {}",
                reply.error
            )));
        }
        let deadline = Instant::now() + Duration::from_millis(CATALOG_SYNC_WAIT_MS);
        while Instant::now() < deadline {
            self.sync_from_supervisor_log();
            if self.applied_cp_index.load(Ordering::Acquire) >= reply.index {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        self.apply_catalog_event(event);
        Ok(())
    }
    pub(super) async fn broadcast_ddl_and_place(
        self: &Arc<Self>,
        collection: &str,
        sql: &str,
        shard_column: &str,
        time_bucket_ns: Option<u64>,
        partition_by: Option<&reddb_rql::ast::PartitionSpec>,
        placement: Option<&reddb_rql::ast::PlacementOptionsSpec>,
    ) -> RedDBResult<()> {
        let rollback_state = e2e_wiring::apply_create_table_declarative_ddl(
            self,
            collection,
            partition_by,
            placement,
        )?;
        self.known_ddl_sqls.write().insert(
            collection.to_string(),
            (sql.to_string(), shard_column.to_string()),
        );
        if let Err(err) = self
            .ensure_collection_placed_with_options(collection, shard_column, time_bucket_ns)
            .await
        {
            e2e_wiring::rollback_create_table_declarative_ddl(self, collection, rollback_state);
            self.known_ddl_sqls.write().remove(collection);
            return Err(err);
        }
        self.persist_ddl_catalog_event(ClusterCatalogEvent::RecordDdl {
            collection: collection.to_string(),
            sql: sql.to_string(),
            shard_column: shard_column.to_string(),
        })
        .await?;
        let remote_peers: Vec<ClusterPeerInfo> = self
            .peers
            .read()
            .values()
            .filter(|p| !p.is_witness && p.node_id != self.config.node_id)
            .cloned()
            .collect();
        if remote_peers.is_empty() {
            return Ok(());
        }
        let timeout = Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS);
        let mut set = JoinSet::new();
        for peer in remote_peers {
            let sup = Arc::clone(&self.supervisor);
            let req = ClusterDdlSyncRequest {
                collection: collection.to_string(),
                sql: sql.to_string(),
                shard_column: shard_column.to_string(),
                origin_node_id: self.config.node_id.clone(),
            };
            set.spawn(async move {
                let _ = sup
                    .send_replicate_range_ddl_rpc(&peer.grpc_addr, req, timeout)
                    .await;
            });
        }
        while set.join_next().await.is_some() {}
        Ok(())
    }
    pub(super) fn reject_cluster_txn_write(
        &self,
        connection_id: u64,
        operation: &str,
        collection: &str,
    ) -> RedDBError {
        self.txn_aborted.lock().insert(connection_id);
        RedDBError::InvalidOperation(format!(
            "unsupported in sharded cluster transaction: {operation} on `{collection}` requires autocommit (explicit BEGIN/COMMIT/ROLLBACK writes are not yet supported on replicated sharded collections); issue ROLLBACK"
        ))
    }
    pub(super) fn next_fanout_sync_seq(&self, queue: &str, group: &str) -> u64 {
        let mut seqs = self.fanout_sync_seqs.lock();
        let entry = seqs
            .entry((queue.to_string(), group.to_string()))
            .or_insert(0);
        *entry = entry.saturating_add(1);
        *entry
    }
    pub(super) async fn broadcast_fanout_group_sync(
        self: &Arc<Self>,
        queue: &str,
        group: &str,
        range_id: u64,
        encoded_sql: &str,
        replica_addrs: Vec<String>,
        needed_remote_acks: usize,
    ) -> RedDBResult<()> {
        if replica_addrs.is_empty() {
            if needed_remote_acks > 0 {
                return Err(RedDBError::Query(format!(
                    "commit_uncertain: fanout group state quorum not met for {queue}/{group}/{range_id}: acks=0 needed={needed_remote_acks} (no reachable mirrors)"
                )));
            }
            return Ok(());
        }
        let timeout = Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS);
        let mut set = JoinSet::new();
        for grpc_addr in replica_addrs {
            let sup = Arc::clone(&self.supervisor);
            let req = ClusterDdlSyncRequest {
                collection: queue.to_string(),
                sql: encoded_sql.to_string(),
                shard_column: String::new(),
                origin_node_id: self.config.node_id.clone(),
            };
            set.spawn(async move {
                match sup
                    .send_replicate_range_ddl_rpc(&grpc_addr, req, timeout)
                    .await
                {
                    Ok(reply) if reply.ok => Ok(grpc_addr),
                    Ok(reply) => Err(format!("{grpc_addr}: {}", reply.error)),
                    Err(err) => Err(format!("{grpc_addr}: {err}")),
                }
            });
        }
        let mut acked = 0usize;
        let mut errors = Vec::new();
        while let Some(res) = set.join_next().await {
            match res {
                Ok(Ok(_)) => acked += 1,
                Ok(Err(msg)) => errors.push(msg),
                Err(join_err) => errors.push(join_err.to_string()),
            }
        }
        if acked < needed_remote_acks {
            return Err(RedDBError::Query(format!(
                "commit_uncertain: fanout group state quorum not met for {queue}/{group}/{range_id}: acks={acked} needed={needed_remote_acks} ({})",
                errors.join("; ")
            )));
        }
        Ok(())
    }
    pub(super) async fn broadcast_ddl_only(
        self: &Arc<Self>,
        collection: &str,
        sql: &str,
        strict_peers: bool,
    ) -> RedDBResult<()> {
        if parsed_definition(sql).is_some_and(|expr| drops_a_collection(&expr)) {
            self.known_ddl_sqls.write().remove(collection);
            if !collection.is_empty() {
                if let Err(err) = self
                    .persist_ddl_catalog_event(ClusterCatalogEvent::DropDdl {
                        collection: collection.to_string(),
                    })
                    .await
                {
                    if strict_peers {
                        return Err(err);
                    }
                    tracing::warn!(
                        target: "reddb::cluster",
                        collection,
                        %err,
                        "failed to persist DropDdl in control-plane log"
                    );
                }
            }
        }
        let remote_peers: Vec<ClusterPeerInfo> = self
            .peers
            .read()
            .values()
            .filter(|p| !p.is_witness && p.node_id != self.config.node_id)
            .cloned()
            .collect();
        if remote_peers.is_empty() {
            return Ok(());
        }
        let timeout = Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS);
        let mut set = JoinSet::new();
        for peer in remote_peers {
            let sup = Arc::clone(&self.supervisor);
            let peer_id = peer.node_id.clone();
            let req = ClusterDdlSyncRequest {
                collection: collection.to_string(),
                sql: sql.to_string(),
                shard_column: String::new(),
                origin_node_id: self.config.node_id.clone(),
            };
            set.spawn(async move {
                let res = sup
                    .send_replicate_range_ddl_rpc(&peer.grpc_addr, req, timeout)
                    .await;
                (peer_id, res)
            });
        }
        let mut failures: Vec<String> = Vec::new();
        while let Some(joined) = set.join_next().await {
            match joined {
                Ok((peer_id, Ok(reply))) => {
                    if !reply.ok {
                        failures.push(format!("{peer_id}: {}", reply.error));
                    }
                }
                Ok((peer_id, Err(err))) => {
                    failures.push(format!("{peer_id}: {err}"));
                }
                Err(err) => {
                    failures.push(format!("join error: {err}"));
                }
            }
        }
        if strict_peers && !failures.is_empty() {
            return Err(RedDBError::Query(format!(
                "cluster DDL propagation failed on peer(s): {}",
                failures.join("; ")
            )));
        }
        Ok(())
    }
    pub(super) async fn broadcast_local_select_to_peers(
        self: &Arc<Self>,
        sql: &str,
        params: &[Value],
    ) -> RedDBResult<()> {
        let remote_peers: Vec<ClusterPeerInfo> = self
            .peers
            .read()
            .values()
            .filter(|p| !p.is_witness && p.node_id != self.config.node_id)
            .cloned()
            .collect();
        if remote_peers.is_empty() {
            return Ok(());
        }
        let params_json = encode_values_json(params)?;
        let fwd_snap = self.capture_forwarded_identity_snapshot();
        let timeout = Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS);
        let mut set = JoinSet::new();
        for peer in remote_peers {
            let sup = Arc::clone(&self.supervisor);
            let mut req = ClusterForwardRequest {
                sql: sql.to_string(),
                params_json: params_json.clone(),
                commit_policy: String::new(),
                hop: 1,
                collection: String::new(),
                expected_range_id: 0,
                expected_epoch: 0,
                local_only: true,
                ..Default::default()
            };
            fwd_snap.apply_to(&mut req);
            set.spawn(async move {
                let _ = sup
                    .send_forward_query_rpc(&peer.grpc_addr, req, timeout)
                    .await;
            });
        }
        while set.join_next().await.is_some() {}
        Ok(())
    }
    #[allow(clippy::too_many_arguments)]
    pub fn execute_cluster_bulk_insert(
        self: &Arc<Self>,
        collection: String,
        columns: Vec<String>,
        rows: Vec<Vec<WireValue>>,
        requested_commit_policy: Option<CommitPolicy>,
        incoming_hops: u8,
    ) -> RedDBResult<u64> {
        if rows.is_empty() {
            return Ok(0);
        }
        self.sync_from_supervisor_log();
        self.wait_for_admission_bounded(None)?;
        let runtime = self.runtime_ref()?;
        runtime.check_collection_privilege(reddb_rql::ast::PolicyAction::Insert, &collection)?;
        runtime.check_insert_columns(&collection, columns.iter().map(String::as_str))?;
        runtime.check_wire_fields_inserted(&collection, &columns, &rows)?;
        let caller_context = crate::runtime::execution_context::snapshot_bundle();
        let coll_id = CollectionId::new(&collection)
            .map_err(|e| RedDBError::InvalidOperation(e.to_string()))?;
        if self.catalog.read().ranges_for(&coll_id).next().is_none() {
            self.require_complete_local_collection(&collection)?;
            if runtime.db().store().get_collection(&collection).is_some() {
                let col = self.shard_column_for(&collection);
                self.block_on_cluster(self.ensure_collection_placed(&collection, &col))??;
            } else {
                let schema = Arc::new(columns);
                let mut val_rows = Vec::with_capacity(rows.len());
                for row in rows {
                    let mut vals = Vec::with_capacity(row.len());
                    for wv in row {
                        vals.push(Value::try_from(wv).map_err(|e| {
                            RedDBError::InvalidOperation(format!("binary bulk: {e}"))
                        })?);
                    }
                    val_rows.push(vals);
                }
                let _guard = LocalExecGuard::enter();
                let count = runtime.create_rows_batch_columnar(collection, schema, val_rows)?;
                return Ok(count as u64);
            }
        }
        let shard_col = self.shard_column_for(&collection);
        let time_bucket_ns = self.time_bucket_ns_for(&collection);
        let shard_col_idx = placing_column(runtime, &collection, &columns, &shard_col)
            .map_err(RedDBError::InvalidOperation)?;
        let mut local_groups: BTreeMap<(RangeId, OwnershipEpoch), (Vec<u8>, Vec<Vec<Value>>)> =
            BTreeMap::new();
        let mut remote_groups: BTreeMap<String, Vec<Vec<WireValue>>> = BTreeMap::new();
        let mut first_remote_redirect: Option<MovedRedirect> = None;
        {
            let catalog = self.catalog.read();
            for row in rows {
                let key_bytes = row
                    .get(shard_col_idx)
                    .map(|wv| wire_value_to_shard_key_bytes(wv, time_bucket_ns))
                    .unwrap_or_default();
                let Some(range) = catalog.route_shard_key(&coll_id, &key_bytes) else {
                    return Err(RedDBError::InvalidOperation(format!(
                        "no range covers shard key for collection {collection}"
                    )));
                };
                if range.owner() == &self.local_identity {
                    let mut vals = Vec::with_capacity(row.len());
                    for wv in row {
                        vals.push(Value::try_from(wv).map_err(|e| {
                            RedDBError::InvalidOperation(format!("binary bulk: {e}"))
                        })?);
                    }
                    let entry = local_groups
                        .entry((range.range_id(), range.epoch()))
                        .or_insert_with(|| (key_bytes, Vec::new()));
                    entry.1.push(vals);
                } else {
                    let owner_id = node_id_from_identity(range.owner());
                    if first_remote_redirect.is_none() {
                        let owner_addr = self
                            .peer_info(&owner_id)
                            .map(|p| p.preferred_client_addr())
                            .unwrap_or_else(|| owner_id.clone());
                        first_remote_redirect = Some(MovedRedirect {
                            slot: Some(u64::from(hash_shard_key_to_slot(&key_bytes).value())),
                            collection: collection.clone(),
                            range_id: range.range_id().value(),
                            owner_addr,
                            ownership_epoch: range.epoch().value(),
                            catalog_version: catalog.topology_snapshot().version().value(),
                            reason: "bulk_hop_limit".to_string(),
                        });
                    }
                    remote_groups.entry(owner_id).or_default().push(row);
                }
            }
        }
        if !remote_groups.is_empty() && incoming_hops >= 2 {
            if let Some(moved) = first_remote_redirect {
                return Err(RedDBError::MovedRedirect(moved));
            }
        }
        if !remote_groups.is_empty()
            && caller_context.auth.is_some()
            && (runtime.tenant_column(&collection).is_some()
                || crate::runtime::rls_injection::rls_is_enabled(runtime, &collection))
        {
            return Err(RedDBError::Query(format!(
                "authenticated binary bulk insert into tenant- or RLS-protected collection '{collection}' must target locally owned ranges"
            )));
        }
        let schema_arc = Arc::new(columns.clone());
        if remote_groups.is_empty() {
            return self.execute_local_bulk_insert_ranges(
                &coll_id,
                local_groups,
                schema_arc,
                requested_commit_policy,
            );
        }
        let commit_policy_str = requested_commit_policy
            .map(CommitPolicy::detail_label)
            .unwrap_or_default();
        let col_refs: Vec<&str> = columns.iter().map(String::as_str).collect();
        let mut encoded_remote_batches: Vec<(String, Vec<u8>)> =
            Vec::with_capacity(remote_groups.len());
        for (owner_id, owner_rows) in remote_groups {
            let payload = encode_bulk_binary_payload(&collection, &col_refs, &owner_rows)
                .map_err(|e| RedDBError::Internal(format!("encode remote bulk batch: {e}")))?;
            encoded_remote_batches.push((owner_id, payload));
        }
        self.block_on_cluster(async {
            let mut set = JoinSet::new();
            if !local_groups.is_empty() {
                let coord = Arc::clone(self);
                let cid = coll_id.clone();
                let schema = Arc::clone(&schema_arc);
                let local_context = caller_context.clone();
                set.spawn_blocking(move || {
                    crate::runtime::execution_context::with_snapshot_bundle(&local_context, || {
                        coord.execute_local_bulk_insert_ranges(
                            &cid,
                            local_groups,
                            schema,
                            requested_commit_policy,
                        )
                    })
                });
            }
            for (owner_id, payload) in encoded_remote_batches {
                let coord = Arc::clone(self);
                let cp = commit_policy_str.clone();
                let coll = collection.clone();
                set.spawn(async move {
                    let peer = coord.peer_info(&owner_id).ok_or_else(|| {
                        RedDBError::Internal(format!("unknown cluster peer `{owner_id}`"))
                    })?;
                    coord
                        .forwarded_requests_total
                        .fetch_add(1, Ordering::Relaxed);
                    let reply = coord
                        .supervisor
                        .send_forward_bulk_insert_rpc(
                            &peer.grpc_addr,
                            ClusterBulkForwardRequest {
                                collection: coll,
                                bulk_binary_payload: payload,
                                prevalidated: false,
                                commit_policy: cp,
                                hop: u32::from(incoming_hops.saturating_add(1)),
                                metrics: None,
                            },
                            Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS),
                        )
                        .await
                        .map_err(|err| {
                            RedDBError::Internal(format!(
                                "forward_bulk_insert RPC to {owner_id}: {err}"
                            ))
                        })?;
                    if !reply.moved_json.is_empty() {
                        if let Ok(moved) = reddb_wire::decode_moved_redirect(&reply.moved_json) {
                            return Err(RedDBError::MovedRedirect(moved));
                        }
                    }
                    if !reply.ok {
                        return Err(RedDBError::Query(reply.error));
                    }
                    Ok::<u64, RedDBError>(reply.inserted)
                });
            }
            let mut total = 0u64;
            while let Some(joined) = set.join_next().await {
                let n = joined.map_err(|e| RedDBError::Internal(e.to_string()))??;
                total = total.saturating_add(n);
            }
            Ok::<u64, RedDBError>(total)
        })?
    }
    #[allow(clippy::too_many_arguments)]
    pub(super) fn execute_local_bulk_insert_ranges(
        self: &Arc<Self>,
        coll_id: &CollectionId,
        local_groups: BTreeMap<(RangeId, OwnershipEpoch), (Vec<u8>, Vec<Vec<Value>>)>,
        schema: Arc<Vec<String>>,
        requested_commit_policy: Option<CommitPolicy>,
    ) -> RedDBResult<u64> {
        if local_groups.is_empty() {
            return Ok(0);
        }
        let _write = self.track_write();
        let runtime = self.runtime_ref()?;
        let effective_policy = requested_commit_policy.unwrap_or(self.config.default_commit_policy);
        let coll_name = coll_id.as_str().to_string();
        let shard_col = self.shard_column_for(&coll_name);
        let time_bucket_ns = self.time_bucket_ns_for(&coll_name);
        let ordered_spec = self.ordered_partition_spec_for(&coll_name);
        struct AdmittedRange {
            range_id: RangeId,
            epoch: OwnershipEpoch,
            slot_start: u16,
            slot_end: u16,
            ordered_bounds: Option<RangeBounds>,
            replica_addrs: Vec<String>,
            needed_remote_acks: usize,
            strict_cfg: Option<strict_write::StrictRangeWriteConfig>,
        }
        let lock_arcs: Vec<_> = local_groups
            .keys()
            .map(|(id, _)| self.range_write_lock(&coll_name, id.value()))
            .collect();
        let mut guards: Vec<_> = lock_arcs.iter().map(|m| m.lock()).collect();
        let mut admitted: Vec<AdmittedRange> = Vec::with_capacity(local_groups.len());
        let mut combined_rows: Vec<Vec<Value>> =
            Vec::with_capacity(local_groups.values().map(|(_, r)| r.len()).sum());
        {
            let catalog = self.catalog.read();
            for (((range_id, epoch), (sample_key, batch_rows)), state) in
                local_groups.into_iter().zip(&mut guards)
            {
                self.require_complete_range(&coll_name, range_id)?;
                self.strict_writes
                    .check_write_admitted(&coll_name, range_id.value())?;
                let strict_cfg = self
                    .strict_writes
                    .range_config(&coll_name, range_id.value());
                let range = catalog
                    .admit_public_write(&self.local_identity, coll_id, &sample_key, epoch)
                    .map_err(|reject| match reject {
                        crate::cluster::RangeWriteReject::NotOwner {
                            collection,
                            range_id,
                            owner,
                            ..
                        } => {
                            let slot = Some(u64::from(hash_shard_key_to_slot(&sample_key).value()));
                            let owner_id = node_id_from_identity(&owner);
                            let owner_addr = self
                                .peer_info(&owner_id)
                                .map(|p| p.preferred_client_addr())
                                .unwrap_or(owner_id);
                            RedDBError::MovedRedirect(MovedRedirect {
                                slot,
                                collection: collection.as_str().to_string(),
                                range_id: range_id.value(),
                                owner_addr,
                                ownership_epoch: epoch.value(),
                                catalog_version: catalog.topology_snapshot().version().value(),
                                reason: "not_owner".to_string(),
                            })
                        }
                        other => RedDBError::ReadOnly(other.to_string()),
                    })?;
                let ordered_bounds = (range.shard_key_mode() == ShardKeyMode::Ordered)
                    .then(|| range.bounds().clone());
                let (slot_start, slot_end) = if ordered_bounds.is_some() {
                    (0, PRODUCTION_HASH_SLOT_COUNT)
                } else {
                    let start = match range.bounds().lower() {
                        RangeBound::Min => 0,
                        RangeBound::Key(bytes) if bytes.len() >= 2 => {
                            u16::from_be_bytes([bytes[0], bytes[1]])
                        }
                        _ => 0,
                    };
                    let end = match range.bounds().upper() {
                        RangeBound::Max => PRODUCTION_HASH_SLOT_COUNT,
                        RangeBound::Key(bytes) if bytes.len() >= 2 => {
                            u16::from_be_bytes([bytes[0], bytes[1]])
                        }
                        _ => PRODUCTION_HASH_SLOT_COUNT,
                    };
                    (start, end)
                };
                if let Some(reason) = self.regional_halt_reason(&coll_name, range_id.value()) {
                    return Err(RedDBError::ReadOnly(format!(
                        "regional strict writes halted for `{coll_name}`/{}: {reason}",
                        range_id.value()
                    )));
                }
                let (mut replica_addrs, needed_remote_acks) =
                    state.targets(self, range, effective_policy)?;
                if let Some(ref cfg) = strict_cfg {
                    self.extend_strict_replica_addrs(cfg, &mut replica_addrs);
                }
                admitted.push(AdmittedRange {
                    range_id,
                    epoch,
                    slot_start,
                    slot_end,
                    ordered_bounds,
                    replica_addrs,
                    needed_remote_acks,
                    strict_cfg,
                });
                combined_rows.extend(batch_rows);
            }
        }
        if !self.supervisor.has_valid_cluster_lease() {
            return Err(RedDBError::ReadOnly(format!(
                "cluster owner lease expired for {coll_name} — self-fenced until quorum is restored"
            )));
        }
        let mut pending_quorum: Vec<(
            RangeId,
            usize,
            u64,
            Option<strict_write::StrictRangeWriteConfig>,
            Vec<tokio::sync::oneshot::Receiver<MirrorAckOutcome>>,
            mirror_rebalance::PendingRangeAck,
        )> = Vec::new();
        let mut committed_ranges: Vec<(u64, u64)> = Vec::new();
        let db_for_fsync = runtime.db();
        let store_for_fsync = db_for_fsync.store();
        let (inserted, pending_local_fsyncs, written_ranges) = {
            let term = self.supervisor.current_term().max(1);
            let fsync_scope = store_for_fsync.begin_deferred_fsync_scope();
            let before_cdc_lsn = runtime.cdc_current_lsn();
            let inserted = {
                let _guard = LocalExecGuard::enter();
                runtime.create_rows_batch_columnar(coll_name.clone(), schema, combined_rows)?
            };
            let events = runtime.cdc_poll(before_cdc_lsn, inserted.saturating_add(4096));
            let db_snap = runtime.db();
            let store = db_snap.store();
            let format_version = store.format_version();
            let timestamp = now_epoch_ms();
            let mut per_range_records: Vec<Vec<ChangeRecord>> =
                (0..admitted.len()).map(|_| Vec::new()).collect();
            let mut per_range_highest: Vec<u64> = vec![0u64; admitted.len()];
            let mut series_tags_cache: Option<HashMap<u64, HashMap<String, String>>> = None;
            for event in events {
                if event.collection != coll_name {
                    continue;
                }
                let entity_opt = mirror_change_entity_cached(
                    &store,
                    &coll_name,
                    event.operation,
                    event.entity_id,
                    &event.entity_kind,
                    &mut series_tags_cache,
                )?;
                let entity_id = entity_opt.as_ref().map_or(event.entity_id, |e| e.id.raw());
                let target_idx = if let Some(ref entity) = entity_opt {
                    if let Some(ref pspec) = ordered_spec {
                        let Some(ent_key) =
                            Self::encode_entity_partition_routing_key(pspec, entity)
                        else {
                            continue;
                        };
                        match admitted.iter().position(|r| {
                            r.ordered_bounds
                                .as_ref()
                                .is_some_and(|b| b.contains(&ent_key))
                        }) {
                            Some(i) => i,
                            None => continue,
                        }
                    } else {
                        let Some(ent_key) = extract_entity_shard_key_for_collection(
                            entity,
                            &shard_col,
                            time_bucket_ns,
                        ) else {
                            continue;
                        };
                        let slot = hash_shard_key_to_slot(&ent_key).value();
                        match admitted
                            .iter()
                            .position(|r| slot >= r.slot_start && slot < r.slot_end)
                        {
                            Some(i) => i,
                            None => continue,
                        }
                    }
                } else {
                    continue;
                };
                let rinfo = &admitted[target_idx];
                let range_lsn = self.next_range_lsn(&coll_name, rinfo.range_id.value());
                per_range_highest[target_idx] = per_range_highest[target_idx].max(range_lsn);
                let entity_bytes = entity_opt
                    .as_ref()
                    .map(|e| UnifiedStore::serialize_entity(e, format_version));
                let metadata = if entity_opt.is_some() {
                    store
                        .get_metadata(&coll_name, EntityId::new(entity_id))
                        .map(|m| {
                            crate::replication::cdc::server_json_to_wire_json(
                                crate::application::entity::metadata_to_json(&m),
                            )
                        })
                } else {
                    None
                };
                per_range_records[target_idx].push(ChangeRecord {
                    term,
                    lsn: range_lsn,
                    timestamp,
                    operation: event.operation,
                    collection: coll_name.clone(),
                    entity_id,
                    entity_kind: event.entity_kind,
                    entity_bytes,
                    metadata,
                    range_id: Some(rinfo.range_id.value()),
                    ownership_epoch: Some(rinfo.epoch.value()),
                    ..Default::default()
                });
            }
            let mut written_ranges: Vec<u64> = Vec::with_capacity(admitted.len());
            for (idx, rinfo) in admitted.iter().enumerate() {
                let highest_lsn = per_range_highest[idx];
                let new_records = per_range_records[idx].len();
                if highest_lsn > 0 {
                    written_ranges.push(rinfo.range_id.value());
                    self.record_owner_commit(
                        &coll_name,
                        rinfo.range_id.value(),
                        term,
                        highest_lsn,
                        rinfo.epoch.value(),
                        &mut per_range_records[idx],
                    );
                    let tail_hash = per_range_records[idx]
                        .last()
                        .map(crate::replication::logical::range_position_hash);
                    persist_owner_range_cursor(
                        &store,
                        &coll_name,
                        rinfo.range_id.value(),
                        rinfo.epoch.value(),
                        term,
                        highest_lsn,
                        tail_hash,
                    )?;
                    committed_ranges.push((rinfo.range_id.value(), highest_lsn));
                }
                let records = &per_range_records[idx];
                let need_wait = rinfo.needed_remote_acks > 0 || rinfo.strict_cfg.is_some();
                let mut waiters = Vec::with_capacity(rinfo.replica_addrs.len());
                if !records.is_empty() {
                    let encoded_fragments = self.encode_for_mirrors(records, new_records);
                    if !rinfo.replica_addrs.is_empty() {
                        let record_count = u32::try_from(records.len()).map_err(|_| {
                            RedDBError::Internal("bulk mirror batch record count overflow".into())
                        })?;
                        let expected_peers =
                            u8::try_from(rinfo.replica_addrs.len().min(usize::from(u8::MAX)))
                                .unwrap_or(u8::MAX);
                        for addr in &rinfo.replica_addrs {
                            if let Some(rx) = self.enqueue_mirror_batch_with_receipt(
                                &coll_name,
                                rinfo.range_id.value(),
                                addr,
                                term,
                                rinfo.epoch.value(),
                                record_count,
                                Arc::clone(&encoded_fragments),
                                expected_peers,
                                need_wait,
                            ) {
                                waiters.push(rx);
                            }
                        }
                    }
                }
                if need_wait && highest_lsn > 0 {
                    pending_quorum.push((
                        rinfo.range_id,
                        rinfo.needed_remote_acks,
                        highest_lsn,
                        rinfo.strict_cfg.clone(),
                        waiters,
                        guards[idx].await_ack(),
                    ));
                }
            }
            let pending_local_fsyncs = fsync_scope.finish();
            let inserted_u64 = u64::try_from(inserted).unwrap_or(u64::MAX);
            (inserted_u64, pending_local_fsyncs, written_ranges)
        };
        drop(guards);
        store_for_fsync
            .complete_deferred_fsyncs(pending_local_fsyncs)
            .map_err(|err| RedDBError::Internal(err.to_string()))?;
        if !pending_quorum.is_empty() {
            self.block_on_cluster(async {
                let mut outer = JoinSet::new();
                for (range_id, needed, highest_lsn, strict_cfg, waiters, pending) in pending_quorum
                {
                    let coord = Arc::clone(self);
                    let coll = coll_name.clone();
                    outer.spawn(async move {
                        let _pending = pending;
                        let strict_ctx = strict_cfg.as_ref().map(|cfg| StrictAckContext {
                            collection: &coll,
                            range_id: range_id.value(),
                            owner_replica: ReplicaDescriptor::new(
                                coord.config.node_id.clone(),
                                coord.replica_region_for(&coord.config.node_id, cfg),
                                coord.local_durability_class(),
                            ),
                            config: cfg.clone(),
                            target_lsn: highest_lsn,
                        });
                        let (acks, fenced_msg, strict_verdict) = coord
                            .wait_for_mirror_acks_detailed(
                                waiters,
                                needed,
                                Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS),
                                strict_ctx,
                                |_| {},
                            )
                            .await;
                        if let Some(msg) = fenced_msg {
                            return Err(RedDBError::ReadOnly(format!(
                                "range {coll}/{} fenced by hot-mirror replica: {msg}",
                                range_id.value()
                            )));
                        }
                        if let Some(verdict_res) = strict_verdict {
                            match verdict_res? {
                                strict_write::StrictAckVerdict::Satisfied { .. }
                                | strict_write::StrictAckVerdict::NotConfigured => {}
                                strict_write::StrictAckVerdict::Unsatisfied { reason, .. } => {
                                    return Err(RedDBError::CommitUncertain {
                                        lsn: highest_lsn,
                                        detail: reason,
                                    });
                                }
                            }
                        }
                        if acks < needed {
                            return Err(RedDBError::CommitUncertain {
                                lsn: highest_lsn,
                                detail: format!(
                                    "cluster hot-mirror quorum not met for {coll}/{} (acks={acks} needed={needed})",
                                    range_id.value()
                                ),
                            });
                        }
                        Ok::<(), RedDBError>(())
                    });
                }
                while let Some(joined) = outer.join_next().await {
                    joined.map_err(|e| RedDBError::Internal(e.to_string()))??;
                }
                Ok::<(), RedDBError>(())
            })??;
        }
        for (rid, lsn) in committed_ranges {
            persist_range_committed_lsn(&store_for_fsync, &coll_name, rid, lsn)?;
            self.record_local_range_committed_lsn(&coll_name, rid, lsn);
        }
        if !written_ranges.is_empty() {
            let origin_region = self.effective_origin_region();
            let now_ms = now_epoch_ms();
            for range_id in written_ranges {
                self.placement_telemetry.record_range_write(
                    &coll_name,
                    range_id,
                    &origin_region,
                    1,
                    now_ms,
                );
            }
        }
        Ok(inserted)
    }
    pub(crate) fn execute_metrics_write(
        self: &Arc<Self>,
        collection: &str,
        write: ClusterMetricsWrite,
        forwarded: bool,
    ) -> RedDBResult<u64> {
        self.sync_from_supervisor_log();
        let id = CollectionId::new(collection)
            .map_err(|err| RedDBError::InvalidOperation(err.to_string()))?;
        let key = metrics_shard_key(&write.tenant, &write.namespace);
        let (owner, range_id, epoch) = {
            let catalog = self.catalog.read();
            let range = catalog.route_shard_key(&id, &key).ok_or_else(|| {
                RedDBError::Internal(format!("missing metrics placement for {collection}"))
            })?;
            (range.owner().clone(), range.range_id(), range.epoch())
        };
        if owner != self.local_identity {
            if forwarded {
                return Err(RedDBError::Internal(
                    "metrics owner changed during forward".into(),
                ));
            }
            let peer = self
                .peer_info(&node_id_from_identity(&owner))
                .ok_or_else(|| RedDBError::Internal("metrics owner unavailable".into()))?;
            let request = ClusterBulkForwardRequest {
                collection: collection.to_string(),
                metrics: Some(write),
                hop: 1,
                ..Default::default()
            };
            self.forwarded_requests_total
                .fetch_add(1, Ordering::Relaxed);
            let reply = self
                .block_on_cluster(self.supervisor.send_forward_bulk_insert_rpc(
                    &peer.grpc_addr,
                    request,
                    Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS),
                ))?
                .map_err(RedDBError::Internal)?;
            return match (reply.ok, reply.invalid_request) {
                (true, _) => Ok(reply.inserted),
                (false, true) => Err(RedDBError::Query(reply.error)),
                (false, false) => Err(RedDBError::Internal(reply.error)),
            };
        }
        let runtime = self.runtime_ref()?;
        let policy =
            runtime.validated_request_commit_policy(Some(self.config.default_commit_policy))?;
        let timeout = Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS);
        let res = self.execute_local_range_write(
            &id,
            &key,
            range_id,
            epoch,
            Some(policy),
            timeout,
            || {
                let ids = crate::server::handlers_metrics::insert_cluster_metrics(
                    &runtime, collection, write,
                )?;
                let count = ids.len() as u64;
                let changes = ids.into_iter().map(|id| {
                    (
                        ChangeOperation::Insert,
                        id.raw(),
                        RANGE_METRICS_KIND.to_string(),
                    )
                });
                Ok((count, count, changes))
            },
        );
        if res.is_ok() && !forwarded {
            self.local_handled_requests_total
                .fetch_add(1, Ordering::Relaxed);
        }
        res
    }
    pub fn handle_forward_bulk_insert(
        self: &Arc<Self>,
        req: ClusterBulkForwardRequest,
    ) -> ClusterBulkForwardReply {
        if let Some(write) = req.metrics {
            return Self::bulk_reply(self.execute_metrics_write(&req.collection, write, true));
        }
        let flavor = if req.prevalidated {
            BulkBinaryFlavor::Prevalidated
        } else {
            BulkBinaryFlavor::Binary
        };
        let decoded = match decode_bulk_binary_payload(&req.bulk_binary_payload, flavor) {
            Ok(d) => d,
            Err(err) => {
                return ClusterBulkForwardReply {
                    error: err.to_string(),
                    ..Default::default()
                };
            }
        };
        let runtime = match self.runtime_ref() {
            Ok(runtime) => runtime,
            Err(error) => return Self::bulk_reply(Err(error)),
        };
        if runtime.auth_store().is_some_and(|store| store.is_enabled())
            && (runtime.tenant_column(&decoded.collection).is_some()
                || crate::runtime::rls_injection::rls_is_enabled(runtime, &decoded.collection))
        {
            return Self::bulk_reply(Err(RedDBError::Query(format!(
                "forwarded binary bulk insert into tenant- or RLS-protected collection '{}' requires client identity",
                decoded.collection
            ))));
        }
        let commit_policy = if req.commit_policy.is_empty() {
            None
        } else {
            CommitPolicy::parse_strict(&req.commit_policy)
        };
        Self::bulk_reply(self.execute_cluster_bulk_insert(
            decoded.collection,
            decoded.columns,
            decoded.rows,
            commit_policy,
            req.hop.min(u32::from(u8::MAX)) as u8,
        ))
    }
    pub(super) fn bulk_reply(result: RedDBResult<u64>) -> ClusterBulkForwardReply {
        match result {
            Ok(inserted) => ClusterBulkForwardReply {
                ok: true,
                inserted,
                ..Default::default()
            },
            Err(RedDBError::MovedRedirect(moved)) => ClusterBulkForwardReply {
                error: format!("MOVED {}", moved.owner_addr),
                moved_json: reddb_wire::encode_moved_redirect(&moved),
                ..Default::default()
            },
            Err(err) => ClusterBulkForwardReply {
                error: forward_error(&err),
                invalid_request: matches!(err, RedDBError::Query(_)),
                ..Default::default()
            },
        }
    }
    pub fn handle_forward_query(
        self: &Arc<Self>,
        req: ClusterForwardRequest,
    ) -> ClusterForwardReply {
        self.handle_forward_query_with_auth(req, false)
    }
    pub fn handle_forward_query_with_auth(
        self: &Arc<Self>,
        req: ClusterForwardRequest,
        peer_authenticated: bool,
    ) -> ClusterForwardReply {
        self.sync_from_supervisor_log();
        let Ok(params) = decode_values_json(&req.params_json) else {
            return ClusterForwardReply {
                error: "invalid forwarded parameters".into(),
                ..Default::default()
            };
        };
        let read_pref =
            match ClusterReadPreference::from_proto(&req.read_preference, req.max_lag_ms) {
                Ok(pref) => pref,
                Err(err) => {
                    return ClusterForwardReply {
                        error: err,
                        ..Default::default()
                    };
                }
            };
        let has_identity_fields = !req.principal.is_empty()
            || !req.role.is_empty()
            || !req.tenant.is_empty()
            || !req.principal_tenant.is_empty()
            || !req.client_ip.is_empty();
        if has_identity_fields && !peer_authenticated {
            return ClusterForwardReply {
                error: "forwarded client identity requires authenticated supervisor channel (shared secret or mTLS)".into(),
                ..Default::default()
            };
        }
        if !req.principal_tenant.is_empty() && req.principal.is_empty() {
            return ClusterForwardReply {
                error: "forwarded principal_tenant requires non-empty principal".into(),
                ..Default::default()
            };
        }
        let verified_identity: Option<(crate::auth::UserId, crate::auth::Role)> =
            if !req.principal.is_empty() || !req.role.is_empty() {
                if req.anonymous_request {
                    return ClusterForwardReply {
                        error: "forwarded query cannot be both authenticated and anonymous".into(),
                        ..Default::default()
                    };
                }
                if req.principal.is_empty() {
                    return ClusterForwardReply {
                        error: "forwarded role requires non-empty principal".into(),
                        ..Default::default()
                    };
                }
                let Some(role) = crate::auth::Role::from_str(&req.role) else {
                    return ClusterForwardReply {
                        error: format!("invalid forwarded role '{}'", req.role),
                        ..Default::default()
                    };
                };
                let user_id = if req.principal_tenant.is_empty() {
                    crate::auth::UserId::platform(req.principal.clone())
                } else {
                    crate::auth::UserId::scoped(req.principal_tenant.clone(), req.principal.clone())
                };
                Some((user_id, role))
            } else {
                None
            };
        let forwarded_tenant = (!req.tenant.is_empty()).then(|| req.tenant.clone());
        let client_ip = match req.client_ip.as_str() {
            "" => None,
            raw => match raw.parse::<std::net::IpAddr>() {
                Ok(ip) => Some(ip),
                Err(_) => {
                    return ClusterForwardReply {
                        error: "invalid forwarded client address".into(),
                        ..Default::default()
                    };
                }
            },
        };
        let effective_read_only = req.read_only
            || read_pref.uses_mirrors()
            || verified_identity
                .as_ref()
                .is_some_and(|(_, role)| !role.can_write());
        if let Some(reply) =
            online_schema_host::handle_inbound_schema_admin_rpc(self, &req.sql, peer_authenticated)
        {
            return reply;
        }
        if let Some(reply) = online_schema_host::handle_inbound_schema_backfill_rpc(self, &req.sql)
        {
            return reply;
        }
        if let Some(reply) =
            changefeed_host::handle_inbound_changefeed_admin_rpc(self, &req.sql, peer_authenticated)
        {
            return reply;
        }
        if let Some(reply) =
            changefeed_host::handle_inbound_changefeed_scan_rpc(self, &req.sql, peer_authenticated)
        {
            return reply;
        }
        if let Some(reply) =
            multi_raft_host::handle_inbound_block3_admin_rpc(self, &req.sql, peer_authenticated)
        {
            return reply;
        }
        if req
            .sql
            .starts_with(crate::cluster::distributed_join::INTERNAL_DIST_JOIN_PREFIX)
        {
            let _fwd_ctx_guard = self.runtime_ref().ok().map(|rt| {
                ForwardedContextGuard::enter(
                    rt,
                    verified_identity.clone(),
                    req.anonymous_request,
                    forwarded_tenant.clone(),
                    client_ip,
                    read_pref,
                    true,
                )
            });
            if let Some(reply) =
                distributed_join_host::handle_inbound_join_fragment_rpc(self, &req.sql)
            {
                return reply;
            }
        }
        let (unwrapped_policy_envelope, remote_txn_conn_id) =
            match decode_remote_txn_v1(&req.commit_policy) {
                Ok(Some((inner, conn_id))) => (inner, Some(conn_id)),
                Ok(None) => (req.commit_policy.clone(), None),
                Err(err) => {
                    return ClusterForwardReply {
                        error: err,
                        ..Default::default()
                    };
                }
            };
        let leg_cut = match decode_leg_cut(&unwrapped_policy_envelope) {
            Ok(cut) => cut,
            Err(err) => {
                return ClusterForwardReply {
                    error: err,
                    ..Default::default()
                };
            }
        };
        let raw_policy = leg_cut
            .as_ref()
            .map(|c| c.raw_commit_policy.as_str())
            .unwrap_or(unwrapped_policy_envelope.as_str());
        let commit_policy = if raw_policy.is_empty() {
            None
        } else {
            CommitPolicy::parse_strict(raw_policy)
        };
        let build_moved_reply = |collection: &str, range: &RangeOwnership| -> ClusterForwardReply {
            let owner_id = node_id_from_identity(range.owner());
            let owner_addr = self
                .peer_info(&owner_id)
                .map(|p| p.preferred_client_addr())
                .unwrap_or(owner_id);
            let moved = MovedRedirect {
                slot: None,
                collection: collection.to_string(),
                range_id: range.range_id().value(),
                owner_addr,
                ownership_epoch: range.epoch().value(),
                catalog_version: range.version().value(),
                reason: "stale_forward_epoch".to_string(),
            };
            ClusterForwardReply {
                ok: false,
                statement_type: String::new(),
                affected: 0,
                rows_json: Vec::new(),
                bookmark: String::new(),
                error: format!("MOVED {}", moved.owner_addr),
                moved_json: reddb_wire::encode_moved_redirect(&moved),
                served_ranges: Vec::new(),
            }
        };
        let mut mirror_cut_mode = false;
        let mut owner_pruned_cut_mode = false;
        let expected_local_cut: Option<(CollectionId, Vec<LegRangeCut>)> = if let Some(ref cut) =
            leg_cut
        {
            if req.collection.is_empty() || cut.collection != req.collection {
                return ClusterForwardReply {
                    error: "scatter leg cut collection mismatch".into(),
                    ..Default::default()
                };
            }
            if cut.owner_id != self.config.node_id {
                return ClusterForwardReply {
                    error: SCATTER_UNAVAILABLE.into(),
                    ..Default::default()
                };
            }
            let Ok(coll_id) = CollectionId::new(&req.collection) else {
                return ClusterForwardReply {
                    error: format!("invalid collection '{}'", req.collection),
                    ..Default::default()
                };
            };
            let normalized_cuts: Vec<LegRangeCut> =
                if self.catalog.read().shard_key_mode(&coll_id) == Some(ShardKeyMode::Ordered) {
                    cut.ranges
                        .iter()
                        .map(|c| LegRangeCut {
                            range_id: c.range_id,
                            slot_start: 0,
                            slot_end: PRODUCTION_HASH_SLOT_COUNT,
                            epoch: c.epoch,
                        })
                        .collect()
                } else {
                    cut.ranges.clone()
                };
            if read_pref.uses_mirrors() {
                if !self.verify_mirror_cuts_now(&coll_id, &normalized_cuts, read_pref) {
                    return ClusterForwardReply {
                        error: SCATTER_UNAVAILABLE.into(),
                        ..Default::default()
                    };
                }
                mirror_cut_mode = true;
            } else {
                let actual_before = self.owned_range_cuts_now(&coll_id);
                let cut_matches = if cut.pruned {
                    !normalized_cuts.is_empty()
                        && normalized_cuts.iter().all(|c| actual_before.contains(c))
                } else {
                    actual_before == normalized_cuts
                };
                if !cut_matches {
                    return ClusterForwardReply {
                        error: SCATTER_UNAVAILABLE.into(),
                        ..Default::default()
                    };
                }
                owner_pruned_cut_mode = cut.pruned;
            }
            Some((coll_id, normalized_cuts))
        } else if req.local_only && !req.collection.is_empty() {
            if read_pref.uses_mirrors() {
                return ClusterForwardReply {
                    error: "local_only mirror scatter leg requires explicit leg cut envelope"
                        .into(),
                    ..Default::default()
                };
            }
            if req.expected_range_id == 0 && req.expected_epoch == 0 {
                return ClusterForwardReply {
                        error: "local_only forward query requires explicit expected range/epoch cut (unchecked 0,0 rejected)".into(),
                        ..Default::default()
                    };
            }
            if req.expected_range_id == 0 || req.expected_epoch == 0 {
                return ClusterForwardReply {
                    error: "incomplete expected range_id/epoch on forwarded query".into(),
                    ..Default::default()
                };
            }
            let Ok(coll_id) = CollectionId::new(&req.collection) else {
                return ClusterForwardReply {
                    error: format!("invalid collection '{}'", req.collection),
                    ..Default::default()
                };
            };
            let range_snapshot = self
                .catalog
                .read()
                .range(&coll_id, RangeId::new(req.expected_range_id))
                .cloned();
            let Some(range) = range_snapshot else {
                return ClusterForwardReply {
                    error: format!(
                        "expected range {} not found in collection '{}'",
                        req.expected_range_id, req.collection
                    ),
                    ..Default::default()
                };
            };
            if range.owner() != &self.local_identity || range.epoch().value() > req.expected_epoch {
                return build_moved_reply(&req.collection, &range);
            }
            if range.epoch().value() < req.expected_epoch {
                return ClusterForwardReply {
                    error: format!(
                        "expected future epoch {} exceeds local epoch {} for range {}",
                        req.expected_epoch,
                        range.epoch().value(),
                        req.expected_range_id
                    ),
                    ..Default::default()
                };
            }
            let actual_before = self.owned_range_cuts_now(&coll_id);
            if actual_before.len() != 1
                || actual_before[0].range_id != req.expected_range_id
                || actual_before[0].epoch != req.expected_epoch
            {
                return ClusterForwardReply {
                    error: SCATTER_UNAVAILABLE.into(),
                    ..Default::default()
                };
            }
            Some((coll_id, actual_before))
        } else if !req.collection.is_empty()
            && (req.expected_range_id > 0 || req.expected_epoch > 0)
        {
            if req.expected_range_id == 0 || req.expected_epoch == 0 {
                return ClusterForwardReply {
                    error: "incomplete expected range_id/epoch on forwarded query".into(),
                    ..Default::default()
                };
            }
            let Ok(coll_id) = CollectionId::new(&req.collection) else {
                return ClusterForwardReply {
                    error: format!("invalid collection '{}'", req.collection),
                    ..Default::default()
                };
            };
            let range_snapshot = self
                .catalog
                .read()
                .range(&coll_id, RangeId::new(req.expected_range_id))
                .cloned();
            let Some(range) = range_snapshot else {
                return ClusterForwardReply {
                    error: format!(
                        "expected range {} not found in collection '{}'",
                        req.expected_range_id, req.collection
                    ),
                    ..Default::default()
                };
            };
            if read_pref.uses_mirrors() {
                let single_cut = LegRangeCut::from_range(&range);
                if range.role_of(&self.local_identity) != RangeRole::Replica
                    || range.epoch().value() != req.expected_epoch
                    || !self.verify_mirror_cuts_now(&coll_id, &[single_cut], read_pref)
                {
                    return ClusterForwardReply {
                        error: SCATTER_UNAVAILABLE.into(),
                        ..Default::default()
                    };
                }
            } else {
                if range.owner() != &self.local_identity
                    || range.epoch().value() > req.expected_epoch
                {
                    return build_moved_reply(&req.collection, &range);
                }
                if range.epoch().value() < req.expected_epoch {
                    return ClusterForwardReply {
                        error: format!(
                            "expected future epoch {} exceeds local epoch {} for range {}",
                            req.expected_epoch,
                            range.epoch().value(),
                            req.expected_range_id
                        ),
                        ..Default::default()
                    };
                }
            }
            None
        } else {
            None
        };
        let runtime_for_guard = self.runtime_ref().ok();
        if let Some(runtime) = runtime_for_guard {
            if runtime.auth_store().is_some_and(|store| store.is_enabled()) {
                let mut tables = Vec::new();
                if !req.collection.is_empty() {
                    tables.push(req.collection.clone());
                }
                if let Ok(expr) = parse_multi(&req.sql) {
                    tables.extend(crate::runtime::impl_core::collect_table_refs(&expr));
                }
                if let Some(protected) = tables
                    .iter()
                    .find(|table| Self::collection_requires_client_identity(runtime, table))
                {
                    if !peer_authenticated
                        || (verified_identity.is_none() && !req.anonymous_request)
                    {
                        return ClusterForwardReply {
                            error: format!(
                                "forwarded query on protected collection '{protected}' requires verified client identity"
                            ),
                            ..Default::default()
                        };
                    }
                }
            }
        }
        let forwarded_origin_region =
            (!req.origin_region.trim().is_empty()).then(|| req.origin_region.trim().to_owned());
        let _origin_region_guard = ForwardedOriginRegionGuard::enter(forwarded_origin_region);
        let _conn_id_guard = remote_txn_conn_id.map(ForwardedConnectionIdGuard::enter);
        let _fwd_ctx_guard = runtime_for_guard.map(|rt| {
            ForwardedContextGuard::enter(
                rt,
                verified_identity.clone(),
                req.anonymous_request,
                forwarded_tenant.clone(),
                client_ip,
                read_pref,
                effective_read_only,
            )
        });
        let _mirror_scope_guard = if mirror_cut_mode {
            expected_local_cut
                .as_ref()
                .map(|(_, cuts)| MirrorScatterRangeScopeGuard::enter(cuts.clone()))
        } else {
            None
        };
        let _owner_pruned_scope_guard = if owner_pruned_cut_mode {
            expected_local_cut
                .as_ref()
                .map(|(_, cuts)| OwnerPrunedScatterRangeScopeGuard::enter(cuts.clone()))
        } else {
            None
        };
        let fwd_req_opts = crate::server::query_envelope::QueryRequestOptions {
            operation_id: (!req.operation_id.is_empty()).then(|| req.operation_id.clone()),
            operation_created_at_ms: (req.operation_created_at_ms > 0)
                .then_some(req.operation_created_at_ms),
            allow_partial_regions: req.allow_partial_regions,
            range_trace: false,
            min_bookmark: (!req.min_bookmark.is_empty()).then(|| req.min_bookmark.clone()),
            bookmark_wait_timeout_ms: if !req.min_bookmark.is_empty() {
                Some(
                    req.bookmark_wait_timeout_ms
                        .min(crate::runtime::MAX_BOOKMARK_WAIT_TIMEOUT_MS),
                )
            } else {
                (req.bookmark_wait_timeout_ms > 0).then_some(
                    req.bookmark_wait_timeout_ms
                        .min(crate::runtime::MAX_BOOKMARK_WAIT_TIMEOUT_MS),
                )
            },
            causal_fallback: (!req.causal_fallback.is_empty()).then(|| req.causal_fallback.clone()),
        };
        let _fwd_req_opts_guard =
            crate::server::query_envelope::QueryExecutionMetadataScope::enter(fwd_req_opts);
        let hop_u8 = u8::try_from(req.hop.min(u32::from(u8::MAX))).unwrap_or(u8::MAX);
        let exec =
            match self.intercept_query(&req.sql, &params, commit_policy, hop_u8, req.local_only) {
                Ok(Some(res)) => Ok(res),
                Ok(None) => match self.runtime_ref() {
                    Ok(rt) => {
                        let _guard = LocalExecGuard::enter();
                        rt.execute_query_with_params(&req.sql, &params)
                    }
                    Err(err) => Err(err),
                },
                Err(err) => Err(err),
            };
        if exec.is_ok() {
            if let Some((ref coll_id, ref expected_cuts)) = expected_local_cut {
                let still_valid = if mirror_cut_mode {
                    self.verify_mirror_cuts_now(coll_id, expected_cuts, read_pref)
                } else if owner_pruned_cut_mode {
                    let actual_after = self.owned_range_cuts_now(coll_id);
                    expected_cuts.iter().all(|c| actual_after.contains(c))
                } else {
                    self.owned_range_cuts_now(coll_id) == *expected_cuts
                };
                if !still_valid {
                    return ClusterForwardReply {
                        error: SCATTER_UNAVAILABLE.into(),
                        ..Default::default()
                    };
                }
            }
        }
        match exec.and_then(encode_runtime_result_to_forward_reply) {
            Ok(mut reply) => {
                if let Some((ref coll_id, ref expected_cuts)) = expected_local_cut {
                    reply.served_ranges = expected_cuts.iter().map(|c| c.range_id).collect();
                    let inner_bookmark = std::mem::take(&mut reply.bookmark);
                    reply.bookmark = encode_leg_served_v1(
                        coll_id.as_str(),
                        &self.config.node_id,
                        expected_cuts,
                        &inner_bookmark,
                    );
                }
                reply
            }
            Err(RedDBError::MovedRedirect(moved)) => ClusterForwardReply {
                ok: false,
                statement_type: String::new(),
                affected: 0,
                rows_json: Vec::new(),
                bookmark: String::new(),
                error: format!("MOVED {}", moved.owner_addr),
                moved_json: reddb_wire::encode_moved_redirect(&moved),
                served_ranges: Vec::new(),
            },
            Err(err) => ClusterForwardReply {
                ok: false,
                statement_type: String::new(),
                affected: 0,
                rows_json: Vec::new(),
                bookmark: String::new(),
                error: forward_error(&err),
                moved_json: Vec::new(),
                served_ranges: Vec::new(),
            },
        }
    }
}
