use super::*;

impl LiveClusterCoordinator {
    pub async fn split_range_online(
        self: &Arc<Self>,
        collection: &str,
        range_id: u64,
        target_replica_id: Option<&str>,
    ) -> RedDBResult<(WireRangeOwnership, WireRangeOwnership)> {
        self.sync_from_supervisor_log();
        let coll_id = CollectionId::new(collection)
            .map_err(|e| RedDBError::InvalidOperation(e.to_string()))?;
        let (range, max_range_id) = {
            let catalog = self.catalog.read();
            let Some(range) = catalog.range(&coll_id, RangeId::new(range_id)).cloned() else {
                return Err(RedDBError::InvalidOperation(format!(
                    "range {collection}/{range_id} not found in cluster catalog"
                )));
            };
            let max_id = catalog
                .ranges_for(&coll_id)
                .map(|r| r.range_id().value())
                .max()
                .unwrap_or(range_id);
            (range, max_id)
        };
        self.require_complete_range(collection, range.range_id())?;
        let wire_orig = WireRangeOwnership::from_range(&range);
        if wire_orig.slot_end.saturating_sub(wire_orig.slot_start) < 2 {
            return Err(RedDBError::InvalidOperation(format!(
                "range {collection}/{range_id} covers fewer than 2 slots ([{}, {})) and cannot be split",
                wire_orig.slot_start, wire_orig.slot_end
            )));
        }
        let mid_slot = wire_orig.slot_start + (wire_orig.slot_end - wire_orig.slot_start) / 2;
        let new_range_id = RangeId::new(max_range_id.saturating_add(1));
        if let Some(target_id) = target_replica_id.filter(|s| !s.is_empty()) {
            if self.is_member_draining(target_id) {
                return Err(RedDBError::InvalidOperation(format!(
                    "cannot split range onto draining member `{target_id}`"
                )));
            }
        }
        let target_identity = target_replica_id
            .filter(|s| !s.is_empty())
            .map(node_identity_for_id)
            .unwrap_or_else(|| range.owner().clone());
        let split = split_range(
            &range,
            &mid_slot.to_be_bytes(),
            SplitSide::Upper,
            new_range_id,
            target_identity,
        )
        .map_err(|err| RedDBError::InvalidOperation(format!("split_range failed: {err}")))?;
        let retained_wire = WireRangeOwnership::from_range(split.retained());
        let moved_wire = WireRangeOwnership::from_range(split.moved());
        let event = ClusterCatalogEvent::SplitRange {
            retained: retained_wire.clone(),
            moved: moved_wire.clone(),
        };
        let payload = serde_json::to_vec(&event)
            .map_err(|err| RedDBError::Internal(format!("serialize SplitRange: {err}")))?;
        let reply = self
            .supervisor
            .propose_to_leader(DurableControlPlaneKind::OwnershipTransition, payload)
            .await
            .map_err(|err| RedDBError::Internal(format!("propose SplitRange: {err}")))?;
        if !reply.committed {
            return Err(RedDBError::Internal(format!(
                "SplitRange not committed by supervisor quorum: {}",
                reply.error
            )));
        }
        let deadline = Instant::now() + Duration::from_millis(CATALOG_SYNC_WAIT_MS);
        while Instant::now() < deadline {
            self.sync_from_supervisor_log();
            if self.catalog.read().range(&coll_id, new_range_id).is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        self.apply_catalog_event(event);
        if self.supervisor.is_control_leader() {
            let _ = self.supervisor.broadcast_heartbeat_once().await;
        }
        Ok((retained_wire, moved_wire))
    }
    fn lookup_merge_pair(
        &self,
        coll_id: &CollectionId,
        collection: &str,
        left_range_id: u64,
        right_range_id: u64,
    ) -> RedDBResult<(RangeOwnership, RangeOwnership)> {
        let catalog = self.catalog.read();
        let left = catalog
            .range(coll_id, RangeId::new(left_range_id))
            .cloned()
            .ok_or_else(|| {
                RedDBError::InvalidOperation(format!(
                    "range {collection}/{left_range_id} not found in cluster catalog"
                ))
            })?;
        let right = catalog
            .range(coll_id, RangeId::new(right_range_id))
            .cloned()
            .ok_or_else(|| {
                RedDBError::InvalidOperation(format!(
                    "range {collection}/{right_range_id} not found in cluster catalog"
                ))
            })?;
        Ok((left, right))
    }
    pub async fn merge_ranges_online(
        self: &Arc<Self>,
        collection: &str,
        left_range_id: u64,
        right_range_id: u64,
    ) -> RedDBResult<serde_json::Value> {
        self.sync_from_supervisor_log();
        self.protocol_state
            .read()
            .require_capability(crate::cluster::protocol_version::ClusterCapability::RangeMerge)
            .map_err(|err| RedDBError::InvalidOperation(err.to_string()))?;
        let coll_id = CollectionId::new(collection)
            .map_err(|e| RedDBError::InvalidOperation(e.to_string()))?;
        if left_range_id == 0 || right_range_id == 0 {
            return Err(RedDBError::InvalidOperation(
                "merge_ranges_online requires left_range_id > 0 and right_range_id > 0".into(),
            ));
        }
        if left_range_id == right_range_id {
            return Err(RedDBError::InvalidOperation(format!(
                "cannot merge range {collection}/{left_range_id} with itself"
            )));
        }
        let (initial_left, initial_right) =
            self.lookup_merge_pair(&coll_id, collection, left_range_id, right_range_id)?;
        if initial_left.owner() != initial_right.owner() {
            let target_owner = node_id_from_identity(initial_left.owner());
            let _ = self
                .rebalance_range_online(collection, right_range_id, &target_owner)
                .await?;
            self.sync_from_supervisor_log();
        }
        let (left, right) =
            self.lookup_merge_pair(&coll_id, collection, left_range_id, right_range_id)?;
        let merged = crate::cluster::move_range::merge_ranges(&left, &right)
            .map_err(|err| RedDBError::InvalidOperation(format!("merge_ranges failed: {err}")))?;
        let surviving_wire = WireRangeOwnership::from_range(merged.surviving());
        let absorbed_id = merged.absorbed_range_id();
        let event = ClusterCatalogEvent::MergeRanges {
            surviving: surviving_wire.clone(),
            absorbed_range_id: absorbed_id.value(),
        };
        let payload = serde_json::to_vec(&event)
            .map_err(|err| RedDBError::Internal(format!("serialize MergeRanges: {err}")))?;
        let reply = self
            .supervisor
            .propose_to_leader(DurableControlPlaneKind::OwnershipTransition, payload)
            .await
            .map_err(|err| RedDBError::Internal(format!("propose MergeRanges: {err}")))?;
        if !reply.committed {
            return Err(RedDBError::Internal(format!(
                "MergeRanges not committed by supervisor quorum: {}",
                reply.error
            )));
        }
        let deadline = Instant::now() + Duration::from_millis(CATALOG_SYNC_WAIT_MS);
        while Instant::now() < deadline {
            self.sync_from_supervisor_log();
            if self.catalog.read().range(&coll_id, absorbed_id).is_none() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        if self.catalog.read().range(&coll_id, absorbed_id).is_some() {
            self.apply_catalog_event(event);
        }
        self.auto_merges_total.fetch_add(1, Ordering::Relaxed);
        self.publish_topology_snapshot();
        if self.supervisor.is_control_leader() {
            let _ = self.supervisor.broadcast_heartbeat_once().await;
        }
        Ok(serde_json::json!({
            "ok": true,
            "collection": collection,
            "surviving_range_id": surviving_wire.range_id,
            "absorbed_range_id": absorbed_id.value(),
            "owner_id": surviving_wire.owner_id,
            "slot_start": surviving_wire.slot_start,
            "slot_end": surviving_wire.slot_end,
            "epoch": surviving_wire.ownership_epoch,
            "catalog_version": surviving_wire.catalog_version,
        }))
    }
    pub fn merge_ranges_online_blocking(
        self: &Arc<Self>,
        collection: &str,
        left_range_id: u64,
        right_range_id: u64,
    ) -> RedDBResult<serde_json::Value> {
        self.block_on_cluster(self.merge_ranges_online(collection, left_range_id, right_range_id))?
    }
    pub async fn rebalance_range_online(
        self: &Arc<Self>,
        collection: &str,
        range_id: u64,
        new_owner_id: &str,
    ) -> RedDBResult<WireRangeOwnership> {
        self.transfer_range(collection, range_id, new_owner_id, None)
            .await
    }
    pub(crate) async fn transfer_range_as_owner(
        self: &Arc<Self>,
        collection: &str,
        range_id: u64,
        new_owner_id: &str,
        version: u64,
    ) -> RedDBResult<WireRangeOwnership> {
        self.transfer_range(collection, range_id, new_owner_id, Some(version))
            .await
    }
    pub(super) async fn wait_range_write_acks_drained(
        &self,
        range_lock: &Arc<Mutex<RangeWriteState>>,
        collection: &str,
        range_id: u64,
    ) -> RedDBResult<()> {
        let drained_notify = range_lock.lock().ack_drained_notifier();
        let deadline = Instant::now() + MIRROR_DELIVERY_TIMEOUT;
        loop {
            let notified = drained_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if range_lock.lock().awaiting_acks_count() == 0 {
                return Ok(());
            }
            if self.supervisor.is_stopped() {
                return Err(RedDBError::InvalidOperation(
                    "range changed during owner transfer".into(),
                ));
            }
            let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
                return Err(RedDBError::Internal(format!(
                    "timed out waiting for in-flight writes to drain on {collection}/{range_id}"
                )));
            };
            let _ = tokio::time::timeout(remaining, notified).await;
        }
    }
    pub(super) async fn transfer_range(
        self: &Arc<Self>,
        collection: &str,
        range_id: u64,
        new_owner_id: &str,
        expected_version: Option<u64>,
    ) -> RedDBResult<WireRangeOwnership> {
        self.sync_from_supervisor_log();
        let coll_id = CollectionId::new(collection)
            .map_err(|e| RedDBError::InvalidOperation(e.to_string()))?;
        let target_peer = self.peer_info(new_owner_id).ok_or_else(|| {
            RedDBError::InvalidOperation(format!("unknown target node `{new_owner_id}`"))
        })?;
        if target_peer.is_witness {
            return Err(RedDBError::InvalidOperation(format!(
                "cannot transfer data range to witness node `{new_owner_id}`"
            )));
        }
        if self.is_member_draining(new_owner_id) {
            return Err(RedDBError::InvalidOperation(format!(
                "cannot transfer data range to draining node `{new_owner_id}`"
            )));
        }
        let range = {
            let catalog = self.catalog.read();
            catalog
                .range(&coll_id, RangeId::new(range_id))
                .cloned()
                .ok_or_else(|| {
                    RedDBError::InvalidOperation(format!("range {collection}/{range_id} not found"))
                })?
        };
        let old_owner_id = node_id_from_identity(range.owner());
        let stale = || RedDBError::InvalidOperation("range changed during owner transfer".into());
        if expected_version.is_some_and(|version| {
            version != range.version().value() || range.owner() != &self.local_identity
        }) {
            return Err(stale());
        }
        if old_owner_id == new_owner_id {
            return Ok(WireRangeOwnership::from_range(&range));
        }
        if range.owner() != &self.local_identity {
            let source = self.peer_info(&old_owner_id).ok_or_else(stale)?;
            self.supervisor
                .send_transfer_range_rpc(
                    &source.grpc_addr,
                    ClusterBackfillRangeRequest {
                        collection: collection.to_string(),
                        range_id,
                        target_node_id: new_owner_id.to_string(),
                        expected_catalog_version: range.version().value(),
                        ..Default::default()
                    },
                    BACKFILL_TIMEOUT * 3,
                )
                .await
                .map_err(RedDBError::Internal)?;
            self.sync_from_supervisor_log();
            return self
                .catalog
                .read()
                .range(&coll_id, RangeId::new(range_id))
                .filter(|current| {
                    current.epoch() > range.epoch()
                        && current.owner() == &node_identity_for_id(new_owner_id)
                })
                .map(WireRangeOwnership::from_range)
                .ok_or_else(stale);
        }
        let term = self.supervisor.current_term();
        let write_term = term.max(1);
        let range_version = range.version().value();
        let range_epoch = range.epoch().value();
        let new_owner_identity = node_identity_for_id(new_owner_id);
        let already_replica = range
            .hot_mirror_replicas()
            .iter()
            .any(|id| id == &new_owner_identity);
        let known_ddl = self.known_ddl_sqls.read().get(collection).cloned();
        if let Some((sql, shard_col)) = known_ddl {
            let req = ClusterDdlSyncRequest {
                collection: collection.to_string(),
                sql,
                shard_column: shard_col,
                origin_node_id: self.config.node_id.clone(),
            };
            let _ = self
                .supervisor
                .send_replicate_range_ddl_rpc(
                    &target_peer.grpc_addr,
                    req,
                    Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS),
                )
                .await;
        }
        let range_lock = self.range_write_lock(collection, range_id);
        let initial_revision = range_lock.lock().handoff_revision().ok();
        let start_lsn = self.local_range_applied_lsn(collection, range_id);
        let probe_timeout = Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS);
        let fast_path_lsn = if already_replica {
            let probe = self
                .supervisor
                .send_probe_range_cursor_rpc(
                    &target_peer.grpc_addr,
                    ClusterRangeCursorProbeRequest {
                        collection: collection.to_string(),
                        range_id,
                        expected_epoch: range_epoch,
                    },
                    probe_timeout,
                )
                .await
                .map_err(|err| {
                    RedDBError::Internal(format!(
                        "transfer_range target `{new_owner_id}` unreachable before base copy: {err}"
                    ))
                })?;
            if !probe.ok {
                return Err(RedDBError::Internal(format!(
                    "transfer_range target `{new_owner_id}` cursor probe failed: {}",
                    probe.error
                )));
            }
            let cur_lsn = self.local_range_applied_lsn(collection, range_id);
            let rollback_free = initial_revision.is_none_or(|rev| rev == 0);
            let target_term_matches = probe.term > 0 && probe.term <= write_term;
            let wal_covers_tail = if probe.applied_lsn == cur_lsn {
                self.recovery_wal
                    .lock()
                    .has_tip(collection, range_id, cur_lsn)
            } else {
                self.recovery_wal
                    .lock()
                    .delta_after(
                        collection,
                        range_id,
                        range_epoch,
                        write_term,
                        probe.applied_lsn,
                        cur_lsn,
                    )
                    .is_some()
            };
            let exact_watermark_match = rollback_free
                && probe.applied_lsn == cur_lsn
                && self
                    .promotion_watermark(&range, &old_owner_id)
                    .zip(self.promotion_watermark(&range, new_owner_id))
                    .is_some_and(|((owner_term, owner_lsn), (target_term, target_lsn))| {
                        target_term >= owner_term
                            && rebalance_target_proven_caught_up(
                                already_replica,
                                owner_lsn,
                                target_lsn,
                            )
                    });
            if probe.gap_free
                && probe.applied_lsn > 0
                && probe.applied_lsn <= cur_lsn
                && probe.epoch == range_epoch
                && target_term_matches
                && (exact_watermark_match || (rollback_free && wal_covers_tail))
            {
                Some(probe.applied_lsn)
            } else {
                None
            }
        } else {
            None
        };
        let mut synced_lsn = match fast_path_lsn {
            Some(lsn) => lsn,
            None => match self
                .backfill_range_from_source(&range, new_owner_id, None, None)
                .await
            {
                Ok((_, snapshot_lsn)) => snapshot_lsn,
                Err(err) if already_replica => {
                    let cur_lsn = self.local_range_applied_lsn(collection, range_id);
                    let recovered = self
                        .supervisor
                        .send_probe_range_cursor_rpc(
                            &target_peer.grpc_addr,
                            ClusterRangeCursorProbeRequest {
                                collection: collection.to_string(),
                                range_id,
                                expected_epoch: range_epoch,
                            },
                            probe_timeout,
                        )
                        .await
                        .ok()
                        .filter(|probe| {
                            probe.ok
                                && probe.gap_free
                                && probe.applied_lsn > 0
                                && probe.applied_lsn >= start_lsn
                                && probe.applied_lsn <= cur_lsn
                                && probe.epoch == range_epoch
                                && probe.term > 0
                                && probe.term <= write_term
                                && (probe.applied_lsn == cur_lsn
                                    || self
                                        .recovery_wal
                                        .lock()
                                        .delta_after(
                                            collection,
                                            range_id,
                                            range_epoch,
                                            write_term,
                                            probe.applied_lsn,
                                            cur_lsn,
                                        )
                                        .is_some())
                        })
                        .map(|probe| probe.applied_lsn);
                    match recovered {
                        Some(lsn) => lsn,
                        None => return Err(err),
                    }
                }
                Err(err) => return Err(err),
            },
        };
        for _round in 0..TRANSFER_PRE_CUTOVER_MAX_ROUNDS {
            let cur_lsn = self.local_range_applied_lsn(collection, range_id);
            if cur_lsn <= synced_lsn.saturating_add(TRANSFER_PRE_CUTOVER_CONVERGENCE_LAG) {
                break;
            }
            let (delta_sent, next_synced_lsn) = self
                .catch_up_target_via_recovery_wal(
                    &range,
                    new_owner_id,
                    &target_peer.grpc_addr,
                    term,
                    synced_lsn,
                    TRANSFER_PRE_CUTOVER_CONVERGENCE_LAG,
                )
                .await?;
            synced_lsn = next_synced_lsn;
            if delta_sent == 0 {
                break;
            }
            let remaining_lag = self
                .local_range_applied_lsn(collection, range_id)
                .saturating_sub(synced_lsn);
            if remaining_lag <= TRANSFER_PRE_CUTOVER_CONVERGENCE_LAG {
                break;
            }
        }
        let mut drain_guard = RangeWriteState::begin_transfer_drain(&range_lock, range_version)?;
        self.wait_range_write_acks_drained(&range_lock, collection, range_id)
            .await?;
        let (final_sent, final_synced_lsn) = self
            .catch_up_target_via_recovery_wal(
                &range,
                new_owner_id,
                &target_peer.grpc_addr,
                term,
                synced_lsn,
                0,
            )
            .await?;
        if final_sent == 0 {
            let probe = self
                .supervisor
                .send_probe_range_cursor_rpc(
                    &target_peer.grpc_addr,
                    ClusterRangeCursorProbeRequest {
                        collection: collection.to_string(),
                        range_id,
                        expected_epoch: range_epoch,
                    },
                    probe_timeout,
                )
                .await
                .map_err(|err| {
                    RedDBError::Internal(format!(
                        "transfer_range target `{new_owner_id}` unreachable at cutover: {err}"
                    ))
                })?;
            if !probe.ok
                || !probe.gap_free
                || probe.applied_lsn < final_synced_lsn
                || (final_synced_lsn > 0 && probe.epoch != range_epoch)
            {
                return Err(RedDBError::Internal(format!(
                    "transfer_range target `{new_owner_id}` not caught up at cutover \
                     (ok={}, gap_free={}, applied_lsn={}, expected_lsn={}, epoch={}, expected_epoch={}, err={})",
                    probe.ok,
                    probe.gap_free,
                    probe.applied_lsn,
                    final_synced_lsn,
                    probe.epoch,
                    range_epoch,
                    probe.error
                )));
            }
        }
        let rf = range.placement().replication_factor().max(1);
        let target_replica_count = rf.saturating_sub(1);
        let mut new_replicas: Vec<NodeIdentity> = Vec::with_capacity(target_replica_count);
        if target_replica_count > 0 {
            new_replicas.push(range.owner().clone());
        }
        for rep in range.hot_mirror_replicas() {
            if new_replicas.len() >= target_replica_count {
                break;
            }
            if rep != &new_owner_identity && !new_replicas.contains(rep) {
                new_replicas.push(rep.clone());
            }
        }
        if new_replicas.len() < target_replica_count {
            let draining = self.draining_peers.read().clone();
            let data_peers: Vec<NodeIdentity> = self
                .peers
                .read()
                .values()
                .filter(|p| {
                    !p.is_witness && p.node_id != new_owner_id && !draining.contains(&p.node_id)
                })
                .map(ClusterPeerInfo::identity)
                .collect();
            for cand in data_peers {
                if new_replicas.len() >= target_replica_count {
                    break;
                }
                if !new_replicas.contains(&cand) {
                    new_replicas.push(cand);
                }
            }
        }
        let updated = range.transfer_to(new_owner_identity, new_replicas);
        let updated_wire = WireRangeOwnership::from_range(&updated);
        let event = ClusterCatalogEvent::UpdateRange {
            range: updated_wire.clone(),
        };
        let payload = serde_json::to_vec(&event)
            .map_err(|err| RedDBError::Internal(format!("serialize UpdateRange: {err}")))?;
        {
            let mut state = range_lock.lock();
            self.sync_from_supervisor_log();
            if self.catalog.read().range(&coll_id, RangeId::new(range_id)) != Some(&range)
                || self.supervisor.current_term() != term
                || !self.supervisor.has_valid_cluster_lease()
                || self.supervisor.is_stopped()
            {
                return Err(stale());
            }
            let final_revision = state.handoff_revision()?;
            if initial_revision.is_some_and(|init| init != final_revision) {
                return Err(stale());
            }
            let current_lsn = self.local_range_applied_lsn(collection, range_id);
            state.fence_handoff(range_version, final_revision, final_synced_lsn, current_lsn)?;
            if let Some(path) = self.runtime_ref()?.db().options().data_path.as_deref() {
                self.persist_handoff_fence(path, collection, range_id, range_version)?;
            }
        }
        drain_guard.disarm();
        let reply = self
            .supervisor
            .propose_to_leader(DurableControlPlaneKind::OwnershipTransition, payload)
            .await
            .map_err(|err| RedDBError::Internal(format!("propose rebalance UpdateRange: {err}")))?;
        if !reply.committed {
            return Err(RedDBError::Internal(format!(
                "rebalance UpdateRange not committed by supervisor quorum: {}",
                reply.error
            )));
        }
        let deadline = Instant::now() + Duration::from_millis(CATALOG_SYNC_WAIT_MS);
        loop {
            self.sync_from_supervisor_log();
            let current = self
                .catalog
                .read()
                .range(&coll_id, RangeId::new(range_id))
                .cloned();
            if let Some(current) = current.filter(|r| r.version() > range.version()) {
                if current.owner() != updated.owner() || current.epoch() != updated.epoch() {
                    return Err(stale());
                }
                if current.role_of(&self.local_identity) == RangeRole::Replica {
                    let mirror = self.range_mirror_state(collection, range_id);
                    let mut mirror_state = mirror.state.lock();
                    mirror_state.last_epoch = mirror_state.last_epoch.max(range_epoch);
                    mirror_state.last_term = mirror_state.last_term.max(write_term);
                    if mirror_state.applier.last_applied_lsn() < final_synced_lsn {
                        mirror_state
                            .applier
                            .set_snapshot_watermark(mirror_state.last_term, final_synced_lsn);
                    }
                    drop(mirror_state);
                    self.record_local_range_watermark(
                        collection,
                        range_id,
                        write_term,
                        final_synced_lsn,
                        range_epoch,
                    );
                }
                if self.supervisor.is_control_leader() {
                    let _ = self.supervisor.broadcast_heartbeat_once().await;
                }
                return Ok(WireRangeOwnership::from_range(&current));
            }
            if Instant::now() >= deadline {
                return Err(stale());
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    }
    pub async fn rebalance_cluster_online(
        self: &Arc<Self>,
        filter_collection: Option<&str>,
    ) -> RedDBResult<Vec<WireRangeOwnership>> {
        let _pass = self.rebalance_pass.lock().await;
        self.sync_from_supervisor_log();
        let draining = self.draining_peers.read().clone();
        let disk_pressured = self.disk_pressured_peers();
        let data_peers: Vec<String> = self
            .peers
            .read()
            .values()
            .filter(|p| {
                !p.is_witness
                    && !draining.contains(&p.node_id)
                    && !disk_pressured.contains(&p.node_id)
            })
            .map(|p| p.node_id.clone())
            .collect();
        if data_peers.len() < 2 {
            return Ok(Vec::new());
        }
        let collections: Vec<String> = {
            let catalog = self.catalog.read();
            let mut set = BTreeSet::new();
            for r in catalog.entries() {
                let name = r.collection().as_str();
                if filter_collection.is_none_or(|f| f.is_empty() || f == name) {
                    set.insert(name.to_string());
                }
            }
            set.into_iter().collect()
        };
        let mut moved_ranges = Vec::new();
        for coll_name in collections {
            let Ok(coll_id) = CollectionId::new(&coll_name) else {
                continue;
            };
            loop {
                let current_ranges: Vec<WireRangeOwnership> = self
                    .catalog
                    .read()
                    .ranges_for(&coll_id)
                    .map(WireRangeOwnership::from_range)
                    .collect();
                if current_ranges.len() >= data_peers.len() {
                    break;
                }
                let Some(widest) = current_ranges
                    .iter()
                    .filter(|r| r.slot_end.saturating_sub(r.slot_start) >= 2)
                    .max_by_key(|r| r.slot_end.saturating_sub(r.slot_start))
                else {
                    break;
                };
                let _ = self
                    .split_range_online(&coll_name, widest.range_id, None)
                    .await?;
            }
            for _step in 0..64 {
                self.sync_from_supervisor_log();
                let Some((range_id, target_owner)) =
                    next_rebalance_move(&self.catalog.read(), &coll_id, &data_peers)
                else {
                    break;
                };
                let moved = self
                    .rebalance_range_online(&coll_name, range_id, &target_owner)
                    .await?;
                moved_ranges.push(moved);
            }
        }
        self.rebalance_hot_mirrors(filter_collection, &data_peers, &mut moved_ranges, 64)
            .await;
        Ok(moved_ranges)
    }
    pub fn split_range_online_blocking(
        self: &Arc<Self>,
        collection: &str,
        range_id: u64,
        target_replica_id: Option<&str>,
    ) -> RedDBResult<(WireRangeOwnership, WireRangeOwnership)> {
        self.block_on_cluster(self.split_range_online(collection, range_id, target_replica_id))?
    }
    pub fn rebalance_range_online_blocking(
        self: &Arc<Self>,
        collection: &str,
        range_id: u64,
        new_owner_id: &str,
    ) -> RedDBResult<WireRangeOwnership> {
        self.block_on_cluster(self.rebalance_range_online(collection, range_id, new_owner_id))?
    }
    pub fn rebalance_cluster_online_blocking(
        self: &Arc<Self>,
        filter_collection: Option<&str>,
    ) -> RedDBResult<Vec<WireRangeOwnership>> {
        self.block_on_cluster(self.rebalance_cluster_online(filter_collection))?
    }
}

pub(super) fn next_rebalance_move(
    catalog: &ShardOwnershipCatalog,
    collection: &CollectionId,
    peers: &[String],
) -> Option<(u64, String)> {
    let mut load = BTreeMap::new();
    for peer in peers {
        load.insert(node_identity_for_id(peer), (0usize, Vec::new()));
    }
    for range in catalog.entries() {
        if let Some((total, ranges)) = load.get_mut(range.owner()) {
            *total += 1;
            if range.collection() == collection {
                ranges.push(range);
            }
        }
    }
    let (_, (source_total, source)) = load
        .iter()
        .max_by_key(|(_, (total, ranges))| (ranges.len(), *total))?;
    let (target_id, (target_total, target)) = load
        .iter()
        .min_by_key(|(_, (total, ranges))| (ranges.len(), *total))?;
    let gap = source.len() - target.len();
    if gap == 0 || (gap == 1 && source_total.saturating_sub(*target_total) < 2) {
        return None;
    }
    let mirror = source
        .iter()
        .rev()
        .find(|r| r.hot_mirror_replicas().contains(target_id));
    let selected = if gap == 1 {
        mirror?
    } else {
        mirror.or_else(|| source.last())?
    };
    Some((
        selected.range_id().value(),
        node_id_from_identity(target_id),
    ))
}

pub(super) fn rebalance_target_proven_caught_up(
    already_replica: bool,
    owner_lsn: u64,
    target_lsn: u64,
) -> bool {
    already_replica && owner_lsn > 0 && target_lsn >= owner_lsn
}
