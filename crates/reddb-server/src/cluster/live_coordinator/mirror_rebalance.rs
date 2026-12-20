//! Online replacement of hot mirrors after primary placement has settled.
use super::*;

// ClusterPeerInfo and ClusterConfig already normalize HTTP(S) endpoints.
// Compare the borrowed authority only. A path or trailing slash cannot vote.
fn same_grpc_authority(left: &str, right: &str) -> bool {
    fn authority(addr: &str) -> &str {
        let addr = addr.split_once("://").map_or(addr, |(_, rest)| rest);
        addr.split(['/', '?', '#']).next().unwrap_or_default()
    }
    authority(left).eq_ignore_ascii_case(authority(right))
}

#[derive(Default)]
pub(super) struct RangeWriteState {
    // Registered under the range lock. A writer can finish its remote wait
    // (including any rollback) without reacquiring that lock on success.
    awaiting_acks: Arc<AtomicU64>,
    rollbacks: u64,
    // Serialize snapshot streams for the same range, not unrelated vacancies.
    replacement: Arc<tokio::sync::Mutex<()>>,
    // Keep shipping to both sets if a proposal's outcome is unknown. A
    // committed version change resolves the ambiguity, including after a retry.
    pending: Option<(u64, String)>,
    // A lost proposal reply does not prove that the old owner can write.
    // Only a committed placement change releases the fence.
    handoff: Option<(u64, Instant)>,
}

pub(super) struct PendingRangeAck(Arc<AtomicU64>);

impl Drop for PendingRangeAck {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Release);
    }
}

impl RangeWriteState {
    pub(super) fn await_ack(&self) -> PendingRangeAck {
        self.awaiting_acks.fetch_add(1, Ordering::Relaxed);
        PendingRangeAck(Arc::clone(&self.awaiting_acks))
    }

    pub(super) fn note_rollback(&mut self) {
        // Deleting an aborted insert changes the image without advancing LSN.
        self.rollbacks += 1;
    }

    pub(super) fn handoff_revision(&self) -> RedDBResult<u64> {
        if self.awaiting_acks.load(Ordering::Acquire) != 0 {
            return Err(RedDBError::InvalidOperation(
                "range writes awaiting mirror acknowledgement".into(),
            ));
        }
        Ok(self.rollbacks)
    }

    pub(super) fn fence_handoff(
        &mut self,
        version: u64,
        revision: u64,
        copied_lsn: u64,
        current_lsn: u64,
    ) -> RedDBResult<()> {
        if self.handoff_revision()? != revision || copied_lsn != current_lsn {
            return Err(RedDBError::InvalidOperation(
                "range changed during handoff".into(),
            ));
        }
        self.handoff = Some((version, Instant::now()));
        Ok(())
    }

    pub(super) fn required_acks(
        range: &RangeOwnership,
        policy: CommitPolicy,
        destinations: usize,
    ) -> usize {
        // The owner contributes one vote. Losing a mirror during failover
        // must not shrink the configured majority. Archives cannot vote.
        match policy {
            CommitPolicy::Local => 0,
            CommitPolicy::AckN(n) => n as usize,
            CommitPolicy::Quorum => range.placement().replication_factor() / 2,
            CommitPolicy::RemoteWal => destinations,
        }
    }

    pub(super) fn targets(
        &mut self,
        coord: &LiveClusterCoordinator,
        range: &RangeOwnership,
        policy: CommitPolicy,
    ) -> RedDBResult<(Vec<String>, usize)> {
        if let Some((version, last)) = &mut self.handoff {
            if range.version().value() <= *version {
                // If the proposal was cancelled or rejected, re-propose the
                // current placement at v+1. Only log replay can release v.
                if range.version().value() == *version
                    && last.elapsed() >= Duration::from_millis(CATALOG_SYNC_WAIT_MS)
                    && coord.supervisor.has_valid_cluster_lease()
                {
                    *last = Instant::now();
                    coord.resolve_handoff(range);
                }
                return Err(RedDBError::ReadOnly(
                    "stale ownership epoch during range transfer".into(),
                ));
            }
            self.handoff = None;
        }
        let peers = coord.peers.read();
        let mut addrs: Vec<String> = Vec::with_capacity(range.hot_mirror_replicas().len());
        for id in range.hot_mirror_replicas() {
            let Some(peer) = peers.get(&node_id_from_identity(id)) else {
                continue;
            };
            if !peer.is_witness
                && !peer.grpc_addr.is_empty()
                && !addrs
                    .iter()
                    .any(|addr| same_grpc_authority(addr, &peer.grpc_addr))
            {
                addrs.push(peer.grpc_addr.clone());
            }
        }
        let mut needed = Self::required_acks(range, policy, addrs.len());
        self.include_pending(range.version().value(), &mut addrs, &mut needed);
        addrs.retain(|addr| !same_grpc_authority(addr, &coord.config.grpc_advertise_addr));
        if needed > addrs.len() {
            return Err(RedDBError::Query(MIRROR_QUORUM_UNAVAILABLE.into()));
        }
        Ok((addrs, needed))
    }

    fn include_pending(&mut self, version: u64, addrs: &mut Vec<String>, needed: &mut usize) {
        if let Some((previous, target)) = &self.pending {
            if version > *previous {
                self.pending = None;
            } else {
                if !addrs.iter().any(|addr| same_grpc_authority(addr, target)) {
                    addrs.push(target.clone());
                }
                // At most one reply can come from outside either replica set.
                // One extra ack therefore satisfies both sets during cutover.
                if *needed > 0 {
                    *needed = needed.saturating_add(1);
                }
            }
        }
    }
}

fn vacant_slot(range: &RangeOwnership, to: &NodeIdentity) -> Option<RangeOwnership> {
    let mut replicas = range.hot_mirror_replicas().to_vec();
    if !range.compressed_archive_replicas().is_empty()
        || replicas.len() + 1 >= range.placement().replication_factor()
        || range.role_of(to) != RangeRole::NoCopy
    {
        return None;
    }
    replicas.push(to.clone());
    Some(range.update_replicas(replicas))
}

fn replacement(
    range: &RangeOwnership,
    from: &NodeIdentity,
    to: &NodeIdentity,
) -> Option<RangeOwnership> {
    let mut replicas = range.hot_mirror_replicas().to_vec();
    if range.shard_key_mode() != ShardKeyMode::Hash
        || !range.compressed_archive_replicas().is_empty()
        || replicas.len() + 1 != range.placement().replication_factor()
        || range.role_of(to) != RangeRole::NoCopy
    {
        return None;
    }
    *replicas.iter_mut().find(|id| *id == from)? = to.clone();
    Some(range.update_replicas(replicas))
}

/// Count primaries and mirrors across the whole catalog even for a filtered
/// request. Improve physical spread first. At equal spread each move must
/// strictly decrease the sum of squared copy counts.
fn next_mirror_move(
    catalog: &ShardOwnershipCatalog,
    peers: &[String],
    filter: Option<&str>,
    attempted: &BTreeMap<String, BTreeSet<u64>>,
    domains: &FailureDomains,
) -> Option<(ClusterBackfillRangeRequest, RangeOwnership)> {
    let mut copies: BTreeMap<_, usize> = peers
        .iter()
        .map(|id| (node_identity_for_id(id), 0))
        .collect();
    for range in catalog.entries() {
        *copies.get_mut(range.owner())? += 1;
        for id in range.hot_mirror_replicas() {
            *copies.get_mut(id)? += 1;
        }
    }
    let mut best_score = (false, 1);
    let mut best = None;
    for range in catalog.entries() {
        let name = range.collection().as_str();
        let rid = range.range_id().value();
        if filter.is_some_and(|f| !f.is_empty() && f != name)
            || attempted.get(name).is_some_and(|ids| ids.contains(&rid))
        {
            continue;
        }
        for from in range.hot_mirror_replicas().iter().rev() {
            let candidate = copies
                .iter()
                .filter(|(id, _)| range.role_of(id) == RangeRole::NoCopy)
                .filter_map(|(to, load)| {
                    let improves = domains.move_score(range, from, to)?;
                    Some((to, improves, *load))
                })
                .min_by_key(|(_, improves, load)| (!improves, *load));
            let Some((to, improves, load)) = candidate else {
                continue;
            };
            let score = (improves, copies[from].saturating_sub(load));
            if score <= best_score {
                continue;
            }
            let Some(updated) = replacement(range, from, to) else {
                continue;
            };
            best_score = score;
            best = Some((
                ClusterBackfillRangeRequest {
                    collection: name.to_string(),
                    range_id: rid,
                    target_node_id: node_id_from_identity(to),
                    replace_mirror_id: node_id_from_identity(from),
                    expected_catalog_version: range.version().value(),
                    ..Default::default()
                },
                updated,
            ));
        }
    }
    best
}

impl LiveClusterCoordinator {
    pub(super) fn urgent_local_vacancy(
        &self,
        range: &RangeOwnership,
        live: &std::collections::HashSet<String>,
        members: usize,
    ) -> bool {
        // Only the returning node can fill this hole. A live mirror, another
        // eligible target or a changing owner requires the regular planner.
        members == range.placement().replication_factor()
            && range.hot_mirror_replicas().len() + 2 == members
            && range.compressed_archive_replicas().is_empty()
            && range.role_of(&self.local_identity) == RangeRole::NoCopy
            && live.contains(&node_id_from_identity(range.owner()))
            && !range
                .hot_mirror_replicas()
                .iter()
                .any(|id| live.contains(&node_id_from_identity(id)))
            && self.blocks_batch(range)
    }

    pub(super) async fn start_urgent_fill(self: &Arc<Self>, range: RangeOwnership) {
        let coord = Arc::clone(self);
        let term = self.supervisor.current_term();
        let mut transfer = Box::pin(async move {
            if !coord.supervisor.is_control_leader()
                || coord.supervisor.is_stopped()
                || coord.supervisor.current_term() != term
                || !coord.supervisor.has_valid_cluster_lease()
            {
                return;
            }
            let target = &coord.config.node_id;
            let result = coord
                .backfill_range_from_source(&range, target, Some(range.version().value()), None)
                .await;
            let range_id = range.range_id().value();
            match result {
                Ok(_) => {
                    coord.healed_ranges_total.fetch_add(1, Ordering::Relaxed);
                    tracing::info!(target: "reddb::cluster", range_id,
                        "urgent mirror restored alongside failover");
                }
                Err(error) => tracing::debug!(target: "reddb::cluster", range_id, %error,
                    "urgent mirror deferred to reconciliation"),
            }
        });
        // Reserve the target under the existing placement guard before the
        // promotion tries to take it. Never wait for the RPC on this path.
        tokio::select! {
            biased;
            _ = &mut transfer => {}
            _ = std::future::ready(()) => { tokio::spawn(transfer); }
        }
    }

    /// True only when the planner found no work on the initial catalog.
    pub(super) async fn rebalance_hot_mirrors(
        self: &Arc<Self>,
        filter: Option<&str>,
        peers: &[String],
        moved: &mut Vec<WireRangeOwnership>,
        limit: usize,
    ) -> bool {
        let mut attempted = BTreeMap::new();
        for _ in 0..limit {
            self.sync_from_supervisor_log();
            // A later join queued a fresh plan. Do not copy the remaining
            // mirrors to a placement that already excludes new data peers.
            if self.peers.read().values().filter(|p| !p.is_witness).count() != peers.len() {
                return false;
            }
            if self.supervisor.is_control_leader() {
                let recent = self.supervisor.recently_seen_peers(Duration::from_millis(
                    self.config.failover_unreachable_ms,
                ));
                if peers
                    .iter()
                    .any(|id| id != &self.config.node_id && !recent.contains(id))
                {
                    break;
                }
            }
            let Some((req, expected)) = next_mirror_move(
                &self.catalog.read(),
                peers,
                filter,
                &attempted,
                &self.failure_domains,
            ) else {
                return attempted.is_empty();
            };
            attempted
                .entry(req.collection.clone())
                .or_default()
                .insert(req.range_id);
            let coll = expected.collection();
            let id = expected.range_id();
            // Leave the legacy address empty. A replacement always resolves
            // the target from membership on the current owner.
            let result = if expected.owner() == &self.local_identity {
                Ok(self.handle_backfill_range(req).await)
            } else {
                let Some(owner) = self.peer_info(&node_id_from_identity(expected.owner())) else {
                    break;
                };
                self.supervisor
                    .send_backfill_range_rpc(
                        &owner.grpc_addr,
                        req,
                        // This RPC includes the complete snapshot stream and
                        // the owner's catalog proposal, not just one chunk.
                        BACKFILL_TIMEOUT,
                    )
                    .await
            };
            if !matches!(result, Ok(ref reply) if reply.ok && reply.mirror_replaced) {
                tracing::warn!(target: "reddb::cluster", collection = %coll, range_id = %id, ?result, "mirror replacement deferred");
                if result.is_err() {
                    break;
                }
                continue;
            }

            // Only count a change once this coordinator sees the committed log.
            let deadline = Instant::now() + Duration::from_millis(CATALOG_SYNC_WAIT_MS);
            loop {
                self.sync_from_supervisor_log();
                let current = self.catalog.read().range(coll, id).cloned();
                if current.as_ref() == Some(&expected) {
                    moved.push(WireRangeOwnership::from_range(&expected));
                    break;
                }
                if current.is_none_or(|r| r.version() >= expected.version()) {
                    return false;
                }
                if Instant::now() >= deadline {
                    return false;
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        }
        false
    }

    // The first snapshot chunk resets the target. Check the owner's existing
    // destinations before sending it, even when the new node ID is distinct.
    fn range_uses_endpoint(&self, range: &RangeOwnership, target: &str) -> bool {
        let peers = self.peers.read();
        same_grpc_authority(&self.config.grpc_advertise_addr, target)
            || range.hot_mirror_replicas().iter().any(|id| {
                peers
                    .get(&node_id_from_identity(id))
                    .is_some_and(|peer| same_grpc_authority(&peer.grpc_addr, target))
            })
    }

    /// Only the owner can compare its live write watermark with the snapshot
    /// and install the joint write destinations in the same critical section.
    pub(super) async fn replace_hot_mirror(
        self: &Arc<Self>,
        req: &ClusterBackfillRangeRequest,
    ) -> RedDBResult<(u64, u64)> {
        self.sync_from_supervisor_log();
        let coll = CollectionId::new(&req.collection)
            .map_err(|err| RedDBError::InvalidOperation(err.to_string()))?;
        let id = RangeId::new(req.range_id);
        let stale =
            || RedDBError::InvalidOperation("mirror placement or owner watermark changed".into());
        let range = self
            .catalog
            .read()
            .range(&coll, id)
            .cloned()
            .ok_or_else(stale)?;
        let target = self
            .peer_info(&req.target_node_id)
            .filter(|p| !p.is_witness && !p.grpc_addr.is_empty())
            .ok_or_else(stale)?;
        if range.owner() != &self.local_identity
            || range.version().value() != req.expected_catalog_version
            || self.range_uses_endpoint(&range, &target.grpc_addr)
            || !self.supervisor.has_valid_cluster_lease()
        {
            return Err(stale());
        }
        let updated = if req.replace_mirror_id.is_empty() {
            vacant_slot(&range, &target.identity())
        } else {
            replacement(
                &range,
                &node_identity_for_id(&req.replace_mirror_id),
                &target.identity(),
            )
        }
        .ok_or_else(stale)?;
        let payload = serde_json::to_vec(&ClusterCatalogEvent::UpdateRange {
            range: WireRangeOwnership::from_range(&updated),
        })
        .map_err(|err| RedDBError::Internal(err.to_string()))?;
        let lock = self.range_write_lock(&req.collection, req.range_id);
        let replacement = Arc::clone(&lock.lock().replacement);
        let _transfer = if req.replace_mirror_id.is_empty() {
            replacement.lock().await
        } else {
            replacement.try_lock().map_err(|_| {
                RedDBError::InvalidOperation("mirror replacement already running".into())
            })?
        };
        let term = self.supervisor.current_term();
        let write_term = term.max(1);
        let pending = lock.lock().pending.clone();
        let resuming_pending = matches!(
            &pending,
            Some((version, _)) if *version == req.expected_catalog_version
        );
        let (mut synced_sent, mut synced_lsn) = match pending {
            Some((version, addr)) if version == req.expected_catalog_version => {
                // An earlier proposal timed out. Re-propose the same target
                // without resetting a replica that is receiving live deltas.
                if addr != target.grpc_addr {
                    return Err(stale());
                }
                (
                    0,
                    self.local_range_applied_lsn(&req.collection, req.range_id),
                )
            }
            _ => {
                self.stream_snapshot(
                    &range,
                    &target.node_id,
                    &target.grpc_addr,
                    req.replace_mirror_id.is_empty(),
                    None,
                )
                .await?
            }
        };
        if !resuming_pending {
            // Iterative pre-cutover delta convergence (outside `range_write_lock`):
            // while the base snapshot streamed, concurrent writes may have landed on
            // this range. Drain the bulk of `(synced_lsn..=cur_lsn]` in up to 4
            // unlocked rounds so the final locked cutover ships only a tiny tail
            // (<= 64 records) and never stalls writers or discards completed snapshots.
            const PRE_CUTOVER_MAX_ROUNDS: usize = 4;
            const PRE_CUTOVER_CONVERGENCE_LAG: u64 = 64;
            for round in 0..PRE_CUTOVER_MAX_ROUNDS {
                self.sync_from_supervisor_log();
                let cur_lsn = self.local_range_applied_lsn(&req.collection, req.range_id);
                if cur_lsn <= synced_lsn.saturating_add(PRE_CUTOVER_CONVERGENCE_LAG) {
                    break;
                }
                if self.catalog.read().range(&coll, id) != Some(&range)
                    || term != self.supervisor.current_term()
                    || !self.supervisor.has_valid_cluster_lease()
                    || cur_lsn < synced_lsn
                {
                    return Err(stale());
                }
                let Some(delta_batches) = self.recovery_wal.lock().delta_after(
                    &req.collection,
                    req.range_id,
                    range.epoch().value(),
                    write_term,
                    synced_lsn,
                    cur_lsn,
                ) else {
                    tracing::warn!(
                        target: "reddb::cluster",
                        collection = %req.collection,
                        range_id = req.range_id,
                        target = %target.node_id,
                        round,
                        synced_lsn,
                        cur_lsn,
                        lag = cur_lsn.saturating_sub(synced_lsn),
                        "mirror pre-cutover WAL delta unavailable in RecoveryWal"
                    );
                    return Err(stale());
                };
                let mut round_records = 0u64;
                let mut round_rx = None;
                for (batch_records, fragments) in delta_batches {
                    round_records = round_records.saturating_add(u64::from(batch_records));
                    round_rx = self.enqueue_mirror_batch(
                        &req.collection,
                        req.range_id,
                        &target.grpc_addr,
                        write_term,
                        range.epoch().value(),
                        batch_records,
                        fragments,
                        true,
                    );
                }
                let Some(rx) = round_rx else {
                    return Err(stale());
                };
                match tokio::time::timeout(MIRROR_DELIVERY_TIMEOUT, rx).await {
                    Ok(Ok(MirrorShipOutcome::Accepted)) => {
                        synced_sent = synced_sent.saturating_add(round_records);
                        synced_lsn = cur_lsn;
                    }
                    other => {
                        tracing::warn!(
                            target: "reddb::cluster",
                            collection = %req.collection,
                            range_id = req.range_id,
                            target = %target.node_id,
                            round,
                            synced_lsn,
                            cur_lsn,
                            outcome = ?other,
                            "mirror pre-cutover WAL delta delivery failed"
                        );
                        return Err(stale());
                    }
                }
            }
        }
        // Keep the per-range transfer guard through the reply. The leader
        // serializes placement commits, so another range need not wait here.
        let (synced_sent, synced_lsn, delta_rx) = {
            let mut state = lock.lock();
            self.sync_from_supervisor_log();
            let cur_lsn = self.local_range_applied_lsn(&req.collection, req.range_id);
            if self.catalog.read().range(&coll, id) != Some(&range)
                || term != self.supervisor.current_term()
                || !self.supervisor.has_valid_cluster_lease()
                || cur_lsn < synced_lsn
            {
                return Err(stale());
            }
            let mut extra_records = 0u64;
            let mut rx = None;
            if !resuming_pending && cur_lsn > synced_lsn {
                // Concurrent live writes landed on this owner while the base
                // snapshot and pre-cutover rounds streamed to `target`. Ship
                // the exact contiguous WAL tail `(synced_lsn..=cur_lsn]` onto
                // `target`'s ordered FIFO shipper channel while holding `lock`,
                // and install `state.pending` atomically so `cur_lsn + 1` enters
                // the exact same FIFO channel strictly behind the delta with
                // zero gaps and zero livelock.
                let Some(delta_batches) = self.recovery_wal.lock().delta_after(
                    &req.collection,
                    req.range_id,
                    range.epoch().value(),
                    write_term,
                    synced_lsn,
                    cur_lsn,
                ) else {
                    tracing::warn!(
                        target: "reddb::cluster",
                        collection = %req.collection,
                        range_id = req.range_id,
                        target = %target.node_id,
                        synced_lsn,
                        cur_lsn,
                        lag = cur_lsn.saturating_sub(synced_lsn),
                        "mirror cutover WAL delta unavailable in RecoveryWal"
                    );
                    return Err(stale());
                };
                for (batch_records, fragments) in delta_batches {
                    extra_records = extra_records.saturating_add(u64::from(batch_records));
                    rx = self.enqueue_mirror_batch(
                        &req.collection,
                        req.range_id,
                        &target.grpc_addr,
                        write_term,
                        range.epoch().value(),
                        batch_records,
                        fragments,
                        true,
                    );
                }
                if rx.is_none() {
                    return Err(stale());
                }
            }
            state.pending = Some((req.expected_catalog_version, target.grpc_addr.clone()));
            (synced_sent.saturating_add(extra_records), cur_lsn, rx)
        };
        if let Some(rx) = delta_rx {
            let outcome = tokio::time::timeout(MIRROR_DELIVERY_TIMEOUT, rx).await;
            let delivered = matches!(outcome, Ok(Ok(MirrorShipOutcome::Accepted)));
            if !delivered {
                tracing::warn!(
                    target: "reddb::cluster",
                    collection = %req.collection,
                    range_id = req.range_id,
                    target = %target.node_id,
                    synced_lsn,
                    ?outcome,
                    "mirror cutover WAL delta delivery failed"
                );
                let mut state = lock.lock();
                if state.pending.as_ref().is_some_and(|(v, addr)| {
                    *v == req.expected_catalog_version && addr == &target.grpc_addr
                }) {
                    state.pending = None;
                }
                return Err(stale());
            }
        }
        let reply = self
            .supervisor
            .propose_to_leader(DurableControlPlaneKind::OwnershipTransition, payload)
            .await
            .map_err(RedDBError::Internal)?;
        if !reply.committed {
            return Err(RedDBError::Internal(reply.error));
        }
        Ok((synced_sent, synced_lsn))
    }
}

impl LiveClusterCoordinator {
    pub(super) fn persist_handoff_fence(
        &self,
        path: &std::path::Path,
        collection: &str,
        range_id: u64,
        version: u64,
    ) -> RedDBResult<()> {
        let mut fences = self.handoff_fences.lock();
        fences
            .entry(collection.to_owned())
            .or_default()
            .insert(range_id, version);
        reddb_file::control_store::persist_range_handoffs(path, &fences)
            .map_err(|e| RedDBError::Internal(format!("persist owner fence: {e}")))
    }

    pub(super) fn restore_handoff_fences(&self, path: &std::path::Path) -> Result<(), String> {
        let fences =
            reddb_file::control_store::load_range_handoffs(path).map_err(|e| e.to_string())?;
        for (collection, entries) in &fences {
            for (&id, &version) in entries {
                self.range_write_lock(collection, id).lock().handoff =
                    Some((version, Instant::now()));
            }
        }
        *self.handoff_fences.lock() = fences;
        Ok(())
    }

    fn resolve_handoff(&self, range: &RangeOwnership) {
        let Some(handle) = self.tokio_handle.get() else {
            return;
        };
        if range.owner() != &self.local_identity || self.supervisor.is_stopped() {
            return;
        }
        let barrier = range.update_replicas(range.hot_mirror_replicas().to_vec());
        let event = ClusterCatalogEvent::UpdateRange {
            range: WireRangeOwnership::from_range(&barrier),
        };
        let supervisor = Arc::clone(&self.supervisor);
        handle.spawn(async move {
            let Ok(payload) = serde_json::to_vec(&event) else {
                return;
            };
            let _ = supervisor
                .propose_to_leader(DurableControlPlaneKind::OwnershipTransition, payload)
                .await;
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn coordinator() -> Arc<LiveClusterCoordinator> {
        let peers = vec![
            ClusterPeerInfo::data("b", "127.0.0.1:5002", "", ""),
            ClusterPeerInfo::data("c", "127.0.0.1:5003", "", ""),
            ClusterPeerInfo::data("alias", "http://127.0.0.1:5002", "", ""),
            ClusterPeerInfo::data("slash", "http://127.0.0.1:5002/", "", ""),
            ClusterPeerInfo::data("self-alias", "127.0.0.1:5001", "", ""),
            ClusterPeerInfo::data("self-slash", "127.0.0.1:5001/", "", ""),
            ClusterPeerInfo::data("empty", "", "", ""),
            ClusterPeerInfo::witness("witness", "127.0.0.1:5004"),
        ];
        let config = ClusterConfig::new("cluster", "a", "127.0.0.1:5001", "", "", peers);
        let supervisor = SupervisorNode::new_data(
            RedDBRuntime::in_memory().expect("runtime"),
            crate::replication::supervisor::SupervisorConfig::from_failover_profile(
                "a",
                "127.0.0.1:5001",
                vec![],
                crate::replication::FailoverProfile::AGGRESSIVE,
            ),
        );
        LiveClusterCoordinator::new(config, supervisor)
    }

    fn range(rf: usize, mirrors: &[&str]) -> RangeOwnership {
        RangeOwnership::establish(
            CollectionId::new("orders").expect("collection"),
            RangeId::new(1),
            ShardKeyMode::Hash,
            RangeBounds::full(),
            node_identity_for_id("a"),
            mirrors.iter().copied().map(node_identity_for_id),
            PlacementMetadata::with_replication_factor(rf),
        )
    }

    #[test]
    fn restart_retains_an_uncertain_owner_fence_until_a_committed_version_supersedes_it() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("owner.rdb");
        let old = range(3, &["b", "c"]);
        let id = old.range_id().value();
        let name = old.collection().as_str();
        let version = old.version().value();
        let source = coordinator();
        source
            .persist_handoff_fence(&path, name, id, version)
            .unwrap();
        drop(source);

        let recovered = coordinator();
        recovered.restore_handoff_fences(&path).unwrap();
        let lock = recovered.range_write_lock(name, id);
        let mut state = lock.lock();
        for policy in [CommitPolicy::Quorum, CommitPolicy::Local] {
            let err = state.targets(&recovered, &old, policy).unwrap_err();
            assert!(is_transient_epoch_transition_error(&err));
        }
        let barrier = old.update_replicas(old.hot_mirror_replicas().to_vec());
        assert_eq!(barrier.epoch(), old.epoch());
        assert!(state
            .targets(&recovered, &barrier, CommitPolicy::Quorum)
            .is_ok());
    }

    #[test]
    fn handoff_rejects_writes_after_snapshot_and_fences_an_uncertain_commit() {
        let coord = coordinator();
        let old = range(3, &["b", "c"]);
        let version = old.version().value();
        let mut state = RangeWriteState::default();
        // A write to the old quorum advanced LSN after the snapshot was taken.
        assert!(state.fence_handoff(version, 0, 60, 61).is_err());
        assert!(state.targets(&coord, &old, CommitPolicy::Quorum).is_ok());
        state.fence_handoff(version, 0, 61, 61).unwrap();
        for policy in [CommitPolicy::Quorum, CommitPolicy::Local] {
            let err = state.targets(&coord, &old, policy).unwrap_err();
            assert!(is_transient_epoch_transition_error(&err));
        }
        let new = old.update_replicas(old.hot_mirror_replicas().to_vec());
        assert!(state.targets(&coord, &new, CommitPolicy::Quorum).is_ok());
    }

    #[test]
    fn handoff_waits_for_every_ack_and_rejects_a_rolled_back_snapshot_at_the_same_lsn() {
        let mut state = RangeWriteState::default();
        let before = state.handoff_revision().unwrap();
        let first = state.await_ack();
        let second = state.await_ack();
        assert!(state.handoff_revision().is_err());
        drop(first);
        assert!(state.fence_handoff(1, before, 61, 61).is_err());
        state.note_rollback();
        drop(second);
        assert!(state.fence_handoff(1, before, 61, 61).is_err());
        assert!(state.handoff.is_none());
        let fresh = state.handoff_revision().unwrap();
        state.fence_handoff(1, fresh, 61, 61).unwrap();
    }

    #[tokio::test]
    async fn newer_membership_supersedes_the_previous_mirror_pass() {
        let coord = coordinator();
        let peers: Vec<_> = coord
            .peers
            .read()
            .values()
            .filter(|p| !p.is_witness)
            .map(|p| p.node_id.clone())
            .collect();
        let mut moved = Vec::new();
        assert!(
            coord
                .rebalance_hot_mirrors(None, &peers, &mut moved, 1)
                .await
        );
        coord.apply_catalog_event(ClusterCatalogEvent::JoinMember {
            peer: ClusterPeerInfo::data("new", "127.0.0.1:5010", "", ""),
        });
        assert!(
            !coord
                .rebalance_hot_mirrors(None, &peers, &mut moved, 1)
                .await
        );
        assert!(moved.is_empty());
    }

    #[test]
    fn only_an_independent_blocked_vacancy_can_overlap_failover() {
        let (peer, lower, _) =
            super::super::tests::two_mirrored_ranges(RedDBRuntime::in_memory().unwrap());
        let vacant = lower.update_replicas([node_identity_for_id("node-3")]);
        let mut live = std::collections::HashSet::from(["node-2".to_owned()]);
        assert!(!peer.urgent_local_vacancy(&vacant, &live, 3));
        peer.blocked_batches.lock().insert(("kv".into(), 0), 1);
        assert!(peer.urgent_local_vacancy(&vacant, &live, 3));
        assert!(!peer.urgent_local_vacancy(&lower, &live, 3));
        assert!(!peer.urgent_local_vacancy(&vacant, &live, 4));
        live.insert("node-3".to_owned());
        assert!(!peer.urgent_local_vacancy(&vacant, &live, 3));
        live.clear();
        assert!(!peer.urgent_local_vacancy(&vacant, &live, 3));
    }

    #[test]
    fn filling_a_vacancy_keeps_existing_voters_and_never_overfills() {
        let current = range(3, &["b"]);
        let c = node_identity_for_id("c");
        assert!(vacant_slot(&current, current.owner()).is_none());
        assert!(vacant_slot(&current, &node_identity_for_id("b")).is_none());
        let updated = vacant_slot(&current, &c).unwrap();
        assert_eq!(
            updated.hot_mirror_replicas(),
            &[node_identity_for_id("b"), c]
        );
        assert_eq!(updated.epoch(), current.epoch());
        assert!(updated.version() > current.version());
        assert!(vacant_slot(&updated, &node_identity_for_id("d")).is_none());
        let archived = current.with_compressed_archive_replicas([node_identity_for_id("e")]);
        assert!(vacant_slot(&archived, &node_identity_for_id("d")).is_none());
    }

    #[tokio::test]
    async fn stalled_mirror_proposal_cannot_delay_another_ranges_version_check() {
        use std::future::Future;
        use std::task::{Context, Poll, Waker};

        let coord = coordinator();
        let retry = |name: &str| {
            let mut wire = WireRangeOwnership::from_range(&range(3, &["b"]));
            wire.collection = name.to_owned();
            coord
                .catalog
                .write()
                .apply_update(wire.to_range_ownership().unwrap())
                .unwrap();
            // A retry has already installed the snapshot and joint-write barrier.
            let addr = coord.peer_info("c").unwrap().grpc_addr;
            coord.range_write_lock(name, 1).lock().pending = Some((wire.catalog_version, addr));
            ClusterBackfillRangeRequest {
                collection: name.to_owned(),
                range_id: 1,
                target_node_id: "c".into(),
                expected_catalog_version: wire.catalog_version,
                ..Default::default()
            }
        };
        let first = retry("events");
        let second = retry("orders");
        let mut cx = Context::from_waker(Waker::noop());
        // This supervisor has no leader. Leave the first proposal pending.
        let mut stalled = std::pin::pin!(coord.replace_hot_mirror(&first));
        assert!(stalled.as_mut().poll(&mut cx).is_pending());

        let replacement = Arc::clone(&coord.range_write_lock("orders", 1).lock().replacement);
        let guard = replacement.lock().await;
        let mut other = std::pin::pin!(coord.replace_hot_mirror(&second));
        assert!(other.as_mut().poll(&mut cx).is_pending());
        let changed = range(3, &["b"]).update_replicas([node_identity_for_id("b")]);
        coord.catalog.write().apply_update(changed).unwrap();
        drop(guard);
        assert!(matches!(
            other.as_mut().poll(&mut cx),
            Poll::Ready(Err(RedDBError::InvalidOperation(msg))) if msg.contains("placement")
        ));
    }

    #[test]
    fn quorum_requires_configured_majority_after_promotion() {
        let coord = coordinator();
        let required = |rf, mirrors: &[&str]| {
            RangeWriteState::default()
                .targets(&coord, &range(rf, mirrors), CommitPolicy::Quorum)
                .map(|(_, needed)| needed)
        };
        assert_eq!(required(1, &[]).expect("owner is enough"), 0);
        for rf in [2, 3] {
            assert!(matches!(
                required(rf, &[]),
                Err(RedDBError::Query(msg)) if msg == MIRROR_QUORUM_UNAVAILABLE
            ));
            assert_eq!(required(rf, &["b"]).expect("two copies"), 1);
        }
        for invalid in [
            "missing",
            "empty",
            "alias",
            "slash",
            "self-alias",
            "self-slash",
            "witness",
        ] {
            assert!(required(4, &["b", invalid]).is_err(), "{invalid}");
        }
        assert_eq!(required(4, &["b", "c"]).expect("three copies"), 2);
    }

    #[test]
    fn replacement_cannot_reset_the_owner_or_existing_mirror_through_an_alias() {
        let coord = coordinator();
        let range = range(2, &["b"]);
        assert!(coord.range_uses_endpoint(&range, "http://127.0.0.1:5001/"));
        assert!(coord.range_uses_endpoint(&range, "http://127.0.0.1:5002/"));
        assert!(!coord.range_uses_endpoint(&range, "http://127.0.0.1:5003/"));
    }

    #[test]
    fn a_remote_commit_with_missing_acks_stays_uncertain_across_forwarding() {
        let err = RedDBError::CommitUncertain {
            lsn: 19,
            detail: "epoch changed after dispatch".into(),
        };
        let forwarded = forward_error(&err);
        assert_eq!(forwarded, FORWARD_UNCERTAIN);
        assert_eq!(
            forward_error(&RedDBError::Query(forwarded)),
            FORWARD_UNCERTAIN
        );
    }

    #[test]
    fn forwarding_preserves_the_quorum_error_as_unavailable() {
        let err = RedDBError::Query(MIRROR_QUORUM_UNAVAILABLE.into());
        assert_eq!(forward_error(&err), MIRROR_QUORUM_UNAVAILABLE);
        let bulk = LiveClusterCoordinator::bulk_reply(Err(err));
        assert!(!bulk.ok);
        assert_eq!(bulk.error, MIRROR_QUORUM_UNAVAILABLE);
        let unrelated = RedDBError::Query("invalid column".into());
        assert_eq!(forward_error(&unrelated), unrelated.to_string());
    }

    #[test]
    fn archive_and_duplicate_pending_endpoint_cannot_supply_an_ack() {
        let coord = coordinator();
        let range = range(3, &["b"]).with_compressed_archive_replicas([node_identity_for_id("c")]);
        let mut state = RangeWriteState::default();
        for (policy, expected) in [
            (CommitPolicy::Local, 0),
            (CommitPolicy::AckN(0), 0),
            (CommitPolicy::Quorum, 1),
            (CommitPolicy::RemoteWal, 1),
        ] {
            let (addrs, needed) = state
                .targets(&coord, &range, policy)
                .expect("enough hot copies");
            assert_eq!(addrs, ["http://127.0.0.1:5002"]);
            assert_eq!(needed, expected);
        }
        assert!(state
            .targets(&coord, &range, CommitPolicy::AckN(2))
            .is_err());
        for target in [
            "http://127.0.0.1:5002",
            "http://127.0.0.1:5002/",
            "http://127.0.0.1:5001/",
        ] {
            state.pending = Some((range.version().value(), target.into()));
            assert!(state.targets(&coord, &range, CommitPolicy::Quorum).is_err());
        }
    }

    #[test]
    fn pending_replica_preserves_both_ack_thresholds_until_catalog_advances() {
        for (old_needed, joint_needed) in [(0, 0), (1, 2), (2, 3)] {
            let mut state = RangeWriteState {
                pending: Some((7, "d".to_owned())),
                ..Default::default()
            };
            let mut targets = vec!["b".to_string(), "c".to_string()];
            let mut needed = old_needed;
            state.include_pending(7, &mut targets, &mut needed);
            assert_eq!(targets, ["b", "c", "d"]);
            assert_eq!(needed, joint_needed);
            targets = vec!["b".to_string(), "d".to_string()];
            needed = old_needed;
            state.include_pending(8, &mut targets, &mut needed);
            assert_eq!(targets, ["b", "d"]);
            assert_eq!(needed, old_needed);
            assert!(state.pending.is_none());
        }
    }

    #[test]
    fn rebalance_repairs_shared_hosts_even_when_copy_counts_differ_by_only_one() {
        let peers = ["a", "b", "c", "d"].map(str::to_owned);
        let domains = FailureDomains::parse("a=1,b=1,c=2,d=3").unwrap();
        let mut catalog = ShardOwnershipCatalog::new();
        let range = RangeOwnership::establish(
            CollectionId::new("orders").unwrap(),
            RangeId::new(1),
            ShardKeyMode::Hash,
            RangeBounds::new(RangeBound::Min, RangeBound::Max).unwrap(),
            node_identity_for_id("a"),
            ["b", "c"].map(node_identity_for_id),
            PlacementMetadata::with_replication_factor(3),
        );
        catalog.apply_update(range).unwrap();
        let moves = BTreeMap::new();
        let (req, updated) = next_mirror_move(&catalog, &peers, None, &moves, &domains).unwrap();
        assert_eq!(req.replace_mirror_id, "b");
        assert_eq!(req.target_node_id, "d");
        assert!(domains
            .move_score(
                &updated,
                &node_identity_for_id("c"),
                &node_identity_for_id("b")
            )
            .is_none());
        catalog.apply_update(updated).unwrap();
        assert!(next_mirror_move(&catalog, &peers, None, &moves, &domains).is_none());
    }

    #[test]
    fn balance_counts_all_collections_but_only_moves_eligible_filtered_mirrors() {
        let peers = ["a", "b", "c", "d"].map(str::to_owned);
        let mut catalog = ShardOwnershipCatalog::new();
        for name in ["orders", "events", "metrics", "logs"] {
            let range = RangeOwnership::establish(
                CollectionId::new(name).expect("collection"),
                RangeId::new(1),
                ShardKeyMode::Hash,
                RangeBounds::new(RangeBound::Min, RangeBound::Max).expect("bounds"),
                node_identity_for_id("a"),
                ["b", "c"].map(node_identity_for_id),
                PlacementMetadata::with_replication_factor(3),
            );
            catalog.apply_update(range).expect("place");
        }
        let mut attempted = BTreeMap::new();
        let domains = FailureDomains::default();
        assert!(next_mirror_move(&catalog, &peers[..3], None, &attempted, &domains).is_none());
        let (req, updated) =
            next_mirror_move(&catalog, &peers, Some("orders"), &attempted, &domains)
                .expect("filtered mirror move");
        assert_eq!(req.collection, "orders");
        assert_eq!(req.target_node_id, "d");
        let old = catalog
            .range(updated.collection(), updated.range_id())
            .expect("orders");
        assert_eq!(updated.owner(), old.owner());
        assert_eq!(updated.epoch(), old.epoch());
        assert_eq!(updated.version().value(), old.version().value() + 1);
        assert_eq!(updated.hot_mirror_replicas().len(), 2);
        let from = node_identity_for_id(&req.replace_mirror_id);
        assert_eq!(updated.role_of(&from), RangeRole::NoCopy);
        assert!(replacement(old, &from, old.owner()).is_none());
        assert!(replacement(old, &from, &from).is_none());
        assert!(replacement(old, old.owner(), &node_identity_for_id("d")).is_none());
        let degraded = old.update_replicas([from.clone()]);
        assert!(replacement(&degraded, &from, &node_identity_for_id("d")).is_none());
        attempted.insert(req.collection, BTreeSet::from([req.range_id]));
        assert!(next_mirror_move(&catalog, &peers, Some("orders"), &attempted, &domains).is_none());
        catalog.apply_update(updated).expect("swap");
        assert!(next_mirror_move(&catalog, &peers, None, &attempted, &domains).is_some());
    }
}
