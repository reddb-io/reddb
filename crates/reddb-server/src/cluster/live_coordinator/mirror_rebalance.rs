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
    // Woken when the final in-flight `PendingRangeAck` drops (`1 -> 0`) so
    // live ownership transfer can drain writes without polling.
    ack_drained: Arc<tokio::sync::Notify>,
    rollbacks: u64,
    // Serialize snapshot streams for the same range, not unrelated vacancies.
    replacement: Arc<tokio::sync::Mutex<()>>,
    // Keep shipping to both sets if a proposal's outcome is unknown. A
    // committed version change resolves the ambiguity, including after a retry.
    pending: Option<(u64, String)>,
    // In-memory-only pre-cutover write drain barrier installed during live
    // ownership transfer. Never persisted to `handoff_fences`; cleared cleanly
    // on abort-before-cutover by `TransferDrainGuard`.
    transfer_draining: Option<u64>,
    // A lost proposal reply does not prove that the old owner can write.
    // Only a committed placement change releases the fence.
    handoff: Option<(u64, Instant)>,
}

pub(super) struct PendingRangeAck {
    awaiting_acks: Arc<AtomicU64>,
    ack_drained: Arc<tokio::sync::Notify>,
}

impl Drop for PendingRangeAck {
    fn drop(&mut self) {
        if self.awaiting_acks.fetch_sub(1, Ordering::Release) == 1 {
            std::sync::atomic::fence(Ordering::SeqCst);
            self.ack_drained.notify_waiters();
        }
    }
}

/// RAII guard for the in-memory pre-cutover write drain barrier during live
/// ownership transfer.
///
/// Dropping this guard without calling [`TransferDrainGuard::disarm`] clears
/// `transfer_draining` if it still matches `self.version`, guaranteeing clean
/// abort-before-cutover with zero stuck fences and zero on-disk markers.
pub(super) struct TransferDrainGuard {
    state: Arc<Mutex<RangeWriteState>>,
    version: u64,
    disarmed: bool,
}

impl TransferDrainGuard {
    /// Transition ownership of the write fence from the in-memory drain guard
    /// to the durable `handoff` fence.
    ///
    /// Call ONLY immediately after `fence_handoff` and `persist_handoff_fence`
    /// succeed and the caller has released the `RangeWriteState` mutex.
    pub(super) fn disarm(&mut self) {
        if !self.disarmed {
            let mut state = self.state.lock();
            if state.transfer_draining == Some(self.version) {
                state.transfer_draining = None;
            }
            self.disarmed = true;
        }
    }
}

impl Drop for TransferDrainGuard {
    fn drop(&mut self) {
        if !self.disarmed {
            let mut state = self.state.lock();
            if state.transfer_draining == Some(self.version) {
                state.transfer_draining = None;
            }
        }
    }
}

impl RangeWriteState {
    pub(super) fn await_ack(&self) -> PendingRangeAck {
        self.awaiting_acks.fetch_add(1, Ordering::Relaxed);
        PendingRangeAck {
            awaiting_acks: Arc::clone(&self.awaiting_acks),
            ack_drained: Arc::clone(&self.ack_drained),
        }
    }

    /// Return the notification handle fired when `awaiting_acks` drops to `0`.
    ///
    /// Waiters must arm `let n = notify.notified(); tokio::pin!(n); n.as_mut().enable();`
    /// before checking [`Self::awaiting_acks_count`] to prevent lost wakeups.
    pub(super) fn ack_drained_notifier(&self) -> Arc<tokio::sync::Notify> {
        Arc::clone(&self.ack_drained)
    }

    pub(super) fn awaiting_acks_count(&self) -> usize {
        usize::try_from(self.awaiting_acks.load(Ordering::SeqCst)).unwrap_or(usize::MAX)
    }

    pub(super) fn begin_transfer_drain(
        state: &Arc<Mutex<Self>>,
        version: u64,
    ) -> RedDBResult<TransferDrainGuard> {
        let mut guard = state.lock();
        if guard
            .handoff
            .is_some_and(|(fenced_version, _)| fenced_version >= version)
        {
            return Err(RedDBError::InvalidOperation(
                "range already fenced for handoff".into(),
            ));
        }
        if guard.transfer_draining.is_some_and(|v| v >= version) {
            return Err(RedDBError::InvalidOperation(
                "range transfer drain already active".into(),
            ));
        }
        guard.transfer_draining = Some(version);
        drop(guard);
        Ok(TransferDrainGuard {
            state: Arc::clone(state),
            version,
            disarmed: false,
        })
    }

    pub(super) fn note_rollback(&mut self) {
        // Deleting an aborted insert changes the image without advancing LSN.
        self.rollbacks += 1;
    }

    pub(super) fn handoff_revision(&self) -> RedDBResult<u64> {
        if self.awaiting_acks_count() != 0 {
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
            let _ = coord.prune_superseded_handoff_fence(range);
        }
        if let Some(version) = self.transfer_draining {
            if range.version().value() <= version {
                return Err(RedDBError::ReadOnly(
                    "stale ownership epoch during range transfer".into(),
                ));
            }
            self.transfer_draining = None;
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
/// request. Evacuate draining mirrors first, then improve physical spread.
/// Draining members are strictly excluded as destinations (`to`). At equal
/// priority each move must strictly decrease the sum of squared copy counts.
fn next_mirror_move(
    catalog: &ShardOwnershipCatalog,
    peers: &[String],
    draining: &BTreeSet<String>,
    filter: Option<&str>,
    attempted: &BTreeMap<String, BTreeSet<u64>>,
    domains: &FailureDomains,
    spread_key: Option<&str>,
) -> Option<(ClusterBackfillRangeRequest, RangeOwnership)> {
    let draining_ids: BTreeSet<NodeIdentity> =
        draining.iter().map(|id| node_identity_for_id(id)).collect();
    let mut copies: BTreeMap<_, usize> = peers
        .iter()
        .map(|id| (node_identity_for_id(id), 0))
        .collect();
    for id in &draining_ids {
        copies.entry(id.clone()).or_insert(0);
    }
    for range in catalog.entries() {
        *copies.get_mut(range.owner())? += 1;
        for id in range.hot_mirror_replicas() {
            *copies.get_mut(id)? += 1;
        }
    }
    let mut best_score = (false, false, 1usize);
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
            let from_draining = draining_ids.contains(from);
            let candidate = copies
                .iter()
                .filter(|(id, _)| {
                    !draining_ids.contains(*id) && range.role_of(id) == RangeRole::NoCopy
                })
                .filter_map(|(to, load)| {
                    let improves = match domains.move_score_with_spread(range, from, to, spread_key)
                    {
                        Some(improves) => improves,
                        None if from_draining && spread_key.is_none() => false,
                        None => return None,
                    };
                    Some((to, improves, *load))
                })
                .min_by_key(|(_, improves, load)| (!improves, *load));
            let Some((to, improves, load)) = candidate else {
                continue;
            };
            let score = (from_draining, improves, copies[from].saturating_sub(load));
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

pub(super) const PRE_CUTOVER_MAX_ROUNDS: usize = 6;
pub(super) const PRE_CUTOVER_CONVERGENCE_LAG: u64 = 64;
const PRE_CUTOVER_MAX_TRANSIENT_RETRIES: usize = 3;

/// Outcome of awaiting every FIFO mirror delta batch enqueued for a backfill
/// round or locked cutover (`M-07` Part 7). Distinguishes hard fencing (must
/// abort immediately) from transient stream reconnect / peer stall failures
/// (safe to retry without discarding a completed base snapshot).
#[derive(Debug, Clone, PartialEq, Eq)]
enum DeltaBatchAwait {
    Accepted,
    Fenced(String),
    Transient(String),
}

async fn await_all_mirror_batches(
    rxs: Vec<tokio::sync::oneshot::Receiver<MirrorShipOutcome>>,
    timeout: Duration,
) -> DeltaBatchAwait {
    let deadline = Instant::now() + timeout;
    for rx in rxs {
        let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
            return DeltaBatchAwait::Transient("mirror delta delivery timed out".to_string());
        };
        match tokio::time::timeout(remaining, rx).await {
            Ok(Ok(MirrorShipOutcome::Accepted)) => {}
            Ok(Ok(MirrorShipOutcome::Fenced(reason))) => {
                return DeltaBatchAwait::Fenced(reason);
            }
            Ok(Ok(MirrorShipOutcome::Failed(reason))) => {
                return DeltaBatchAwait::Transient(reason);
            }
            Ok(Err(_)) => {
                return DeltaBatchAwait::Transient("mirror shipper channel dropped".to_string());
            }
            Err(_) => {
                return DeltaBatchAwait::Transient("mirror delta delivery timed out".to_string());
            }
        }
    }
    DeltaBatchAwait::Accepted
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
            let draining = self.draining_peers.read().clone();
            // A later join queued a fresh plan. Do not copy the remaining
            // mirrors to a placement that already excludes new data peers.
            let (total_data_peers, active_data_peers) = {
                let peer_map = self.peers.read();
                let total = peer_map.values().filter(|p| !p.is_witness).count();
                let active = peer_map
                    .values()
                    .filter(|p| !p.is_witness && !draining.contains(&p.node_id))
                    .count();
                (total, active)
            };
            if peers.len() != active_data_peers && peers.len() != total_data_peers {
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
                &draining,
                filter,
                &attempted,
                &self.failure_domains.read(),
                self.config
                    .spread_key
                    .as_ref()
                    .map(crate::cluster::failure_domain::SpreadLevel::as_key),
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

    /// Iteratively converge a mirror-backfill or ownership-transfer target toward
    /// this owner's live LSN via `RecoveryWal::delta_after` outside
    /// `range_write_lock`.
    ///
    /// Runs up to [`PRE_CUTOVER_MAX_ROUNDS`] rounds until
    /// `cur_lsn <= synced_lsn + convergence_lag` (pass
    /// [`PRE_CUTOVER_CONVERGENCE_LAG`] for unlocked pre-cutover convergence or
    /// `0` after draining writes for an exact tail catch-up). Retries up to 3
    /// transient delivery failures without discarding the completed base
    /// snapshot, and aborts immediately on hard fencing or term/lease/catalog
    /// mismatch.
    ///
    /// Returns `(delta_records_sent, new_synced_lsn)`.
    pub(super) async fn catch_up_target_via_recovery_wal(
        &self,
        range: &RangeOwnership,
        target_node_id: &str,
        target_grpc_addr: &str,
        term: u64,
        mut synced_lsn: u64,
        convergence_lag: u64,
    ) -> RedDBResult<(u64, u64)> {
        let coll = range.collection();
        let collection = coll.as_str();
        let id = range.range_id();
        let range_id = id.value();
        let epoch = range.epoch().value();
        let write_term = term.max(1);
        let stale =
            || RedDBError::InvalidOperation("mirror placement or owner watermark changed".into());
        let mut sent_records = 0u64;
        let mut transient_retries = 0usize;
        let mut round = 0usize;
        while round < PRE_CUTOVER_MAX_ROUNDS {
            #[cfg(test)]
            {
                let _ = self.sim_arrive(super::deterministic_sim::Point::ProofReady);
            }
            self.sync_from_supervisor_log();
            let cur_lsn = self.local_range_applied_lsn(collection, range_id);
            if self.catalog.read().range(coll, id) != Some(range)
                || term != self.supervisor.current_term()
                || !self.supervisor.has_valid_cluster_lease()
                || self.supervisor.is_stopped()
                || cur_lsn < synced_lsn
            {
                return Err(stale());
            }
            if cur_lsn <= synced_lsn.saturating_add(convergence_lag) {
                break;
            }
            let Some(delta_batches) = self
                .recovery_wal
                .lock()
                .delta_after(collection, range_id, epoch, write_term, synced_lsn, cur_lsn)
            else {
                tracing::warn!(
                    target: "reddb::cluster",
                    collection = %collection,
                    range_id,
                    target = %target_node_id,
                    round,
                    synced_lsn,
                    cur_lsn,
                    lag = cur_lsn.saturating_sub(synced_lsn),
                    "pre-cutover WAL delta unavailable in RecoveryWal"
                );
                return Err(stale());
            };
            let mut round_records = 0u64;
            let mut round_rxs = Vec::with_capacity(delta_batches.len());
            for (batch_records, fragments) in delta_batches {
                round_records = round_records.saturating_add(u64::from(batch_records));
                let Some(rx) = self.enqueue_mirror_batch(
                    collection,
                    range_id,
                    target_grpc_addr,
                    write_term,
                    epoch,
                    batch_records,
                    fragments,
                    true,
                ) else {
                    return Err(stale());
                };
                round_rxs.push(rx);
            }
            if round_rxs.is_empty() {
                return Err(stale());
            }
            match await_all_mirror_batches(round_rxs, MIRROR_DELIVERY_TIMEOUT).await {
                DeltaBatchAwait::Accepted => {
                    sent_records = sent_records.saturating_add(round_records);
                    synced_lsn = cur_lsn;
                    transient_retries = 0;
                    round += 1;
                }
                DeltaBatchAwait::Fenced(reason) => {
                    tracing::warn!(
                        target: "reddb::cluster",
                        collection = %collection,
                        range_id,
                        target = %target_node_id,
                        round,
                        synced_lsn,
                        cur_lsn,
                        %reason,
                        "pre-cutover WAL delta fenced"
                    );
                    return Err(stale());
                }
                DeltaBatchAwait::Transient(reason) => {
                    transient_retries += 1;
                    tracing::warn!(
                        target: "reddb::cluster",
                        collection = %collection,
                        range_id,
                        target = %target_node_id,
                        round,
                        transient_retries,
                        synced_lsn,
                        cur_lsn,
                        %reason,
                        "pre-cutover WAL delta delivery failed; preserving snapshot for retry"
                    );
                    if transient_retries > PRE_CUTOVER_MAX_TRANSIENT_RETRIES {
                        return Err(stale());
                    }
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            }
        }
        Ok((sent_records, synced_lsn))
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
        if self.is_member_draining(&target.node_id) {
            return Err(RedDBError::InvalidOperation(format!(
                "cannot place hot mirror on draining member `{}`",
                target.node_id
            )));
        }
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
            // drain the bulk of `(synced_lsn..=cur_lsn]` in up to 6 unlocked rounds
            // so the final locked cutover ships only a tiny tail (<= 64 records)
            // and never stalls writers or discards completed snapshots.
            let (delta_sent, next_synced_lsn) = self
                .catch_up_target_via_recovery_wal(
                    &range,
                    &target.node_id,
                    &target.grpc_addr,
                    term,
                    synced_lsn,
                    PRE_CUTOVER_CONVERGENCE_LAG,
                )
                .await?;
            synced_sent = synced_sent.saturating_add(delta_sent);
            synced_lsn = next_synced_lsn;
        }
        // Keep the per-range transfer guard through the reply. The leader
        // serializes placement commits, so another range need not wait here.
        #[cfg(test)]
        if !matches!(
            self.sim_arrive(super::deterministic_sim::Point::BeforeCutover),
            super::deterministic_sim::Decision::Continue
        ) {
            return Err(stale());
        }
        const CUTOVER_MAX_ATTEMPTS: usize = 2;
        let (final_synced_sent, final_synced_lsn) = {
            let mut cutover_result = None;
            for attempt in 0..CUTOVER_MAX_ATTEMPTS {
                let (attempt_sent, attempt_lsn, cutover_rxs) = {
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
                    let mut rxs = Vec::new();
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
                        rxs.reserve(delta_batches.len());
                        for (batch_records, fragments) in delta_batches {
                            extra_records = extra_records.saturating_add(u64::from(batch_records));
                            let Some(rx) = self.enqueue_mirror_batch(
                                &req.collection,
                                req.range_id,
                                &target.grpc_addr,
                                write_term,
                                range.epoch().value(),
                                batch_records,
                                fragments,
                                true,
                            ) else {
                                return Err(stale());
                            };
                            rxs.push(rx);
                        }
                        if rxs.is_empty() {
                            return Err(stale());
                        }
                    }
                    state.pending = Some((req.expected_catalog_version, target.grpc_addr.clone()));
                    (synced_sent.saturating_add(extra_records), cur_lsn, rxs)
                };
                #[cfg(test)]
                {
                    let _ = self.sim_arrive(super::deterministic_sim::Point::PendingInstalled);
                }
                if cutover_rxs.is_empty() {
                    cutover_result = Some((attempt_sent, attempt_lsn));
                    break;
                }
                match await_all_mirror_batches(cutover_rxs, MIRROR_DELIVERY_TIMEOUT).await {
                    DeltaBatchAwait::Accepted => {
                        cutover_result = Some((attempt_sent, attempt_lsn));
                        break;
                    }
                    outcome => {
                        let is_fenced = matches!(outcome, DeltaBatchAwait::Fenced(_));
                        tracing::warn!(
                            target: "reddb::cluster",
                            collection = %req.collection,
                            range_id = req.range_id,
                            target = %target.node_id,
                            attempt,
                            synced_lsn,
                            attempt_lsn,
                            ?outcome,
                            "mirror cutover WAL delta delivery failed"
                        );
                        {
                            let mut state = lock.lock();
                            if state.pending.as_ref().is_some_and(|(v, addr)| {
                                *v == req.expected_catalog_version && addr == &target.grpc_addr
                            }) {
                                state.pending = None;
                            }
                        }
                        if is_fenced || attempt + 1 >= CUTOVER_MAX_ATTEMPTS {
                            return Err(stale());
                        }
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    }
                }
            }
            cutover_result.ok_or_else(stale)?
        };
        let reply = self
            .supervisor
            .propose_to_leader(DurableControlPlaneKind::OwnershipTransition, payload)
            .await
            .map_err(RedDBError::Internal)?;
        if !reply.committed {
            return Err(RedDBError::Internal(reply.error));
        }
        Ok((final_synced_sent, final_synced_lsn))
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

    /// Atomically prune an on-disk handoff fence for `(collection, range_id)`
    /// once `current_version` strictly supersedes the persisted `fenced_version`.
    ///
    /// Keeps in-memory `handoff_fences` consistent with disk by persisting the
    /// pruned map before updating memory. Never acquires `range_write_lock`.
    pub(super) fn clear_handoff_fence_if_superseded(
        &self,
        path: &std::path::Path,
        collection: &str,
        range_id: u64,
        current_version: u64,
    ) -> RedDBResult<bool> {
        let mut fences = self.handoff_fences.lock();
        let superseded = fences
            .get(collection)
            .and_then(|entries| entries.get(&range_id))
            .is_some_and(|&fenced_version| current_version > fenced_version);
        if !superseded {
            return Ok(false);
        }
        let mut next = fences.clone();
        if let Some(entries) = next.get_mut(collection) {
            entries.remove(&range_id);
            if entries.is_empty() {
                next.remove(collection);
            }
        }
        reddb_file::control_store::persist_range_handoffs(path, &next)
            .map_err(|e| RedDBError::Internal(format!("prune owner fence: {e}")))?;
        *fences = next;
        Ok(true)
    }

    fn prune_superseded_handoff_fence(&self, range: &RangeOwnership) -> bool {
        let Some(path) = self
            .runtime
            .get()
            .and_then(|rt| rt.db().options().data_path.clone())
        else {
            return false;
        };
        match self.clear_handoff_fence_if_superseded(
            &path,
            range.collection().as_str(),
            range.range_id().value(),
            range.version().value(),
        ) {
            Ok(pruned) => pruned,
            Err(err) => {
                tracing::warn!(
                    target: "reddb::cluster",
                    collection = %range.collection(),
                    range_id = range.range_id().value(),
                    version = range.version().value(),
                    %err,
                    "failed to prune superseded owner handoff fence"
                );
                false
            }
        }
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
        if self.prune_superseded_handoff_fence(range) {
            return;
        }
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
        let no_draining = BTreeSet::new();
        let (req, updated) =
            next_mirror_move(&catalog, &peers, &no_draining, None, &moves, &domains, None).unwrap();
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
        assert!(
            next_mirror_move(&catalog, &peers, &no_draining, None, &moves, &domains, None)
                .is_none()
        );
    }

    #[test]
    fn next_mirror_move_excludes_draining_targets_and_prioritizes_draining_sources() {
        let peers = ["a", "b", "c", "d"].map(str::to_owned);
        let domains =
            FailureDomains::parse_strict("a=zone=z1;b=zone=z2;c=zone=z3;d=zone=z3").unwrap();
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

        // When `d` is draining, `d` must never be selected as a destination (`to`).
        let draining_d = BTreeSet::from(["d".to_owned()]);
        assert!(next_mirror_move(
            &catalog,
            &peers,
            &draining_d,
            None,
            &moves,
            &domains,
            Some("zone"),
        )
        .is_none());

        // When `c` is draining, `c` is immediately prioritized for evacuation onto `d` (z3).
        let draining_c = BTreeSet::from(["c".to_owned()]);
        let (req, updated) = next_mirror_move(
            &catalog,
            &peers,
            &draining_c,
            None,
            &moves,
            &domains,
            Some("zone"),
        )
        .expect("draining mirror c must be evacuated to d");
        assert_eq!(req.replace_mirror_id, "c");
        assert_eq!(req.target_node_id, "d");
        assert_eq!(
            updated.role_of(&node_identity_for_id("c")),
            RangeRole::NoCopy
        );
        assert_eq!(
            updated.role_of(&node_identity_for_id("d")),
            RangeRole::Replica
        );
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
        let no_draining = BTreeSet::new();
        assert!(next_mirror_move(
            &catalog,
            &peers[..3],
            &no_draining,
            None,
            &attempted,
            &domains,
            None
        )
        .is_none());
        let (req, updated) = next_mirror_move(
            &catalog,
            &peers,
            &no_draining,
            Some("orders"),
            &attempted,
            &domains,
            None,
        )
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
        assert!(next_mirror_move(
            &catalog,
            &peers,
            &no_draining,
            Some("orders"),
            &attempted,
            &domains,
            None
        )
        .is_none());
        catalog.apply_update(updated).expect("swap");
        assert!(next_mirror_move(
            &catalog,
            &peers,
            &no_draining,
            None,
            &attempted,
            &domains,
            None
        )
        .is_some());
    }

    /// Reference contiguity & promotion oracle for `B-33b` backfill cutover
    /// (`IMPLEMENTATION.md` §M-18).
    struct B33bBackfillOracle;

    impl B33bBackfillOracle {
        fn verify(
            base_snapshot_lsn: u64,
            expected_final_lsn: u64,
            delivered_lsns: &[u64],
            promoted: bool,
            allow_reset_retry: bool,
        ) -> Result<(), String> {
            if !promoted {
                if allow_reset_retry {
                    return Ok(());
                }
                return Err(format!(
                    "B-33b oracle: backfill failed to promote when clean cutover was expected (base={base_snapshot_lsn}, final={expected_final_lsn})"
                ));
            }
            let expected: Vec<u64> = ((base_snapshot_lsn + 1)..=expected_final_lsn).collect();
            if delivered_lsns.len() != expected.len() {
                return Err(format!(
                    "B-33b oracle violation: promoted with non-contiguous tail (expected {} records {}..={expected_final_lsn}, got {} records: {:?})",
                    expected.len(),
                    base_snapshot_lsn + 1,
                    delivered_lsns.len(),
                    delivered_lsns
                ));
            }
            for (idx, (&got, &want)) in delivered_lsns.iter().zip(expected.iter()).enumerate() {
                if got != want {
                    return Err(format!(
                        "B-33b oracle violation: gap/reorder at tail index {idx}: expected lsn={want}, observed lsn={got}"
                    ));
                }
            }
            Ok(())
        }
    }

    fn make_b33b_change_record(epoch: u64, term: u64, lsn: u64) -> ChangeRecord {
        ChangeRecord {
            term,
            lsn,
            timestamp: 1_700_000_000 + lsn,
            operation: ChangeOperation::Insert,
            collection: "orders".to_string(),
            entity_id: lsn,
            entity_kind: "table_row".to_string(),
            entity_bytes: Some(vec![lsn as u8; 16]),
            metadata: None,
            publication: None,
            old_key: None,
            refresh_records: None,
            range_id: Some(1),
            ownership_epoch: Some(epoch),
        }
    }

    /// Execute one deterministic 2-actor (`Backfill` = actor 0, `Writer` = actor 1)
    /// `B-33b` backfill cutover protocol driven by `ChannelSimController` against
    /// real `RecoveryWal`, real `RangeWriteState`, and real `ShardOwnershipCatalog`.
    fn run_b33b_two_actor_cutover(
        ctrl: &mut super::deterministic_sim::ChannelSimController,
        drive: impl FnOnce(&mut super::deterministic_sim::ChannelSimController) -> Result<(), String>,
    ) -> Result<(Vec<u64>, bool, u64), String> {
        use super::deterministic_sim::Point;

        let coord = coordinator();
        let initial_range = range(3, &["b"]);
        let epoch = initial_range.epoch().value();
        let ver = initial_range.version().value();
        let term = 1u64;
        let target_addr = coord.peer_info("c").expect("peer c").grpc_addr;
        coord
            .catalog
            .write()
            .apply_update(initial_range.clone())
            .expect("install range");

        let base_lsn = 10u64;
        let current_lsn = Arc::new(AtomicU64::new(base_lsn));
        let target_fifo = Arc::new(parking_lot::Mutex::new(Vec::<u64>::new()));
        let promoted = Arc::new(AtomicBool::new(false));
        let range_lock = coord.range_write_lock("orders", 1);

        let a_backfill = ctrl.actor(0);
        let a_writer = ctrl.actor(1);

        // Helper closure to record a write into real `RecoveryWal` and advance LSN.
        let append_source_writes = move |coord: &Arc<LiveClusterCoordinator>,
                                         cur: &Arc<AtomicU64>,
                                         rlock: &Arc<Mutex<RangeWriteState>>,
                                         fifo: &Arc<parking_lot::Mutex<Vec<u64>>>,
                                         count: u64,
                                         t_addr: &str| {
            let mut state = rlock.lock();
            let base = cur.load(Ordering::Acquire);
            let mut batch = Vec::with_capacity(count as usize);
            for offset in 1..=count {
                batch.push(make_b33b_change_record(epoch, term, base + offset));
            }
            let _ = coord.encode_for_mirrors(&batch, batch.len());
            // Publish the updated range LSN strictly AFTER RecoveryWal retention
            // (matching real owner WAL-before-watermark ordering).
            cur.store(base + count, Ordering::Release);
            // If `state.pending` is installed, real `RangeWriteState::targets`
            // MUST include the joining mirror and raise quorum threshold by 1!
            let cur_range = coord
                .catalog
                .read()
                .range(&CollectionId::new("orders").unwrap(), RangeId::new(1))
                .expect("range")
                .clone();
            let (targets, needed) = state
                .targets(coord, &cur_range, CommitPolicy::Quorum)
                .expect("quorum targets");
            if targets.iter().any(|addr| addr == t_addr) {
                assert_eq!(needed, 2, "joint pending state must require old+new acks");
                let mut q = fifo.lock();
                for rec in &batch {
                    q.push(rec.lsn);
                }
            }
        };

        // Actor 0: Backfill coordinator running unlocked convergence -> locked
        // cutover (installing `state.pending`) -> promotion.
        let c0 = Arc::clone(&coord);
        let lsn0 = Arc::clone(&current_lsn);
        let rlock0 = Arc::clone(&range_lock);
        let fifo0 = Arc::clone(&target_fifo);
        let prom0 = Arc::clone(&promoted);
        let t_addr0 = target_addr.clone();
        let initial_range0 = initial_range.clone();
        let h0 = std::thread::spawn(move || -> Result<(), String> {
            let mut synced_lsn = base_lsn;
            // Unlocked pre-cutover convergence round (mirrors mirror_rebalance.rs:496).
            let _ = a_backfill.arrive(Point::ProofReady)?;
            let cur_lsn = lsn0.load(Ordering::Acquire);
            if cur_lsn > synced_lsn {
                if let Some(batches) = c0
                    .recovery_wal
                    .lock()
                    .delta_after("orders", 1, epoch, term, synced_lsn, cur_lsn)
                {
                    let mut q = fifo0.lock();
                    for (count, frag) in batches {
                        let framed =
                            reddb_wire::replication::change_record::frame_change_record_fragments(
                                count,
                                &[frag.as_slice()],
                                usize::MAX,
                            );
                        for rec in decode_change_batch_binary(&framed).expect("decode frag") {
                            q.push(rec.lsn);
                        }
                    }
                    synced_lsn = cur_lsn;
                } else {
                    return Ok(());
                }
            }

            // Lock-free cut point immediately before acquiring `range_write_lock`.
            let _ = a_backfill.arrive(Point::BeforeCutover)?;

            // Locked cutover (mirrors mirror_rebalance.rs:573-632):
            let cutover_ok = {
                let mut state = rlock0.lock();
                let cur_lsn = lsn0.load(Ordering::Acquire);
                let live_range = c0
                    .catalog
                    .read()
                    .range(&CollectionId::new("orders").unwrap(), RangeId::new(1))
                    .cloned();
                if live_range.as_ref() != Some(&initial_range0) || cur_lsn < synced_lsn {
                    false
                } else if cur_lsn > synced_lsn {
                    if let Some(batches) = c0
                        .recovery_wal
                        .lock()
                        .delta_after("orders", 1, epoch, term, synced_lsn, cur_lsn)
                    {
                        let mut q = fifo0.lock();
                        for (count, frag) in batches {
                            let framed = reddb_wire::replication::change_record::frame_change_record_fragments(
                                count,
                                &[frag.as_slice()],
                                usize::MAX,
                            );
                            for rec in decode_change_batch_binary(&framed).expect("decode frag") {
                                q.push(rec.lsn);
                            }
                        }
                        state.pending = Some((ver, t_addr0.clone()));
                        true
                    } else {
                        false
                    }
                } else {
                    state.pending = Some((ver, t_addr0.clone()));
                    true
                }
            };

            if cutover_ok {
                // Lock-free boundary strictly AFTER `state.pending` installation!
                let _ = a_backfill.arrive(Point::PendingInstalled)?;
                prom0.store(true, Ordering::Release);
            }
            let _ = a_backfill.arrive(Point::BeforeVisibility)?;
            Ok(())
        });

        // Actor 1: Concurrent writer advancing source across 3 controlled phases:
        // (1) during unlocked convergence (70 rows > 64 lag),
        // (2) between convergence & locked cutover (5 rows),
        // (3) immediately after `state.pending` installation (2 rows).
        let c1 = Arc::clone(&coord);
        let lsn1 = Arc::clone(&current_lsn);
        let rlock1 = Arc::clone(&range_lock);
        let fifo1 = Arc::clone(&target_fifo);
        let t_addr1 = target_addr.clone();
        let h1 = std::thread::spawn(move || -> Result<(), String> {
            let _ = a_writer.arrive(Point::BeforeRemember)?;
            append_source_writes(&c1, &lsn1, &rlock1, &fifo1, 70, &t_addr1);
            let _ = a_writer.arrive(Point::BeforeRemember)?;
            append_source_writes(&c1, &lsn1, &rlock1, &fifo1, 5, &t_addr1);
            let _ = a_writer.arrive(Point::BeforeRemember)?;
            append_source_writes(&c1, &lsn1, &rlock1, &fifo1, 2, &t_addr1);
            let _ = a_writer.arrive(Point::BeforeVisibility)?;
            Ok(())
        });

        let drive_res = drive(ctrl);
        if drive_res.is_err() {
            ctrl.release_all();
        }
        let r0 = h0.join().map_err(|_| "actor 0 panicked".to_string())?;
        let r1 = h1.join().map_err(|_| "actor 1 panicked".to_string())?;
        drive_res?;
        r0?;
        r1?;

        let delivered = target_fifo.lock().clone();
        let is_promoted = promoted.load(Ordering::Acquire);
        let final_lsn = current_lsn.load(Ordering::Acquire);
        Ok((delivered, is_promoted, final_lsn))
    }

    #[test]
    fn m18_b33b_scripted_backfill_cutover_pending_write_and_replay() {
        use super::deterministic_sim::{ChannelSimController, Decision, Point, SimConfig, Step};

        let mut ctrl = ChannelSimController::new(SimConfig::new(
            "b33b_scripted_cutover",
            3301,
            "base=10,conv=70,tail=5,post=2",
        ));
        let (delivered, promoted, final_lsn) = run_b33b_two_actor_cutover(&mut ctrl, |c| {
            // Phase 1: Writer advances 70 rows (11..=80); waiting for Actor 1 to
            // park at `(1, BeforeRemember, 1)` guarantees `append(70)` finished
            // before Backfill runs unlocked convergence.
            c.expect_and_decide(Step::new(1, Point::BeforeRemember, 0), Decision::Continue)?;
            c.wait_for_parked(Step::new(1, Point::BeforeRemember, 1))?;
            c.expect_and_decide(Step::new(0, Point::ProofReady, 0), Decision::Continue)?;
            c.wait_for_parked(Step::new(0, Point::BeforeCutover, 0))?;
            // Phase 2: Writer advances 5 more rows (81..=85) BEFORE locked cutover.
            c.expect_and_decide(Step::new(1, Point::BeforeRemember, 1), Decision::Continue)?;
            c.wait_for_parked(Step::new(1, Point::BeforeRemember, 2))?;
            // Phase 3: Backfill runs locked cutover (81..=85) and installs `state.pending`.
            c.expect_and_decide(Step::new(0, Point::BeforeCutover, 0), Decision::Continue)?;
            c.wait_for_parked(Step::new(0, Point::PendingInstalled, 0))?;
            // Phase 4: Backfill parked at PendingInstalled -> Writer executes
            // post-pending writes (86..=87) via real joint `RangeWriteState::targets`.
            c.expect_and_decide(Step::new(1, Point::BeforeRemember, 2), Decision::Continue)?;
            c.wait_for_parked(Step::new(1, Point::BeforeVisibility, 0))?;
            // Drain completion barriers deterministically.
            c.expect_and_decide(Step::new(0, Point::PendingInstalled, 0), Decision::Continue)?;
            c.expect_and_decide(Step::new(1, Point::BeforeVisibility, 0), Decision::Continue)?;
            c.expect_and_decide(Step::new(0, Point::BeforeVisibility, 0), Decision::Continue)?;
            Ok(())
        })
        .expect("scripted B-33b run");

        assert_eq!(final_lsn, 87);
        assert!(promoted);
        B33bBackfillOracle::verify(10, final_lsn, &delivered, promoted, false)
            .expect("B-33b oracle must hold across convergence + cutover + post-pending write");

        // Authoritative replay of the exact recorded trace MUST produce identical result.
        let trace = ctrl.trace("b33b_scripted_ok");
        let mut replay_ctrl = ChannelSimController::new(trace.config.clone());
        let (rep_delivered, rep_promoted, rep_final) =
            run_b33b_two_actor_cutover(&mut replay_ctrl, |c| c.replay_recorded(&trace.decisions))
                .expect("authoritative replay of B-33b trace");
        assert_eq!(rep_delivered, delivered);
        assert_eq!(rep_promoted, promoted);
        assert_eq!(rep_final, final_lsn);
    }

    #[test]
    fn m18_b33b_seeded_exploration_preserves_contiguity_across_interleavings() {
        use super::deterministic_sim::{ChannelSimController, SimConfig};

        let no_faults = HashMap::new();
        for seed in 1..=8_u64 {
            let mut ctrl = ChannelSimController::new(SimConfig::new(
                format!("b33b_seed_{seed}"),
                seed,
                "2-actor-8-steps",
            ));
            let (delivered, promoted, final_lsn) = run_b33b_two_actor_cutover(&mut ctrl, |c| {
                // Both actors have 4 controlled boundaries each (including final
                // BeforeVisibility completion barrier). Requiring `min_parked`
                // equal to remaining live actors guarantees the prior actor's
                // critical section completed before the next actor is scheduled!
                let mut rem = [4usize, 4usize];
                for _ in 0..8 {
                    let live = usize::from(rem[0] > 0) + usize::from(rem[1] > 0);
                    let chosen = c.step_seeded(live, &no_faults)?;
                    rem[chosen.actor as usize] -= 1;
                }
                Ok(())
            })
            .unwrap_or_else(|err| panic!("seed {seed} failed: {err}"));

            // Under every single legal interleaving, the target MUST receive the
            // exact contiguous range 11..=87 with zero gaps and zero drops!
            assert!(promoted, "seed {seed}: clean cutover must promote");
            assert_eq!(final_lsn, 87);
            B33bBackfillOracle::verify(10, final_lsn, &delivered, promoted, false).unwrap_or_else(
                |err| {
                    panic!(
                        "seed {seed} violated B-33b oracle: {err}\n{}",
                        ctrl.trace("oracle failure")
                    )
                },
            );
        }
    }

    #[test]
    fn m18_b33b_truncated_history_and_changed_owner_refuse_promotion_and_negative_control() {
        let coord = coordinator();
        let initial_range = range(3, &["b"]);
        let epoch = initial_range.epoch().value();
        let term = 1u64;
        coord
            .catalog
            .write()
            .apply_update(initial_range.clone())
            .expect("install range");

        // 1. Truncated RecoveryWal history: only retain LSNs 15..=20 while
        //    base snapshot ended at LSN 10 -> missing gap 11..=14!
        let partial: Vec<ChangeRecord> = (15..=20)
            .map(|lsn| make_b33b_change_record(epoch, term, lsn))
            .collect();
        let _ = coord.encode_for_mirrors(&partial, partial.len());
        let delta = coord
            .recovery_wal
            .lock()
            .delta_after("orders", 1, epoch, term, 10, 20);
        assert!(
            delta.is_none(),
            "truncated RecoveryWal missing 11..=14 must return None and force reset/retry"
        );
        B33bBackfillOracle::verify(10, 20, &[], false, true)
            .expect("explicit reset/retry without promotion satisfies oracle");

        // 2. Changed owner / bumped epoch before locked cutover MUST refuse promotion.
        let transferred =
            initial_range.transfer_to(node_identity_for_id("b"), [node_identity_for_id("a")]);
        coord
            .catalog
            .write()
            .apply_update(transferred)
            .expect("transfer owner");
        let observed = coord
            .catalog
            .read()
            .range(&CollectionId::new("orders").unwrap(), RangeId::new(1))
            .cloned();
        assert_ne!(
            observed.as_ref(),
            Some(&initial_range),
            "changed owner must invalidate stale cutover placement"
        );
        B33bBackfillOracle::verify(10, 20, &[], false, true)
            .expect("owner change abort without promotion satisfies oracle");

        // 3. NEGATIVE CONTROL: deliberately skip tail record lsn=13 in a broken
        //    test double that still promotes -> oracle MUST trip on exact gap!
        let broken_tail: Vec<u64> = (11..=20).filter(|&lsn| lsn != 13).collect();
        let err = B33bBackfillOracle::verify(10, 20, &broken_tail, true, false)
            .expect_err("negative control: skipped tail record lsn=13 MUST trip B-33b oracle");
        assert!(
            err.contains("non-contiguous tail") || err.contains("gap"),
            "unexpected oracle error: {err}"
        );
    }

    #[tokio::test]
    async fn await_all_mirror_batches_detects_earlier_batch_failure_and_distinguishes_fencing() {
        // 1. All accepted -> Accepted.
        let (tx1, rx1) = tokio::sync::oneshot::channel();
        let (tx2, rx2) = tokio::sync::oneshot::channel();
        let _ = tx1.send(MirrorShipOutcome::Accepted);
        let _ = tx2.send(MirrorShipOutcome::Accepted);
        assert_eq!(
            await_all_mirror_batches(vec![rx1, rx2], Duration::from_secs(1)).await,
            DeltaBatchAwait::Accepted
        );

        // 2. Earlier batch transiently fails even though later batch succeeds -> Transient (not silently dropped!).
        let (tx1, rx1) = tokio::sync::oneshot::channel();
        let (tx2, rx2) = tokio::sync::oneshot::channel();
        let _ = tx1.send(MirrorShipOutcome::Failed("peer stream reset".into()));
        let _ = tx2.send(MirrorShipOutcome::Accepted);
        assert_eq!(
            await_all_mirror_batches(vec![rx1, rx2], Duration::from_secs(1)).await,
            DeltaBatchAwait::Transient("peer stream reset".into())
        );

        // 3. Hard fence must surface as Fenced so caller aborts immediately without retry.
        let (tx1, rx1) = tokio::sync::oneshot::channel();
        let (tx2, rx2) = tokio::sync::oneshot::channel();
        let _ = tx1.send(MirrorShipOutcome::Accepted);
        let _ = tx2.send(MirrorShipOutcome::Fenced("stale epoch".into()));
        assert_eq!(
            await_all_mirror_batches(vec![rx1, rx2], Duration::from_secs(1)).await,
            DeltaBatchAwait::Fenced("stale epoch".into())
        );
    }

    #[test]
    fn transfer_drain_guard_aborts_cleanly_before_cutover_without_on_disk_fence() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("owner.rdb");
        let coord = coordinator();
        let current = range(3, &["b", "c"]);
        let name = current.collection().as_str();
        let id = current.range_id().value();
        let version = current.version().value();
        let lock = coord.range_write_lock(name, id);

        assert!(lock
            .lock()
            .targets(&coord, &current, CommitPolicy::Quorum)
            .is_ok());

        let drain_guard =
            RangeWriteState::begin_transfer_drain(&lock, version).expect("begin transfer drain");
        // Concurrent drain at the same version is rejected while active.
        assert!(RangeWriteState::begin_transfer_drain(&lock, version).is_err());

        {
            let mut state = lock.lock();
            assert_eq!(state.transfer_draining, Some(version));
            assert!(state.handoff.is_none());
            for policy in [CommitPolicy::Quorum, CommitPolicy::Local] {
                let err = state
                    .targets(&coord, &current, policy)
                    .expect_err("draining range must reject writes");
                assert!(matches!(
                    err,
                    RedDBError::ReadOnly(ref msg)
                        if msg == "stale ownership epoch during range transfer"
                ));
                assert!(is_transient_epoch_transition_error(&err));
            }
        }
        assert!(coord.handoff_fences.lock().is_empty());
        assert!(reddb_file::control_store::load_range_handoffs(&path)
            .expect("load empty handoffs")
            .is_empty());

        // Abort before cutover: dropping without disarming clears the drain barrier cleanly.
        drop(drain_guard);
        {
            let mut state = lock.lock();
            assert!(state.transfer_draining.is_none());
            assert!(state.handoff.is_none());
            assert!(state
                .targets(&coord, &current, CommitPolicy::Quorum)
                .is_ok());
            assert!(state.targets(&coord, &current, CommitPolicy::Local).is_ok());
        }
        assert!(coord.handoff_fences.lock().is_empty());
        assert!(reddb_file::control_store::load_range_handoffs(&path)
            .expect("load empty handoffs after abort")
            .is_empty());

        // A newer committed version automatically clears `transfer_draining`, and
        // dropping the superseded guard never clobbers a newer drain barrier.
        let stale_guard =
            RangeWriteState::begin_transfer_drain(&lock, version).expect("re-begin drain");
        let newer = current.update_replicas(current.hot_mirror_replicas().to_vec());
        let newer_version = newer.version().value();
        assert!(newer_version > version);
        {
            let mut state = lock.lock();
            assert!(state.targets(&coord, &newer, CommitPolicy::Quorum).is_ok());
            assert!(state.transfer_draining.is_none());
        }
        let newer_guard =
            RangeWriteState::begin_transfer_drain(&lock, newer_version).expect("newer drain");
        drop(stale_guard);
        assert_eq!(lock.lock().transfer_draining, Some(newer_version));
        drop(newer_guard);
        assert!(lock.lock().transfer_draining.is_none());
    }

    #[test]
    fn handoff_fence_survives_crash_and_prunes_when_superseded() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("owner.rdb");
        let old = range(3, &["b", "c"]);
        let name = old.collection().as_str();
        let id = old.range_id().value();
        let version = old.version().value();

        // Phase 1: Drain -> install durable handoff fence -> disarm drain guard.
        let source = coordinator();
        let lock = source.range_write_lock(name, id);
        let mut drain_guard =
            RangeWriteState::begin_transfer_drain(&lock, version).expect("begin drain");
        {
            let mut state = lock.lock();
            let revision = state.handoff_revision().expect("no pending acks");
            state
                .fence_handoff(version, revision, 42, 42)
                .expect("fence handoff");
            source
                .persist_handoff_fence(&path, name, id, version)
                .expect("persist handoff fence");
        }
        drain_guard.disarm();
        assert!(lock.lock().transfer_draining.is_none());
        assert!(lock.lock().handoff.is_some());
        drop(drain_guard);
        assert!(lock.lock().handoff.is_some());
        assert!(RangeWriteState::begin_transfer_drain(&lock, version).is_err());
        {
            let mut state = lock.lock();
            let err = state
                .targets(&source, &old, CommitPolicy::Quorum)
                .expect_err("durable handoff must stay fenced after disarm");
            assert!(is_transient_epoch_transition_error(&err));
        }
        drop(lock);
        drop(source);

        // Phase 2: Crash and reopen -> durable fence survives until superseded.
        let recovered = coordinator();
        recovered
            .restore_handoff_fences(&path)
            .expect("restore handoff fences");
        assert!(!recovered
            .clear_handoff_fence_if_superseded(&path, name, id, version)
            .expect("equal version must not prune"));
        if version > 0 {
            assert!(!recovered
                .clear_handoff_fence_if_superseded(&path, name, id, version - 1)
                .expect("older version must not prune"));
        }
        {
            let lock = recovered.range_write_lock(name, id);
            let mut state = lock.lock();
            for policy in [CommitPolicy::Quorum, CommitPolicy::Local] {
                let err = state
                    .targets(&recovered, &old, policy)
                    .expect_err("recovered fence must reject old version");
                assert!(is_transient_epoch_transition_error(&err));
            }
        }

        // Phase 3: Repeated transfer-back (A -> B -> A) supersedes `version` and prunes disk.
        let on_b = old.transfer_to(
            node_identity_for_id("b"),
            [node_identity_for_id("a"), node_identity_for_id("c")],
        );
        let back_on_a = on_b.transfer_to(
            node_identity_for_id("a"),
            [node_identity_for_id("b"), node_identity_for_id("c")],
        );
        assert!(back_on_a.version().value() > version);
        assert!(recovered
            .clear_handoff_fence_if_superseded(&path, name, id, back_on_a.version().value())
            .expect("superseded fence must prune"));
        assert!(!recovered
            .clear_handoff_fence_if_superseded(&path, name, id, back_on_a.version().value())
            .expect("repeat prune is idempotent"));
        assert!(recovered.handoff_fences.lock().is_empty());
        assert!(reddb_file::control_store::load_range_handoffs(&path)
            .expect("load pruned handoffs")
            .is_empty());
        assert!(recovered
            .range_write_lock(name, id)
            .lock()
            .targets(&recovered, &back_on_a, CommitPolicy::Quorum)
            .is_ok());
        drop(recovered);

        // Phase 4: Reopen after pruning -> zero stale fences remain.
        let reopened = coordinator();
        reopened
            .restore_handoff_fences(&path)
            .expect("restore pruned handoffs");
        assert!(reopened.handoff_fences.lock().is_empty());
        assert!(reopened.range_write_lock(name, id).lock().handoff.is_none());
        drop(reopened);

        // Phase 5: Wiring through `resolve_handoff` / `targets` with a file-backed
        // runtime prunes superseded fences automatically while leaving active fences intact.
        {
            let rt = RedDBRuntime::with_options(crate::api::RedDBOptions::persistent(&path))
                .expect("persistent runtime");
            let wired = coordinator();
            let _ = wired.runtime.set(rt);
            wired
                .persist_handoff_fence(&path, name, id, version)
                .expect("persist active fence");
            wired.range_write_lock(name, id).lock().handoff = Some((version, Instant::now()));
            wired.resolve_handoff(&old);
            assert_eq!(
                reddb_file::control_store::load_range_handoffs(&path)
                    .expect("load active fence")
                    .get(name)
                    .and_then(|entries| entries.get(&id))
                    .copied(),
                Some(version)
            );
            wired.resolve_handoff(&back_on_a);
            assert!(reddb_file::control_store::load_range_handoffs(&path)
                .expect("load fence pruned by resolve_handoff")
                .is_empty());

            // Also verify `targets()` auto-prunes on-disk fence when version advances.
            wired
                .persist_handoff_fence(&path, name, id, version)
                .expect("re-persist fence");
            wired.range_write_lock(name, id).lock().handoff = Some((version, Instant::now()));
            assert!(wired
                .range_write_lock(name, id)
                .lock()
                .targets(&wired, &back_on_a, CommitPolicy::Quorum)
                .is_ok());
            assert!(reddb_file::control_store::load_range_handoffs(&path)
                .expect("load fence pruned by targets")
                .is_empty());
        }
    }

    #[tokio::test]
    async fn ack_drained_notify_fires_deterministically_when_final_pending_ack_drops() {
        use std::future::Future;
        use std::task::{Context, Waker};

        let state = RangeWriteState::default();
        assert_eq!(state.awaiting_acks_count(), 0);
        let notify = state.ack_drained_notifier();

        let ack1 = state.await_ack();
        let ack2 = state.await_ack();
        assert_eq!(state.awaiting_acks_count(), 2);

        let mut cx = Context::from_waker(Waker::noop());
        let mut drained = std::pin::pin!(notify.notified());
        assert!(
            drained.as_mut().poll(&mut cx).is_pending(),
            "ack_drained must remain pending while 2 acks are in flight"
        );

        // Dropping the first ack (2 -> 1) must not fire ack_drained.
        drop(ack1);
        assert_eq!(state.awaiting_acks_count(), 1);
        assert!(
            drained.as_mut().poll(&mut cx).is_pending(),
            "ack_drained must remain pending while 1 ack is still in flight"
        );

        // Dropping the final ack (1 -> 0) wakes the registered waiter immediately.
        drop(ack2);
        assert_eq!(state.awaiting_acks_count(), 0);
        assert!(
            drained.as_mut().poll(&mut cx).is_ready(),
            "ack_drained must fire immediately when final PendingRangeAck drops"
        );

        // Second cycle: no stale permit remains from the earlier drain, and a
        // cross-task drop wakes an `enable()`-armed waiter deterministically.
        let ack3 = state.await_ack();
        assert_eq!(state.awaiting_acks_count(), 1);
        let notified = notify.notified();
        tokio::pin!(notified);
        assert!(
            !notified.as_mut().enable(),
            "previous drain must not leave a stale permit"
        );
        let releaser = tokio::spawn(async move {
            tokio::task::yield_now().await;
            drop(ack3);
        });
        tokio::time::timeout(Duration::from_secs(2), notified)
            .await
            .expect("ack_drained must wake waiter when final ack drops");
        releaser.await.expect("releaser task");
        assert_eq!(state.awaiting_acks_count(), 0);
    }

    #[tokio::test]
    async fn catch_up_target_via_recovery_wal_converges_and_aborts_on_mismatch() {
        let coord = coordinator();
        let current = range(3, &["b"]);
        coord
            .catalog
            .write()
            .apply_update(current.clone())
            .expect("install range");
        let term = coord.supervisor.current_term();
        let target_addr = coord.peer_info("c").expect("peer c").grpc_addr;

        // Already converged at LSN 0 -> succeeds cleanly with zero records sent.
        let (sent, synced_lsn) = coord
            .catch_up_target_via_recovery_wal(&current, "c", &target_addr, term, 0, 0)
            .await
            .expect("already converged");
        assert_eq!((sent, synced_lsn), (0, 0));

        // Term mismatch must abort immediately.
        assert!(coord
            .catch_up_target_via_recovery_wal(
                &current,
                "c",
                &target_addr,
                term + 1,
                0,
                PRE_CUTOVER_CONVERGENCE_LAG,
            )
            .await
            .is_err());

        // Regression (`cur_lsn < synced_lsn`) must abort immediately.
        assert!(coord
            .catch_up_target_via_recovery_wal(
                &current,
                "c",
                &target_addr,
                term,
                5,
                PRE_CUTOVER_CONVERGENCE_LAG,
            )
            .await
            .is_err());

        // Catalog version mismatch must abort immediately.
        let bumped = current.update_replicas(current.hot_mirror_replicas().to_vec());
        coord
            .catalog
            .write()
            .apply_update(bumped)
            .expect("bump catalog");
        assert!(coord
            .catch_up_target_via_recovery_wal(
                &current,
                "c",
                &target_addr,
                term,
                0,
                PRE_CUTOVER_CONVERGENCE_LAG,
            )
            .await
            .is_err());
    }

    fn run_transfer_drain_two_actor_sim(
        ctrl: &mut super::deterministic_sim::ChannelSimController,
        drive: impl FnOnce(&mut super::deterministic_sim::ChannelSimController) -> Result<(), String>,
    ) -> Result<(bool, bool, bool), String> {
        use super::deterministic_sim::{Decision, Point};

        let coord = coordinator();
        let initial = range(3, &["b", "c"]);
        let version = initial.version().value();
        let lock = coord.range_write_lock("orders", 1);
        let post_admitted = Arc::new(AtomicBool::new(false));

        let a_transfer = ctrl.actor(0);
        let a_writer = ctrl.actor(1);

        let lock0 = Arc::clone(&lock);
        let h0 = std::thread::spawn(move || -> Result<(), String> {
            let _ = a_transfer.arrive(Point::BeforeCutover)?;
            let mut drain_guard = RangeWriteState::begin_transfer_drain(&lock0, version)
                .map_err(|err| format!("begin_transfer_drain failed: {err}"))?;
            if lock0.lock().awaiting_acks_count() != 1 {
                return Err("expected 1 in-flight ack when transfer drain began".into());
            }
            let decision = a_transfer.arrive(Point::PendingInstalled)?;
            if lock0.lock().awaiting_acks_count() != 0 {
                return Err(
                    "expected 0 in-flight acks after writer dropped PendingRangeAck".into(),
                );
            }
            if decision == Decision::FailIo {
                // Abort before cutover: drop without disarming.
                drop(drain_guard);
            } else {
                {
                    let mut state = lock0.lock();
                    let rev = state
                        .handoff_revision()
                        .map_err(|err| format!("handoff_revision failed: {err}"))?;
                    state
                        .fence_handoff(version, rev, 10, 10)
                        .map_err(|err| format!("fence_handoff failed: {err}"))?;
                }
                drain_guard.disarm();
                drop(drain_guard);
            }
            let _ = a_transfer.arrive(Point::BeforeVisibility)?;
            Ok(())
        });

        let coord1 = Arc::clone(&coord);
        let lock1 = Arc::clone(&lock);
        let initial1 = initial.clone();
        let post1 = Arc::clone(&post_admitted);
        let h1 = std::thread::spawn(move || -> Result<(), String> {
            let _ = a_writer.arrive(Point::BeforeRemember)?;
            let pending_ack = {
                let mut state = lock1.lock();
                state
                    .targets(&coord1, &initial1, CommitPolicy::Quorum)
                    .map_err(|err| format!("initial write unexpectedly rejected: {err}"))?;
                state.await_ack()
            };
            let _ = a_writer.arrive(Point::BeforeSync)?;
            drop(pending_ack);
            let _ = a_writer.arrive(Point::BeforeRemember)?;
            {
                let mut state = lock1.lock();
                match state.targets(&coord1, &initial1, CommitPolicy::Quorum) {
                    Err(err) if is_transient_epoch_transition_error(&err) => {}
                    other => {
                        return Err(format!(
                            "write during transfer drain must fail transiently, got {other:?}"
                        ));
                    }
                }
            }
            let _ = a_writer.arrive(Point::BeforeVisibility)?;
            let admitted = lock1
                .lock()
                .targets(&coord1, &initial1, CommitPolicy::Quorum)
                .is_ok();
            post1.store(admitted, Ordering::Release);
            Ok(())
        });

        let drive_res = drive(ctrl);
        if drive_res.is_err() {
            ctrl.release_all();
        }
        let r0 = h0.join().map_err(|_| "actor 0 panicked".to_string())?;
        let r1 = h1.join().map_err(|_| "actor 1 panicked".to_string())?;
        drive_res?;
        r0?;
        r1?;

        let state = lock.lock();
        Ok((
            post_admitted.load(Ordering::Acquire),
            state.handoff.is_some(),
            state.transfer_draining.is_some(),
        ))
    }

    #[test]
    fn m18_transfer_drain_abort_and_cutover_deterministic_sim() {
        use super::deterministic_sim::{ChannelSimController, Decision, Point, SimConfig, Step};

        let script = |c: &mut ChannelSimController, cutover: Decision| -> Result<(), String> {
            c.expect_and_decide(Step::new(1, Point::BeforeRemember, 0), Decision::Continue)?;
            c.wait_for_parked(Step::new(1, Point::BeforeSync, 0))?;
            c.expect_and_decide(Step::new(0, Point::BeforeCutover, 0), Decision::Continue)?;
            c.wait_for_parked(Step::new(0, Point::PendingInstalled, 0))?;
            c.expect_and_decide(Step::new(1, Point::BeforeSync, 0), Decision::Continue)?;
            c.wait_for_parked(Step::new(1, Point::BeforeRemember, 1))?;
            c.expect_and_decide(Step::new(1, Point::BeforeRemember, 1), Decision::Continue)?;
            c.wait_for_parked(Step::new(1, Point::BeforeVisibility, 0))?;
            c.expect_and_decide(Step::new(0, Point::PendingInstalled, 0), cutover)?;
            c.wait_for_parked(Step::new(0, Point::BeforeVisibility, 0))?;
            c.expect_and_decide(Step::new(1, Point::BeforeVisibility, 0), Decision::Continue)?;
            c.expect_and_decide(Step::new(0, Point::BeforeVisibility, 0), Decision::Continue)?;
            Ok(())
        };

        // Case 1: Abort before cutover (Decision::FailIo) restores admission with zero fences.
        let mut abort_ctrl = ChannelSimController::new(SimConfig::new(
            "transfer_drain_abort",
            7001,
            "abort-before-cutover",
        ));
        let (admitted, has_handoff, has_drain) =
            run_transfer_drain_two_actor_sim(&mut abort_ctrl, |c| script(c, Decision::FailIo))
                .expect("abort sim");
        assert!(admitted, "writer admission must recover after drain abort");
        assert!(!has_handoff, "abort must not install durable handoff");
        assert!(!has_drain, "abort must clear transfer_draining");

        let abort_trace = abort_ctrl.trace("transfer_drain_abort_ok");
        let mut abort_replay = ChannelSimController::new(abort_trace.config.clone());
        assert_eq!(
            run_transfer_drain_two_actor_sim(&mut abort_replay, |c| {
                c.replay_recorded(&abort_trace.decisions)
            })
            .expect("abort replay"),
            (true, false, false)
        );

        // Case 2: Cutover (Decision::Continue) disarms drain into durable handoff fence.
        let mut cutover_ctrl = ChannelSimController::new(SimConfig::new(
            "transfer_drain_cutover",
            7002,
            "disarm-into-handoff",
        ));
        let (admitted, has_handoff, has_drain) =
            run_transfer_drain_two_actor_sim(&mut cutover_ctrl, |c| script(c, Decision::Continue))
                .expect("cutover sim");
        assert!(!admitted, "durable handoff must continue rejecting writes");
        assert!(has_handoff, "cutover must retain durable handoff fence");
        assert!(!has_drain, "disarm must clear transfer_draining");
    }
}
