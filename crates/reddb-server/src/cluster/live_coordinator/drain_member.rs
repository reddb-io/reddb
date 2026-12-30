//! Online member drain, safe removal, and audited force-remove orchestration
//! (Wave 2 — Step 2 PR 2, ADR 0037 / ADR 0089).

use super::*;
use crate::cluster::drain::{
    commit_drain_removal, drain_status, plan_drain, plan_force_remove, DrainBlock,
    DrainBlockReason, DrainStatus, DrainStep, ForceCapability, ForceRemoveAudit, ForceRemoveOrder,
};
use crate::cluster::failure_domain::{
    select_strict_spread_mirrors, validate_drain_feasibility, MemberLayoutView, SpreadLevel,
};
use crate::cluster::membership::{ClusterMember, MemberKind, MembershipCatalog};
use crate::cluster::supervisor::{ClusterSignals, MemberSignals};

const MAX_DRAIN_CONSECUTIVE_STALLS: usize = 32;
const MAX_FORCE_REMOVE_RETRIES: usize = 3;

/// Outcome of an online cluster member drain pass.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiveDrainReport {
    pub node_id: String,
    pub handoffs_completed: usize,
    pub evacuations_completed: usize,
    pub status: DrainStatus,
}

struct LiveClusterSignals<'a> {
    coord: &'a LiveClusterCoordinator,
    catalog: &'a ShardOwnershipCatalog,
}

impl ClusterSignals for LiveClusterSignals<'_> {
    fn member_signals(&self, _member: &NodeIdentity) -> MemberSignals {
        MemberSignals::healthy()
    }

    fn commit_watermark(&self, collection: &CollectionId, range_id: RangeId) -> CommitWatermark {
        let Some(range) = self.catalog.range(collection, range_id) else {
            return CommitWatermark::new(1, 0);
        };
        let owner_id = node_id_from_identity(range.owner());
        let mut max_wm = self
            .coord
            .promotion_watermark(range, &owner_id)
            .unwrap_or((1, 0));
        for rep in range.hot_mirror_replicas() {
            let rep_id = node_id_from_identity(rep);
            if let Some(wm) = self.coord.promotion_watermark(range, &rep_id) {
                if wm > max_wm {
                    max_wm = wm;
                }
            }
        }
        CommitWatermark::new(max_wm.0, max_wm.1)
    }

    fn catch_up(
        &self,
        collection: &CollectionId,
        range_id: RangeId,
        candidate: &NodeIdentity,
    ) -> Option<CatchUpEvidence> {
        let range = self.catalog.range(collection, range_id)?;
        let cand_id = node_id_from_identity(candidate);
        let (term, lsn) = self.coord.promotion_watermark(range, &cand_id)?;
        Some(CatchUpEvidence::new(candidate.clone(), term, lsn))
    }
}

fn classify_proposal_rejection(context: &str, reply_error: String) -> RedDBError {
    let lower = reply_error.to_ascii_lowercase();
    if lower.contains("quorum unavailable")
        || lower.contains("not leader")
        || lower.contains("leadership changed")
        || lower.contains("persist control-plane")
    {
        RedDBError::Internal(format!("{context}: {reply_error}"))
    } else {
        RedDBError::InvalidOperation(reply_error)
    }
}

fn drain_block_reason_label(reason: DrainBlockReason) -> &'static str {
    match reason {
        DrainBlockReason::NoSafeHandoffTarget => "no_safe_handoff_target",
        DrainBlockReason::NoReplacementReplica => "no_replacement_replica",
    }
}

pub(crate) fn drain_status_json(status: &DrainStatus) -> serde_json::Value {
    let owned: Vec<serde_json::Value> = status
        .owned_ranges
        .iter()
        .map(|(coll, rid)| {
            serde_json::json!({
                "collection": coll.as_str(),
                "range_id": rid.value(),
            })
        })
        .collect();
    let replicated: Vec<serde_json::Value> = status
        .replicated_ranges
        .iter()
        .map(|(coll, rid)| {
            serde_json::json!({
                "collection": coll.as_str(),
                "range_id": rid.value(),
            })
        })
        .collect();
    let blocked: Vec<serde_json::Value> = status
        .blocked
        .iter()
        .map(|block| {
            serde_json::json!({
                "collection": block.collection.as_str(),
                "range_id": block.range_id.value(),
                "reason": drain_block_reason_label(block.reason),
            })
        })
        .collect();
    serde_json::json!({
        "node_id": node_id_from_identity(&status.member),
        "is_member": status.is_member,
        "is_draining": status.is_draining,
        "owned_ranges": owned,
        "replicated_ranges": replicated,
        "planned_steps": status.planned_steps,
        "blocked": blocked,
        "removable": status.removable,
    })
}

pub(crate) fn force_remove_audit_json(audit: &ForceRemoveAudit) -> serde_json::Value {
    let promotions: Vec<serde_json::Value> = audit
        .promotions
        .iter()
        .map(|(coll, rid, new_owner, covers)| {
            serde_json::json!({
                "collection": coll.as_str(),
                "range_id": rid.value(),
                "new_owner_id": node_id_from_identity(new_owner),
                "covers_watermark": covers,
            })
        })
        .collect();
    let unrecoverable: Vec<serde_json::Value> = audit
        .unrecoverable
        .iter()
        .map(|(coll, rid)| {
            serde_json::json!({
                "collection": coll.as_str(),
                "range_id": rid.value(),
            })
        })
        .collect();
    serde_json::json!({
        "node_id": node_id_from_identity(&audit.member),
        "capability_holder": audit.capability_holder,
        "reason": audit.reason,
        "promotions": promotions,
        "unrecoverable": unrecoverable,
        "replica_copies_dropped": audit.replica_copies_dropped,
        "has_potential_write_loss": audit.has_potential_write_loss(),
        "audit_line": audit.to_string(),
    })
}

impl LiveClusterCoordinator {
    pub(super) fn membership_catalog_snapshot(&self) -> MembershipCatalog {
        let peers = self.peers.read();
        let draining = self.draining_peers.read();
        let mut catalog = MembershipCatalog::new(
            self.cluster_id.clone(),
            peers.values().map(|peer| {
                let kind = if peer.is_witness {
                    MemberKind::Witness
                } else {
                    MemberKind::Data
                };
                ClusterMember::joined_empty(peer.identity(), kind)
            }),
        );
        for node_id in draining.iter() {
            let _ = catalog.begin_drain(&node_identity_for_id(node_id));
        }
        catalog
    }

    pub(super) fn max_placed_replication_factor(&self) -> usize {
        self.catalog
            .read()
            .entries()
            .map(|r| r.placement().replication_factor())
            .max()
            .unwrap_or(self.config.replication_factor)
    }

    /// Snapshot the current drain posture of `node_id` against the live
    /// ownership catalog and catch-up watermark signals.
    pub fn member_drain_status(&self, node_id: &str) -> DrainStatus {
        self.sync_from_supervisor_log();
        let membership = self.membership_catalog_snapshot();
        let catalog = self.catalog.read();
        let signals = LiveClusterSignals {
            coord: self,
            catalog: &catalog,
        };
        let member_id = node_identity_for_id(node_id);
        let mut status = drain_status(&member_id, &membership, &catalog, &signals);

        // Reflect strict `spread_key` replacement infeasibility in `blocked`
        // when pure `plan_drain` lacks failure-domain awareness.
        if self.config.spread_key.is_some() {
            for (coll, rid) in &status.replicated_ranges {
                let already_blocked = status
                    .blocked
                    .iter()
                    .any(|b| &b.collection == coll && b.range_id == *rid);
                if already_blocked {
                    continue;
                }
                let Some(range) = catalog.range(coll, *rid) else {
                    continue;
                };
                let copies_after = range.hot_mirror_replicas().len();
                if copies_after < range.placement().replication_factor()
                    && self
                        .select_evacuation_replacement(range, node_id, false)
                        .is_none()
                {
                    status.planned_steps = status.planned_steps.saturating_sub(1);
                    status.blocked.push(DrainBlock {
                        collection: coll.clone(),
                        range_id: *rid,
                        reason: DrainBlockReason::NoReplacementReplica,
                    });
                }
            }
        }
        status
    }

    /// Mark `node_id` as draining through the Supervisor control-plane log.
    /// Idempotent when `node_id` is already draining; fails closed via
    /// [`validate_drain_feasibility`] when draining would violate placed RF,
    /// distinct `spread_key` domains, or minimum control-plane voter quorum.
    pub async fn begin_drain_member(self: &Arc<Self>, node_id: &str) -> RedDBResult<()> {
        let node_id = node_id.trim();
        if node_id.is_empty() {
            return Err(RedDBError::InvalidOperation(
                "drain requires a non-empty `node_id`".into(),
            ));
        }
        self.sync_from_supervisor_log();
        if !self.peers.read().contains_key(node_id) {
            return Err(RedDBError::InvalidOperation(format!(
                "member `{node_id}` is not a cluster member"
            )));
        }
        if self.is_member_draining(node_id) {
            return Ok(());
        }

        // Local fail-closed pre-check before proposing; the control leader
        // enforces the same invariant authoritatively under `placement_proposal`.
        let views = self.member_layout_views();
        let spread_key = self.config.spread_key.as_ref().map(SpreadLevel::as_key);
        let max_placed_rf = self.max_placed_replication_factor();
        validate_drain_feasibility(&views, node_id, max_placed_rf, spread_key)
            .map_err(|err| RedDBError::InvalidOperation(err.to_string()))?;

        let event = ClusterCatalogEvent::BeginDrainMember {
            node_id: node_id.to_owned(),
        };
        let payload = serde_json::to_vec(&event)
            .map_err(|err| RedDBError::Internal(format!("serialize BeginDrainMember: {err}")))?;
        let reply = self
            .supervisor
            .propose_to_leader(DurableControlPlaneKind::OwnershipTransition, payload)
            .await
            .map_err(RedDBError::Internal)?;
        if !reply.committed {
            return Err(classify_proposal_rejection(
                "BeginDrainMember rejected",
                reply.error,
            ));
        }
        self.wait_for_cp_index(reply.index).await?;
        Ok(())
    }

    /// Online planned drain of `node_id`:
    /// 1. Commits `BeginDrainMember` (fail-closed via `validate_drain_feasibility`).
    /// 2. Drives `drain::plan_drain` against live catalog & watermark signals:
    ///    - Owned ranges are handed off via `rebalance_range_online` to a caught-up
    ///      non-draining mirror (retaining `node_id` transiently as a mirror during
    ///      the epoch bump so RF never drops).
    ///    - Replicated ranges drop `node_id` outright when copies exceed RF, or
    ///      atomically swap `node_id` with a strict-spread non-draining replacement
    ///      via `replace_hot_mirror` (`state.pending` joint-write cutover).
    pub async fn drain_member(self: &Arc<Self>, node_id: &str) -> RedDBResult<LiveDrainReport> {
        let node_id = node_id.trim();
        self.begin_drain_member(node_id).await?;

        let member_id = node_identity_for_id(node_id);
        let mut handoffs_completed = 0usize;
        let mut evacuations_completed = 0usize;
        let mut consecutive_stalls = 0usize;
        let max_iterations = self.catalog.read().range_count().saturating_mul(12).max(64);

        for _ in 0..max_iterations {
            self.sync_from_supervisor_log();
            let membership = self.membership_catalog_snapshot();
            let catalog_snap = self.catalog.read().clone();
            let signals = LiveClusterSignals {
                coord: self,
                catalog: &catalog_snap,
            };
            let plan = plan_drain(&member_id, &membership, &catalog_snap, &signals);
            if plan.is_empty() {
                break;
            }

            let mut handoffs = Vec::new();
            let mut evacuations = Vec::new();
            for step in plan.steps {
                match step {
                    DrainStep::Handoff(h) => handoffs.push(h),
                    DrainStep::Evacuate(e) => evacuations.push(e),
                }
            }

            let mut made_progress = false;
            let mut saw_transient_retry = false;

            // 1. Hand off owned ranges first so write authority leaves `node_id`
            //    while keeping `node_id` transiently as a mirror (zero RF drop).
            for handoff in handoffs {
                let coll = handoff.collection.as_str();
                let rid = handoff.range_id.value();
                let target = node_id_from_identity(&handoff.target);
                match self.rebalance_range_online(coll, rid, &target).await {
                    Ok(_) => {
                        handoffs_completed += 1;
                        made_progress = true;
                    }
                    Err(err) => {
                        tracing::debug!(
                            target: "reddb::cluster",
                            collection = %coll,
                            range_id = rid,
                            draining = %node_id,
                            target = %target,
                            error = %err,
                            "drain handoff deferred for retry"
                        );
                        saw_transient_retry = true;
                    }
                }
            }

            // If live writes advance owner LSN faster than heartbeat intervals
            // (or caller is a follower without remote peer watermarks), refresh
            // heartbeats and hand off via `rebalance_range_online`, which verifies
            // catch-up or streams a fenced snapshot under `range_write_lock`.
            if !made_progress {
                let no_target_blocks: Vec<(CollectionId, RangeId)> = plan
                    .blocked
                    .iter()
                    .filter(|b| b.reason == DrainBlockReason::NoSafeHandoffTarget)
                    .map(|b| (b.collection.clone(), b.range_id))
                    .collect();
                if !no_target_blocks.is_empty() {
                    if self.supervisor.is_control_leader() {
                        let _ = self.supervisor.broadcast_heartbeat_once().await;
                    }
                    for (coll, rid) in no_target_blocks {
                        let Some(range) = self.catalog.read().range(&coll, rid).cloned() else {
                            continue;
                        };
                        if range.owner() != &member_id {
                            continue;
                        }
                        let Some(target) = self.best_fallback_handoff_target(&range, node_id)
                        else {
                            continue;
                        };
                        match self
                            .rebalance_range_online(coll.as_str(), rid.value(), &target)
                            .await
                        {
                            Ok(_) => {
                                handoffs_completed += 1;
                                made_progress = true;
                            }
                            Err(err) => {
                                tracing::debug!(
                                    target: "reddb::cluster",
                                    collection = %coll,
                                    range_id = rid.value(),
                                    draining = %node_id,
                                    target = %target,
                                    error = %err,
                                    "drain fallback handoff deferred for retry"
                                );
                                saw_transient_retry = true;
                            }
                        }
                    }
                }
            }

            // 2. Evacuate replicated ranges while maintaining RF via joint-write
            //    `replace_hot_mirror` cutover (or dropping over-replicated copies).
            for evac in evacuations {
                let coll = &evac.collection;
                let rid = evac.range_id;
                self.sync_from_supervisor_log();
                let Some(range) = self.catalog.read().range(coll, rid).cloned() else {
                    continue;
                };
                if !range.hot_mirror_replicas().contains(&member_id) {
                    continue;
                }

                let rf = range.placement().replication_factor().max(1);
                let remaining: Vec<NodeIdentity> = range
                    .hot_mirror_replicas()
                    .iter()
                    .filter(|id| *id != &member_id)
                    .cloned()
                    .collect();
                let copies_after = 1 + remaining.len();

                if copies_after >= rf {
                    let updated = range.update_replicas(remaining);
                    match self.propose_range_update(&updated).await {
                        Ok(()) => {
                            evacuations_completed += 1;
                            made_progress = true;
                        }
                        Err(err) => {
                            tracing::debug!(
                                target: "reddb::cluster",
                                collection = %coll,
                                range_id = rid.value(),
                                draining = %node_id,
                                error = %err,
                                "drain over-replicated drop deferred for retry"
                            );
                            saw_transient_retry = true;
                        }
                    }
                } else if range.hot_mirror_replicas().len() + 1 < rf {
                    // Range is currently under-replicated; fill a vacant slot in
                    // a distinct domain first so `replace_hot_mirror` can then
                    // swap out `node_id` at full RF.
                    let Some(target_id) = self.select_evacuation_replacement(&range, node_id, true)
                    else {
                        continue;
                    };
                    self.sync_collection_ddl_to_peer(coll.as_str(), &target_id)
                        .await;
                    match self.invoke_replace_hot_mirror(&range, &target_id, "").await {
                        Ok(()) => {
                            made_progress = true;
                        }
                        Err(err) => {
                            tracing::debug!(
                                target: "reddb::cluster",
                                collection = %coll,
                                range_id = rid.value(),
                                draining = %node_id,
                                target = %target_id,
                                error = %err,
                                "drain vacant-slot fill deferred for retry"
                            );
                            saw_transient_retry = true;
                        }
                    }
                } else {
                    let Some(target_id) =
                        self.select_evacuation_replacement(&range, node_id, false)
                    else {
                        continue;
                    };
                    self.sync_collection_ddl_to_peer(coll.as_str(), &target_id)
                        .await;
                    match self
                        .invoke_replace_hot_mirror(&range, &target_id, node_id)
                        .await
                    {
                        Ok(()) => {
                            evacuations_completed += 1;
                            made_progress = true;
                        }
                        Err(err) => {
                            tracing::debug!(
                                target: "reddb::cluster",
                                collection = %coll,
                                range_id = rid.value(),
                                draining = %node_id,
                                target = %target_id,
                                error = %err,
                                "drain mirror replacement deferred for retry"
                            );
                            saw_transient_retry = true;
                        }
                    }
                }
            }

            if made_progress {
                consecutive_stalls = 0;
            } else if saw_transient_retry {
                consecutive_stalls += 1;
                if consecutive_stalls >= MAX_DRAIN_CONSECUTIVE_STALLS {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(40)).await;
            } else {
                break;
            }
        }

        let status = self.member_drain_status(node_id);
        Ok(LiveDrainReport {
            node_id: node_id.to_owned(),
            handoffs_completed,
            evacuations_completed,
            status,
        })
    }

    /// Commit planned removal of a fully drained member. Fails closed if
    /// `node_id` is not a member, is not draining, or still owns/replicates any
    /// range.
    pub async fn remove_drained_member(self: &Arc<Self>, node_id: &str) -> RedDBResult<()> {
        let node_id = node_id.trim();
        if node_id.is_empty() {
            return Err(RedDBError::InvalidOperation(
                "remove_drained_member requires a non-empty `node_id`".into(),
            ));
        }
        self.sync_from_supervisor_log();
        {
            let mut membership = self.membership_catalog_snapshot();
            let catalog = self.catalog.read();
            commit_drain_removal(&node_identity_for_id(node_id), &mut membership, &catalog)
                .map_err(|err| RedDBError::InvalidOperation(err.to_string()))?;
        }

        let event = ClusterCatalogEvent::RemoveMember {
            node_id: node_id.to_owned(),
        };
        let payload = serde_json::to_vec(&event)
            .map_err(|err| RedDBError::Internal(format!("serialize RemoveMember: {err}")))?;
        let reply = self
            .supervisor
            .propose_to_leader(DurableControlPlaneKind::OwnershipTransition, payload)
            .await
            .map_err(RedDBError::Internal)?;
        if !reply.committed {
            return Err(classify_proposal_rejection(
                "RemoveMember rejected",
                reply.error,
            ));
        }
        self.wait_for_cp_index(reply.index).await?;
        Ok(())
    }

    /// Audited unplanned removal of a dead or unrecoverable member under ADR 0037
    /// forced-ownership rules. Validates a non-empty operator reason via
    /// [`ForceRemoveOrder::new`], force-promotes surviving replicas (bumping
    /// ownership epoch to fence the dead member), drops stale replica copies,
    /// commits `ForceRemoveMember` atomically, and returns [`ForceRemoveAudit`].
    pub async fn force_remove_member(
        self: &Arc<Self>,
        node_id: &str,
        operator: &str,
        reason: &str,
    ) -> RedDBResult<ForceRemoveAudit> {
        let node_id = node_id.trim();
        if node_id.is_empty() {
            return Err(RedDBError::InvalidOperation(
                "force_remove_member requires a non-empty `node_id`".into(),
            ));
        }
        let operator_label = if operator.trim().is_empty() {
            "admin"
        } else {
            operator.trim()
        };
        let order = ForceRemoveOrder::new(
            ForceCapability::granted(operator_label),
            node_identity_for_id(node_id),
            reason,
        )
        .map_err(|err| RedDBError::InvalidOperation(err.to_string()))?;

        for attempt in 0..MAX_FORCE_REMOVE_RETRIES {
            self.sync_from_supervisor_log();
            if !self.peers.read().contains_key(node_id) {
                return Err(RedDBError::InvalidOperation(format!(
                    "member `{node_id}` is not a cluster member"
                )));
            }

            let membership = self.membership_catalog_snapshot();
            let catalog_snap = self.catalog.read().clone();
            let signals = LiveClusterSignals {
                coord: self,
                catalog: &catalog_snap,
            };
            let plan = plan_force_remove(&order, &membership, &catalog_snap, &signals);
            let promoted_ranges: Vec<WireRangeOwnership> = plan
                .promotions
                .iter()
                .map(|p| WireRangeOwnership::from_range(&p.next))
                .collect();
            let replica_drops: Vec<WireRangeOwnership> = plan
                .replica_drops
                .iter()
                .map(WireRangeOwnership::from_range)
                .collect();

            let event = ClusterCatalogEvent::ForceRemoveMember {
                node_id: node_id.to_owned(),
                operator: plan.capability_holder.clone(),
                reason: plan.reason.clone(),
                promoted_ranges,
                replica_drops,
            };
            let payload = serde_json::to_vec(&event).map_err(|err| {
                RedDBError::Internal(format!("serialize ForceRemoveMember: {err}"))
            })?;
            let reply = self
                .supervisor
                .propose_to_leader(DurableControlPlaneKind::OwnershipTransition, payload)
                .await
                .map_err(RedDBError::Internal)?;
            if !reply.committed {
                if attempt + 1 < MAX_FORCE_REMOVE_RETRIES
                    && reply.error.contains("stale placement proposal")
                {
                    tokio::time::sleep(Duration::from_millis(25)).await;
                    continue;
                }
                return Err(classify_proposal_rejection(
                    "ForceRemoveMember rejected",
                    reply.error,
                ));
            }
            self.wait_for_cp_index(reply.index).await?;

            let audit = ForceRemoveAudit {
                member: order.member().clone(),
                capability_holder: plan.capability_holder,
                reason: plan.reason,
                promotions: plan
                    .promotions
                    .iter()
                    .map(|p| {
                        (
                            p.collection.clone(),
                            p.range_id,
                            p.new_owner.clone(),
                            p.covers_watermark,
                        )
                    })
                    .collect(),
                unrecoverable: plan
                    .unrecoverable
                    .iter()
                    .map(|b| (b.collection.clone(), b.range_id))
                    .collect(),
                replica_copies_dropped: plan.replica_drops.len(),
            };
            tracing::warn!(
                target: "reddb::cluster",
                audit = %audit,
                "force-remove member committed"
            );
            return Ok(audit);
        }

        Err(RedDBError::Internal(format!(
            "force_remove_member for `{node_id}` exhausted retries on concurrent catalog changes"
        )))
    }

    pub fn drain_member_blocking(self: &Arc<Self>, node_id: &str) -> RedDBResult<LiveDrainReport> {
        self.block_on_cluster(self.drain_member(node_id))?
    }

    pub fn remove_drained_member_blocking(self: &Arc<Self>, node_id: &str) -> RedDBResult<()> {
        self.block_on_cluster(self.remove_drained_member(node_id))?
    }

    pub fn force_remove_member_blocking(
        self: &Arc<Self>,
        node_id: &str,
        operator: &str,
        reason: &str,
    ) -> RedDBResult<ForceRemoveAudit> {
        self.block_on_cluster(self.force_remove_member(node_id, operator, reason))?
    }

    fn select_evacuation_replacement(
        &self,
        range: &RangeOwnership,
        draining_node_id: &str,
        include_draining_domain_as_occupied: bool,
    ) -> Option<String> {
        let owner_id = node_id_from_identity(range.owner());
        let rf = range.placement().replication_factor().max(1);
        let retained_mirrors: BTreeSet<String> = range
            .hot_mirror_replicas()
            .iter()
            .map(node_id_from_identity)
            .filter(|id| id != draining_node_id)
            .collect();
        let spread_key = self.config.spread_key.as_ref().map(SpreadLevel::as_key);
        let recent = if self.supervisor.is_control_leader() {
            self.supervisor
                .recently_seen_peers(Duration::from_millis(self.config.failover_unreachable_ms))
        } else {
            HashSet::new()
        };
        let is_reachable =
            |id: &str| recent.is_empty() || id == self.config.node_id || recent.contains(id);

        if let Some(key) = spread_key {
            let views = self.member_layout_views();
            let mut occupied_mirror_domains: BTreeSet<String> = BTreeSet::new();
            for view in &views {
                let occupies = retained_mirrors.contains(&view.node_id)
                    || (include_draining_domain_as_occupied && view.node_id == draining_node_id);
                if occupies {
                    if let Some(val) = view.failure_domains.domain_value(key) {
                        occupied_mirror_domains.insert(val.to_owned());
                    }
                }
            }
            let mut filtered_views: Vec<MemberLayoutView> = Vec::with_capacity(views.len());
            for mut view in views {
                if view.node_id == owner_id || retained_mirrors.contains(&view.node_id) {
                    view.is_active = true;
                    view.is_draining = false;
                    filtered_views.push(view);
                    continue;
                }
                if view.node_id == draining_node_id || !view.is_active_data_member() {
                    continue;
                }
                if !is_reachable(&view.node_id) {
                    continue;
                }
                if view
                    .failure_domains
                    .domain_value(key)
                    .is_some_and(|val| occupied_mirror_domains.contains(val))
                {
                    continue;
                }
                filtered_views.push(view);
            }
            let selected =
                select_strict_spread_mirrors(&owner_id, &filtered_views, rf, Some(key), None)
                    .ok()?;
            return selected.into_iter().find(|id| {
                id != &owner_id && id != draining_node_id && !retained_mirrors.contains(id)
            });
        }

        // Unconstrained (`spread_key == None`) fallback: pick an active,
        // non-draining data member not already holding the range, preferring
        // distinct host/disk and lowest copy load.
        let draining = self.draining_peers.read().clone();
        let mut copy_load: BTreeMap<String, usize> = BTreeMap::new();
        {
            let catalog = self.catalog.read();
            for entry in catalog.entries() {
                *copy_load
                    .entry(node_id_from_identity(entry.owner()))
                    .or_insert(0) += 1;
                for rep in entry.hot_mirror_replicas() {
                    *copy_load.entry(node_id_from_identity(rep)).or_insert(0) += 1;
                }
            }
        }
        let domains = self.failure_domains.read();
        let mut current_holders: Vec<String> = Vec::with_capacity(retained_mirrors.len() + 2);
        current_holders.push(owner_id.clone());
        current_holders.extend(retained_mirrors.iter().cloned());
        if include_draining_domain_as_occupied {
            current_holders.push(draining_node_id.to_owned());
        }
        let peers = self.peers.read();
        peers
            .values()
            .filter(|peer| {
                !peer.is_witness
                    && !draining.contains(&peer.node_id)
                    && peer.node_id != draining_node_id
                    && peer.node_id != owner_id
                    && !retained_mirrors.contains(&peer.node_id)
                    && is_reachable(&peer.node_id)
            })
            .min_by_key(|peer| {
                (
                    domains.occupied(&peer.node_id, current_holders.iter().map(String::as_str)),
                    copy_load.get(&peer.node_id).copied().unwrap_or(0),
                    peer.node_id.as_str(),
                )
            })
            .map(|peer| peer.node_id.clone())
    }

    fn best_fallback_handoff_target(
        &self,
        range: &RangeOwnership,
        draining_node_id: &str,
    ) -> Option<String> {
        let draining = self.draining_peers.read().clone();
        let peers = self.peers.read();
        let recent = if self.supervisor.is_control_leader() {
            self.supervisor
                .recently_seen_peers(Duration::from_millis(self.config.failover_unreachable_ms))
        } else {
            HashSet::new()
        };
        let mut owner_load: BTreeMap<String, usize> = BTreeMap::new();
        for entry in self.catalog.read().entries() {
            *owner_load
                .entry(node_id_from_identity(entry.owner()))
                .or_insert(0) += 1;
        }
        let mut best: Option<((u64, u64), usize, String)> = None;
        for rep in range.hot_mirror_replicas() {
            let rep_id = node_id_from_identity(rep);
            if rep_id == draining_node_id || draining.contains(&rep_id) {
                continue;
            }
            if peers.get(&rep_id).is_none_or(|p| p.is_witness) {
                continue;
            }
            if !recent.is_empty() && rep_id != self.config.node_id && !recent.contains(&rep_id) {
                continue;
            }
            let wm = self.promotion_watermark(range, &rep_id).unwrap_or((0, 0));
            let load = owner_load.get(&rep_id).copied().unwrap_or(0);
            let better = match &best {
                None => true,
                Some((best_wm, best_load, best_id)) => {
                    wm > *best_wm
                        || (wm == *best_wm && load < *best_load)
                        || (wm == *best_wm && load == *best_load && rep_id < *best_id)
                }
            };
            if better {
                best = Some((wm, load, rep_id));
            }
        }
        best.map(|(_, _, id)| id)
    }

    async fn sync_collection_ddl_to_peer(&self, collection: &str, target_node_id: &str) {
        if target_node_id == self.config.node_id {
            return;
        }
        let Some((sql, shard_col)) = self.known_ddl_sqls.read().get(collection).cloned() else {
            return;
        };
        let Some(target_peer) = self.peer_info(target_node_id) else {
            return;
        };
        let req = ClusterDdlSyncRequest {
            collection: collection.to_owned(),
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

    async fn invoke_replace_hot_mirror(
        self: &Arc<Self>,
        range: &RangeOwnership,
        target_node_id: &str,
        replace_mirror_id: &str,
    ) -> RedDBResult<()> {
        let coll = range.collection();
        let rid = range.range_id();
        let expected_next_version = range.version().value().saturating_add(1);
        let req = ClusterBackfillRangeRequest {
            collection: coll.as_str().to_owned(),
            range_id: rid.value(),
            target_node_id: target_node_id.to_owned(),
            replace_mirror_id: replace_mirror_id.to_owned(),
            expected_catalog_version: range.version().value(),
            ..Default::default()
        };
        let reply = if range.owner() == &self.local_identity {
            self.handle_backfill_range(req).await
        } else {
            let owner_id = node_id_from_identity(range.owner());
            let owner = self.peer_info(&owner_id).ok_or_else(|| {
                RedDBError::InvalidOperation(format!("unknown range owner `{owner_id}`"))
            })?;
            self.supervisor
                .send_backfill_range_rpc(&owner.grpc_addr, req, BACKFILL_TIMEOUT)
                .await
                .map_err(RedDBError::Internal)?
        };
        if !reply.ok || !reply.mirror_replaced {
            return Err(RedDBError::InvalidOperation(if reply.error.is_empty() {
                format!("mirror replacement for {coll}/{rid} did not commit")
            } else {
                reply.error
            }));
        }
        self.wait_for_range_version(coll, rid, expected_next_version)
            .await
    }

    async fn propose_range_update(self: &Arc<Self>, updated: &RangeOwnership) -> RedDBResult<()> {
        let event = ClusterCatalogEvent::UpdateRange {
            range: WireRangeOwnership::from_range(updated),
        };
        let payload = serde_json::to_vec(&event)
            .map_err(|err| RedDBError::Internal(format!("serialize UpdateRange: {err}")))?;
        let reply = self
            .supervisor
            .propose_to_leader(DurableControlPlaneKind::OwnershipTransition, payload)
            .await
            .map_err(RedDBError::Internal)?;
        if !reply.committed {
            return Err(classify_proposal_rejection(
                "UpdateRange rejected",
                reply.error,
            ));
        }
        self.wait_for_cp_index(reply.index).await
    }

    async fn wait_for_cp_index(&self, target_index: u64) -> RedDBResult<()> {
        let deadline = Instant::now() + Duration::from_millis(CATALOG_SYNC_WAIT_MS);
        loop {
            self.sync_from_supervisor_log();
            if self.applied_cp_index.load(Ordering::Acquire) >= target_index {
                return Ok(());
            }
            if Instant::now() >= deadline {
                return Err(RedDBError::Internal(format!(
                    "control-plane entry {target_index} committed \
                     but local catalog did not catch up"
                )));
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    }

    async fn wait_for_range_version(
        &self,
        coll: &CollectionId,
        rid: RangeId,
        min_version: u64,
    ) -> RedDBResult<()> {
        let deadline = Instant::now() + Duration::from_millis(CATALOG_SYNC_WAIT_MS);
        loop {
            self.sync_from_supervisor_log();
            if self
                .catalog
                .read()
                .range(coll, rid)
                .is_some_and(|r| r.version().value() >= min_version)
            {
                return Ok(());
            }
            if Instant::now() >= deadline {
                return Err(RedDBError::Internal(format!(
                    "range {coll}/{rid} update committed \
                     but local catalog did not advance to v{min_version}"
                )));
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::failure_domain::FailureDomainMap;
    use crate::replication::supervisor::SupervisorConfig;
    use crate::replication::FailoverProfile;

    fn test_coord_with_domains(
        specs: &[(&str, &str)],
        spread_key: Option<SpreadLevel>,
        rf: usize,
    ) -> Arc<LiveClusterCoordinator> {
        let mut peers = Vec::with_capacity(specs.len());
        let mut domains = BTreeMap::new();
        for (idx, (id, spec)) in specs.iter().enumerate() {
            let fd = FailureDomainMap::parse_member_spec(spec).expect("valid spec");
            let port = 57_000 + u16::try_from(idx).expect("port offset");
            peers.push(
                ClusterPeerInfo::data(*id, format!("http://127.0.0.1:{port}"), "", "")
                    .with_failure_domains(fd.as_map().clone()),
            );
            domains.insert((*id).to_owned(), fd);
        }
        let mut cfg = ClusterConfig::new(
            "drain-unit-cluster",
            specs[0].0,
            "http://127.0.0.1:57000",
            "",
            "",
            peers,
        )
        .with_replication_factor(rf)
        .with_failure_domains(domains);
        if let Some(level) = spread_key {
            cfg = cfg.with_spread_key(level);
        }
        let sup = SupervisorNode::new_data(
            RedDBRuntime::in_memory().expect("in-memory runtime"),
            SupervisorConfig::from_failover_profile(
                specs[0].0,
                "http://127.0.0.1:57000",
                vec![],
                FailoverProfile::AGGRESSIVE,
            ),
        );
        LiveClusterCoordinator::new(cfg, sup)
    }

    #[test]
    fn select_evacuation_replacement_enforces_strict_spread_and_excludes_draining() {
        let coord = test_coord_with_domains(
            &[
                ("node-1", "zone=z1,host=h1,disk=d1"),
                ("node-2", "zone=z2,host=h2,disk=d2"),
                ("node-3", "zone=z3,host=h3,disk=d3"),
                ("node-4", "zone=z2,host=h4,disk=d4"),
                ("node-5", "zone=z3,host=h5,disk=d5"),
            ],
            Some(SpreadLevel::Zone),
            3,
        );
        let range = RangeOwnership::establish(
            CollectionId::new("orders").expect("coll"),
            RangeId::new(1),
            ShardKeyMode::Hash,
            RangeBounds::full(),
            node_identity_for_id("node-1"),
            ["node-2", "node-3"].map(node_identity_for_id),
            PlacementMetadata::with_replication_factor(3),
        );
        coord
            .catalog
            .write()
            .apply_update(range.clone())
            .expect("place");
        coord.draining_peers.write().insert("node-3".to_owned());

        // Must pick node-5 (z3), never node-4 (z2 which collides with node-2).
        let replacement = coord.select_evacuation_replacement(&range, "node-3", false);
        assert_eq!(replacement.as_deref(), Some("node-5"));

        // If node-5 is also draining, must fail closed (None), never co-locate on node-4.
        coord.draining_peers.write().insert("node-5".to_owned());
        assert_eq!(
            coord.select_evacuation_replacement(&range, "node-3", false),
            None
        );
    }

    #[tokio::test]
    async fn guard_rejects_unsafe_begin_drain_and_premature_remove_and_blank_force_reason() {
        let coord = test_coord_with_domains(
            &[
                ("node-1", "zone=z1,host=h1,disk=d1"),
                ("node-2", "zone=z2,host=h2,disk=d2"),
                ("node-3", "zone=z3,host=h3,disk=d3"),
            ],
            Some(SpreadLevel::Zone),
            3,
        );
        let range = RangeOwnership::establish(
            CollectionId::new("orders").expect("coll"),
            RangeId::new(1),
            ShardKeyMode::Hash,
            RangeBounds::full(),
            node_identity_for_id("node-3"),
            ["node-1", "node-2"].map(node_identity_for_id),
            PlacementMetadata::with_replication_factor(3),
        );
        coord.catalog.write().apply_update(range).expect("place");

        // 3-node RF=3 drain must be rejected by guard_placement_proposal.
        let begin_payload = serde_json::to_vec(&ClusterCatalogEvent::BeginDrainMember {
            node_id: "node-3".to_owned(),
        })
        .expect("serialize");
        let err = coord
            .guard_placement_proposal(&begin_payload)
            .await
            .expect_err("3-node RF=3 drain must fail closed");
        assert!(err.contains("below required RF 3"), "unexpected err: {err}");

        // Join wrong-zone node-4 (z2) -> still rejected for zone spread.
        let peer4 = ClusterPeerInfo::data("node-4", "http://127.0.0.1:57004", "", "")
            .with_failure_domains(
                FailureDomainMap::parse_member_spec("zone=z2,host=h4,disk=d4")
                    .expect("fd4")
                    .into_map(),
            );
        coord.apply_catalog_event(ClusterCatalogEvent::JoinMember { peer: peer4 });
        let err = coord
            .guard_placement_proposal(&begin_payload)
            .await
            .expect_err("wrong-zone replacement must still reject drain");
        assert!(
            err.contains("distinct \"zone\" domains"),
            "unexpected err: {err}"
        );

        // Join valid-zone node-5 (z3) -> BeginDrainMember guard now accepts!
        let peer5 = ClusterPeerInfo::data("node-5", "http://127.0.0.1:57005", "", "")
            .with_failure_domains(
                FailureDomainMap::parse_member_spec("zone=z3,host=h5,disk=d5")
                    .expect("fd5")
                    .into_map(),
            );
        coord.apply_catalog_event(ClusterCatalogEvent::JoinMember { peer: peer5 });
        assert!(coord
            .guard_placement_proposal(&begin_payload)
            .await
            .expect("valid drain guard")
            .is_some());

        // RemoveMember before BeginDrainMember rejected (NotDraining).
        let remove_payload = serde_json::to_vec(&ClusterCatalogEvent::RemoveMember {
            node_id: "node-3".to_owned(),
        })
        .expect("serialize");
        let err = coord
            .guard_placement_proposal(&remove_payload)
            .await
            .expect_err("non-draining removal must fail closed");
        assert!(
            err.contains("must be marked draining"),
            "unexpected err: {err}"
        );

        // Mark draining while still owning range -> RemoveMember still rejected (StillOwnsRanges).
        coord.apply_catalog_event(ClusterCatalogEvent::BeginDrainMember {
            node_id: "node-3".to_owned(),
        });
        let err = coord
            .guard_placement_proposal(&remove_payload)
            .await
            .expect_err("removal with owned range must fail closed");
        assert!(err.contains("still owns"), "unexpected err: {err}");

        // Blank force-remove reason rejected fail-closed.
        let force_blank = serde_json::to_vec(&ClusterCatalogEvent::ForceRemoveMember {
            node_id: "node-3".to_owned(),
            operator: "ops:admin".to_owned(),
            reason: "   ".to_owned(),
            promoted_ranges: Vec::new(),
            replica_drops: Vec::new(),
        })
        .expect("serialize");
        let err = coord
            .guard_placement_proposal(&force_blank)
            .await
            .expect_err("blank force reason must fail closed");
        assert!(
            err.contains("explicit operator reason"),
            "unexpected err: {err}"
        );
    }
}
