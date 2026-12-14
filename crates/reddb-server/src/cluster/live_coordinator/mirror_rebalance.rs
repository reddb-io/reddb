//! Online replacement of hot mirrors after primary placement has settled.
use super::*;

#[derive(Default)]
pub(super) struct RangeWriteState {
    // Keep shipping to both sets if a proposal's outcome is unknown. A
    // committed version change resolves the ambiguity, including after a retry.
    pending: Option<(u64, String)>,
}

impl RangeWriteState {
    pub(super) fn targets(
        &mut self,
        coord: &LiveClusterCoordinator,
        range: &RangeOwnership,
        policy: CommitPolicy,
    ) -> (Vec<String>, usize) {
        let mut addrs: Vec<_> = range
            .hot_mirror_replicas()
            .iter()
            .filter_map(|id| coord.peer_info(&node_id_from_identity(id)))
            .map(|p| p.grpc_addr)
            .filter(|a| !a.is_empty())
            .collect();
        let mut needed = match policy {
            CommitPolicy::Local => 0,
            CommitPolicy::AckN(n) => (n as usize).min(addrs.len()),
            CommitPolicy::Quorum => ((1 + addrs.len()) / 2).max(1).min(addrs.len()),
            CommitPolicy::RemoteWal => addrs.len(),
        };
        self.include_pending(range.version().value(), &mut addrs, &mut needed);
        (addrs, needed)
    }

    fn include_pending(&mut self, version: u64, addrs: &mut Vec<String>, needed: &mut usize) {
        if let Some((previous, target)) = &self.pending {
            if version > *previous {
                self.pending = None;
            } else {
                addrs.push(target.clone());
                // At most one reply can come from outside either replica set.
                // One extra ack therefore satisfies both sets during cutover.
                if *needed > 0 {
                    *needed += 1;
                }
            }
        }
    }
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
    pub(super) async fn rebalance_hot_mirrors(
        self: &Arc<Self>,
        filter: Option<&str>,
        peers: &[String],
        moved: &mut Vec<WireRangeOwnership>,
    ) {
        let mut attempted = BTreeMap::new();
        for _ in 0..64 {
            self.sync_from_supervisor_log();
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
                break;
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
                        Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS * 2),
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
                    return;
                }
                if Instant::now() >= deadline {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        }
    }

    /// Only the owner can compare its live write watermark with the snapshot
    /// and install the joint write destinations in the same critical section.
    pub(super) async fn replace_hot_mirror(
        self: &Arc<Self>,
        req: &ClusterBackfillRangeRequest,
    ) -> RedDBResult<(u64, u64)> {
        let _move = self.mirror_rebalance.try_lock().map_err(|_| {
            RedDBError::InvalidOperation("mirror replacement already running".into())
        })?;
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
            || !self.supervisor.has_valid_cluster_lease()
        {
            return Err(stale());
        }
        let updated = replacement(
            &range,
            &node_identity_for_id(&req.replace_mirror_id),
            &target.identity(),
        )
        .ok_or_else(stale)?;
        let payload = serde_json::to_vec(&ClusterCatalogEvent::UpdateRange {
            range: WireRangeOwnership::from_range(&updated),
        })
        .map_err(|err| RedDBError::Internal(err.to_string()))?;
        let lock = self.range_write_lock(&req.collection, req.range_id);
        let term = self.supervisor.current_term();
        let pending = lock.lock().pending.clone();
        let snapshot = match pending {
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
                self.stream_snapshot(&range, &target.node_id, &target.grpc_addr)
                    .await?
            }
        };
        {
            let mut state = lock.lock();
            self.sync_from_supervisor_log();
            if self.catalog.read().range(&coll, id) != Some(&range)
                || self.local_range_applied_lsn(&req.collection, req.range_id) != snapshot.1
                || term != self.supervisor.current_term()
                || !self.supervisor.has_valid_cluster_lease()
            {
                return Err(stale());
            }
            state.pending = Some((req.expected_catalog_version, target.grpc_addr));
        }
        let reply = self
            .supervisor
            .propose_to_leader(DurableControlPlaneKind::OwnershipTransition, payload)
            .await
            .map_err(RedDBError::Internal)?;
        if !reply.committed {
            return Err(RedDBError::Internal(reply.error));
        }
        Ok(snapshot)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pending_replica_preserves_both_ack_thresholds_until_catalog_advances() {
        for (old_needed, joint_needed) in [(0, 0), (1, 2), (2, 3)] {
            let mut state = RangeWriteState {
                pending: Some((7, "d".to_owned())),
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
