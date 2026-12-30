//! Optional fixed control quorum and online admission of preconfigured data peers.
//! The inventory describes permissible endpoints, not the set of live copies.
use super::*;
use crate::replication::supervisor::SupervisorConfig;

type Object = crate::json::Map<String, crate::json::Value>;

mod observations;

impl ClusterConfig {
    pub(crate) fn prepare_inventory(&self, sup: &mut SupervisorConfig) -> Result<String, String> {
        let voters = std::env::var("REDDB_CLUSTER_VOTERS").map_err(|e| e.to_string())?;
        let domains = if !self.failure_domains.is_empty() {
            FailureDomains::from_map(self.failure_domains.clone())
        } else {
            let raw = std::env::var("REDDB_CLUSTER_FAILURE_DOMAINS")
                .map_err(|_| "managed clusters require REDDB_CLUSTER_FAILURE_DOMAINS")?;
            if raw.trim().is_empty() {
                return Err("invalid failure domains".into());
            }
            FailureDomains::parse_strict(&raw)?
        };
        self.validate_inventory(sup, &voters, &domains)
    }

    fn validate_inventory(
        &self,
        sup: &mut SupervisorConfig,
        voters: &str,
        domains: &FailureDomains,
    ) -> Result<String, String> {
        use crate::cluster::failure_domain::{
            validate_cluster_layout, LayoutConstraint, MemberLayoutView, SpreadLevel,
            FAILURE_DOMAIN_KEY_HOST,
        };

        let mut ids = BTreeSet::new();
        if !voters
            .split(',')
            .map(str::trim)
            .all(|id| !id.is_empty() && ids.insert(id))
            || ids.len() < 3
            || ids.len().is_multiple_of(2)
        {
            return Err("use an odd number of at least three distinct control voters".into());
        }
        let voters = ids;
        if sup.shared_secret.as_deref().is_none_or(str::is_empty) {
            return Err("managed clusters require REDDB_SUPERVISOR_SHARED_SECRET".into());
        }
        ClusterId::new(&self.cluster_id).map_err(|err| err.to_string())?;
        if sup.heartbeat_interval_ms >= sup.lease_safety_margin_ms
            || sup.lease_safety_margin_ms >= sup.lease_window_ms
            || sup.lease_window_ms >= self.failover_unreachable_ms
            || sup.election_timeout_base_ms < sup.lease_window_ms
        {
            return Err("managed timing requires heartbeat < lease safety margin < lease window < failover and election timeout >= lease window".into());
        }
        let effective_spread_key = self
            .spread_key
            .as_ref()
            .map_or(FAILURE_DOMAIN_KEY_HOST, SpreadLevel::as_key);
        let mut inventory = BTreeMap::new();
        let mut layout_views = Vec::with_capacity(self.peers.len());
        for peer in &self.peers {
            let id = peer.node_id.as_str();
            let fd = domains
                .get(id)
                .ok_or_else(|| format!("missing failure domain for {id}"))?;
            if id.is_empty()
                || id.starts_with("CN=")
                || peer.is_witness
                || peer.grpc_addr.is_empty()
                || inventory.insert(id, (peer, fd.as_map())).is_some()
            {
                return Err(format!("invalid or duplicate data peer {id}"));
            }
            layout_views.push(MemberLayoutView {
                node_id: peer.node_id.clone(),
                is_witness: peer.is_witness,
                is_voter: voters.contains(id),
                is_active: true,
                is_draining: false,
                grpc_addr: peer.grpc_addr.clone(),
                failure_domains: fd.clone(),
            });
        }
        if !voters.iter().all(|id| inventory.contains_key(id))
            || !inventory.contains_key(self.node_id.as_str())
        {
            return Err("local member and all voters must be in the cluster inventory".into());
        }
        if self.replication_factor > voters.len() {
            return Err(
                "bootstrap voters must be able to satisfy the default replication factor".into(),
            );
        }
        let constraint = LayoutConstraint {
            replication_factor: self.replication_factor,
            spread_key: Some(effective_spread_key.to_owned()),
            require_distinct_voter_domains: true,
            allow_single_node_dev: self.allow_single_node_dev,
        };
        validate_cluster_layout(&layout_views, &constraint).map_err(|err| err.to_string())?;
        // Compare canonical startup settings before exchanging membership or log entries.
        let bytes = serde_json::to_vec(&(
            &self.cluster_id,
            &inventory,
            &voters,
            self.replication_factor,
            self.ranges_per_collection,
            self.default_commit_policy.detail_label(),
            self.failover_unreachable_ms,
            self.spread_key.as_ref().map(SpreadLevel::as_key),
            sup.heartbeat_interval_ms,
            sup.election_timeout_base_ms,
            sup.election_timeout_jitter_ms,
            sup.lease_window_ms,
            sup.lease_safety_margin_ms,
        ))
        .map_err(|e| e.to_string())?;
        sup.peers.retain(|p| voters.contains(p.id.as_str()));
        Ok(blake3::hash(&bytes).to_hex().to_string())
    }
}

#[derive(Default)]
pub(super) struct Reconciliation {
    observations: Mutex<observations::Samples>,
    next_probe: AtomicU64,
    cursor: AtomicU64,
    stable_since: AtomicU64,
    next_balance: AtomicU64,
    displaced: Mutex<BTreeSet<String>>,
    stable_term: AtomicU64,
}

impl Reconciliation {
    pub(super) fn reset_stability(&self) {
        self.stable_since.store(0, Ordering::Relaxed);
        self.next_balance.store(0, Ordering::Relaxed);
    }

    pub(super) fn note_displacement(&self, collection: &str) {
        self.displaced.lock().insert(collection.to_owned());
        self.reset_stability();
    }

    fn balance_due(&self, now: u64, window: u64, term: u64) -> bool {
        let since = self.stable_since.load(Ordering::Relaxed);
        if since == 0 || self.stable_term.load(Ordering::Relaxed) != term {
            self.stable_term.store(term, Ordering::Relaxed);
            self.stable_since.store(now, Ordering::Relaxed);
            return false;
        }
        now.saturating_sub(since) >= window && now >= self.next_balance.load(Ordering::Relaxed)
    }
}

impl LiveClusterCoordinator {
    pub(crate) fn ready_to_route(&self) -> bool {
        self.supervisor.inventory_id().is_none()
            || (!self.supervisor.is_stopped()
                && self.supervisor.has_valid_cluster_lease()
                && self.peers.read().contains_key(&self.config.node_id))
    }

    pub(super) fn wait_for_admission(&self, deadline: Option<Instant>) -> RedDBResult<()> {
        while !self.ready_to_route() {
            if self.supervisor.is_stopped() || deadline.is_none_or(|t| Instant::now() >= t) {
                return Err(RedDBError::ReadOnly(CLUSTER_NOT_READY.into()));
            }
            std::thread::sleep(Duration::from_millis(25));
            self.sync_from_supervisor_log();
        }
        Ok(())
    }

    pub(super) fn check_inventory_peer(&self, peer: &ClusterPeerInfo) -> Result<(), String> {
        if self.supervisor.is_voter(&peer.node_id) || !self.config.peers.contains(peer) {
            return Err("peer is not an authorized data-only member".into());
        }
        Ok(())
    }

    pub(super) fn describe_placement(&self, id: &str, object: &mut Object) {
        use crate::json::Value;
        object.insert(
            "control_voter".into(),
            Value::Bool(self.supervisor.is_voter(id)),
        );
        let domains = self.failure_domains.read();
        if let Some(host) = domains.host(id) {
            object.insert("host_id".into(), Value::String(host.to_string()));
        }
        if let Some(disk) = domains.disk(id) {
            object.insert("disk_id".into(), Value::String(disk.to_string()));
        }
        let labels = domains.labels_for(id);
        if !labels.is_empty() {
            let map = labels
                .into_iter()
                .map(|(key, val)| (key, Value::String(val)))
                .collect();
            object.insert("failure_domains".into(), Value::Object(map));
        }
    }

    pub(super) fn describe_membership(&self, object: &mut Object) {
        use crate::json::Value;
        let peers = self.peers.read();
        let pending = self
            .config
            .peers
            .iter()
            .filter(|p| !peers.contains_key(&p.node_id))
            .map(|p| Value::String(p.node_id.clone()))
            .collect();
        object.insert("pending_members".into(), Value::Array(pending));
        object.insert(
            "admitted".into(),
            Value::Bool(peers.contains_key(&self.config.node_id)),
        );
        object.insert(
            "lease_valid".into(),
            Value::Bool(self.supervisor.has_valid_cluster_lease()),
        );
    }

    /// Called by the single-flight repair pass, never from the heartbeat task.
    pub(super) async fn reconcile_membership(self: &Arc<Self>, live: &BTreeSet<String>) {
        if !self.supervisor.has_valid_cluster_lease() || self.supervisor.is_stopped() {
            return;
        }
        let now = self.booted_at.elapsed().as_millis() as u64;
        let state = &self.managed;
        if now >= state.next_probe.load(Ordering::Relaxed) {
            state.next_probe.store(now + 1000, Ordering::Relaxed);
            let pending = {
                let peers = self.peers.read();
                self.config
                    .peers
                    .iter()
                    .filter(|p| !peers.contains_key(&p.node_id))
                    .collect::<Vec<_>>()
            };
            if !pending.is_empty() {
                let idx = state.cursor.fetch_add(1, Ordering::Relaxed) as usize % pending.len();
                let peer = pending[idx];
                if self
                    .join_member_with_options(peer.clone(), false)
                    .await
                    .is_ok()
                {
                    tracing::info!(node_id = %peer.node_id, "cluster member admitted");
                    state.reset_stability();
                    return;
                }
            }
        }
        // Repair missing copies first. Avoid handing an owner back to a flapping pod.
        if live.len() != self.peers.read().len() {
            state.reset_stability();
            return;
        }
        if !state.balance_due(
            now,
            self.config.failover_unreachable_ms,
            self.supervisor.current_term(),
        ) {
            return;
        }
        state.next_balance.store(now + 10_000, Ordering::Relaxed);
        if let Err(error) = self.rebalance_cluster_online(None).await {
            tracing::warn!(%error, "automatic cluster rebalance deferred");
        }
    }

    /// Dynamic membership does not imply continuous balancing. After the
    /// missing copies are restored, move at most one existing range per quiet
    /// repair pass. Never split a range or admit a peer on this path.
    pub(super) async fn reconcile_return(self: &Arc<Self>, peers: &[String], term: u64) {
        let state = &self.managed;
        if state.displaced.lock().is_empty() {
            return;
        }
        let Ok(_pass) = self.rebalance_pass.try_lock() else {
            return;
        };
        if !self.supervisor.has_valid_cluster_lease() || self.supervisor.is_stopped() {
            state.reset_stability();
            return;
        }
        let now = self.booted_at.elapsed().as_millis() as u64;
        if !state.balance_due(now, self.config.failover_unreachable_ms, term) {
            return;
        }
        let Some(name) = state.displaced.lock().pop_first() else {
            return;
        };
        let Ok(collection) = CollectionId::new(&name) else {
            return;
        };
        let draining = self.draining_peers.read().clone();
        let active_peers: Vec<String> = peers
            .iter()
            .filter(|id| !draining.contains(*id))
            .cloned()
            .collect();
        if active_peers.is_empty() {
            state.displaced.lock().insert(name);
            return;
        }
        let owner_move = next_rebalance_move(&self.catalog.read(), &collection, &active_peers);
        let progressed = if let Some((rid, target)) = owner_move {
            match self.rebalance_range_online(&name, rid, &target).await {
                Ok(_) => true,
                Err(error) => {
                    tracing::warn!(%error, collection = %name, "returning member rebalance deferred");
                    false
                }
            }
        } else {
            // A later owner handoff can change the copy counts for a peer
            // whose earlier collections already looked balanced. Finish all
            // owner plans first, then use the whole catalog for mirror moves.
            if !state.displaced.lock().is_empty() {
                return;
            }
            let mut moved = Vec::new();
            if self
                .rebalance_hot_mirrors(None, &active_peers, &mut moved, 1)
                .await
            {
                return;
            }
            !moved.is_empty()
        };
        // Recheck against the next committed catalog, including after a
        // transient failure. Avoid a tight RPC retry loop on a slow member.
        state.displaced.lock().insert(name);
        if !progressed {
            state.next_balance.store(now + 10_000, Ordering::Relaxed);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::replication::FailoverProfile;

    const PLACEMENT: &str = "a=h1/d1,b=h2/d2,c=h3/d3,d=h1/d4";

    #[test]
    fn returning_member_must_stay_live_in_one_leader_term() {
        let state = Reconciliation::default();
        state.note_displacement("events");
        assert!(!state.balance_due(100, 450, 3));
        state.reset_stability();
        assert!(!state.balance_due(550, 450, 3));
        assert!(!state.balance_due(1000, 450, 4));
        assert!(!state.balance_due(1449, 450, 4));
        assert!(state.balance_due(1450, 450, 4));
        assert_eq!(state.displaced.lock().len(), 1);
    }

    #[tokio::test]
    async fn interrupted_auto_join_leaves_a_recheck_but_opt_out_does_not() {
        let (peer, _, _) =
            super::super::tests::two_mirrored_ranges(RedDBRuntime::in_memory().unwrap());
        let joining = ClusterPeerInfo::data("node-4", "127.0.0.1:5004", "", "");
        peer.prepare_joined_member(&joining, false).await.unwrap();
        assert!(peer.managed.displaced.lock().is_empty());
        let _pass = peer.rebalance_pass.lock().await;
        tokio::select! {
            biased;
            result = peer.prepare_joined_member(&joining, true) => panic!("unexpected join: {result:?}"),
            _ = tokio::task::yield_now() => {}
        }
        assert_eq!(
            *peer.managed.displaced.lock(),
            BTreeSet::from(["kv".into()])
        );
    }

    fn config() -> (ClusterConfig, SupervisorConfig) {
        let peers = ["a", "b", "c", "d"]
            .map(|id| ClusterPeerInfo::data(id, format!("http://{id}:55055"), "", ""));
        let supervisor = SupervisorConfig::from_failover_profile(
            "a",
            "http://a:55055",
            peers
                .iter()
                .map(ClusterPeerInfo::to_supervisor_peer)
                .collect(),
            FailoverProfile::AGGRESSIVE,
        )
        .with_timings(120, 1600, 300, 1100, 800)
        .with_shared_secret("test");
        let mut cfg = ClusterConfig::new("cluster", "a", "http://a:55055", "", "", peers.into());
        cfg.failover_unreachable_ms = 2000;
        (cfg, supervisor)
    }

    #[test]
    fn peers_agree_independent_of_order_and_local_identity() {
        let (mut cfg, mut sup) = config();
        let placement = FailureDomains::parse(PLACEMENT).unwrap();
        let digest = cfg
            .validate_inventory(&mut sup, "a,b,c", &placement)
            .unwrap();
        assert_eq!(sup.peers.len(), 3);
        assert!(sup.peers.iter().all(|p| p.id != "d"));
        cfg.node_id = "d".into();
        cfg.peers.reverse();
        assert_eq!(
            digest,
            cfg.validate_inventory(&mut sup, "b,c,a", &placement)
                .unwrap()
        );
        cfg.peers[0].grpc_addr = "http://other:55055".into();
        assert_ne!(
            digest,
            cfg.validate_inventory(&mut sup, "a,b,c", &placement)
                .unwrap()
        );
    }

    #[test]
    fn refuse_ambiguous_voters_endpoints_disks_and_unsafe_leases() {
        let (mut cfg, mut sup) = config();
        let placement = FailureDomains::parse(PLACEMENT).unwrap();
        for voters in ["a,b", "a,b,c,d", "a,b,c,a", "a,b,d", "a,b,x"] {
            assert!(cfg
                .validate_inventory(&mut sup, voters, &placement)
                .is_err());
        }
        let shared = FailureDomains::parse("a=h1/d1,b=h2/d2,c=h3/d3,d=h4/d1").unwrap();
        assert!(cfg.validate_inventory(&mut sup, "a,b,c", &shared).is_err());
        assert!(shared.occupied("d", ["a"].into_iter()));
        assert!(placement.occupied("d", ["a"].into_iter()));
        cfg.peers[3].grpc_addr = cfg.peers[0].grpc_addr.clone();
        assert!(cfg
            .validate_inventory(&mut sup, "a,b,c", &placement)
            .is_err());
        let (cfg, mut sup) = config();
        sup.lease_window_ms = cfg.failover_unreachable_ms;
        assert!(cfg
            .validate_inventory(&mut sup, "a,b,c", &placement)
            .is_err());
        sup.lease_window_ms = 1100;
        sup.shared_secret = None;
        assert!(cfg
            .validate_inventory(&mut sup, "a,b,c", &placement)
            .is_err());
    }
}
