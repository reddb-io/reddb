use super::*;
use crate::replication::supervisor::SupervisorConfig;

type Object = crate::json::Map<String, crate::json::Value>;

mod disk_pressure;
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
        let mut data_voter_count = 0usize;
        let mut data_peer_count = 0usize;
        for peer in &self.peers {
            let id = peer.node_id.as_str();
            let fd = domains
                .get(id)
                .ok_or_else(|| format!("missing failure domain for {id}"))?;
            let is_voter = voters.contains(id);
            if id.is_empty()
                || id.starts_with("CN=")
                || peer.grpc_addr.is_empty()
                || inventory.insert(id, (peer, fd.as_map())).is_some()
            {
                return Err(format!("invalid or duplicate peer {id}"));
            }
            if peer.is_witness && !is_voter {
                return Err(format!("witness peer {id} must be a control voter"));
            }
            if !peer.is_witness {
                data_peer_count += 1;
                if is_voter {
                    data_voter_count += 1;
                }
            }
            layout_views.push(MemberLayoutView {
                node_id: peer.node_id.clone(),
                is_witness: peer.is_witness,
                is_voter,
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
        assert!(
            data_voter_count <= data_peer_count,
            "invariant: non-witness data voters cannot exceed total data peers"
        );
        if data_voter_count == 0 {
            return Err("control voters must include at least one non-witness data member".into());
        }
        if self.replication_factor > data_voter_count {
            return Err(
                "bootstrap data voters must be able to satisfy the default replication factor"
                    .into(),
            );
        }
        let constraint = LayoutConstraint {
            replication_factor: self.replication_factor,
            spread_key: Some(effective_spread_key.to_owned()),
            require_distinct_voter_domains: true,
            allow_single_node_dev: self.allow_single_node_dev,
        };
        validate_cluster_layout(&layout_views, &constraint).map_err(|err| err.to_string())?;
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
    next_shed: AtomicU64,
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
        if peer.is_witness {
            return Err(
                "witness peers are static voters and are not authorized data-only members".into(),
            );
        }
        if self.supervisor.is_voter(&peer.node_id) || !self.config.peers.contains(peer) {
            return Err("peer is not an authorized data-only member".into());
        }
        Ok(())
    }
    pub(crate) fn auto_failback_allowed_for_cluster(&self) -> bool {
        use crate::cluster::failure_domain::FAILURE_DOMAIN_KEY_REGION;
        use crate::cluster::regional_failover::RegionalFailoverController;
        let spread_is_region = self
            .config
            .spread_key
            .as_ref()
            .is_some_and(|level| level.as_key() == FAILURE_DOMAIN_KEY_REGION);
        let mut distinct_regions = BTreeSet::new();
        {
            let peers = self.peers.read();
            let domains = self.failure_domains.read();
            for peer in peers.values().chain(self.config.peers.iter()) {
                if let Some(region) = domains
                    .domain_value(&peer.node_id, FAILURE_DOMAIN_KEY_REGION)
                    .or_else(|| {
                        peer.failure_domains
                            .get(FAILURE_DOMAIN_KEY_REGION)
                            .map(String::as_str)
                    })
                {
                    distinct_regions.insert(region.to_owned());
                }
            }
        }
        for fd in self.config.failure_domains.values() {
            if let Some(region) = fd.region() {
                distinct_regions.insert(region.to_owned());
            }
        }
        let is_regional_policy = spread_is_region || distinct_regions.len() >= 2;
        RegionalFailoverController::default().should_allow_auto_failback(is_regional_policy)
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
            .filter(|p| !p.is_witness && !peers.contains_key(&p.node_id))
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
    pub(super) async fn reconcile_membership(self: &Arc<Self>, live: &BTreeSet<String>) {
        if !self.supervisor.has_valid_cluster_lease() || self.supervisor.is_stopped() {
            return;
        }
        self.refresh_peer_observations_if_due(Duration::from_secs(2));
        let now = self.booted_at.elapsed().as_millis() as u64;
        let state = &self.managed;
        if now >= state.next_probe.load(Ordering::Relaxed) {
            state.next_probe.store(now + 1000, Ordering::Relaxed);
            let pending = {
                let peers = self.peers.read();
                self.config
                    .peers
                    .iter()
                    .filter(|p| !p.is_witness && !peers.contains_key(&p.node_id))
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
        if self.shed_disk_pressured_owners(live).await > 0 {
            state.reset_stability();
            return;
        }
        let admitted_data_peers = self.peers.read().values().filter(|p| !p.is_witness).count();
        if live.len() != admitted_data_peers {
            state.reset_stability();
            return;
        }
        if !self.auto_failback_allowed_for_cluster() {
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
    pub(super) async fn reconcile_return(self: &Arc<Self>, peers: &[String], term: u64) {
        if !self.auto_failback_allowed_for_cluster() {
            return;
        }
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
        let disk_pressured = self.disk_pressured_peers();
        let active_peers: Vec<String> = peers
            .iter()
            .filter(|id| !draining.contains(*id) && !disk_pressured.contains(*id))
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
    fn supervisor_for(local_id: &str, peers: &[ClusterPeerInfo]) -> SupervisorConfig {
        let local_addr = peers
            .iter()
            .find(|peer| peer.node_id == local_id)
            .map(|peer| peer.grpc_addr.clone())
            .expect("invariant: local peer present in test fixture");
        SupervisorConfig::from_failover_profile(
            local_id,
            local_addr,
            peers
                .iter()
                .map(ClusterPeerInfo::to_supervisor_peer)
                .collect(),
            FailoverProfile::AGGRESSIVE,
        )
        .with_timings(120, 1600, 300, 1100, 800)
        .with_shared_secret("test")
    }
    fn coordinator_with_domains(
        spread_key: Option<crate::cluster::failure_domain::SpreadLevel>,
        domains_spec: Option<&str>,
    ) -> Arc<LiveClusterCoordinator> {
        use crate::cluster::failure_domain::FailureDomainMap;
        let peers = vec![
            ClusterPeerInfo::data("a", "http://a:55055", "http://a:8080", ""),
            ClusterPeerInfo::data("b", "http://b:55055", "http://b:8080", ""),
            ClusterPeerInfo::data("c", "http://c:55055", "http://c:8080", ""),
        ];
        let sup_peers: Vec<_> = peers
            .iter()
            .map(ClusterPeerInfo::to_supervisor_peer)
            .collect();
        let runtime = RedDBRuntime::in_memory().expect("in-memory runtime");
        let sup = SupervisorNode::new_data_with_inventory(
            runtime,
            SupervisorConfig::from_failover_profile(
                "a",
                "http://a:55055",
                sup_peers,
                FailoverProfile::AGGRESSIVE,
            ),
            Some("inv-gate-test".into()),
        );
        let mut cfg =
            ClusterConfig::new("cluster", "a", "http://a:55055", "http://a:8080", "", peers);
        if let Some(level) = spread_key {
            cfg = cfg.with_spread_key(level);
        }
        if let Some(spec) = domains_spec {
            let parsed =
                FailureDomainMap::parse_cluster_env(spec).expect("valid test failure domains");
            cfg = cfg.with_failure_domains(parsed);
        }
        LiveClusterCoordinator::new(cfg, sup)
    }
    #[test]
    fn witness_voter_inventory_passes_for_rf2_and_rejects_invalid_witness_layouts() {
        use crate::cluster::failure_domain::SpreadLevel;
        let peers = vec![
            ClusterPeerInfo::data("a", "http://a:55055", "", ""),
            ClusterPeerInfo::data("b", "http://b:55055", "", ""),
            ClusterPeerInfo::witness("w", "http://w:55055"),
        ];
        let mut sup = supervisor_for("a", &peers);
        let mut cfg = ClusterConfig::new("cluster", "a", "http://a:55055", "", "", peers.clone())
            .with_replication_factor(2);
        cfg.failover_unreachable_ms = 2000;
        let placement = FailureDomains::parse("a=h1/d1,b=h2/d2,w=h3").expect("valid placement");
        let digest = cfg
            .validate_inventory(&mut sup, "a,b,w", &placement)
            .expect("2 data voters + 1 witness voter with RF=2 must pass");
        assert_eq!(sup.peers.len(), 3);
        let mut reordered_sup = supervisor_for("b", &peers);
        let mut reordered_cfg = cfg.clone();
        reordered_cfg.node_id = "b".into();
        reordered_cfg.peers.reverse();
        assert_eq!(
            digest,
            reordered_cfg
                .validate_inventory(&mut reordered_sup, "w,b,a", &placement)
                .expect("digest must be deterministic independent of peer/voter order")
        );
        let mut regional_sup = supervisor_for("a", &peers);
        let mut regional_cfg = cfg.clone().with_spread_key(SpreadLevel::Region);
        let regional_domains = FailureDomains::parse(
            "a=region=us-east-1,host=h1,disk=d1;\
             b=region=eu-west-1,host=h2,disk=d2;\
             w=region=ap-south-1,host=h3",
        )
        .expect("valid regional placement");
        let regional_digest = regional_cfg
            .validate_inventory(&mut regional_sup, "a,b,w", &regional_domains)
            .expect("2 data regions + 1 witness region with RF=2 must pass");
        assert_ne!(digest, regional_digest);
        regional_cfg.replication_factor = 3;
        let mut rf3_sup = supervisor_for("a", &peers);
        assert!(
            regional_cfg
                .validate_inventory(&mut rf3_sup, "a,b,w", &regional_domains)
                .is_err(),
            "RF=3 with only 2 data voters + 1 witness must be rejected"
        );
        cfg.replication_factor = 3;
        let mut host_rf3_sup = supervisor_for("a", &peers);
        assert!(
            cfg.validate_inventory(&mut host_rf3_sup, "a,b,w", &placement)
                .is_err(),
            "RF=3 with only 2 data voters + 1 witness must be rejected"
        );
        let non_voter_witness_peers = vec![
            ClusterPeerInfo::data("a", "http://a:55055", "", ""),
            ClusterPeerInfo::data("b", "http://b:55055", "", ""),
            ClusterPeerInfo::data("c", "http://c:55055", "", ""),
            ClusterPeerInfo::witness("w", "http://w:55055"),
        ];
        let mut non_voter_sup = supervisor_for("a", &non_voter_witness_peers);
        let mut non_voter_cfg = ClusterConfig::new(
            "cluster",
            "a",
            "http://a:55055",
            "",
            "",
            non_voter_witness_peers,
        )
        .with_replication_factor(3);
        non_voter_cfg.failover_unreachable_ms = 2000;
        let non_voter_domains =
            FailureDomains::parse("a=h1/d1,b=h2/d2,c=h3/d3,w=h4").expect("valid domains");
        assert!(
            non_voter_cfg
                .validate_inventory(&mut non_voter_sup, "a,b,c", &non_voter_domains)
                .is_err(),
            "non-voting witness must be rejected"
        );
        let all_witness_peers = vec![
            ClusterPeerInfo::witness("w1", "http://w1:55055"),
            ClusterPeerInfo::witness("w2", "http://w2:55055"),
            ClusterPeerInfo::witness("w3", "http://w3:55055"),
            ClusterPeerInfo::data("d1", "http://d1:55055", "", ""),
        ];
        let mut all_witness_sup = supervisor_for("w1", &all_witness_peers);
        let mut all_witness_cfg = ClusterConfig::new(
            "cluster",
            "w1",
            "http://w1:55055",
            "",
            "",
            all_witness_peers,
        )
        .with_replication_factor(1);
        all_witness_cfg.failover_unreachable_ms = 2000;
        let all_witness_domains =
            FailureDomains::parse("w1=h1,w2=h2,w3=h3,d1=h4/d4").expect("valid domains");
        assert!(
            all_witness_cfg
                .validate_inventory(&mut all_witness_sup, "w1,w2,w3", &all_witness_domains)
                .is_err(),
            "all-witness voter set must be rejected"
        );
    }
    #[test]
    fn check_inventory_peer_rejects_witness_and_allows_non_voter_data_peer() {
        let voter_peers = vec![
            ClusterPeerInfo::data("a", "http://a:55055", "", ""),
            ClusterPeerInfo::data("b", "http://b:55055", "", ""),
            ClusterPeerInfo::witness("w", "http://w:55055"),
        ];
        let standby = ClusterPeerInfo::data("d", "http://d:55055", "", "");
        let mut all_peers = voter_peers.clone();
        all_peers.push(standby.clone());
        let runtime = RedDBRuntime::in_memory().expect("in-memory runtime");
        let sup = SupervisorNode::new_data_with_inventory(
            runtime,
            SupervisorConfig::from_failover_profile(
                "a",
                "http://a:55055",
                voter_peers
                    .iter()
                    .map(ClusterPeerInfo::to_supervisor_peer)
                    .collect(),
                FailoverProfile::AGGRESSIVE,
            ),
            Some("inv-witness-peer".into()),
        );
        let cfg = ClusterConfig::new("cluster", "a", "http://a:55055", "", "", all_peers)
            .with_replication_factor(2);
        let coord = LiveClusterCoordinator::new(cfg, sup);
        assert!(coord
            .check_inventory_peer(&ClusterPeerInfo::witness("w", "http://w:55055"))
            .is_err());
        assert!(coord
            .check_inventory_peer(&ClusterPeerInfo::witness("w-extra", "http://wx:55055"))
            .is_err());
        assert!(coord.check_inventory_peer(&standby).is_ok());
    }
    #[test]
    fn auto_failback_gate_blocks_multi_region_and_allows_single_region_or_non_regional() {
        use crate::cluster::failure_domain::SpreadLevel;
        let multi_region_spread = coordinator_with_domains(
            Some(SpreadLevel::Region),
            Some(
                "a=region=us-east-1,host=h1,disk=d1;\
                 b=region=eu-west-1,host=h2,disk=d2;\
                 c=region=ap-south-1,host=h3,disk=d3",
            ),
        );
        assert!(!multi_region_spread.auto_failback_allowed_for_cluster());
        let multi_region_labels_only = coordinator_with_domains(
            None,
            Some(
                "a=region=us-east-1,zone=z1,host=h1,disk=d1;\
                 b=region=eu-west-1,zone=z2,host=h2,disk=d2;\
                 c=region=us-east-1,zone=z3,host=h3,disk=d3",
            ),
        );
        assert!(!multi_region_labels_only.auto_failback_allowed_for_cluster());
        let single_region_zone_spread = coordinator_with_domains(
            Some(SpreadLevel::Zone),
            Some(
                "a=region=us-east-1,zone=z1,host=h1,disk=d1;\
                 b=region=us-east-1,zone=z2,host=h2,disk=d2;\
                 c=region=us-east-1,zone=z3,host=h3,disk=d3",
            ),
        );
        assert!(single_region_zone_spread.auto_failback_allowed_for_cluster());
        let zone_only = coordinator_with_domains(
            Some(SpreadLevel::Zone),
            Some(
                "a=zone=z1,host=h1,disk=d1;\
                 b=zone=z2,host=h2,disk=d2;\
                 c=zone=z3,host=h3,disk=d3",
            ),
        );
        assert!(zone_only.auto_failback_allowed_for_cluster());
        let no_regions = coordinator_with_domains(None, None);
        assert!(no_regions.auto_failback_allowed_for_cluster());
    }
    #[tokio::test]
    async fn reconcile_return_skips_auto_failback_in_multi_region_cluster() {
        use crate::cluster::failure_domain::SpreadLevel;
        let coord = coordinator_with_domains(
            Some(SpreadLevel::Region),
            Some(
                "a=region=us-east-1,host=h1,disk=d1;\
                 b=region=eu-west-1,host=h2,disk=d2;\
                 c=region=ap-south-1,host=h3,disk=d3",
            ),
        );
        coord.managed.note_displacement("kv");
        let peers = vec!["a".into(), "b".into(), "c".into()];
        coord.reconcile_return(&peers, 1).await;
        assert!(coord.managed.displaced.lock().contains("kv"));
        assert_eq!(coord.managed.stable_since.load(Ordering::Relaxed), 0);
    }
}
