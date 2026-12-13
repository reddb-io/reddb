//! Optional fixed control quorum and online admission of preconfigured data peers.
//! The inventory describes permissible endpoints, not the set of live copies.
use super::*;
use crate::replication::supervisor::SupervisorConfig;

impl ClusterConfig {
    pub(crate) fn prepare_inventory(&self, sup: &mut SupervisorConfig) -> Result<String, String> {
        let voters = std::env::var("REDDB_CLUSTER_VOTERS").map_err(|e| e.to_string())?;
        let domains = std::env::var("REDDB_CLUSTER_FAILURE_DOMAINS")
            .map_err(|_| "managed clusters require REDDB_CLUSTER_FAILURE_DOMAINS")?;
        let domains = FailureDomains::parse(&domains).ok_or("invalid failure domains")?;
        self.validate_inventory(sup, &voters, &domains)
    }

    fn validate_inventory(
        &self,
        sup: &mut SupervisorConfig,
        voters: &str,
        domains: &FailureDomains,
    ) -> Result<String, String> {
        let mut ids = BTreeSet::new();
        if !voters
            .split(',')
            .map(str::trim)
            .all(|id| !id.is_empty() && ids.insert(id))
            || ids.len() < 3
            || ids.len() % 2 == 0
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
        let mut inventory = BTreeMap::new();
        let mut addresses = BTreeSet::new();
        let mut voter_hosts = BTreeSet::new();
        let mut disks = BTreeMap::new();
        for peer in &self.peers {
            let id = peer.node_id.as_str();
            let host = domains
                .host(id)
                .ok_or_else(|| format!("missing host for {id}"))?;
            if id.is_empty()
                || id.starts_with("CN=")
                || peer.is_witness
                || host.is_empty()
                || peer.grpc_addr.is_empty()
                || !addresses.insert(&peer.grpc_addr)
                || inventory.insert(id, (peer, domains.location(id))).is_some()
            {
                return Err(format!("invalid or duplicate data peer {id}"));
            }
            if voters.contains(id) && !voter_hosts.insert(host) {
                return Err("each control voter needs a different host".into());
            }
            if let Some(disk) = domains.disk(id) {
                if disk.is_empty() || disks.insert(disk, host).is_some_and(|h| h != host) {
                    return Err(format!("invalid or shared cross-host disk for {id}"));
                }
            }
        }
        if voter_hosts.len() != voters.len() || !inventory.contains_key(self.node_id.as_str()) {
            return Err("local member and all voters must be in the cluster inventory".into());
        }
        if self.replication_factor > voter_hosts.len() {
            return Err(
                "bootstrap voters must be able to satisfy the default replication factor".into(),
            );
        }
        // Compare canonical startup settings before exchanging membership or log entries.
        let bytes = serde_json::to_vec(&(
            &self.cluster_id,
            &inventory,
            &voters,
            self.replication_factor,
            self.ranges_per_collection,
            self.default_commit_policy.detail_label(),
            self.failover_unreachable_ms,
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

impl LiveClusterCoordinator {
    pub(crate) fn ready_to_route(&self) -> bool {
        self.supervisor.inventory_id().is_none()
            || (!self.supervisor.is_stopped()
                && self.supervisor.has_valid_cluster_lease()
                && self.peers.read().contains_key(&self.config.node_id))
    }

    pub(super) fn check_admission(&self) -> RedDBResult<()> {
        if !self.ready_to_route() {
            return Err(RedDBError::ReadOnly(
                "waiting for cluster admission and a valid lease".into(),
            ));
        }
        Ok(())
    }

    pub(super) fn check_inventory_peer(&self, peer: &ClusterPeerInfo) -> Result<(), String> {
        if self.supervisor.is_voter(&peer.node_id) || !self.config.peers.contains(peer) {
            return Err("peer is not an authorized data-only member".into());
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::replication::FailoverProfile;

    const PLACEMENT: &str = "a=h1/d1,b=h2/d2,c=h3/d3,d=h1/d4";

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
