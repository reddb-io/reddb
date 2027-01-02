use super::{build_sharded_supervisor_config, require_supervisor_secret};
use crate::operational_bootstrap::OperationalTopology;
use crate::replication::supervisor::{SupervisorConfig, SupervisorNode};
use crate::server::tls_reload::{GrpcClientTlsFiles, ReloadableGrpcClientTls};
use crate::RedDBRuntime;
use std::sync::Arc;

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Coordination {
    Local,
    Supervisor(Vec<crate::replication::supervisor::SupervisorPeer>),
    Cluster {
        peers: Vec<crate::cluster::ClusterPeerInfo>,
        managed: bool,
    },
}

impl Coordination {
    pub(super) fn resolve(topology: OperationalTopology) -> Result<Self, String> {
        let managed = std::env::var_os("REDDB_CLUSTER_VOTERS").is_some();
        let cluster = crate::utils::secret_from_env("REDDB_CLUSTER_PEERS")?;
        let supervisor = crate::utils::secret_from_env("REDDB_SUPERVISOR_PEERS")?;
        if topology == OperationalTopology::Cluster || cluster.is_some() {
            let peers = crate::cluster::ClusterConfig::parse_peers(
                cluster.as_deref(),
                supervisor.as_deref(),
            )?;
            Ok(Self::Cluster { peers, managed })
        } else if managed {
            Err("REDDB_CLUSTER_VOTERS requires REDDB_CLUSTER_PEERS".into())
        } else if let Some(raw) = supervisor {
            Ok(Self::Supervisor(
                crate::replication::supervisor::parse_supervisor_peers(&raw)?,
            ))
        } else {
            Ok(Self::Local)
        }
    }
    pub(super) fn name(&self) -> &'static str {
        match self {
            Self::Local => "local",
            Self::Supervisor(_) => "supervisor",
            Self::Cluster { .. } => "cluster",
        }
    }
    pub(super) fn validate_peers(&self, node_id: &str) -> Result<(), String> {
        let usable = |id: &str, address: &str| {
            id != node_id
                && address.parse::<http::Uri>().is_ok_and(|uri| {
                    matches!(uri.scheme_str(), Some("http" | "https"))
                        && uri.host().is_some_and(|host| !host.is_empty())
                        && !uri.path().starts_with("//")
                })
        };
        let remote = match self {
            Self::Local => return Ok(()),
            Self::Supervisor(peers) => peers.iter().any(|p| usable(&p.id, &p.addr)),
            Self::Cluster { peers, .. } => peers.iter().any(|p| usable(&p.node_id, &p.grpc_addr)),
        };
        if !remote {
            return Err(format!(
                "{} coordination requires at least one remote peer with a gRPC address",
                self.name()
            ));
        }
        Ok(())
    }
}

pub(super) fn resolve_coordination_grpc_client_tls(
) -> Result<Option<ReloadableGrpcClientTls>, String> {
    let Some(files) = GrpcClientTlsFiles::from_env()? else {
        return Ok(None);
    };
    ReloadableGrpcClientTls::load(files).map(Some)
}

pub(super) fn start_coordination(
    coordination: Coordination,
    runtime: &RedDBRuntime,
    default_advertise: &str,
    http_addr: &str,
    redwire_addr: &str,
    data_only: bool,
) -> Result<Arc<SupervisorNode>, String> {
    if let Some(client_tls) = resolve_coordination_grpc_client_tls()? {
        tracing::info!(
            target: "reddb::cluster",
            ca = %client_tls.files().ca_cert_path.display(),
            mtls = client_tls.files().client_cert_path.is_some(),
            generation = client_tls.generation(),
            "validated outbound gRPC client TLS configuration for peer coordination"
        );
    }
    let default_node_id = runtime.node_id();
    let profile = runtime.db().options().replication.failover_profile;
    coordination.validate_peers(
        &std::env::var("REDDB_NODE_ID")
            .ok()
            .filter(|value| !value.trim().is_empty())
            .unwrap_or_else(|| default_node_id.clone()),
    )?;
    if let Coordination::Cluster { peers, managed } = coordination {
        let mut cluster_cfg = crate::cluster::ClusterConfig::from_env_with_peers(
            peers,
            &default_node_id,
            default_advertise,
            http_addr,
            redwire_addr,
        )?;
        if data_only
            && (!cluster_cfg.http_advertise_addr.is_empty()
                || !cluster_cfg.redwire_advertise_addr.is_empty()
                || cluster_cfg.peers.iter().any(|peer| {
                    peer.node_id == cluster_cfg.node_id
                        && (peer.is_witness
                            || !peer.http_addr.is_empty()
                            || !peer.redwire_addr.is_empty())
                }))
        {
            return Err("data must appear as a gRPC-only data peer in the shared cluster inventory; remove HTTP and RedWire advertisements on every node".into());
        }
        let mut sup_cfg = build_sharded_supervisor_config(&mut cluster_cfg, profile, managed)?;
        let inventory = if managed {
            Some(cluster_cfg.prepare_inventory(&mut sup_cfg)?)
        } else {
            if cluster_cfg.spread_key.is_some() || !cluster_cfg.failure_domains.is_empty() {
                cluster_cfg.validate_layout(None)?;
            }
            None
        };
        require_supervisor_secret(data_only || runtime.db().options().auth.enabled, &sup_cfg)?;
        let supervisor = crate::replication::supervisor::SupervisorNode::new_data_with_inventory(
            runtime.clone(),
            sup_cfg,
            inventory,
        );
        let coordinator =
            crate::cluster::LiveClusterCoordinator::new(cluster_cfg, Arc::clone(&supervisor));
        coordinator.attach_runtime(runtime.clone(), tokio::runtime::Handle::current())?;
        tracing::info!(
            target: "reddb::cluster",
            node_id = %coordinator.node_id(),
            cluster_id = %coordinator.cluster_id(),
            peers = coordinator.config().peers.len(),
            managed,
            rf = coordinator.config().replication_factor,
            "sharded multi-writer cluster coordinator attached"
        );
        return Ok(supervisor);
    }
    let Coordination::Supervisor(peers) = coordination else {
        return Err("local startup has no supervisor".into());
    };
    let config =
        SupervisorConfig::from_env_with_peers(&default_node_id, default_advertise, profile, peers)?;
    require_supervisor_secret(runtime.db().options().auth.enabled, &config)?;
    Ok(SupervisorNode::new_data(runtime.clone(), config))
}
