use crate::storage::{
    DeployProfile, StorageDeployPreset, StoragePackaging, StorageProfileSelection,
};

pub const DEFAULT_CONFIG_FILE_PATH: &str = "/etc/reddb/config.json";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OperationalTopology {
    Standalone,
    Serverless,
    PrimaryReplica,
    Cluster,
}

impl OperationalTopology {
    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "standalone" | "embedded" => Some(Self::Standalone),
            "serverless" => Some(Self::Serverless),
            "primary-replica" | "primary_replica" => Some(Self::PrimaryReplica),
            "cluster" => Some(Self::Cluster),
            _ => None,
        }
    }
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Standalone => "standalone",
            Self::Serverless => "serverless",
            Self::PrimaryReplica => "primary-replica",
            Self::Cluster => "cluster",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OperationalNodeRole {
    Standalone,
    Serverless,
    Primary,
    Replica,
    Witness,
    ClusterMember,
    Data,
    Router,
    Sensor,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct OperationalNodeCapabilities {
    pub collect: bool,
    pub relay: bool,
}

impl OperationalNodeRole {
    pub(crate) const ALL: [Self; 9] = [
        Self::Standalone,
        Self::Serverless,
        Self::Primary,
        Self::Replica,
        Self::Witness,
        Self::ClusterMember,
        Self::Data,
        Self::Router,
        Self::Sensor,
    ];
    pub fn parse(raw: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|role| role.as_str() == raw)
    }
    pub const fn capabilities(self, relay_enabled: bool) -> OperationalNodeCapabilities {
        let collect = matches!(self, Self::Sensor);
        OperationalNodeCapabilities {
            collect,
            relay: collect && relay_enabled,
        }
    }
    pub const fn process_role(self) -> &'static str {
        match self {
            Self::Serverless | Self::ClusterMember => "standalone",
            _ => self.as_str(),
        }
    }
    pub const fn implied_topology(self) -> OperationalTopology {
        match self {
            Self::Standalone | Self::Sensor => OperationalTopology::Standalone,
            Self::Serverless => OperationalTopology::Serverless,
            Self::Primary | Self::Replica | Self::Witness => OperationalTopology::PrimaryReplica,
            Self::ClusterMember | Self::Router | Self::Data => OperationalTopology::Cluster,
        }
    }
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Standalone => "standalone",
            Self::Serverless => "serverless",
            Self::Primary => "primary",
            Self::Replica => "replica",
            Self::Witness => "witness",
            Self::ClusterMember => "cluster-member",
            Self::Data => "data",
            Self::Router => "router",
            Self::Sensor => "sensor",
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct OperationalBootstrapInput {
    pub forced_role: Option<String>,
    pub role_flag: Option<String>,
    pub topology: Option<String>,
    pub node_role: Option<String>,
    pub storage_preset: Option<String>,
    pub storage_profile: Option<String>,
    pub storage_packaging: Option<String>,
    pub replica_count: Option<String>,
    pub managed_backup: bool,
    pub wal_retention: bool,
    pub config_file_path: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OperationalBootstrapPlan {
    pub topology: OperationalTopology,
    pub node_role: OperationalNodeRole,
    pub process_role: String,
    pub storage_profile: StorageProfileSelection,
    pub config_file_path: String,
}

pub fn resolve_operational_bootstrap(
    input: OperationalBootstrapInput,
) -> Result<OperationalBootstrapPlan, String> {
    let topology = parse_optional_topology(input.topology.as_deref())?;
    let env_node_role = parse_optional_node_role(input.node_role.as_deref())?;
    let topology_node_role = topology.map(default_node_role_for_topology);
    let forced_role = parse_process_role(input.forced_role.as_deref())?;
    let role_flag = match parse_process_role(input.role_flag.as_deref()) {
        Err(_) if forced_role.is_some() => None,
        parsed => parsed?,
    };
    let roles = [forced_role, role_flag, env_node_role];
    if roles.contains(&Some(OperationalNodeRole::Data))
        && roles
            .iter()
            .flatten()
            .any(|role| *role != OperationalNodeRole::Data)
    {
        return Err("data cannot be combined with another node role".into());
    }
    if roles.contains(&Some(OperationalNodeRole::Sensor)) {
        if let Some(other) = roles
            .into_iter()
            .flatten()
            .find(|role| role.implied_topology() != OperationalTopology::Standalone)
        {
            return Err(format!(
                "sensor cannot be combined with role {:?}",
                other.as_str()
            ));
        }
    }
    let node_role = if let Some(forced) = forced_role {
        forced
    } else if let Some(role) = role_flag {
        [env_node_role, topology_node_role]
            .into_iter()
            .flatten()
            .find(|candidate| {
                role == OperationalNodeRole::Standalone
                    && candidate.process_role() == role.process_role()
            })
            .unwrap_or(role)
    } else {
        env_node_role
            .or(topology_node_role)
            .unwrap_or(OperationalNodeRole::Standalone)
    };
    let topology = topology.unwrap_or_else(|| node_role.implied_topology());
    validate_topology_node_role(topology, node_role)?;
    let process_role = node_role.process_role().to_string();
    let storage_profile = resolve_storage_selection(&input, topology)?;
    if node_role == OperationalNodeRole::Data
        && storage_profile.deploy_profile != DeployProfile::Cluster
    {
        return Err("data requires the cluster storage profile".into());
    }
    if node_role == OperationalNodeRole::Sensor
        && (storage_profile.deploy_profile != DeployProfile::Embedded
            || storage_profile.replica_count != 0)
    {
        return Err("sensor requires the embedded storage profile with zero replicas".into());
    }
    let config_file_path = resolve_config_file_path(input.config_file_path.as_deref());
    Ok(OperationalBootstrapPlan {
        topology,
        node_role,
        process_role,
        storage_profile,
        config_file_path,
    })
}

pub fn resolve_config_file_path(raw: Option<&str>) -> String {
    raw.filter(|value| !value.trim().is_empty())
        .unwrap_or(DEFAULT_CONFIG_FILE_PATH)
        .to_string()
}

fn parse_optional_topology(raw: Option<&str>) -> Result<Option<OperationalTopology>, String> {
    raw.filter(|value| !value.trim().is_empty())
        .map(|value| {
            OperationalTopology::parse(value).ok_or_else(|| {
                format!(
                    "topology {value:?} is not recognised (expected standalone, serverless, primary-replica, or cluster)"
                )
            })
        })
        .transpose()
}

fn invalid_role(kind: &str, value: &str) -> String {
    let roles = OperationalNodeRole::ALL
        .map(OperationalNodeRole::as_str)
        .join(", ");
    format!("{kind} role {value:?} is not recognised (expected {roles})")
}

fn parse_optional_node_role(raw: Option<&str>) -> Result<Option<OperationalNodeRole>, String> {
    raw.filter(|value| !value.trim().is_empty())
        .map(|value| OperationalNodeRole::parse(value).ok_or_else(|| invalid_role("node", value)))
        .transpose()
}

fn parse_process_role(raw: Option<&str>) -> Result<Option<OperationalNodeRole>, String> {
    raw.filter(|value| !value.trim().is_empty())
        .map(|value| {
            OperationalNodeRole::parse(&value.trim().to_ascii_lowercase())
                .ok_or_else(|| invalid_role("process", value))
        })
        .transpose()
}

fn default_node_role_for_topology(topology: OperationalTopology) -> OperationalNodeRole {
    match topology {
        OperationalTopology::Standalone => OperationalNodeRole::Standalone,
        OperationalTopology::Serverless => OperationalNodeRole::Serverless,
        OperationalTopology::PrimaryReplica => OperationalNodeRole::Primary,
        OperationalTopology::Cluster => OperationalNodeRole::ClusterMember,
    }
}

fn validate_topology_node_role(
    topology: OperationalTopology,
    node_role: OperationalNodeRole,
) -> Result<(), String> {
    let ok = matches!(
        (topology, node_role),
        (
            OperationalTopology::Standalone,
            OperationalNodeRole::Standalone | OperationalNodeRole::Sensor
        ) | (
            OperationalTopology::Serverless,
            OperationalNodeRole::Serverless
        ) | (
            OperationalTopology::Serverless,
            OperationalNodeRole::Standalone
        ) | (
            OperationalTopology::PrimaryReplica,
            OperationalNodeRole::Primary
        ) | (
            OperationalTopology::PrimaryReplica,
            OperationalNodeRole::Replica
        ) | (
            OperationalTopology::PrimaryReplica,
            OperationalNodeRole::Witness
        ) | (
            OperationalTopology::Cluster,
            OperationalNodeRole::ClusterMember | OperationalNodeRole::Data
        ) | (OperationalTopology::Cluster, OperationalNodeRole::Witness)
            | (OperationalTopology::Cluster, OperationalNodeRole::Router)
            | (
                OperationalTopology::Cluster,
                OperationalNodeRole::Standalone
            )
    );
    if ok {
        Ok(())
    } else {
        Err(format!(
            "node role {:?} is not valid for topology {:?}",
            node_role.as_str(),
            topology.as_str()
        ))
    }
}

fn resolve_storage_selection(
    input: &OperationalBootstrapInput,
    topology: OperationalTopology,
) -> Result<StorageProfileSelection, String> {
    let mut selection = if let Some(raw) = input
        .storage_preset
        .as_deref()
        .filter(|value| !value.is_empty())
    {
        let preset = StorageDeployPreset::parse(raw).ok_or_else(|| {
            format!(
                "storage preset {raw:?} is not recognised (expected embedded, serverless, primary-replica-dev, primary-replica-small, primary-replica-production-ha, primary-replica-backup, primary-replica-wal-retention, or cluster)"
            )
        })?;
        preset.selection()
    } else {
        default_storage_selection(topology)
    };
    if let Some(raw) = input
        .storage_profile
        .as_deref()
        .filter(|value| !value.is_empty())
    {
        selection.deploy_profile = DeployProfile::parse(raw).ok_or_else(|| {
            format!(
                "storage profile {raw:?} is not recognised (expected embedded, serverless, primary-replica, or cluster)"
            )
        })?;
    }
    if let Some(raw) = input
        .storage_packaging
        .as_deref()
        .filter(|value| !value.is_empty())
    {
        selection.packaging = StoragePackaging::parse(raw).ok_or_else(|| {
            format!(
                "storage packaging {raw:?} is not recognised (expected single-file or operational-directory)"
            )
        })?;
    }
    if let Some(raw) = input
        .replica_count
        .as_deref()
        .filter(|value| !value.is_empty())
    {
        selection.replica_count = raw
            .parse::<u16>()
            .map_err(|_| format!("replica-count must be a non-negative integer, got {raw:?}"))?;
    }
    if input.managed_backup {
        selection.managed_backup = true;
    }
    if input.wal_retention {
        selection.wal_retention = true;
    }
    selection.validate()
}

fn default_storage_selection(topology: OperationalTopology) -> StorageProfileSelection {
    match topology {
        OperationalTopology::Standalone => StorageProfileSelection::embedded_single_file(),
        OperationalTopology::Serverless => StorageDeployPreset::Serverless.selection(),
        OperationalTopology::PrimaryReplica => StorageDeployPreset::PrimaryReplicaDev.selection(),
        OperationalTopology::Cluster => StorageDeployPreset::Cluster.selection(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn data_is_opt_in_and_requires_cluster_storage() {
        let data = || OperationalBootstrapInput {
            role_flag: Some("data".into()),
            ..Default::default()
        };
        let plan = resolve_operational_bootstrap(data()).unwrap();
        assert_eq!(plan.node_role, OperationalNodeRole::Data);
        assert_eq!(plan.process_role, "data");
        assert_eq!(plan.topology, OperationalTopology::Cluster);
        assert_eq!(plan.storage_profile.deploy_profile, DeployProfile::Cluster);
        for input in [
            OperationalBootstrapInput {
                topology: Some("standalone".into()),
                ..data()
            },
            OperationalBootstrapInput {
                node_role: Some("cluster-member".into()),
                ..data()
            },
            OperationalBootstrapInput {
                storage_profile: Some("embedded".into()),
                ..data()
            },
            OperationalBootstrapInput {
                forced_role: Some("replica".into()),
                ..data()
            },
        ] {
            assert!(resolve_operational_bootstrap(input).is_err());
        }
    }
    #[test]
    fn sensor_collects_by_default_and_relay_is_opt_in() {
        let plan = resolve_operational_bootstrap(OperationalBootstrapInput {
            role_flag: Some("sensor".into()),
            ..Default::default()
        })
        .unwrap();
        assert_eq!(plan.node_role, OperationalNodeRole::Sensor);
        assert_eq!(plan.process_role, "sensor");
        assert_eq!(plan.topology, OperationalTopology::Standalone);
        assert_eq!(
            plan.storage_profile,
            StorageProfileSelection::embedded_single_file()
        );
        for relay in [false, true] {
            assert_eq!(
                plan.node_role.capabilities(relay),
                OperationalNodeCapabilities {
                    collect: true,
                    relay,
                }
            );
        }
        for role in OperationalNodeRole::ALL {
            if role != OperationalNodeRole::Sensor {
                assert_eq!(
                    role.capabilities(true),
                    OperationalNodeCapabilities::default()
                );
            }
        }
    }
    #[test]
    fn sensor_requires_standalone_topology_and_local_storage() {
        let sensor = OperationalBootstrapInput {
            node_role: Some("sensor".into()),
            ..Default::default()
        };
        for topology in ["cluster", "primary-replica", "serverless"] {
            let err = resolve_operational_bootstrap(OperationalBootstrapInput {
                topology: Some(topology.into()),
                ..sensor.clone()
            })
            .unwrap_err();
            assert!(err.contains("not valid for topology"), "{err}");
        }
        for preset in ["cluster", "primary-replica-dev", "serverless"] {
            let err = resolve_operational_bootstrap(OperationalBootstrapInput {
                storage_preset: Some(preset.into()),
                ..sensor.clone()
            })
            .unwrap_err();
            assert!(err.contains("embedded storage"), "{err}");
        }
        let err = resolve_operational_bootstrap(OperationalBootstrapInput {
            replica_count: Some("1".into()),
            ..sensor
        })
        .unwrap_err();
        assert!(err.contains("zero replicas"), "{err}");
    }
    #[test]
    fn sensor_cannot_be_combined_with_distributed_roles() {
        for other in ["cluster-member", "router", "primary", "replica", "witness"] {
            for (role, node_role) in [("sensor", other), (other, "sensor")] {
                let err = resolve_operational_bootstrap(OperationalBootstrapInput {
                    role_flag: Some(role.into()),
                    node_role: Some(node_role.into()),
                    ..Default::default()
                })
                .unwrap_err();
                assert!(err.contains("sensor") && err.contains(other), "{err}");
            }
        }
        let err = resolve_operational_bootstrap(OperationalBootstrapInput {
            forced_role: Some("replica".into()),
            node_role: Some("sensor".into()),
            ..Default::default()
        })
        .unwrap_err();
        assert!(err.contains("sensor") && err.contains("replica"), "{err}");
    }
    #[test]
    fn serverless_topology_defaults_to_serverless_storage_and_standalone_process() {
        let plan = resolve_operational_bootstrap(OperationalBootstrapInput {
            topology: Some("serverless".to_string()),
            ..Default::default()
        })
        .unwrap();
        assert_eq!(plan.topology, OperationalTopology::Serverless);
        assert_eq!(plan.node_role, OperationalNodeRole::Serverless);
        assert_eq!(plan.process_role, "standalone");
        assert_eq!(
            plan.storage_profile.deploy_profile,
            DeployProfile::Serverless
        );
    }
    #[test]
    fn primary_replica_node_role_selects_process_role() {
        let plan = resolve_operational_bootstrap(OperationalBootstrapInput {
            topology: Some("primary-replica".to_string()),
            node_role: Some("replica".to_string()),
            ..Default::default()
        })
        .unwrap();
        assert_eq!(plan.node_role, OperationalNodeRole::Replica);
        assert_eq!(plan.process_role, "replica");
        assert_eq!(
            plan.storage_profile.deploy_profile,
            DeployProfile::PrimaryReplica
        );
    }
    #[test]
    fn cluster_member_uses_cluster_storage_but_standalone_process_role() {
        let plan = resolve_operational_bootstrap(OperationalBootstrapInput {
            topology: Some("cluster".to_string()),
            node_role: Some("cluster-member".to_string()),
            ..Default::default()
        })
        .unwrap();
        assert_eq!(plan.topology, OperationalTopology::Cluster);
        assert_eq!(plan.node_role, OperationalNodeRole::ClusterMember);
        assert_eq!(plan.process_role, "standalone");
        assert_eq!(plan.storage_profile.deploy_profile, DeployProfile::Cluster);
    }
    #[test]
    fn standalone_process_role_does_not_hide_cluster_topology_default() {
        let plan = resolve_operational_bootstrap(OperationalBootstrapInput {
            topology: Some("cluster".to_string()),
            role_flag: Some("standalone".to_string()),
            ..Default::default()
        })
        .unwrap();
        assert_eq!(plan.node_role, OperationalNodeRole::ClusterMember);
        assert_eq!(plan.process_role, "standalone");
        assert_eq!(plan.storage_profile.deploy_profile, DeployProfile::Cluster);
    }
    #[test]
    fn explicit_storage_preset_wins_over_topology_default() {
        let plan = resolve_operational_bootstrap(OperationalBootstrapInput {
            topology: Some("serverless".to_string()),
            storage_preset: Some("embedded".to_string()),
            ..Default::default()
        })
        .unwrap();
        assert_eq!(plan.topology, OperationalTopology::Serverless);
        assert_eq!(plan.storage_profile.deploy_profile, DeployProfile::Embedded);
    }
    #[test]
    fn incompatible_topology_and_node_role_is_rejected() {
        let err = resolve_operational_bootstrap(OperationalBootstrapInput {
            topology: Some("serverless".to_string()),
            node_role: Some("replica".to_string()),
            ..Default::default()
        })
        .unwrap_err();
        assert!(err.contains("not valid for topology"));
    }
    #[test]
    fn config_file_path_defaults_to_container_path() {
        let plan = resolve_operational_bootstrap(OperationalBootstrapInput::default()).unwrap();
        assert_eq!(plan.config_file_path, DEFAULT_CONFIG_FILE_PATH);
    }
    #[test]
    fn explicit_config_file_path_wins() {
        let plan = resolve_operational_bootstrap(OperationalBootstrapInput {
            config_file_path: Some("/custom/reddb.json".to_string()),
            ..Default::default()
        })
        .unwrap();
        assert_eq!(plan.config_file_path, "/custom/reddb.json");
    }
    #[cfg(all(feature = "server", not(target_family = "wasm")))]
    #[test]
    fn b118e_router_role_survives_cli_schema_defaults() {
        use crate::cli::{
            commands,
            schema::SchemaParser,
            token,
            types::{without_role_default, FlagValue},
        };
        for flag in [Some("--role"), Some("--node-role"), None] {
            let mut args = vec!["server".to_string()];
            if let Some(flag) = flag {
                args.extend([flag.to_string(), "router".to_string()]);
            }
            let parser = SchemaParser::new(without_role_default(commands::flags_for_command(
                Some("server"),
            )));
            let result = parser.parse(&token::tokenize(&args));
            assert!(result.errors.is_empty());
            let plan = resolve_operational_bootstrap(OperationalBootstrapInput {
                role_flag: result.flags.get("role").map(FlagValue::as_str_value),
                node_role: result
                    .flags
                    .get("node-role")
                    .map(FlagValue::as_str_value)
                    .or_else(|| flag.is_none().then(|| "router".into())),
                ..Default::default()
            })
            .unwrap();
            assert_eq!(plan.topology, OperationalTopology::Cluster);
            assert_eq!(plan.process_role, "router");
        }
    }
    #[test]
    fn b137_role_flag_overrides_node_role() {
        let resolve = |topology: Option<&str>, role: Option<&str>, node_role: Option<&str>| {
            resolve_operational_bootstrap(OperationalBootstrapInput {
                topology: topology.map(str::to_string),
                role_flag: role.map(str::to_string),
                node_role: node_role.map(str::to_string),
                ..Default::default()
            })
        };
        let roles = ["standalone", "primary", "replica", "witness", "router"];
        for node_role in roles {
            let plan = resolve(None, None, Some(node_role)).unwrap();
            assert_eq!(plan.process_role, node_role);
            for role in roles {
                let plan = resolve(None, Some(role), Some(node_role)).unwrap();
                assert_eq!(plan.process_role, role);
                assert_eq!(plan.node_role.as_str(), role);
            }
        }
        assert_eq!(
            resolve(None, None, None).unwrap().process_role,
            "standalone"
        );
        for (topology, node_role) in [("cluster", "cluster-member"), ("serverless", "serverless")] {
            for env in [Some(node_role), None] {
                let plan = resolve(Some(topology), Some("standalone"), env).unwrap();
                assert_eq!(plan.node_role.as_str(), node_role);
                assert_eq!(plan.process_role, "standalone");
            }
        }
        let err = resolve(Some("cluster"), Some("primary"), Some("cluster-member")).unwrap_err();
        assert!(err.contains("not valid for topology"));
    }
    #[test]
    fn b118e_router_role_requires_a_sharded_cluster() {
        let cluster_plan = resolve_operational_bootstrap(OperationalBootstrapInput {
            topology: Some("cluster".to_string()),
            node_role: Some("router".to_string()),
            ..Default::default()
        })
        .unwrap();
        assert_eq!(cluster_plan.topology, OperationalTopology::Cluster);
        assert_eq!(cluster_plan.node_role, OperationalNodeRole::Router);
        assert_eq!(cluster_plan.process_role, "router");
        let flag_plan = resolve_operational_bootstrap(OperationalBootstrapInput {
            role_flag: Some("router".to_string()),
            ..Default::default()
        })
        .unwrap();
        assert_eq!(flag_plan.topology, OperationalTopology::Cluster);
        assert_eq!(flag_plan.process_role, "router");
        for topology in ["primary-replica", "standalone", "serverless"] {
            let err = resolve_operational_bootstrap(OperationalBootstrapInput {
                topology: Some(topology.to_string()),
                node_role: Some("router".to_string()),
                ..Default::default()
            })
            .unwrap_err();
            assert!(err.contains("not valid for topology"));
        }
    }
}
